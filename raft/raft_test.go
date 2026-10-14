package raft

import (
	"math/rand/v2"
	"testing"
)

func newTestNode(t *testing.T, id ID, peers []ID, hs HardState) *Node {
	t.Helper()
	n, err := New(Config{
		ID:            id,
		Peers:         peers,
		ElectionTick:  10,
		HeartbeatTick: 2,
		Rand:          rand.New(rand.NewPCG(uint64(id), 1)),
		Restore:       Restore{HardState: hs},
	})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// tickUntil ticks n until its state changes to want and returns the tick count.
func tickUntil(t *testing.T, n *Node, want State, max int) int {
	t.Helper()
	for i := 1; i <= max; i++ {
		n.Tick()
		if n.state == want {
			return i
		}
	}
	t.Fatalf("node %d still %s after %d ticks, want %s", n.id, n.state, max, want)
	return 0
}

func TestNewValidates(t *testing.T) {
	ok := Config{ID: 1, Peers: []ID{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 2, Rand: rand.New(rand.NewPCG(1, 1))}
	if _, err := New(ok); err != nil {
		t.Fatalf("valid config: %v", err)
	}
	for name, mut := range map[string]func(*Config){
		"zero id":         func(c *Config) { c.ID = 0 },
		"id not a peer":   func(c *Config) { c.ID = 4 },
		"zero peer":       func(c *Config) { c.Peers = []ID{0, 1, 2} },
		"duplicate peer":  func(c *Config) { c.Peers = []ID{1, 2, 2} },
		"no heartbeat":    func(c *Config) { c.HeartbeatTick = 0 },
		"heartbeat >= et": func(c *Config) { c.HeartbeatTick = 10 },
		"no rand":         func(c *Config) { c.Rand = nil },
		"vote not a peer": func(c *Config) { c.Restore.HardState = HardState{Term: 1, Vote: 9} },
	} {
		c := ok
		c.Peers = append([]ID(nil), ok.Peers...)
		mut(&c)
		if _, err := New(c); err == nil {
			t.Errorf("%s: New accepted invalid config", name)
		}
	}
}

func TestSingleNodeElectsItself(t *testing.T) {
	n := newTestNode(t, 1, []ID{1}, HardState{})
	tickUntil(t, n, Leader, 20)
	rd := n.Ready()
	if rd.HardState == nil || *rd.HardState != (HardState{Term: 1, Vote: 1}) {
		t.Fatalf("HardState = %v, want term 1 vote 1", rd.HardState)
	}
	if len(rd.Messages) != 0 {
		t.Fatalf("single node sent %v", rd.Messages)
	}
}

func TestElectionTimeoutIsRandomizedInRange(t *testing.T) {
	seen := map[int]bool{}
	for seed := range uint64(200) {
		n, _ := New(Config{ID: 1, Peers: []ID{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 2, Rand: rand.New(rand.NewPCG(seed, 2))})
		ticks := tickUntil(t, n, Candidate, 20)
		if ticks < 10 || ticks >= 20 {
			t.Fatalf("seed %d: campaigned after %d ticks, want [10, 20)", seed, ticks)
		}
		seen[ticks] = true
	}
	if len(seen) < 5 {
		t.Fatalf("only %d distinct timeouts in 200 seeds", len(seen))
	}
}

func TestCampaignRequestsVotesAndWinsWithQuorum(t *testing.T) {
	n := newTestNode(t, 1, []ID{1, 2, 3, 4, 5}, HardState{Term: 4})
	tickUntil(t, n, Candidate, 20)
	rd := n.Ready()
	if rd.HardState == nil || *rd.HardState != (HardState{Term: 5, Vote: 1}) {
		t.Fatalf("HardState = %v, want term 5 vote 1", rd.HardState)
	}
	if len(rd.Messages) != 4 {
		t.Fatalf("sent %d messages, want 4 vote requests", len(rd.Messages))
	}
	for _, m := range rd.Messages {
		if m.Type != MsgVote || m.Term != 5 || m.From != 1 {
			t.Fatalf("unexpected message %v", m)
		}
	}

	n.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 5, Granted: true})
	n.Step(Message{Type: MsgVoteResp, From: 3, To: 1, Term: 5, Granted: false})
	n.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 5, Granted: true}) // duplicate
	if n.state != Candidate {
		t.Fatalf("leader with 2 of 5 votes")
	}
	n.Step(Message{Type: MsgVoteResp, From: 4, To: 1, Term: 5, Granted: true})
	if n.state != Leader || n.lead != 1 {
		t.Fatalf("state %s lead %d after 3 of 5 votes, want leader", n.state, n.lead)
	}
	rd = n.Ready()
	if len(rd.Messages) != 4 || rd.Messages[0].Type != MsgApp {
		t.Fatalf("new leader sent %v, want 4 heartbeats", rd.Messages)
	}
}

func TestVotesOncePerTerm(t *testing.T) {
	n := newTestNode(t, 1, []ID{1, 2, 3}, HardState{Term: 1})
	n.Step(Message{Type: MsgVote, From: 2, To: 1, Term: 2})
	n.Step(Message{Type: MsgVote, From: 3, To: 1, Term: 2})
	n.Step(Message{Type: MsgVote, From: 2, To: 1, Term: 2}) // retry from the same candidate
	rd := n.Ready()
	if *rd.HardState != (HardState{Term: 2, Vote: 2}) {
		t.Fatalf("HardState = %v, want term 2 vote 2", *rd.HardState)
	}
	want := []bool{true, false, true}
	for i, m := range rd.Messages {
		if m.Type != MsgVoteResp || m.Granted != want[i] || m.Term != 2 {
			t.Fatalf("response %d = %v, want granted=%t", i, m, want[i])
		}
	}
	// A newer term frees the vote.
	n.Step(Message{Type: MsgVote, From: 3, To: 1, Term: 3})
	if rd := n.Ready(); !rd.Messages[0].Granted || *rd.HardState != (HardState{Term: 3, Vote: 3}) {
		t.Fatalf("vote in term 3 not granted to 3: %v %v", rd.Messages, rd.HardState)
	}
}

func TestRestoredVoteIsHonoured(t *testing.T) {
	// The node voted for 2 in term 7, crashed and came back.
	n := newTestNode(t, 1, []ID{1, 2, 3}, HardState{Term: 7, Vote: 2})
	n.Step(Message{Type: MsgVote, From: 3, To: 1, Term: 7})
	rd := n.Ready()
	if rd.HardState != nil {
		t.Fatalf("HardState changed to %v", *rd.HardState)
	}
	if len(rd.Messages) != 1 || rd.Messages[0].Granted {
		t.Fatalf("restarted node voted twice in term 7: %v", rd.Messages)
	}
}

func TestStaleTermIsRejected(t *testing.T) {
	n := newTestNode(t, 1, []ID{1, 2, 3}, HardState{Term: 5})
	n.Step(Message{Type: MsgVote, From: 2, To: 1, Term: 4})
	n.Step(Message{Type: MsgApp, From: 3, To: 1, Term: 3})
	n.Step(Message{Type: MsgVoteResp, From: 3, To: 1, Term: 4, Granted: true}) // ignored
	rd := n.Ready()
	if rd.HardState != nil || n.lead != None {
		t.Fatalf("stale messages changed state: %v lead=%d", rd.HardState, n.lead)
	}
	if len(rd.Messages) != 2 {
		t.Fatalf("got %v, want two rejections", rd.Messages)
	}
	if m := rd.Messages[0]; m.Type != MsgVoteResp || m.Granted || m.Term != 5 {
		t.Fatalf("vote reply %v, want rejection in term 5", m)
	}
	if m := rd.Messages[1]; m.Type != MsgAppResp || m.Success || m.Term != 5 {
		t.Fatalf("append reply %v, want rejection in term 5", m)
	}
}

func TestHigherTermDeposesLeader(t *testing.T) {
	n := newTestNode(t, 1, []ID{1, 2, 3}, HardState{})
	tickUntil(t, n, Candidate, 20)
	n.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 1, Granted: true})
	if n.state != Leader {
		t.Fatal("not leader")
	}
	n.Ready()
	// A follower that missed us timed out and answers a heartbeat with its newer term.
	n.Step(Message{Type: MsgAppResp, From: 3, To: 1, Term: 4})
	if n.state != Follower || n.term != 4 || n.vote != None || n.lead != None {
		t.Fatalf("after higher term: %+v", n.Status())
	}
	if rd := n.Ready(); *rd.HardState != (HardState{Term: 4}) {
		t.Fatalf("HardState = %v, want term 4 no vote", *rd.HardState)
	}
}

func TestCandidateYieldsToLeaderOfSameTerm(t *testing.T) {
	n := newTestNode(t, 1, []ID{1, 2, 3}, HardState{})
	tickUntil(t, n, Candidate, 20)
	n.Ready()
	n.Step(Message{Type: MsgApp, From: 2, To: 1, Term: 1})
	if n.state != Follower || n.lead != 2 || n.term != 1 || n.vote != 1 {
		t.Fatalf("after heartbeat from leader of term 1: %+v", n.Status())
	}
	if rd := n.Ready(); len(rd.Messages) != 1 || !rd.Messages[0].Success {
		t.Fatalf("got %v, want one successful AppResp", rd.Messages)
	}
}

func TestHeartbeatsHoldOffElection(t *testing.T) {
	n := newTestNode(t, 1, []ID{1, 2, 3}, HardState{Term: 1})
	for range 100 {
		n.Tick()
		n.Tick()
		n.Step(Message{Type: MsgApp, From: 2, To: 1, Term: 1})
	}
	if n.state != Follower || n.lead != 2 {
		t.Fatalf("follower with steady heartbeats became %s", n.state)
	}
}

func TestLeaderSendsHeartbeats(t *testing.T) {
	n := newTestNode(t, 1, []ID{1, 2, 3}, HardState{})
	tickUntil(t, n, Candidate, 20)
	n.Step(Message{Type: MsgVoteResp, From: 3, To: 1, Term: 1, Granted: true})
	n.Ready()
	beats := 0
	for range 10 {
		n.Tick()
		beats += len(n.Ready().Messages)
	}
	if beats != 10 { // every 2 ticks to 2 peers
		t.Fatalf("sent %d heartbeats in 10 ticks, want 10", beats)
	}
}

func TestIgnoresForeignMessages(t *testing.T) {
	n := newTestNode(t, 1, []ID{1, 2, 3}, HardState{})
	n.Step(Message{Type: MsgVote, From: 2, To: 3, Term: 9}) // not for us
	n.Step(Message{Type: MsgVote, From: 7, To: 1, Term: 9}) // not a member
	n.Step(Message{Type: MsgVote, From: 1, To: 1, Term: 9}) // from ourselves
	if rd := n.Ready(); rd.HardState != nil || len(rd.Messages) != 0 || n.term != 0 {
		t.Fatalf("foreign messages had an effect: %+v %v", n.Status(), rd)
	}
}

func TestUpToDate(t *testing.T) {
	for _, c := range []struct {
		lastIndex, lastTerm, candIndex, candTerm uint64
		want                                     bool
	}{
		{0, 0, 0, 0, true},
		{5, 2, 5, 2, true},  // identical
		{5, 2, 6, 2, true},  // longer, same term
		{5, 2, 4, 2, false}, // shorter, same term
		{5, 2, 1, 3, true},  // later term beats length
		{5, 3, 9, 2, false}, // earlier term loses despite length
	} {
		if got := upToDate(c.lastIndex, c.lastTerm, c.candIndex, c.candTerm); got != c.want {
			t.Errorf("upToDate(ours %d/t%d, cand %d/t%d) = %t, want %t",
				c.lastIndex, c.lastTerm, c.candIndex, c.candTerm, got, c.want)
		}
	}
}
