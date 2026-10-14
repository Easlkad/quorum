package raft

import (
	"math/rand/v2"
	"slices"
	"testing"
)

// entries builds a log whose entry i+1 has term terms[i].
func entries(terms ...uint64) []Entry {
	var log []Entry
	for i, t := range terms {
		log = append(log, Entry{Index: uint64(i + 1), Term: t, Data: []byte{byte(i + 1)}})
	}
	return log
}

func logTerms(n *Node) []uint64 {
	var ts []uint64
	for _, e := range n.log {
		ts = append(ts, e.Term)
	}
	return ts
}

func restoredNode(t *testing.T, id ID, peers []ID, term uint64, terms ...uint64) *Node {
	t.Helper()
	n, err := New(Config{
		ID: id, Peers: peers, ElectionTick: 10, HeartbeatTick: 2,
		Rand:    rand.New(rand.NewPCG(uint64(id), 1)),
		Restore: Restore{HardState: HardState{Term: term}, Entries: entries(terms...)},
	})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// elect makes n leader of the next term with votes from the given peers and
// drains its Ready.
func elect(t *testing.T, n *Node, voters ...ID) Ready {
	t.Helper()
	tickUntil(t, n, Candidate, 20)
	n.Ready() // vote requests
	for _, v := range voters {
		n.Step(Message{Type: MsgVoteResp, From: v, To: n.id, Term: n.term, Granted: true})
	}
	if n.state != Leader {
		t.Fatalf("node %d not leader after votes from %v", n.id, voters)
	}
	return n.Ready()
}

func TestNewValidatesRestoredLog(t *testing.T) {
	base := Config{ID: 1, Peers: []ID{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 2, Rand: rand.New(rand.NewPCG(1, 1))}
	for name, c := range map[string]struct {
		term uint64
		log  []Entry
	}{
		"gap":              {3, []Entry{{Index: 1, Term: 1}, {Index: 3, Term: 1}}},
		"not from 1":       {3, []Entry{{Index: 2, Term: 1}}},
		"zero term":        {3, []Entry{{Index: 1, Term: 0}}},
		"term goes back":   {3, entries(2, 1)},
		"term above state": {1, entries(1, 2)},
	} {
		cfg := base
		cfg.Restore = Restore{HardState: HardState{Term: c.term}, Entries: c.log}
		if _, err := New(cfg); err == nil {
			t.Errorf("%s: New accepted an invalid log", name)
		}
	}
	cfg := base
	cfg.MaxAppendEntries = -1
	if _, err := New(cfg); err == nil {
		t.Error("New accepted negative MaxAppendEntries")
	}
}

func TestNewLeaderAppendsNoop(t *testing.T) {
	n := restoredNode(t, 1, []ID{1, 2, 3}, 2, 1, 2)
	rd := elect(t, n, 2)
	if len(rd.Entries) != 1 || rd.Entries[0].Index != 3 || rd.Entries[0].Term != 3 || len(rd.Entries[0].Data) != 0 {
		t.Fatalf("Ready.Entries = %v, want only the no-op 3/t3", rd.Entries)
	}
	for _, m := range rd.Messages {
		if m.Type != MsgApp || m.Index != 2 || m.LogTerm != 2 || len(m.Entries) != 1 || m.Entries[0].Term != 3 {
			t.Fatalf("new leader sent %v, want the no-op after 2/t2", m)
		}
	}
	if n.commit != 0 {
		t.Fatalf("commit = %d before any follower acknowledged", n.commit)
	}
}

func TestProposeOnlyOnLeader(t *testing.T) {
	n := newTestNode(t, 1, []ID{1, 2, 3}, HardState{})
	if _, _, err := n.Propose([]byte("x")); err != ErrNotLeader {
		t.Fatalf("follower Propose: %v, want ErrNotLeader", err)
	}
	elect(t, n, 2)
	if _, _, err := n.Propose(nil); err != ErrEmptyProposal {
		t.Fatalf("empty Propose: %v, want ErrEmptyProposal", err)
	}
	idx, term, err := n.Propose([]byte("x"))
	if err != nil || idx != 2 || term != 1 {
		t.Fatalf("Propose = %d, %d, %v, want 2, 1, nil", idx, term, err)
	}
}

func TestSingleNodeCommitsAtOnce(t *testing.T) {
	n := newTestNode(t, 1, []ID{1}, HardState{})
	tickUntil(t, n, Leader, 20)
	n.Propose([]byte("a"))
	rd := n.Ready()
	if len(rd.Entries) != 2 || len(rd.CommittedEntries) != 2 || string(rd.CommittedEntries[1].Data) != "a" {
		t.Fatalf("Entries %v, CommittedEntries %v, want no-op and a in both", rd.Entries, rd.CommittedEntries)
	}
}

func TestFollowerAppendsAndCommits(t *testing.T) {
	n := newTestNode(t, 2, []ID{1, 2, 3}, HardState{Term: 1})
	n.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, Entries: entries(1, 1, 1), Commit: 2})
	rd := n.Ready()
	if len(rd.Entries) != 3 || len(rd.CommittedEntries) != 2 {
		t.Fatalf("Entries %v, CommittedEntries %v, want 3 and 2", rd.Entries, rd.CommittedEntries)
	}
	if m := rd.Messages[0]; m.Type != MsgAppResp || !m.Success || m.Index != 3 {
		t.Fatalf("reply %v, want success at 3", m)
	}
	// A heartbeat that vouches only for index 1 must not move commit past
	// what it checked, whatever the leader's commit index.
	n.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, Index: 1, LogTerm: 1, Commit: 3})
	if n.commit != 2 {
		t.Fatalf("commit = %d after a heartbeat checking only index 1, want 2", n.commit)
	}
	n.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, Index: 3, LogTerm: 1, Commit: 3})
	if rd := n.Ready(); len(rd.Entries) != 0 || len(rd.CommittedEntries) != 1 || rd.CommittedEntries[0].Index != 3 {
		t.Fatalf("after heartbeat: Entries %v, CommittedEntries %v", rd.Entries, rd.CommittedEntries)
	}
}

func TestFollowerRejectsWithHint(t *testing.T) {
	for name, c := range map[string]struct {
		prev, prevTerm      uint64
		wantTerm, wantIndex uint64
	}{
		"log too short":   {9, 3, 0, 6},
		"term conflict":   {5, 3, 2, 3},
		"conflict at one": {1, 3, 1, 1},
	} {
		n := restoredNode(t, 2, []ID{1, 2, 3}, 3, 1, 1, 2, 2, 2)
		n.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 3, Index: c.prev, LogTerm: c.prevTerm})
		rd := n.Ready()
		m := rd.Messages[0]
		if m.Success || m.Index != c.prev || m.ConflictTerm != c.wantTerm || m.ConflictIndex != c.wantIndex {
			t.Errorf("%s: reply %v, want reject idx=%d hint=%d/t%d", name, m, c.prev, c.wantIndex, c.wantTerm)
		}
		if len(rd.Entries) != 0 || n.lastIndex() != 5 {
			t.Errorf("%s: rejected append changed the log to %v", name, logTerms(n))
		}
	}
}

func TestFollowerTruncatesAtFirstConflict(t *testing.T) {
	n := restoredNode(t, 2, []ID{1, 2, 3}, 3, 1, 1, 2, 2)
	n.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 3, Index: 2, LogTerm: 1,
		Entries: []Entry{{Index: 3, Term: 2, Data: []byte{3}}, {Index: 4, Term: 3}}})
	if got := logTerms(n); !slices.Equal(got, []uint64{1, 1, 2, 3}) {
		t.Fatalf("log terms %v, want [1 1 2 3]", got)
	}
	// Ready hands out only what changed, starting at the overwritten index.
	if rd := n.Ready(); len(rd.Entries) != 1 || rd.Entries[0].Index != 4 || rd.Entries[0].Term != 3 {
		t.Fatalf("Ready.Entries = %v, want just 4/t3", rd.Entries)
	}
}

func TestFollowerKeepsEntriesOnStaleAppend(t *testing.T) {
	n := newTestNode(t, 2, []ID{1, 2, 3}, HardState{Term: 1})
	n.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, Entries: entries(1, 1, 1)})
	n.Ready()
	// A delayed copy of an older append carrying only the first entry.
	n.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, Entries: entries(1)})
	rd := n.Ready()
	if n.lastIndex() != 3 || len(rd.Entries) != 0 {
		t.Fatalf("stale append shortened the log to %d (Entries %v)", n.lastIndex(), rd.Entries)
	}
	if m := rd.Messages[0]; !m.Success || m.Index != 1 {
		t.Fatalf("reply %v, want success at 1, all this message vouches for", m)
	}
}

func TestDeniedVoteDoesNotHoldOffElection(t *testing.T) {
	// Node 3's log is behind ours. Its repeated candidacies raise our term
	// but we refuse it every time, so they must not keep restarting our
	// election timer, or nobody who could win ever runs.
	n := restoredNode(t, 1, []ID{1, 2, 3}, 1, 1, 1)
	for i := 1; i <= 20; i++ {
		n.Tick()
		if n.state == Candidate {
			return
		}
		if i%5 == 0 {
			n.Step(Message{Type: MsgVote, From: 3, To: 1, Term: n.term + 1})
			if rd := n.Ready(); rd.Messages[0].Granted {
				t.Fatal("granted a vote to a candidate with a shorter log")
			}
		}
	}
	t.Fatalf("still %s after 20 ticks of denied votes", n.state)
}

func TestLeaderCommitsOnlyCurrentTerm(t *testing.T) {
	// Figure 8: an entry from an earlier term is not committed by being on
	// a majority, only underneath one from the leader's own term.
	n := restoredNode(t, 1, []ID{1, 2, 3, 4, 5}, 3, 1, 2)
	elect(t, n, 2, 3) // term 4, no-op at 3
	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 4, Index: 2, Success: true})
	n.Step(Message{Type: MsgAppResp, From: 3, To: 1, Term: 4, Index: 2, Success: true})
	if n.commit != 0 {
		t.Fatalf("committed %d from term 2 by counting replicas", n.commit)
	}
	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 4, Index: 3, Success: true})
	if n.commit != 0 {
		t.Fatalf("committed %d with only 2 of 5 copies of the no-op", n.commit)
	}
	n.Step(Message{Type: MsgAppResp, From: 3, To: 1, Term: 4, Index: 3, Success: true})
	if n.commit != 3 {
		t.Fatalf("commit = %d, want 3 once the no-op is on 3 of 5", n.commit)
	}
	if rd := n.Ready(); len(rd.CommittedEntries) != 3 {
		t.Fatalf("CommittedEntries = %v, want all three", rd.CommittedEntries)
	}
}

func TestLeaderBacktracksByTerm(t *testing.T) {
	for name, c := range map[string]struct {
		hintTerm, hintIndex uint64
		wantNext            uint64
	}{
		// We have term 2 up to index 4: resume right after it.
		"shared term": {2, 3, 5},
		// The follower's term 3 is not in our log: skip all of it.
		"unknown term": {3, 3, 3},
		// The follower's log ends at 2.
		"short log": {0, 3, 3},
	} {
		n := restoredNode(t, 1, []ID{1, 2, 3}, 4, 1, 1, 2, 2, 4, 4)
		elect(t, n, 3) // term 5, no-op at 7, next 7 for everyone
		n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 5, Index: 6, ConflictTerm: c.hintTerm, ConflictIndex: c.hintIndex})
		if got := n.prs[2].next; got != c.wantNext {
			t.Errorf("%s: next = %d, want %d", name, got, c.wantNext)
		}
		rd := n.Ready()
		if len(rd.Messages) != 1 || rd.Messages[0].Index != c.wantNext-1 {
			t.Errorf("%s: retry %v, want an append after %d", name, rd.Messages, c.wantNext-1)
		}
	}
}

func TestLeaderIgnoresStaleRejection(t *testing.T) {
	n := restoredNode(t, 1, []ID{1, 2, 3}, 2, 1, 1, 2, 2, 2, 2)
	elect(t, n, 3) // term 3, no-op at 7, probing 2 at 6
	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 3, Index: 6, ConflictIndex: 3})
	if rd := n.Ready(); len(rd.Messages) != 1 || rd.Messages[0].Index != 2 {
		t.Fatalf("retry %v, want an append after 2", rd.Messages)
	}
	// A duplicate of that rejection, or one of an older heartbeat, answers
	// a probe we have moved past: no new probe, no change.
	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 3, Index: 6, ConflictIndex: 3})
	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 3, Index: 6, ConflictIndex: 5})
	if rd := n.Ready(); len(rd.Messages) != 0 {
		t.Fatalf("stale rejections triggered %v", rd.Messages)
	}
	if pr := n.prs[2]; pr.next != 3 || pr.match != 0 {
		t.Fatalf("progress %+v after stale rejections, want next 3 match 0", *pr)
	}
}

func TestLeaderBatchesAppends(t *testing.T) {
	n, err := New(Config{ID: 1, Peers: []ID{1, 2}, ElectionTick: 10, HeartbeatTick: 2, MaxAppendEntries: 2, Rand: rand.New(rand.NewPCG(1, 1))})
	if err != nil {
		t.Fatal(err)
	}
	elect(t, n, 2)
	for i := range 5 {
		n.Propose([]byte{byte(i + 1)})
	}
	// Only the no-op is in flight; the proposals wait for its reply.
	if rd := n.Ready(); len(rd.Messages) != 0 {
		t.Fatalf("sent %v while an append was in flight", rd.Messages)
	}
	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 1, Index: 1, Success: true})
	rd := n.Ready()
	if len(rd.Messages) != 1 || rd.Messages[0].Index != 1 || len(rd.Messages[0].Entries) != 2 {
		t.Fatalf("got %v, want one append of 2 entries after 1", rd.Messages)
	}
	if n.commit != 1 {
		t.Fatalf("commit = %d, want 1", n.commit)
	}
}
