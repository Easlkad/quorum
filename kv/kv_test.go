package kv

import (
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/Easlkad/quorum/raft"
	"github.com/Easlkad/quorum/rsm"
)

func TestCommandRoundTrip(t *testing.T) {
	for _, op := range []Op{
		{Kind: Put, Key: "k", Value: "v"},
		{Kind: Delete, Key: "a longer key"},
		{Kind: Get, Key: "k"},
		{Kind: Put, Key: "", Value: ""},
	} {
		got, err := DecodeOp(EncodeOp(op))
		if err != nil || got != op {
			t.Errorf("DecodeOp(EncodeOp(%v)) = %v, %v", op, got, err)
		}
	}
	good := EncodeOp(Op{Kind: Put, Key: "key", Value: "value"})
	for i := range good {
		if _, err := DecodeOp(good[:i]); err == nil {
			t.Errorf("decoded a command cut to %d of %d bytes", i, len(good))
		}
	}
	if _, err := DecodeOp(append(good, 0)); err == nil {
		t.Error("decoded a command with trailing bytes")
	}
	if _, err := DecodeOp(EncodeOp(Op{Kind: 9, Key: "k"})); err == nil {
		t.Error("decoded an unknown kind")
	}
	for _, r := range []Result{{}, {Found: true}, {Found: true, Value: "v"}} {
		if got := DecodeResult(EncodeResult(r)); got != r {
			t.Errorf("DecodeResult(EncodeResult(%v)) = %v", r, got)
		}
	}
}

func entry(index, term uint64, r Request) raft.Entry {
	return raft.Entry{Index: index, Term: term, Data: rsm.EncodeEntry(r.Command())}
}

func put(client, seq uint64, k, v string) Request {
	return Request{Client: client, Seq: seq, Op: Op{Kind: Put, Key: k, Value: v}}
}

func del(client, seq uint64, k string) Request {
	return Request{Client: client, Seq: seq, Op: Op{Kind: Delete, Key: k}}
}

// newState returns an empty replicated key-value store.
func newState() *rsm.Store { return rsm.NewStore(NewStore()) }

// kvOf returns the map inside a replicated store.
func kvOf(s *rsm.Store) *Store { return s.Machine().(*Store) }

func TestStoreAppliesOnce(t *testing.T) {
	s := newState()
	steps := []struct {
		e    raft.Entry
		want Result
	}{
		{raft.Entry{Index: 1, Term: 1}, Result{}}, // no-op
		{entry(2, 1, put(1, 1, "a", "x")), Result{Found: false}},
		{entry(3, 1, put(2, 1, "a", "y")), Result{Found: true}},
		{entry(4, 2, put(1, 1, "a", "x")), Result{Found: false}}, // retry: first result, no effect
		{entry(5, 2, del(1, 2, "a")), Result{Found: true}},
		{entry(6, 2, put(1, 1, "a", "x")), Result{}}, // older than the session: skipped
		{entry(7, 2, del(1, 2, "a")), Result{Found: true}},
	}
	for _, st := range steps {
		_, _, b, ok, err := s.Apply(st.e)
		if res := DecodeResult(b); err != nil || res != st.want || ok != (len(st.e.Data) > 0) {
			t.Fatalf("Apply(%d) = %v, %t, %v; want %v", st.e.Index, res, ok, err, st.want)
		}
	}
	if got := kvOf(s).Get("a"); got.Found {
		t.Fatalf("a = %v after delete; replayed writes took effect", got)
	}
	if s.Applied() != 7 {
		t.Fatalf("Applied = %d, want 7", s.Applied())
	}
}

func TestStoreRejects(t *testing.T) {
	for name, e := range map[string]raft.Entry{
		"gap":     entry(2, 1, put(1, 1, "a", "x")),
		"garbage": {Index: 1, Term: 1, Data: []byte{0xff}},
		"get":     entry(1, 1, Request{Client: 1, Seq: 1, Op: Op{Kind: Get, Key: "a"}}),
	} {
		if _, _, _, _, err := newState().Apply(e); err == nil {
			t.Errorf("%s: Apply accepted %v", name, e)
		}
	}
}

func newNode(t *testing.T, id raft.ID, peers ...raft.ID) *raft.Node {
	t.Helper()
	n, err := raft.New(raft.Config{ID: id, Peers: peers, ElectionTick: 10, HeartbeatTick: 2,
		Rand: rand.New(rand.NewPCG(uint64(id), 1))})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// lead ticks node 1 into candidacy and grants it node 2's vote.
func lead(t *testing.T, n *raft.Node) {
	t.Helper()
	for i := 0; n.Status().State != raft.Candidate; i++ {
		if i == 100 {
			t.Fatal("node never campaigned")
		}
		n.Tick()
	}
	if n.Status().ID != 1 {
		t.Fatal("lead expects node 1")
	}
	n.Step(raft.Message{Type: raft.MsgVoteResp, From: 2, To: 1, Term: n.Status().Term, Granted: true})
	if n.Status().State != raft.Leader {
		t.Fatal("node 1 did not win")
	}
}

// run hands the node's Ready to the server and returns the replies.
func run(t *testing.T, n *raft.Node, s *Server) []Reply {
	t.Helper()
	if err := s.Apply(n.Ready()); err != nil {
		t.Fatal(err)
	}
	return s.Replies()
}

func TestServerSingleNode(t *testing.T) {
	n := newNode(t, 1, 1)
	s := newServer(t, n, 0)
	if s.Handle(put(1, 1, "a", "x")); !slices.Equal(run(t, n, s), []Reply{{Client: 1, Seq: 1, Status: NotLeader}}) {
		t.Fatal("follower did not answer NotLeader")
	}
	for n.Status().State != raft.Leader {
		n.Tick()
	}
	run(t, n, s)

	s.Handle(put(1, 1, "a", "x"))
	s.Handle(Request{Client: 2, Seq: 1, Op: Op{Kind: Get, Key: "a"}})
	want := []Reply{
		{Client: 1, Seq: 1, Status: OK, Leader: 1},
		{Client: 2, Seq: 1, Status: OK, Leader: 1, Result: Result{Value: "x", Found: true}},
	}
	if got := run(t, n, s); !slices.Equal(got, want) {
		t.Fatalf("replies %v, want %v", got, want)
	}

	// A retry is answered from the session without a new entry; a stale
	// one is not answered at all.
	last := n.Status().LastIndex
	s.Handle(put(1, 2, "a", "z"))
	run(t, n, s)
	s.Handle(put(1, 2, "a", "z"))
	s.Handle(put(1, 1, "a", "x"))
	got := run(t, n, s)
	if n.Status().LastIndex != last+1 || !slices.Equal(got, []Reply{{Client: 1, Seq: 2, Status: OK, Leader: 1, Result: Result{Found: true}}}) {
		t.Fatalf("replies %v, log grew by %d; want one cached answer and one entry", got, n.Status().LastIndex-last)
	}
}

// A write whose entry is replaced by another leader's gets Retry.
func TestServerWriteLosesItsIndex(t *testing.T) {
	n := newNode(t, 1, 1, 2, 3)
	s := newServer(t, n, 0)
	lead(t, n)
	run(t, n, s)
	s.Handle(put(1, 1, "a", "mine")) // index 2, term 1
	run(t, n, s)

	other := put(2, 1, "a", "theirs")
	n.Step(raft.Message{Type: raft.MsgApp, From: 2, To: 1, Term: 2, Commit: 2,
		Entries: []raft.Entry{{Index: 1, Term: 2}, entry(2, 2, other)}})
	got := run(t, n, s)
	if !slices.Equal(got, []Reply{{Client: 1, Seq: 1, Status: Retry}}) {
		t.Fatalf("replies %v, want Retry for client 1", got)
	}
	if v := s.Store().Get("a"); v.Value != "theirs" {
		t.Fatalf("a = %v, want theirs", v)
	}
}

// A read that is not confirmed before the leader steps down fails.
func TestServerReadFailsOnStepDown(t *testing.T) {
	n := newNode(t, 1, 1, 2, 3)
	s := newServer(t, n, 0)
	lead(t, n)
	run(t, n, s)
	s.Handle(Request{Client: 1, Seq: 1, Op: Op{Kind: Get, Key: "a"}})
	if got := run(t, n, s); len(got) != 0 {
		t.Fatalf("unconfirmed read answered: %v", got)
	}
	n.Step(raft.Message{Type: raft.MsgApp, From: 3, To: 1, Term: 5})
	got := run(t, n, s)
	if !slices.Equal(got, []Reply{{Client: 1, Seq: 1, Status: NotLeader, Leader: 3}}) {
		t.Fatalf("replies %v, want NotLeader pointing at 3", got)
	}
}

func newServer(t *testing.T, n *raft.Node, snapshotEvery uint64) *Server {
	t.Helper()
	s, err := NewServer(n, snapshotEvery)
	if err != nil {
		t.Fatal(err)
	}
	return s
}
