package raft

import (
	"errors"
	"math/rand/v2"
	"slices"
	"testing"
)

// snapNode restores a node from a snapshot at snapIndex/snapTerm followed by
// entries whose terms are given.
func snapNode(t *testing.T, id ID, peers []ID, term, snapIndex, snapTerm uint64, terms ...uint64) *Node {
	t.Helper()
	snap := Snapshot{Index: snapIndex, Term: snapTerm, Data: []byte("snap")}
	n, err := New(Config{
		ID: id, Peers: peers, ElectionTick: 10, HeartbeatTick: 2,
		Rand:    rand.New(rand.NewPCG(uint64(id), 1)),
		Restore: Restore{HardState: HardState{Term: term}, Snapshot: snap, Entries: entriesAfter(snapIndex, terms...)},
	})
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// entriesAfter builds the entries following index after, with the given terms.
func entriesAfter(after uint64, terms ...uint64) []Entry {
	var log []Entry
	for i, t := range terms {
		idx := after + uint64(i) + 1
		log = append(log, Entry{Index: idx, Term: t, Data: []byte{byte(idx)}})
	}
	return log
}

func indexes(ents []Entry) []uint64 {
	var is []uint64
	for _, e := range ents {
		is = append(is, e.Index)
	}
	return is
}

func TestNewValidatesRestoredSnapshot(t *testing.T) {
	base := Config{ID: 1, Peers: []ID{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 2, Rand: rand.New(rand.NewPCG(1, 1))}
	for name, c := range map[string]struct {
		term uint64
		snap Snapshot
		log  []Entry
	}{
		"index without term":   {3, Snapshot{Index: 3}, nil},
		"term without index":   {3, Snapshot{Term: 1}, nil},
		"term above state":     {1, Snapshot{Index: 3, Term: 2}, nil},
		"log not after it":     {3, Snapshot{Index: 3, Term: 1}, entries(1)},
		"log gap after it":     {3, Snapshot{Index: 3, Term: 1}, entriesAfter(4, 1)},
		"entry term before it": {3, Snapshot{Index: 3, Term: 2}, entriesAfter(3, 1)},
	} {
		cfg := base
		cfg.Restore = Restore{HardState: HardState{Term: c.term}, Snapshot: c.snap, Entries: c.log}
		if _, err := New(cfg); err == nil {
			t.Errorf("%s: New accepted an invalid restore", name)
		}
	}

	n := snapNode(t, 1, []ID{1, 2, 3}, 2, 3, 2, 2)
	if st := n.Status(); st.LastIndex != 4 || st.Commit != 3 || st.Snapshot != 3 {
		t.Fatalf("restored status %+v, want last 4, commit 3, snapshot 3", st)
	}
	if rd := n.Ready(); rd.Snapshot != nil || len(rd.Entries) != 0 || len(rd.CommittedEntries) != 0 {
		t.Fatalf("restored node handed out %+v", rd)
	}
}

func TestCompact(t *testing.T) {
	n := newTestNode(t, 1, []ID{1}, HardState{})
	tickUntil(t, n, Leader, 20)
	n.Propose([]byte("a"))
	n.Propose([]byte("b"))
	n.Ready() // applies 1..3

	n.Propose([]byte("c")) // index 4, committed but not handed out
	if err := n.Compact(4, []byte("s4")); !errors.Is(err, ErrUnapplied) {
		t.Fatalf("Compact past applied: %v, want ErrUnapplied", err)
	}
	if err := n.Compact(2, []byte("s2")); err != nil {
		t.Fatal(err)
	}
	if err := n.Compact(2, []byte("s2")); !errors.Is(err, ErrCompacted) {
		t.Fatalf("Compact at the snapshot: %v, want ErrCompacted", err)
	}
	if st := n.Status(); st.Snapshot != 2 || st.LastIndex != 4 {
		t.Fatalf("status %+v, want snapshot 2 and last 4", st)
	}
	rd := n.Ready()
	if rd.Snapshot == nil || rd.Snapshot.Index != 2 || rd.Snapshot.Term != 1 || string(rd.Snapshot.Data) != "s2" {
		t.Fatalf("Ready.Snapshot = %+v, want 2/t1 s2", rd.Snapshot)
	}
	if !slices.Equal(indexes(rd.CommittedEntries), []uint64{4}) {
		t.Fatalf("CommittedEntries %v, want just 4", indexes(rd.CommittedEntries))
	}
	if n.Ready().Snapshot != nil {
		t.Fatal("snapshot handed out twice")
	}

	// Compacting the whole log leaves the last term known.
	if err := n.Compact(4, []byte("s4")); err != nil {
		t.Fatal(err)
	}
	if len(n.log) != 0 || n.lastTerm() != 1 {
		t.Fatalf("log %v, last term %d after compacting everything", n.log, n.lastTerm())
	}
	if idx, _, err := n.Propose([]byte("d")); err != nil || idx != 5 {
		t.Fatalf("Propose after compaction = %d, %v, want 5", idx, err)
	}
	if rd := n.Ready(); !slices.Equal(indexes(rd.Entries), []uint64{5}) || !slices.Equal(indexes(rd.CommittedEntries), []uint64{5}) {
		t.Fatalf("Entries %v, CommittedEntries %v, want 5 in both", indexes(rd.Entries), indexes(rd.CommittedEntries))
	}
}

func TestRestartFromSnapshot(t *testing.T) {
	n := snapNode(t, 1, []ID{1}, 1, 5, 1, 1, 1)
	tickUntil(t, n, Leader, 20)
	rd := n.Ready()
	if !slices.Equal(indexes(rd.CommittedEntries), []uint64{6, 7, 8}) {
		t.Fatalf("CommittedEntries %v, want 6..8 after snapshot 5", indexes(rd.CommittedEntries))
	}
}

// A follower whose next entries the leader has compacted gets the snapshot,
// and then the entries after it.
func TestLeaderSendsSnapshot(t *testing.T) {
	n := snapNode(t, 1, []ID{1, 2, 3}, 1, 5, 1, 1)
	elect(t, n, 2) // no-op at 7
	n.Step(Message{Type: MsgAppResp, From: 3, To: 1, Term: n.term, Index: 6, ConflictIndex: 1})
	msgs := n.Ready().Messages
	if len(msgs) != 1 || msgs[0].Type != MsgSnap || msgs[0].To != 3 || msgs[0].Snapshot.Index != 5 || msgs[0].Snapshot.Term != 1 {
		t.Fatalf("leader sent %v, want the snapshot 5/t1 to 3", msgs)
	}
	// Until it is answered, heartbeats resend it.
	n.broadcastAppend()
	if msgs := n.Ready().Messages; !slices.ContainsFunc(msgs, func(m Message) bool { return m.To == 3 && m.Type == MsgSnap }) {
		t.Fatalf("heartbeat sent %v, no snapshot to 3", msgs)
	}
	n.Step(Message{Type: MsgAppResp, From: 3, To: 1, Term: n.term, Index: 5, Success: true})
	msgs = n.Ready().Messages
	if len(msgs) != 1 || msgs[0].Type != MsgApp || msgs[0].Index != 5 || msgs[0].LogTerm != 1 || !slices.Equal(indexes(msgs[0].Entries), []uint64{6, 7}) {
		t.Fatalf("after the snapshot leader sent %v, want entries 6, 7 after 5/t1", msgs)
	}
}

// Backtracking by term stops at the snapshot, before which terms are unknown;
// a hint below it leads to the snapshot.
func TestLeaderBacktracksToSnapshot(t *testing.T) {
	n := snapNode(t, 1, []ID{1, 2, 3}, 2, 5, 2, 2)
	elect(t, n, 2)
	n.Step(Message{Type: MsgAppResp, From: 3, To: 1, Term: n.term, Index: 6, ConflictTerm: 1, ConflictIndex: 2})
	if msgs := n.Ready().Messages; len(msgs) != 1 || msgs[0].Type != MsgSnap {
		t.Fatalf("leader sent %v, want the snapshot", msgs)
	}
}

func TestFollowerInstallsSnapshot(t *testing.T) {
	n := restoredNode(t, 2, []ID{1, 2, 3}, 1, 1, 1, 1)
	n.Step(Message{Type: MsgSnap, From: 1, To: 2, Term: 2, ReadRound: 3, Snapshot: Snapshot{Index: 5, Term: 2, Data: []byte("s")}})
	rd := n.Ready()
	if rd.Snapshot == nil || rd.Snapshot.Index != 5 || string(rd.Snapshot.Data) != "s" || len(rd.Entries) != 0 || len(rd.CommittedEntries) != 0 {
		t.Fatalf("Ready: snapshot %+v, entries %v, committed %v; want just the snapshot", rd.Snapshot, rd.Entries, rd.CommittedEntries)
	}
	if m := rd.Messages[0]; m.Type != MsgAppResp || !m.Success || m.Index != 5 || m.ReadRound != 3 {
		t.Fatalf("reply %v, want success at 5 echoing round 3", m)
	}
	// Its log ended in term 1, so none of it survives.
	if st := n.Status(); st.LastIndex != 5 || st.Commit != 5 || st.Snapshot != 5 || st.Lead != 1 || len(n.log) != 0 {
		t.Fatalf("status %+v, log %v", st, n.log)
	}
	n.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 2, Index: 5, LogTerm: 2, Entries: entriesAfter(5, 2), Commit: 6})
	if rd := n.Ready(); !slices.Equal(indexes(rd.Entries), []uint64{6}) || !slices.Equal(indexes(rd.CommittedEntries), []uint64{6}) {
		t.Fatalf("Entries %v, CommittedEntries %v, want 6 in both", indexes(rd.Entries), indexes(rd.CommittedEntries))
	}
}

func TestFollowerKeepsLogPastSnapshot(t *testing.T) {
	n := restoredNode(t, 2, []ID{1, 2, 3}, 2, 1, 1, 2, 2)
	n.Step(Message{Type: MsgSnap, From: 1, To: 2, Term: 2, Snapshot: Snapshot{Index: 3, Term: 2}})
	rd := n.Ready()
	if rd.Snapshot == nil || len(rd.Entries) != 0 {
		t.Fatalf("Ready: snapshot %+v, entries %v; want the snapshot, nothing to rewrite", rd.Snapshot, rd.Entries)
	}
	if got := logTerms(n); n.lastIndex() != 4 || !slices.Equal(got, []uint64{2}) {
		t.Fatalf("log %v ending at %d, want entry 4/t2 kept", got, n.lastIndex())
	}
}

// An entry at the snapshot's index with another term means the log diverged
// there: nothing after it can be trusted.
func TestFollowerDropsLogConflictingWithSnapshot(t *testing.T) {
	n := restoredNode(t, 2, []ID{1, 2, 3}, 2, 1, 1, 1, 1)
	n.Step(Message{Type: MsgSnap, From: 1, To: 2, Term: 2, Snapshot: Snapshot{Index: 3, Term: 2}})
	n.Ready()
	if len(n.log) != 0 || n.lastIndex() != 3 || n.lastTerm() != 2 {
		t.Fatalf("log %v ending at %d/t%d, want only the snapshot 3/t2", logTerms(n), n.lastIndex(), n.lastTerm())
	}
}

// Entries kept past the snapshot that were not yet handed out for persisting
// still are, and none it covers.
func TestFollowerSnapshotOverUnstableEntries(t *testing.T) {
	n := newTestNode(t, 2, []ID{1, 2, 3}, HardState{Term: 1})
	n.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, Entries: entries(1, 1, 1, 1)})
	n.Step(Message{Type: MsgSnap, From: 1, To: 2, Term: 1, Snapshot: Snapshot{Index: 2, Term: 1}})
	rd := n.Ready()
	if rd.Snapshot == nil || rd.Snapshot.Index != 2 || !slices.Equal(indexes(rd.Entries), []uint64{3, 4}) {
		t.Fatalf("Ready: snapshot %+v, entries %v; want snapshot 2 and entries 3, 4", rd.Snapshot, indexes(rd.Entries))
	}
}

// A snapshot within the commit index, stale or duplicated, changes nothing.
func TestFollowerIgnoresCoveredSnapshot(t *testing.T) {
	n := newTestNode(t, 2, []ID{1, 2, 3}, HardState{Term: 1})
	n.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 1, Entries: entries(1, 1, 1), Commit: 3})
	n.Ready()
	n.Step(Message{Type: MsgSnap, From: 1, To: 2, Term: 1, Snapshot: Snapshot{Index: 2, Term: 1}})
	rd := n.Ready()
	if rd.Snapshot != nil || n.lastIndex() != 3 || n.snap.Index != 0 {
		t.Fatalf("covered snapshot installed: %+v, last %d", rd.Snapshot, n.lastIndex())
	}
	if m := rd.Messages[0]; !m.Success || m.Index != 2 {
		t.Fatalf("reply %v, want success at 2", m)
	}
}

func TestFollowerAppendAroundSnapshot(t *testing.T) {
	n := snapNode(t, 2, []ID{1, 2, 3}, 2, 5, 2, 2)
	// An append before the snapshot: what it covers is committed, so the
	// follower answers for the snapshot.
	n.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 2, Index: 3, LogTerm: 1, Entries: entriesAfter(3, 1)})
	rd := n.Ready()
	if m := rd.Messages[0]; !m.Success || m.Index != 5 || len(rd.Entries) != 0 || n.lastIndex() != 6 {
		t.Fatalf("reply %v, entries %v, last %d; want success at 5 and the log untouched", m, rd.Entries, n.lastIndex())
	}
	// A conflict hint does not reach into the snapshot.
	n.Step(Message{Type: MsgApp, From: 1, To: 2, Term: 2, Index: 6, LogTerm: 3})
	if m := n.Ready().Messages[0]; m.Success || m.ConflictTerm != 2 || m.ConflictIndex != 6 {
		t.Fatalf("reply %v, want reject with hint 6/t2", m)
	}
}
