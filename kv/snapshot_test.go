package kv

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/Easlkad/quorum/raft"
	"github.com/Easlkad/quorum/rsm"
)

// storeOf applies writes at indexes 1, 2, ... to a new replicated store.
func storeOf(t *testing.T, reqs ...Request) *rsm.Store {
	t.Helper()
	s := newState()
	for i, r := range reqs {
		if _, _, _, _, err := s.Apply(entry(uint64(i+1), 1, r)); err != nil {
			t.Fatal(err)
		}
	}
	return s
}

func TestStoreSnapshotRoundTrip(t *testing.T) {
	a := storeOf(t, put(3, 1, "b", "x"), put(1, 1, "a", "y"), put(2, 1, "c", ""), del(3, 2, "b"), put(1, 2, "a", "z"))
	data := a.Snapshot()
	// Map order is random, but the encoding must not be.
	for range 20 {
		if !bytes.Equal(a.Snapshot(), data) {
			t.Fatal("two snapshots of one store differ")
		}
	}
	b := newState()
	if err := b.Restore(raft.Snapshot{Index: a.Applied(), Term: 1, Data: data}); err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(kvOf(b).Data(), kvOf(a).Data()) || b.Applied() != 5 || !bytes.Equal(b.Snapshot(), data) {
		t.Fatalf("restored %v at %d, want %v at 5", kvOf(b).Data(), b.Applied(), kvOf(a).Data())
	}
	// The sessions came along: a retried write gets its first result and
	// changes nothing.
	_, _, res, _, err := b.Apply(entry(6, 2, put(1, 2, "a", "z")))
	if err != nil || DecodeResult(res) != (Result{Found: true}) || kvOf(b).Get("a").Value != "z" {
		t.Fatalf("retry after restore = %v, %v", DecodeResult(res), err)
	}
	if _, _, _, _, err := b.Apply(entry(7, 2, del(3, 2, "b"))); err != nil || kvOf(b).Get("b").Found {
		t.Fatalf("retry after restore: %v, b = %v", err, kvOf(b).Get("b"))
	}

	empty := newState()
	if err := empty.Restore(raft.Snapshot{Index: 1, Term: 1, Data: newState().Snapshot()}); err != nil || kvOf(empty).Len() != 0 {
		t.Fatalf("empty snapshot: %v, %v", err, kvOf(empty).Data())
	}
}

func TestStoreRestoreRejects(t *testing.T) {
	good := storeOf(t, put(1, 1, "a", "x"), put(2, 1, "b", "y")).Snapshot()
	str := func(b []byte, s string) []byte { return rsm.AppendString(b, s) }
	uv := binary.AppendUvarint
	// noSessions wraps a map's encoding as a snapshot without sessions.
	noSessions := func(m []byte) []byte { return rsm.AppendBytes(uv(nil, 0), m) }
	bad := map[string][]byte{
		"trailing":           append(slices.Clone(good), 0),
		"keys unordered":     noSessions(str(str(str(str(uv(nil, 2), "b"), "1"), "a"), "2")),
		"key repeated":       noSessions(str(str(str(str(uv(nil, 2), "a"), "1"), "a"), "2")),
		"map trailing":       noSessions(append(uv(nil, 0), 0)),
		"sessions unordered": rsm.AppendBytes(str(uv(uv(str(uv(uv(uv(nil, 2), 2), 1), ""), 1), 1), ""), uv(nil, 0)),
		"huge count":         uv(nil, 1<<40),
	}
	for i := range good {
		bad[fmt.Sprintf("cut to %d", i)] = good[:i]
	}
	s := storeOf(t, put(1, 1, "k", "v"))
	for name, data := range bad {
		if err := s.Restore(raft.Snapshot{Index: 9, Term: 1, Data: data}); err == nil {
			t.Errorf("%s: Restore accepted %x", name, data)
		}
	}
	if s.Applied() != 1 || kvOf(s).Get("k").Value != "v" {
		t.Fatalf("failed restores changed the store: %v at %d", kvOf(s).Data(), s.Applied())
	}
}

// The server compacts every few entries, and a server restarted from the
// snapshot alone has the same data and sessions.
func TestServerCompacts(t *testing.T) {
	n := newNode(t, 1, 1)
	s := newServer(t, n, 3)
	for n.Status().State != raft.Leader {
		n.Tick()
	}
	run(t, n, s) // no-op at 1
	s.Handle(put(1, 1, "a", "x"))
	run(t, n, s)
	if n.Status().Snapshot != 0 {
		t.Fatalf("compacted at %d with only 2 entries applied", n.Status().Snapshot)
	}
	s.Handle(put(2, 1, "b", "y"))
	run(t, n, s)
	if n.Status().Snapshot != 3 {
		t.Fatalf("snapshot at %d, want 3", n.Status().Snapshot)
	}
	if rd := n.Ready(); rd.Snapshot == nil || rd.Snapshot.Index != 3 {
		t.Fatalf("Ready.Snapshot = %+v, want the compaction at 3", rd.Snapshot)
	}

	r, err := raft.New(raft.Config{ID: 1, Peers: []raft.ID{1}, ElectionTick: 10, HeartbeatTick: 2,
		Rand:    rand.New(rand.NewPCG(9, 9)),
		Restore: raft.Restore{HardState: raft.HardState{Term: n.Status().Term}, Snapshot: n.Snapshot()}})
	if err != nil {
		t.Fatal(err)
	}
	s2 := newServer(t, r, 3)
	if !maps.Equal(s2.Store().Data(), s.Store().Data()) || s2.Applied() != 3 {
		t.Fatalf("restarted with %v at %d, want %v at 3", s2.Store().Data(), s2.Applied(), s.Store().Data())
	}
	for r.Status().State != raft.Leader {
		r.Tick()
	}
	run(t, r, s2)
	last := r.Status().LastIndex
	s2.Handle(put(1, 1, "a", "x"))
	if got := run(t, r, s2); !slices.Equal(got, []Reply{{Client: 1, Seq: 1, Status: OK, Leader: 1}}) || r.Status().LastIndex != last {
		t.Fatalf("retry after restart: %v, log grew by %d; want the cached answer", got, r.Status().LastIndex-last)
	}
}

// A write waiting for an index that an installed snapshot covers cannot see
// its entry applied, so it is told to retry; the store takes the snapshot.
func TestServerSnapshotCoversWrite(t *testing.T) {
	n := newNode(t, 1, 1, 2, 3)
	s := newServer(t, n, 0)
	lead(t, n)
	run(t, n, s)
	s.Handle(put(1, 1, "a", "mine")) // index 2, term 1
	run(t, n, s)

	theirs := storeOf(t, put(2, 1, "a", "theirs"), put(2, 2, "b", "x"))
	n.Step(raft.Message{Type: raft.MsgSnap, From: 2, To: 1, Term: 2,
		Snapshot: raft.Snapshot{Index: 2, Term: 2, Data: theirs.Snapshot()}})
	got := run(t, n, s)
	if !slices.Equal(got, []Reply{{Client: 1, Seq: 1, Status: Retry}}) {
		t.Fatalf("replies %v, want Retry for client 1", got)
	}
	if !maps.Equal(s.Store().Data(), kvOf(theirs).Data()) || s.Applied() != 2 {
		t.Fatalf("store %v at %d, want %v at 2", s.Store().Data(), s.Applied(), kvOf(theirs).Data())
	}
}
