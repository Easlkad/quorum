package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/Easlkad/quorum/raft"
)

// testOptions skips fsync, which only matters if the machine goes down.
var testOptions = Options{NoSync: true}

func open(t *testing.T, dir string) (*Storage, raft.Restore) {
	t.Helper()
	s, r, err := Open(dir, testOptions)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s, r
}

func save(t *testing.T, s *Storage, rd raft.Ready) {
	t.Helper()
	if err := s.Save(rd); err != nil {
		t.Fatalf("Save: %v", err)
	}
}

func reopen(t *testing.T, s *Storage) raft.Restore {
	t.Helper()
	s.Close()
	s2, r, err := Open(s.dir, testOptions)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	s2.Close()
	return r
}

func ents(from, to, term uint64) []raft.Entry {
	var out []raft.Entry
	for i := from; i <= to; i++ {
		out = append(out, raft.Entry{Index: i, Term: term, Data: fmt.Appendf(nil, "e%d.t%d", i, term)})
	}
	return out
}

func hs(term uint64, vote raft.ID) *raft.HardState { return &raft.HardState{Term: term, Vote: vote} }

func snapAt(index, term uint64) *raft.Snapshot {
	return &raft.Snapshot{Index: index, Term: term, Data: fmt.Appendf(nil, "snap%d", index)}
}

func wantRestore(t *testing.T, got, want raft.Restore) {
	t.Helper()
	same := got.HardState == want.HardState &&
		got.Snapshot.Index == want.Snapshot.Index && got.Snapshot.Term == want.Snapshot.Term &&
		bytes.Equal(got.Snapshot.Data, want.Snapshot.Data) &&
		slices.EqualFunc(got.Entries, want.Entries, func(a, b raft.Entry) bool {
			return a.Index == b.Index && a.Term == b.Term && bytes.Equal(a.Data, b.Data)
		})
	if !same {
		t.Fatalf("restored %s\nwant %s", describe(got), describe(want))
	}
}

func describe(r raft.Restore) string {
	s := fmt.Sprintf("hs=%+v snap=%d/t%d %q log=[", r.HardState, r.Snapshot.Index, r.Snapshot.Term, r.Snapshot.Data)
	for _, e := range r.Entries {
		s += fmt.Sprintf(" %d/t%d", e.Index, e.Term)
	}
	return s + " ]"
}

func TestFresh(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "node")
	s, r := open(t, dir)
	wantRestore(t, r, raft.Restore{})
	wantRestore(t, reopen(t, s), raft.Restore{})
}

func TestRoundTrip(t *testing.T) {
	s, _, err := Open(t.TempDir(), Options{}) // with fsync
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	save(t, s, raft.Ready{HardState: hs(1, 2)})
	save(t, s, raft.Ready{Entries: ents(1, 3, 1)})
	save(t, s, raft.Ready{HardState: hs(2, 0), Entries: ents(4, 5, 2)})
	// A new leader's entries replace a conflicting suffix.
	save(t, s, raft.Ready{HardState: hs(3, 3), Entries: ents(3, 4, 3)})
	save(t, s, raft.Ready{Entries: ents(5, 5, 3)})
	want := raft.Restore{HardState: *hs(3, 3), Entries: slices.Concat(ents(1, 2, 1), ents(3, 5, 3))}
	wantRestore(t, reopen(t, s), want)
}

// Empty entry data, the leader's no-op, survives as such.
func TestNoOpEntry(t *testing.T) {
	s, _ := open(t, t.TempDir())
	e := []raft.Entry{{Index: 1, Term: 1}, {Index: 2, Term: 1, Data: []byte("x")}}
	save(t, s, raft.Ready{HardState: hs(1, 1), Entries: e})
	wantRestore(t, reopen(t, s), raft.Restore{HardState: *hs(1, 1), Entries: e})
}

func TestSnapshotKeepsFollowingEntries(t *testing.T) {
	s, _ := open(t, t.TempDir())
	save(t, s, raft.Ready{HardState: hs(2, 1), Entries: slices.Concat(ents(1, 4, 1), ents(5, 8, 2))})
	save(t, s, raft.Ready{Snapshot: snapAt(6, 2)})
	want := raft.Restore{HardState: *hs(2, 1), Snapshot: *snapAt(6, 2), Entries: ents(7, 8, 2)}
	wantRestore(t, reopen(t, s), want)

	// The log was rewritten to hold only what follows the snapshot.
	data, err := os.ReadFile(filepath.Join(s.dir, walName))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(data, []byte("e4.t1")) {
		t.Fatal("log still holds compacted entries")
	}

	// Appends continue after the rewrite, and still replace a conflicting
	// suffix.
	s2, _ := open(t, s.dir)
	save(t, s2, raft.Ready{HardState: hs(3, 0), Entries: ents(8, 9, 3)})
	want.HardState = *hs(3, 0)
	want.Entries = slices.Concat(ents(7, 7, 2), ents(8, 9, 3))
	wantRestore(t, reopen(t, s2), want)

	// The next compaction rewrites the log from what Save kept track of.
	s3, _ := open(t, s.dir)
	save(t, s3, raft.Ready{HardState: hs(4, 0), Entries: ents(9, 10, 4)})
	save(t, s3, raft.Ready{Snapshot: snapAt(9, 4)})
	want.HardState = *hs(4, 0)
	want.Snapshot, want.Entries = *snapAt(9, 4), ents(10, 10, 4)
	wantRestore(t, reopen(t, s3), want)
}

func TestSnapshotDropsConflictingLog(t *testing.T) {
	s, _ := open(t, t.TempDir())
	save(t, s, raft.Ready{HardState: hs(2, 1), Entries: ents(1, 8, 1)})
	// The leader's snapshot ends on an entry we do not hold.
	save(t, s, raft.Ready{Snapshot: snapAt(6, 2), HardState: hs(3, 0)})
	wantRestore(t, reopen(t, s), raft.Restore{HardState: *hs(3, 0), Snapshot: *snapAt(6, 2)})

	// Past the end of the log as well.
	s2, _ := open(t, s.dir)
	save(t, s2, raft.Ready{Snapshot: snapAt(10, 3)})
	wantRestore(t, reopen(t, s2), raft.Restore{HardState: *hs(3, 0), Snapshot: *snapAt(10, 3)})
}

// Entries may come in the same Ready as the snapshot they follow.
func TestSnapshotWithEntries(t *testing.T) {
	s, _ := open(t, t.TempDir())
	save(t, s, raft.Ready{HardState: hs(1, 1), Entries: ents(1, 3, 1)})
	save(t, s, raft.Ready{Snapshot: snapAt(5, 1), Entries: ents(6, 7, 1)})
	wantRestore(t, reopen(t, s), raft.Restore{HardState: *hs(1, 1), Snapshot: *snapAt(5, 1), Entries: ents(6, 7, 1)})
}

// The process dies after the new snapshot is renamed into place but before
// the log is rewritten: Open finishes the job.
func TestCrashBetweenSnapshotAndLog(t *testing.T) {
	for _, tc := range []struct {
		name string
		snap *raft.Snapshot
		want []raft.Entry
	}{
		{"keeps", snapAt(6, 2), ents(7, 8, 2)},
		{"drops", snapAt(6, 3), nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, _ := open(t, t.TempDir())
			save(t, s, raft.Ready{HardState: hs(3, 1), Entries: slices.Concat(ents(1, 4, 1), ents(5, 8, 2))})
			s.snap = *tc.snap
			if err := s.writeSnapshot(); err != nil {
				t.Fatal(err)
			}
			want := raft.Restore{HardState: *hs(3, 1), Snapshot: *tc.snap, Entries: tc.want}
			wantRestore(t, reopen(t, s), want)
			s2, _ := open(t, s.dir)
			wantRestore(t, reopen(t, s2), want)
		})
	}
}

// history builds a log through a series of Saves and returns, after each
// record, the size of the log file and what Open should return. Each record
// is saved on its own; batching them would write the same bytes.
func history(t *testing.T, dir string) (sizes []int64, states []raft.Restore) {
	t.Helper()
	s, r := open(t, dir)
	steps := []raft.Ready{
		{HardState: hs(1, 1)},
		{Entries: ents(1, 3, 1)},
		{HardState: hs(2, 2), Entries: ents(3, 4, 2)},
		{Entries: ents(5, 5, 2)},
		{HardState: hs(3, 0)},
		{Entries: ents(4, 6, 3)},
	}
	record := func(r raft.Restore) {
		fi, err := os.Stat(filepath.Join(dir, walName))
		if err != nil {
			t.Fatal(err)
		}
		sizes = append(sizes, fi.Size())
		states = append(states, r)
	}
	record(r)
	cur := r
	var split []raft.Ready
	for _, rd := range steps {
		if rd.HardState != nil {
			split = append(split, raft.Ready{HardState: rd.HardState})
		}
		for _, e := range rd.Entries {
			split = append(split, raft.Ready{Entries: []raft.Entry{e}})
		}
	}
	for _, rd := range split {
		save(t, s, rd)
		if rd.HardState != nil {
			cur.HardState = *rd.HardState
		}
		if len(rd.Entries) > 0 {
			keep := rd.Entries[0].Index - 1
			cur.Entries = slices.Concat(cur.Entries[:keep], rd.Entries)
		}
		record(cur)
	}
	s.Close()
	return sizes, states
}

// A crash can cut the log anywhere, or leave zeros past the last write. Open
// must return the state after the last record that is whole, and the node
// must be able to carry on from there.
func TestTornTail(t *testing.T) {
	src := t.TempDir()
	sizes, states := history(t, src)
	full, err := os.ReadFile(filepath.Join(src, walName))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for cut := sizes[0]; cut <= sizes[len(sizes)-1]; cut++ {
		for _, zeros := range []int{0, 40} {
			data := append(slices.Clone(full[:cut]), make([]byte, zeros)...)
			if err := os.WriteFile(filepath.Join(dir, walName), data, 0o600); err != nil {
				t.Fatal(err)
			}
			// The zeros may complete a record whose missing bytes were zeros.
			i := len(sizes) - 1
			for sizes[i] > cut && (sizes[i] > cut+int64(zeros) || !allZero(full[cut:sizes[i]])) {
				i--
			}
			s, r, err := Open(dir, testOptions)
			if err != nil {
				t.Fatalf("cut at %d + %d zeros: %v", cut, zeros, err)
			}
			t.Cleanup(func() { s.Close() })
			wantRestore(t, r, states[i])
			// Appending after the cut works and is read back.
			next := r.Snapshot.Index + uint64(len(r.Entries)) + 1
			e := raft.Entry{Index: next, Term: max(r.HardState.Term, 1), Data: []byte("after")}
			hsNext := raft.HardState{Term: max(r.HardState.Term, 1)}
			save(t, s, raft.Ready{HardState: &hsNext, Entries: []raft.Entry{e}})
			want := r
			want.HardState = hsNext
			want.Entries = append(slices.Clone(r.Entries), e)
			wantRestore(t, reopen(t, s), want)
		}
	}
}

func TestCorruption(t *testing.T) {
	src := t.TempDir()
	sizes, states := history(t, src)
	full, err := os.ReadFile(filepath.Join(src, walName))
	if err != nil {
		t.Fatal(err)
	}
	last := len(sizes) - 1

	// A bad checksum on the last record is a torn write: that batch is lost.
	dir := t.TempDir()
	data := slices.Clone(full)
	data[len(data)-1] ^= 0xff
	os.WriteFile(filepath.Join(dir, walName), data, 0o600)
	_, r := open(t, dir)
	// The last batch is three entries; only its last record is lost.
	want := states[last]
	want.Entries = want.Entries[:len(want.Entries)-1]
	wantRestore(t, r, want)

	// Anywhere before the last record it is corruption.
	for _, off := range []int64{4, sizes[1] + 10, sizes[3] - 1} {
		dir := t.TempDir()
		data := slices.Clone(full)
		data[off] ^= 0x01
		os.WriteFile(filepath.Join(dir, walName), data, 0o600)
		if _, _, err := Open(dir, Options{}); !errors.Is(err, ErrCorrupt) {
			t.Errorf("flipped byte %d: Open returned %v, want ErrCorrupt", off, err)
		}
	}

	// A damaged snapshot file is never torn: it is renamed into place whole.
	dir = t.TempDir()
	s, _ := open(t, dir)
	save(t, s, raft.Ready{HardState: hs(1, 1), Entries: ents(1, 3, 1)})
	save(t, s, raft.Ready{Snapshot: snapAt(2, 1)})
	s.Close()
	path := filepath.Join(dir, snapName)
	data, _ = os.ReadFile(path)
	data[len(data)-1] ^= 0xff
	os.WriteFile(path, data, 0o600)
	if _, _, err := Open(dir, Options{}); !errors.Is(err, ErrCorrupt) {
		t.Errorf("damaged snapshot: Open returned %v, want ErrCorrupt", err)
	}

	// A snapshot without its log.
	os.Remove(filepath.Join(dir, walName))
	data[len(data)-1] ^= 0xff
	os.WriteFile(path, data, 0o600)
	if _, _, err := Open(dir, Options{}); !errors.Is(err, ErrCorrupt) {
		t.Errorf("snapshot without log: Open returned %v, want ErrCorrupt", err)
	}
}

// A Ready that does not follow on from the stored state is refused before
// anything is written.
func TestSaveRejects(t *testing.T) {
	s, _ := open(t, t.TempDir())
	save(t, s, raft.Ready{HardState: hs(2, 1), Entries: ents(1, 3, 2)})
	save(t, s, raft.Ready{Snapshot: snapAt(2, 2)})
	for name, rd := range map[string]raft.Ready{
		"gap":            {Entries: ents(5, 5, 2)},
		"compacted":      {Entries: ents(2, 3, 2)},
		"not contiguous": {Entries: []raft.Entry{{Index: 4, Term: 2}, {Index: 6, Term: 2}}},
		"zero term":      {Entries: []raft.Entry{{Index: 4}}},
		"old snapshot":   {Snapshot: snapAt(2, 2)},
		"term goes back": {HardState: hs(1, 0)},
	} {
		if err := s.Save(rd); err == nil {
			t.Errorf("%s: Save accepted %+v", name, rd)
		}
	}
	wantRestore(t, reopen(t, s), raft.Restore{HardState: *hs(2, 1), Snapshot: *snapAt(2, 2), Entries: ents(3, 3, 2)})
}

func TestClosedStorageRefusesWrites(t *testing.T) {
	s, _ := open(t, t.TempDir())
	s.Close()
	if err := s.Save(raft.Ready{HardState: hs(1, 0)}); err == nil {
		t.Fatal("Save after Close succeeded")
	}
}
