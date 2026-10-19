package rsm_test

import (
	"bytes"
	"testing"

	"github.com/Easlkad/quorum/kv"
	"github.com/Easlkad/quorum/raft"
	"github.com/Easlkad/quorum/rsm"
)

func TestReader(t *testing.T) {
	b := rsm.AppendString(rsm.AppendBytes([]byte{7}, []byte("ab")), "cd")
	r := rsm.Reader{B: b, OK: true}
	if r.Byte() != 7 || string(r.Bytes()) != "ab" || r.String() != "cd" || !r.Done() {
		t.Fatal("read back wrong")
	}
	if r.Byte(); r.OK {
		t.Fatal("read a byte past the end")
	}
	r = rsm.Reader{B: []byte{5, 'a'}, OK: true}
	if r.Bytes() != nil || r.OK || r.Uvarint() != 0 {
		t.Fatal("read a field longer than the input")
	}
	r = rsm.Reader{B: []byte{3, 1}, OK: true}
	if r.Count() != 0 || r.OK {
		t.Fatal("accepted a count larger than the input")
	}
}

// failing is a machine whose snapshots never restore.
type failing struct{ *kv.Store }

func (failing) Restore([]byte) error { return bytes.ErrTooLarge }

// A snapshot the machine refuses leaves the sessions as they were too.
func TestStoreRestoreIsAtomic(t *testing.T) {
	put := func(client, seq uint64, k string) raft.Entry {
		cmd := kv.EncodeOp(kv.Op{Kind: kv.Put, Key: k, Value: "v"})
		return raft.Entry{Index: seq, Term: 1, Data: rsm.EncodeEntry(rsm.Request{Client: client, Seq: seq, Cmd: cmd})}
	}
	src := rsm.NewStore(kv.NewStore())
	for i := range uint64(3) {
		if _, _, _, _, err := src.Apply(put(1, i+1, "k")); err != nil {
			t.Fatal(err)
		}
	}
	s := rsm.NewStore(failing{kv.NewStore()})
	if _, _, _, _, err := s.Apply(put(2, 1, "a")); err != nil {
		t.Fatal(err)
	}
	before := s.Snapshot()
	if err := s.Restore(raft.Snapshot{Index: 3, Term: 1, Data: src.Snapshot()}); err == nil {
		t.Fatal("restore succeeded")
	}
	if s.Applied() != 1 || !bytes.Equal(s.Snapshot(), before) {
		t.Fatal("failed restore changed the store")
	}
	// The session survived: a retry is answered, not applied again.
	if _, _, res, ok, err := s.Apply(raft.Entry{Index: 2, Term: 1, Data: put(2, 1, "a").Data}); err != nil || !ok ||
		kv.DecodeResult(res).Found {
		t.Fatalf("retry after failed restore: %v, %v", kv.DecodeResult(res), err)
	}
}
