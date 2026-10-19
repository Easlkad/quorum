package rsm

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/Easlkad/quorum/raft"
)

// Store is the replicated state: a Machine plus, per client, the result of
// its latest write. Every node applies the same entries in the same order
// and ends in the same state.
type Store struct {
	m        Machine
	sessions map[uint64]session
	applied  uint64
}

type session struct {
	seq    uint64
	result []byte
}

// NewStore returns a store around m, which must be empty, that expects log
// index 1 next.
func NewStore(m Machine) *Store {
	return &Store{m: m, sessions: map[uint64]session{}}
}

// Machine returns the state machine. Callers must not change it.
func (s *Store) Machine() Machine { return s.m }

// Applied returns the index of the last entry applied.
func (s *Store) Applied() uint64 { return s.applied }

// Apply applies the next committed entry and returns the client and seq of
// the write it carried and the write's result; ok is false for a leader's
// no-op. A write its client already made under the same Seq returns the
// first result without applying it again; an older one, whose client has
// long moved on, is skipped and returns a nil result.
func (s *Store) Apply(e raft.Entry) (client, seq uint64, res []byte, ok bool, err error) {
	if e.Index != s.applied+1 {
		return 0, 0, nil, false, fmt.Errorf("rsm: applying entry %d after %d", e.Index, s.applied)
	}
	if len(e.Data) == 0 {
		s.applied = e.Index
		return 0, 0, nil, false, nil
	}
	client, seq, cmd, err := decode(e.Data)
	if err != nil {
		return 0, 0, nil, false, fmt.Errorf("rsm: entry %d/t%d: %w", e.Index, e.Term, err)
	}
	if last, seen := s.sessions[client]; seen && seq <= last.seq {
		s.applied = e.Index
		if seq == last.seq {
			res = last.result
		}
		return client, seq, res, true, nil
	}
	if res, err = s.m.Apply(cmd); err != nil {
		return 0, 0, nil, false, fmt.Errorf("rsm: entry %d/t%d: %w", e.Index, e.Term, err)
	}
	s.applied = e.Index
	s.sessions[client] = session{seq: seq, result: res}
	return client, seq, res, true, nil
}

// done reports whether the client's write with this Seq has already been
// applied, and its result if it was the client's latest.
func (s *Store) done(client, seq uint64) (res []byte, latest, ok bool) {
	last, seen := s.sessions[client]
	if !seen || seq > last.seq {
		return nil, false, false
	}
	return last.result, seq == last.seq, true
}

// Snapshot encodes the store as of Applied: the number of sessions and, in
// client order, each client, its latest seq and that write's result, then
// the machine's snapshot. Uvarints and length-prefixed fields throughout.
func (s *Store) Snapshot() []byte {
	var b []byte
	b = binary.AppendUvarint(b, uint64(len(s.sessions)))
	for _, c := range slices.Sorted(maps.Keys(s.sessions)) {
		ss := s.sessions[c]
		b = binary.AppendUvarint(b, c)
		b = binary.AppendUvarint(b, ss.seq)
		b = AppendBytes(b, ss.result)
	}
	return AppendBytes(b, s.m.Snapshot())
}

var errCorruptSnapshot = errors.New("rsm: malformed snapshot")

// Restore replaces the store with snap, taken after applying snap.Index. On
// error the store is unchanged.
func (s *Store) Restore(snap raft.Snapshot) error {
	r := Reader{B: snap.Data, OK: true}
	sessions := map[uint64]session{}
	prev := uint64(0)
	for i := range r.Count() {
		c := r.Uvarint()
		if i > 0 && c <= prev {
			r.OK = false // clients out of order or repeated
		}
		ss := session{seq: r.Uvarint(), result: bytes.Clone(r.Bytes())}
		sessions[c], prev = ss, c
	}
	data := r.Bytes()
	if !r.Done() {
		return fmt.Errorf("%w at index %d", errCorruptSnapshot, snap.Index)
	}
	if err := s.m.Restore(data); err != nil {
		return fmt.Errorf("rsm: snapshot at index %d: %w", snap.Index, err)
	}
	s.sessions, s.applied = sessions, snap.Index
	return nil
}
