package kv

import (
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/Easlkad/quorum/rsm"
)

// Store is the key-value map, an rsm.Machine. Its commands are made by
// EncodeOp: Put and Delete are writes, Get is a read.
type Store struct {
	data map[string]string
}

// NewStore returns an empty store.
func NewStore() *Store { return &Store{data: map[string]string{}} }

// Apply applies a Put or a Delete and returns whether the key existed.
func (s *Store) Apply(cmd []byte) ([]byte, error) {
	op, err := DecodeOp(cmd)
	if err != nil {
		return nil, err
	}
	if op.Kind != Put && op.Kind != Delete {
		return nil, fmt.Errorf("kv: write holds a %s", op.Kind)
	}
	_, found := s.data[op.Key]
	if op.Kind == Put {
		s.data[op.Key] = op.Value
	} else {
		delete(s.data, op.Key)
	}
	return EncodeResult(Result{Found: found}), nil
}

// Read serves a Get. Anything else reads as absent.
func (s *Store) Read(query []byte) []byte {
	op, err := DecodeOp(query)
	if err != nil || op.Kind != Get {
		return EncodeResult(Result{})
	}
	return EncodeResult(s.Get(op.Key))
}

// Get reads a key.
func (s *Store) Get(key string) Result {
	v, ok := s.data[key]
	return Result{Value: v, Found: ok}
}

// Data returns a copy of the key-value map.
func (s *Store) Data() map[string]string { return maps.Clone(s.data) }

// Len returns the number of keys.
func (s *Store) Len() int { return len(s.data) }

// Snapshot encodes the map: the number of keys, then each key and its value
// in key order, length-prefixed. The encoding has no choices, so stores in
// the same state encode to the same bytes.
func (s *Store) Snapshot() []byte {
	var b []byte
	b = binary.AppendUvarint(b, uint64(len(s.data)))
	for _, k := range slices.Sorted(maps.Keys(s.data)) {
		b = rsm.AppendString(b, k)
		b = rsm.AppendString(b, s.data[k])
	}
	return b
}

var errCorruptSnapshot = errors.New("kv: malformed snapshot")

// Restore replaces the map with a snapshot's. On error the store is
// unchanged.
func (s *Store) Restore(snap []byte) error {
	r := rsm.Reader{B: snap, OK: true}
	data := map[string]string{}
	prev := ""
	for i := range r.Count() {
		k := r.String()
		if i > 0 && k <= prev {
			r.OK = false // keys out of order or repeated
		}
		data[k], prev = r.String(), k
	}
	if !r.Done() {
		return errCorruptSnapshot
	}
	s.data = data
	return nil
}
