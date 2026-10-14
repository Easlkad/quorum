package kv

import (
	"fmt"
	"maps"

	"github.com/Easlkad/quorum/raft"
)

// Store is the replicated state machine: the key-value map plus, per client,
// the result of its latest write (§6.3 of the Raft dissertation). Every node
// applies the same entries in the same order and ends in the same state.
type Store struct {
	data     map[string]string
	sessions map[uint64]session
	applied  uint64
}

type session struct {
	seq    uint64
	result Result
}

// NewStore returns an empty store that expects log index 1 next.
func NewStore() *Store {
	return &Store{data: map[string]string{}, sessions: map[uint64]session{}}
}

// Applied returns the index of the last entry applied.
func (s *Store) Applied() uint64 { return s.applied }

// Apply applies the next committed entry and returns the write it carried
// and the write's result; ok is false for a leader's no-op. A write its
// client already made under the same Seq returns the first result without
// applying it again; an older one, whose client has long moved on, is
// skipped and returns a zero Result.
func (s *Store) Apply(e raft.Entry) (req Request, res Result, ok bool, err error) {
	if e.Index != s.applied+1 {
		return Request{}, Result{}, false, fmt.Errorf("kv: applying entry %d after %d", e.Index, s.applied)
	}
	if len(e.Data) == 0 {
		s.applied = e.Index
		return Request{}, Result{}, false, nil
	}
	req, err = decode(e.Data)
	if err != nil {
		return Request{}, Result{}, false, fmt.Errorf("kv: entry %d/t%d: %w", e.Index, e.Term, err)
	}
	if req.Op.Kind != Put && req.Op.Kind != Delete {
		return Request{}, Result{}, false, fmt.Errorf("kv: entry %d/t%d holds a %s", e.Index, e.Term, req.Op.Kind)
	}
	s.applied = e.Index
	if last, seen := s.sessions[req.Client]; seen && req.Seq <= last.seq {
		if req.Seq == last.seq {
			res = last.result
		}
		return req, res, true, nil
	}
	_, found := s.data[req.Op.Key]
	res = Result{Found: found}
	if req.Op.Kind == Put {
		s.data[req.Op.Key] = req.Op.Value
	} else {
		delete(s.data, req.Op.Key)
	}
	s.sessions[req.Client] = session{seq: req.Seq, result: res}
	return req, res, true, nil
}

// Get reads a key from the applied state.
func (s *Store) Get(key string) Result {
	v, ok := s.data[key]
	return Result{Value: v, Found: ok}
}

// done reports whether the client's write with this Seq has already been
// applied, and its result if it was the client's latest.
func (s *Store) done(client, seq uint64) (res Result, latest, ok bool) {
	last, seen := s.sessions[client]
	if !seen || seq > last.seq {
		return Result{}, false, false
	}
	return last.result, seq == last.seq, true
}

// Data returns a copy of the key-value map.
func (s *Store) Data() map[string]string { return maps.Clone(s.data) }
