package kv

import (
	"fmt"
	"slices"

	"github.com/Easlkad/quorum/raft"
)

// Server serves client requests on top of one raft.Node. It is driven by the
// same loop as the node: Handle a request, then process the node's Ready,
// passing it to Apply once its entries are persisted and its messages sent,
// and finally collect Replies. It is not safe for concurrent use.
type Server struct {
	node  *raft.Node
	store *Store

	// writes maps a log index to the request proposed there. It succeeds
	// only if the entry applied at that index is the one proposed, which
	// the term tells.
	writes map[uint64]pendingWrite
	// reads wait for ReadIndex to confirm them, in ctx order.
	reads   []pendingRead
	nextCtx uint64

	replies []Reply
}

type pendingWrite struct {
	req  Request
	term uint64
}

type pendingRead struct {
	req  Request
	ctx  uint64
	term uint64
}

// NewServer returns a server for n with an empty store. The node must be
// fresh: after a restart its committed entries are applied again from index
// 1, which rebuilds the store.
func NewServer(n *raft.Node) *Server {
	return &Server{node: n, store: NewStore(), writes: map[uint64]pendingWrite{}}
}

// Store returns the server's state machine, for inspection.
func (s *Server) Store() *Store { return s.store }

// Handle accepts a client request. Only the leader serves requests; others
// answer NotLeader at once.
func (s *Server) Handle(req Request) {
	st := s.node.Status()
	if st.State != raft.Leader {
		s.reply(req, NotLeader, st.Lead, Result{})
		return
	}
	if req.Op.Kind == Get {
		s.nextCtx++
		if s.node.ReadIndex(s.nextCtx) == nil {
			s.reads = append(s.reads, pendingRead{req: req, ctx: s.nextCtx, term: st.Term})
		}
		return
	}
	// A retry of a write that has already been applied is answered from
	// the session instead of growing the log.
	if res, latest, ok := s.store.done(req.Client, req.Seq); ok {
		if latest {
			s.reply(req, OK, st.ID, res)
		}
		return
	}
	index, term, err := s.node.Propose(encode(req))
	if err != nil {
		s.reply(req, NotLeader, raft.None, Result{})
		return
	}
	// Whatever waited for this index was proposed in an earlier term and
	// has been cut from our log: had it committed, we could not lead now
	// without it (leader completeness).
	if old, ok := s.writes[index]; ok {
		s.reply(old.req, Retry, st.ID, Result{})
	}
	s.writes[index] = pendingWrite{req: req, term: term}
}

// Apply applies the committed entries of rd and answers the writes they
// settle, then serves the reads rd confirms. Reads not yet confirmed when
// the node stops leading, or moves to a new term, get NotLeader. Every Ready
// must pass through Apply, in order. An error means the log holds something
// that is not a command.
func (s *Server) Apply(rd raft.Ready) error {
	for _, e := range rd.CommittedEntries {
		_, res, _, err := s.store.Apply(e)
		if err != nil {
			return err
		}
		w, ok := s.writes[e.Index]
		if !ok {
			continue
		}
		delete(s.writes, e.Index)
		if w.term == e.Term {
			s.reply(w.req, OK, s.node.Status().ID, res)
		} else {
			s.reply(w.req, Retry, raft.None, Result{})
		}
	}

	// A read index is at most the commit index, and the store has just
	// applied everything committed, so confirmed reads are served at once.
	// Serving from a state past the read index is still linearizable:
	// everything applied is committed.
	st := s.node.Status()
	for _, rs := range rd.ReadStates {
		if rs.Index > s.store.Applied() {
			return fmt.Errorf("kv: read confirmed at index %d with only %d applied", rs.Index, s.store.Applied())
		}
		for i, r := range s.reads {
			if r.ctx == rs.Ctx {
				s.reply(r.req, OK, st.ID, s.store.Get(r.req.Op.Key))
				s.reads = slices.Delete(s.reads, i, i+1)
				break
			}
		}
	}
	kept := s.reads[:0]
	for _, r := range s.reads {
		if st.State == raft.Leader && st.Term == r.term {
			kept = append(kept, r)
		} else {
			s.reply(r.req, NotLeader, st.Lead, Result{})
		}
	}
	s.reads = kept
	return nil
}

// Replies drains the answers produced since the last call.
func (s *Server) Replies() []Reply {
	out := s.replies
	s.replies = nil
	return out
}

func (s *Server) reply(req Request, st Status, lead raft.ID, res Result) {
	s.replies = append(s.replies, Reply{Client: req.Client, Seq: req.Seq, Status: st, Leader: lead, Result: res})
}
