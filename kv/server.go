package kv

import (
	"github.com/Easlkad/quorum/raft"
	"github.com/Easlkad/quorum/rsm"
)

// Server serves key-value requests on top of one raft.Node: an rsm.Server
// replicating a Store. It is driven like one and is not safe for concurrent
// use.
type Server struct {
	srv   *rsm.Server
	store *Store
}

// NewServer returns a server for n, as rsm.NewServer describes.
func NewServer(n *raft.Node, snapshotEvery uint64) (*Server, error) {
	store := NewStore()
	srv, err := rsm.NewServer(n, store, snapshotEvery)
	if err != nil {
		return nil, err
	}
	return &Server{srv: srv, store: store}, nil
}

// Store returns the server's map, for inspection.
func (s *Server) Store() *Store { return s.store }

// Applied returns the index of the last entry applied.
func (s *Server) Applied() uint64 { return s.srv.Store().Applied() }

// Handle accepts a client request.
func (s *Server) Handle(req Request) { s.srv.Handle(req.Command()) }

// Apply applies a Ready, as rsm.Server.Apply describes.
func (s *Server) Apply(rd raft.Ready) error { return s.srv.Apply(rd) }

// Replies drains the answers produced since the last call.
func (s *Server) Replies() []Reply {
	reps := s.srv.Replies()
	out := make([]Reply, len(reps))
	for i, r := range reps {
		out[i] = ReplyOf(r)
	}
	return out
}
