// Package cluster runs a raft.Node and its kv.Server as a real cluster member:
// one goroutine owns both and drives them from a ticker, from messages that
// peers send over HTTP and from client requests, persisting every Ready to
// storage before its messages leave.
package cluster

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Easlkad/quorum/kv"
	"github.com/Easlkad/quorum/raft"
	"github.com/Easlkad/quorum/storage"
)

// Config configures a Node. Zero fields take the defaults noted.
type Config struct {
	ID raft.ID
	// Peers maps every member, this one included, to its base URL.
	Peers map[raft.ID]string
	// Dir holds the node's storage.
	Dir string
	// Token, if set, must be presented by every caller of the node's HTTP
	// API, peers included.
	Token         string
	Tick          time.Duration // 100ms
	ElectionTick  int           // 10
	HeartbeatTick int           // 2
	// SnapshotEvery is how many applied entries trigger a compaction: 64.
	SnapshotEvery uint64
	// NoSync skips fsync; tests only.
	NoSync bool
	Logger *slog.Logger
}

func (c *Config) defaults() {
	if c.Tick == 0 {
		c.Tick = 100 * time.Millisecond
	}
	if c.ElectionTick == 0 {
		c.ElectionTick = 10
	}
	if c.HeartbeatTick == 0 {
		c.HeartbeatTick = 2
	}
	if c.SnapshotEvery == 0 {
		c.SnapshotEvery = 64
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
}

// Limits on what a client may store.
const (
	MaxKey   = 64
	MaxValue = 1024
)

// ErrStopped is returned for requests to a node that has stopped.
var ErrStopped = errors.New("cluster: node stopped")

// Node is a running cluster member. Its methods are safe for concurrent use.
type Node struct {
	cfg   Config
	log   *slog.Logger
	store *storage.Storage
	raft  *raft.Node
	kv    *kv.Server
	peers map[raft.ID]*peer

	inbox    chan []raft.Message
	requests chan request
	stop     chan struct{}
	done     chan struct{}
	err      error // set before done is closed

	// Owned by the loop.
	waiting map[[2]uint64][]chan kv.Reply
	role    raft.Status
	data    map[string]string // copy of the store's data as of dataAt
	dataAt  uint64

	status        atomic.Pointer[Status]
	trace         trace
	isolatedUntil atomic.Int64 // Unix nanoseconds
	started       time.Time
	once          sync.Once
}

type request struct {
	req   kv.Request
	reply chan kv.Reply
}

// Status describes a node for monitoring.
type Status struct {
	ID        raft.ID `json:"id"`
	State     string  `json:"state"`
	Term      uint64  `json:"term"`
	Lead      raft.ID `json:"lead"`
	LastIndex uint64  `json:"lastIndex"`
	Commit    uint64  `json:"commit"`
	Applied   uint64  `json:"applied"`
	Snapshot  uint64  `json:"snapshot"`
	Keys      int     `json:"keys"`
	// Data is this replica's copy of the store when it holds at most
	// MaxStatusKeys keys: what it has applied, not a linearizable read.
	Data map[string]string `json:"data,omitempty"`
	// Started is when the node started, in Unix milliseconds.
	Started int64 `json:"started"`
	// IsolatedMs is how much longer the node stays cut off, if it is.
	IsolatedMs int64 `json:"isolatedMs,omitempty"`
}

// MaxStatusKeys is the most keys Status lists.
const MaxStatusKeys = 32

// Start opens the node's storage, restores it and starts its loop.
func Start(cfg Config) (*Node, error) {
	cfg.defaults()
	if _, ok := cfg.Peers[cfg.ID]; !ok {
		return nil, fmt.Errorf("cluster: peers do not include node %d", cfg.ID)
	}
	st, restore, err := storage.Open(cfg.Dir, storage.Options{NoSync: cfg.NoSync})
	if err != nil {
		return nil, err
	}
	ids := make([]raft.ID, 0, len(cfg.Peers))
	for id := range cfg.Peers {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	rn, err := raft.New(raft.Config{
		ID:               cfg.ID,
		Peers:            ids,
		ElectionTick:     cfg.ElectionTick,
		HeartbeatTick:    cfg.HeartbeatTick,
		MaxAppendEntries: 64,
		Rand:             rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
		Restore:          restore,
	})
	if err == nil {
		var srv *kv.Server
		if srv, err = kv.NewServer(rn, cfg.SnapshotEvery); err == nil {
			n := &Node{
				cfg:      cfg,
				log:      cfg.Logger.With("node", cfg.ID),
				store:    st,
				raft:     rn,
				kv:       srv,
				peers:    map[raft.ID]*peer{},
				inbox:    make(chan []raft.Message, 256),
				requests: make(chan request, 256),
				stop:     make(chan struct{}),
				done:     make(chan struct{}),
				waiting:  map[[2]uint64][]chan kv.Reply{},
				started:  time.Now(),
			}
			for _, id := range ids {
				if id != cfg.ID {
					n.peers[id] = newPeer(n, id, cfg.Peers[id])
				}
			}
			n.role = rn.Status()
			n.publish()
			n.log.Info("started", "term", restore.HardState.Term, "snapshot", restore.Snapshot.Index,
				"entries", len(restore.Entries))
			go n.run()
			return n, nil
		}
	}
	st.Close()
	return nil, err
}

// Stop stops the node and waits for its loop to end. Messages already queued
// for peers may still go out.
func (n *Node) Stop() {
	n.once.Do(func() { close(n.stop) })
	<-n.done
}

// Done is closed when the node stops, by Stop or because it failed.
func (n *Node) Done() <-chan struct{} { return n.done }

// Err returns why the node stopped, nil after Stop. Valid once Done is closed.
func (n *Node) Err() error { return n.err }

// Status returns the node's state as of its latest step.
func (n *Node) Status() Status { return *n.status.Load() }

// Do submits a client request and waits for the node's answer. If ctx ends
// first the request may still take effect; the client resends it under the
// same Seq to find out.
func (n *Node) Do(ctx context.Context, req kv.Request) (kv.Reply, error) {
	if err := validate(req); err != nil {
		return kv.Reply{}, err
	}
	ch := make(chan kv.Reply, 1)
	select {
	case n.requests <- request{req: req, reply: ch}:
	case <-n.done:
		return kv.Reply{}, ErrStopped
	case <-ctx.Done():
		return kv.Reply{}, ctx.Err()
	}
	select {
	case rep := <-ch:
		return rep, nil
	case <-n.done:
		return kv.Reply{}, ErrStopped
	case <-ctx.Done():
		return kv.Reply{}, ctx.Err()
	}
}

func validate(req kv.Request) error {
	switch {
	case req.Client == 0 || req.Seq == 0:
		return errors.New("cluster: client and seq must be positive")
	case req.Op.Kind != kv.Get && req.Op.Kind != kv.Put && req.Op.Kind != kv.Delete:
		return fmt.Errorf("cluster: unknown operation %d", req.Op.Kind)
	case req.Op.Key == "" || len(req.Op.Key) > MaxKey:
		return fmt.Errorf("cluster: key must be 1 to %d bytes", MaxKey)
	case len(req.Op.Value) > MaxValue:
		return fmt.Errorf("cluster: value longer than %d bytes", MaxValue)
	case req.Op.Kind != kv.Put && req.Op.Value != "":
		return errors.New("cluster: only put takes a value")
	}
	return nil
}

// receive queues messages from a peer. When the loop falls behind they are
// dropped, which Raft tolerates like any lost message.
func (n *Node) receive(ms []raft.Message) {
	select {
	case n.inbox <- ms:
	default:
	}
}

func (n *Node) run() {
	defer close(n.done)
	defer func() {
		for _, p := range n.peers {
			p.close()
		}
		n.store.Close()
	}()
	t := time.NewTicker(n.cfg.Tick)
	defer t.Stop()
	for {
		select {
		case <-n.stop:
			return
		case <-t.C:
			n.raft.Tick()
		case ms := <-n.inbox:
			for _, m := range ms {
				n.raft.Step(m)
			}
		case r := <-n.requests:
			key := [2]uint64{r.req.Client, r.req.Seq}
			n.waiting[key] = append(n.waiting[key], r.reply)
			n.kv.Handle(r.req)
		}
		if err := n.process(); err != nil {
			n.err = err
			n.log.Error("stopping", "err", err)
			return
		}
	}
}

// process handles Readies until the node has nothing more to do: persist,
// send, apply, answer. Applying may compact the log, which produces another.
func (n *Node) process() error {
	for {
		rd := n.raft.Ready()
		if rd.Snapshot == nil && rd.HardState == nil && len(rd.Entries) == 0 && len(rd.Messages) == 0 &&
			len(rd.CommittedEntries) == 0 && len(rd.ReadStates) == 0 {
			break
		}
		if err := n.store.Save(rd); err != nil {
			return err
		}
		cut := n.isolated()
		for _, m := range rd.Messages {
			n.trace.add(m, cut)
			if !cut {
				n.peers[m.To].send(m)
			}
		}
		if err := n.kv.Apply(rd); err != nil {
			return err
		}
		n.answer(n.kv.Replies())
	}
	// Requests answered NotLeader at once are in Replies too.
	n.answer(n.kv.Replies())
	n.publish()
	return nil
}

func (n *Node) answer(reps []kv.Reply) {
	for _, rep := range reps {
		key := [2]uint64{rep.Client, rep.Seq}
		for _, w := range n.waiting[key] {
			w <- rep
		}
		delete(n.waiting, key)
	}
}

func (n *Node) publish() {
	st := n.raft.Status()
	if st.State != n.role.State || st.Term != n.role.Term || st.Lead != n.role.Lead {
		n.log.Info("role", "state", st.State, "term", st.Term, "lead", st.Lead)
		n.role = st
	}
	store := n.kv.Store()
	if n.data == nil || store.Applied() != n.dataAt {
		// Published statuses share the map, so it is replaced, never
		// modified.
		n.data, n.dataAt = map[string]string{}, store.Applied()
		if store.Len() <= MaxStatusKeys {
			n.data = store.Data()
		}
	}
	n.status.Store(&Status{
		ID: st.ID, State: st.State.String(), Term: st.Term, Lead: st.Lead,
		LastIndex: st.LastIndex, Commit: st.Commit, Applied: store.Applied(),
		Snapshot: st.Snapshot, Keys: store.Len(), Data: n.data, Started: n.started.UnixMilli(),
	})
}

// Handler serves the node's HTTP API: POST /raft for peers, POST /kv for
// clients, GET /status for monitoring and POST /admin/isolate to cut the
// node off from its peers for a while.
func (n *Node) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /raft", n.handleRaft)
	mux.HandleFunc("POST /kv", n.handleKV)
	mux.HandleFunc("GET /status", n.handleStatus)
	mux.HandleFunc("POST /admin/isolate", n.handleIsolate)
	return requireToken(n.cfg.Token, mux)
}
