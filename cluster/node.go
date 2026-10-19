// Package cluster runs a raft.Node and its rsm.Server as a real cluster
// member: one goroutine owns both and drives them from a ticker, from
// messages that peers send over HTTP and from client requests, persisting
// every Ready to storage before its messages leave. The state machine is a
// Service's, the key-value store unless the Config names another.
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
	"github.com/Easlkad/quorum/ledger"
	"github.com/Easlkad/quorum/raft"
	"github.com/Easlkad/quorum/rsm"
	"github.com/Easlkad/quorum/storage"
)

// Service is the state machine a cluster replicates.
type Service struct {
	Name string
	// New returns an empty state machine.
	New func() rsm.Machine
	// Validate rejects a command that no client may send. The machine
	// must apply every write it accepts without error.
	Validate func(read bool, cmd []byte) error
}

// The services a cluster can run. KV, the key-value store, is served at
// POST /kv as well as POST /rsm.
var (
	KV     = Service{Name: "kv", New: func() rsm.Machine { return kv.NewStore() }, Validate: validateKV}
	Ledger = Service{Name: "ledger", New: func() rsm.Machine { return ledger.NewStore() }, Validate: ledger.Validate}

	Services = map[string]Service{KV.Name: KV, Ledger.Name: Ledger}
)

// Config configures a Node. Zero fields take the defaults noted.
type Config struct {
	ID raft.ID
	// Peers maps every member, this one included, to its base URL.
	Peers map[raft.ID]string
	// Dir holds the node's storage.
	Dir string
	// Service is the state machine: KV.
	Service Service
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
	if c.Service.New == nil {
		c.Service = KV
	}
}

// Limits on what a client may send: any command, and a key-value pair.
const (
	MaxCommand = 16 << 10
	MaxKey     = 64
	MaxValue   = 1024
)

// ErrStopped is returned for requests to a node that has stopped.
var ErrStopped = errors.New("cluster: node stopped")

// Node is a running cluster member. Its methods are safe for concurrent use.
type Node struct {
	cfg   Config
	log   *slog.Logger
	store *storage.Storage
	raft  *raft.Node
	srv   *rsm.Server
	peers map[raft.ID]*peer

	inbox    chan []raft.Message
	requests chan request
	stop     chan struct{}
	done     chan struct{}
	err      error // set before done is closed

	// Owned by the loop.
	waiting map[[2]uint64][]chan rsm.Reply
	role    raft.Status
	data    map[string]string // copy of a key-value store's data as of dataAt
	dataAt  uint64

	status        atomic.Pointer[Status]
	trace         trace
	isolatedUntil atomic.Int64 // Unix nanoseconds
	started       time.Time
	once          sync.Once
}

type request struct {
	req   rsm.Request
	reply chan rsm.Reply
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
	Service   string  `json:"service"`
	// Keys and Data describe a key-value store. Data is this replica's
	// copy of the store when it holds at most MaxStatusKeys keys: what it
	// has applied, not a linearizable read.
	Keys int               `json:"keys"`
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
		var srv *rsm.Server
		if srv, err = rsm.NewServer(rn, cfg.Service.New(), cfg.SnapshotEvery); err == nil {
			n := &Node{
				cfg:      cfg,
				log:      cfg.Logger.With("node", cfg.ID),
				store:    st,
				raft:     rn,
				srv:      srv,
				peers:    map[raft.ID]*peer{},
				inbox:    make(chan []raft.Message, 256),
				requests: make(chan request, 256),
				stop:     make(chan struct{}),
				done:     make(chan struct{}),
				waiting:  map[[2]uint64][]chan rsm.Reply{},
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
func (n *Node) Do(ctx context.Context, req rsm.Request) (rsm.Reply, error) {
	if err := n.validate(req); err != nil {
		return rsm.Reply{}, err
	}
	ch := make(chan rsm.Reply, 1)
	select {
	case n.requests <- request{req: req, reply: ch}:
	case <-n.done:
		return rsm.Reply{}, ErrStopped
	case <-ctx.Done():
		return rsm.Reply{}, ctx.Err()
	}
	select {
	case rep := <-ch:
		return rep, nil
	case <-n.done:
		return rsm.Reply{}, ErrStopped
	case <-ctx.Done():
		return rsm.Reply{}, ctx.Err()
	}
}

// validate rejects a request that must not reach the state machine.
func (n *Node) validate(req rsm.Request) error {
	switch {
	case req.Client == 0 || req.Seq == 0:
		return errors.New("cluster: client and seq must be positive")
	case len(req.Cmd) > MaxCommand:
		return fmt.Errorf("cluster: command longer than %d bytes", MaxCommand)
	}
	return n.cfg.Service.Validate(req.Read, req.Cmd)
}

func validateKV(read bool, cmd []byte) error {
	op, err := kv.DecodeOp(cmd)
	switch {
	case err != nil:
		return fmt.Errorf("cluster: %w", err)
	case read != (op.Kind == kv.Get):
		return fmt.Errorf("cluster: %s sent as a read=%t", op.Kind, read)
	case op.Key == "" || len(op.Key) > MaxKey:
		return fmt.Errorf("cluster: key must be 1 to %d bytes", MaxKey)
	case len(op.Value) > MaxValue:
		return fmt.Errorf("cluster: value longer than %d bytes", MaxValue)
	case op.Kind != kv.Put && op.Value != "":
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
			n.srv.Handle(r.req)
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
		if err := n.srv.Apply(rd); err != nil {
			return err
		}
		n.answer(n.srv.Replies())
	}
	// Requests answered NotLeader at once are in Replies too.
	n.answer(n.srv.Replies())
	n.publish()
	return nil
}

func (n *Node) answer(reps []rsm.Reply) {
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
	applied := n.srv.Store().Applied()
	keys := 0
	if store, ok := n.srv.Store().Machine().(*kv.Store); ok {
		keys = store.Len()
		if n.data == nil || applied != n.dataAt {
			// Published statuses share the map, so it is replaced, never
			// modified.
			n.data, n.dataAt = map[string]string{}, applied
			if keys <= MaxStatusKeys {
				n.data = store.Data()
			}
		}
	}
	n.status.Store(&Status{
		ID: st.ID, State: st.State.String(), Term: st.Term, Lead: st.Lead,
		LastIndex: st.LastIndex, Commit: st.Commit, Applied: applied, Snapshot: st.Snapshot,
		Service: n.cfg.Service.Name, Keys: keys, Data: n.data, Started: n.started.UnixMilli(),
	})
}

// Handler serves the node's HTTP API: POST /raft for peers, POST /rsm (and
// for the key-value store POST /kv) for clients, GET /status for monitoring
// and POST /admin/isolate to cut the node off from its peers for a while.
func (n *Node) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /raft", n.handleRaft)
	mux.HandleFunc("POST /rsm", n.handleRSM)
	if n.cfg.Service.Name == KV.Name {
		mux.HandleFunc("POST /kv", n.handleKV)
	}
	mux.HandleFunc("GET /status", n.handleStatus)
	mux.HandleFunc("POST /admin/isolate", n.handleIsolate)
	return requireToken(n.cfg.Token, mux)
}
