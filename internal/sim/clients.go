package sim

import (
	"fmt"
	"math/rand/v2"

	"github.com/Easlkad/quorum/internal/lincheck"
	"github.com/Easlkad/quorum/kv"
	"github.com/Easlkad/quorum/raft"
	"github.com/Easlkad/quorum/rsm"
)

// Workload is what simulated clients do, and to which state machine.
type Workload interface {
	// Machine returns an empty state machine for a node.
	Machine() rsm.Machine
	// Next draws a client's next operation from rng: a read or a write,
	// and its command. Seq numbers the client's operations from 1.
	Next(rng *rand.Rand, client, seq uint64) Call
	// Describe shows an operation and, unless it is nil, its result in the
	// trace.
	Describe(c Call, result []byte) string
}

// Call is a client operation as it is sent.
type Call struct {
	Read bool
	Cmd  []byte
}

// ClientOp is an operation of the history clients record.
type ClientOp = lincheck.Op[Call, []byte]

// KVWorkload has clients read, put and delete a few keys of a kv.Store.
type KVWorkload struct{ Keys int }

func (KVWorkload) Machine() rsm.Machine { return kv.NewStore() }

// Next draws half reads, the rest mostly puts of a value unique to the
// operation, so a read tells which write it saw.
func (w KVWorkload) Next(rng *rand.Rand, client, seq uint64) Call {
	key := fmt.Sprintf("k%d", rng.IntN(w.Keys))
	var op kv.Op
	switch r := rng.IntN(20); {
	case r < 10:
		op = kv.Op{Kind: kv.Get, Key: key}
	case r < 17:
		op = kv.Op{Kind: kv.Put, Key: key, Value: fmt.Sprintf("%d.%d", client, seq)}
	default:
		op = kv.Op{Kind: kv.Delete, Key: key}
	}
	return Call{Read: op.Kind == kv.Get, Cmd: kv.EncodeOp(op)}
}

func (KVWorkload) Describe(c Call, result []byte) string {
	op, err := kv.DecodeOp(c.Cmd)
	if err != nil {
		return fmt.Sprintf("malformed %x", c.Cmd)
	}
	if result == nil {
		return op.String()
	}
	return kv.DecodeResult(result).String()
}

// client issues one operation at a time and resends it, under the same
// sequence number, until some node answers OK. Clients are outside the
// cluster: partitions never cut them off, but their messages are delayed,
// dropped and duplicated like any other.
type client struct {
	id     uint64
	seq    uint64
	busy   bool
	call   Call
	hist   int     // index of the outstanding operation in the history
	target raft.ID // node to send to next
	// sendAt is when to send the outstanding operation again, or when idle
	// to start the next one.
	sendAt int
	// timedOut means the last send got no answer in time: try another node.
	timedOut bool
}

// runClients starts and resends operations that are due.
func (s *Sim) runClients() {
	for _, c := range s.clients {
		if s.err != nil || s.now < c.sendAt || (!c.busy && s.stopped) {
			continue
		}
		if !c.busy {
			c.busy, c.seq = true, c.seq+1
			c.call = s.cfg.Workload.Next(s.rng, c.id, c.seq)
			c.hist = len(s.history)
			s.history = append(s.history, ClientOp{Client: c.id, Input: c.call, Call: s.clock(), Pending: true})
			s.record(Event{Kind: EvClient, Note: fmt.Sprintf("c%d#%d call %s", c.id, c.seq, s.cfg.Workload.Describe(c.call, nil))})
		} else if c.timedOut {
			c.target = s.nextPeer(c.target)
		}
		req := rsm.Request{Client: c.id, Seq: c.seq, Read: c.call.Read, Cmd: c.call.Cmd}
		s.transmit(envelope{req: &req, node: c.target})
		c.sendAt = s.now + s.cfg.ClientTimeout*s.cfg.TickSteps
		c.timedOut = true
	}
}

func (s *Sim) nextPeer(id raft.ID) raft.ID { return s.peers[int(id)%len(s.peers)] }

func (s *Sim) clock() int64 {
	s.opClock++
	return s.opClock
}

func (s *Sim) deliverRequest(e *envelope) {
	n := s.node(e.node)
	if n.r == nil {
		s.record(e.event(EvLost))
		return
	}
	s.record(e.event(EvDeliver))
	s.call(n, func() { n.srv.Handle(*e.req) })
}

func (s *Sim) deliverReply(e *envelope) {
	s.record(e.event(EvDeliver))
	rep := e.rep
	c := s.clients[rep.Client-1]
	if !c.busy || rep.Seq != c.seq {
		return // an answer to a resend of an operation already finished
	}
	switch rep.Status {
	case rsm.OK:
		h := &s.history[c.hist]
		h.Output, h.Return, h.Pending = rep.Result, s.clock(), false
		c.busy = false
		c.sendAt = s.now + s.rng.IntN(s.cfg.ClientThink*s.cfg.TickSteps+1)
		s.record(Event{Kind: EvClient, Note: fmt.Sprintf("c%d#%d return %s", c.id, c.seq, s.cfg.Workload.Describe(c.call, rep.Result))})
		return
	case rsm.NotLeader:
		if rep.Leader != raft.None && rep.Leader != e.node {
			c.target, c.sendAt = rep.Leader, s.now
		} else {
			// Nobody known to lead: wait a tick, then ask around.
			c.target, c.sendAt = s.nextPeer(e.node), s.now+s.cfg.TickSteps
		}
	case rsm.Retry:
		c.target, c.sendAt = e.node, s.now
	}
	c.timedOut = false
}

// Ops returns every client operation so far, in the order they began.
// Operations still outstanding are pending.
func (s *Sim) Ops() []ClientOp { return append([]ClientOp(nil), s.history...) }

// History returns the operations of key-value clients, as Ops does.
func (s *Sim) History() []lincheck.KVOp {
	out := make([]lincheck.KVOp, len(s.history))
	for i, h := range s.history {
		op, err := kv.DecodeOp(h.Input.Cmd)
		if err != nil {
			panic(fmt.Sprintf("sim: History of a workload other than key-value: %v", err))
		}
		out[i] = lincheck.KVOp{Client: h.Client, Input: op, Output: kv.DecodeResult(h.Output),
			Call: h.Call, Return: h.Return, Pending: h.Pending}
	}
	return out
}

// StopClients keeps clients from starting new operations; outstanding ones
// are still resent until answered.
func (s *Sim) StopClients() { s.stopped = true }

// ClientsIdle reports whether no client has an operation outstanding.
func (s *Sim) ClientsIdle() bool {
	for _, c := range s.clients {
		if c.busy {
			return false
		}
	}
	return true
}

// Machine returns a running node's state machine, or nil if the node is down
// or the simulation has no clients.
func (s *Sim) Machine(id raft.ID) rsm.Machine {
	n := s.node(id)
	if n.r == nil || n.srv == nil {
		return nil
	}
	return n.srv.Store().Machine()
}

// Store returns a running node's key-value store, or nil if the node is down
// or the simulation has no key-value clients.
func (s *Sim) Store(id raft.ID) *kv.Store {
	st, _ := s.Machine(id).(*kv.Store)
	return st
}
