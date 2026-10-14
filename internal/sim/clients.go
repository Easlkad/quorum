package sim

import (
	"fmt"

	"github.com/Easlkad/quorum/internal/lincheck"
	"github.com/Easlkad/quorum/kv"
	"github.com/Easlkad/quorum/raft"
)

// client issues one key-value operation at a time and resends it, under the
// same sequence number, until some node answers OK. Clients are outside the
// cluster: partitions never cut them off, but their messages are delayed,
// dropped and duplicated like any other.
type client struct {
	id     uint64
	seq    uint64
	busy   bool
	op     kv.Op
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
			c.busy, c.seq, c.op = true, c.seq+1, s.randomOp(c)
			c.hist = len(s.history)
			s.history = append(s.history, lincheck.KVOp{Client: c.id, Input: c.op, Call: s.clock(), Pending: true})
			s.record(Event{Kind: EvClient, Note: fmt.Sprintf("c%d#%d call %s", c.id, c.seq, c.op)})
		} else if c.timedOut {
			c.target = s.nextPeer(c.target)
		}
		req := kv.Request{Client: c.id, Seq: c.seq, Op: c.op}
		s.transmit(envelope{req: &req, node: c.target})
		c.sendAt = s.now + s.cfg.ClientTimeout*s.cfg.TickSteps
		c.timedOut = true
	}
}

// randomOp draws the next operation: half reads, the rest mostly puts of a
// value unique to the operation, so a read tells which write it saw.
func (s *Sim) randomOp(c *client) kv.Op {
	key := fmt.Sprintf("k%d", s.rng.IntN(s.cfg.Keys))
	switch r := s.rng.IntN(20); {
	case r < 10:
		return kv.Op{Kind: kv.Get, Key: key}
	case r < 17:
		return kv.Op{Kind: kv.Put, Key: key, Value: fmt.Sprintf("%d.%d", c.id, c.seq)}
	default:
		return kv.Op{Kind: kv.Delete, Key: key}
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
	s.call(n, func() { n.kv.Handle(*e.req) })
}

func (s *Sim) deliverReply(e *envelope) {
	s.record(e.event(EvDeliver))
	rep := e.rep
	c := s.clients[rep.Client-1]
	if !c.busy || rep.Seq != c.seq {
		return // an answer to a resend of an operation already finished
	}
	switch rep.Status {
	case kv.OK:
		h := &s.history[c.hist]
		h.Output, h.Return, h.Pending = rep.Result, s.clock(), false
		c.busy = false
		c.sendAt = s.now + s.rng.IntN(s.cfg.ClientThink*s.cfg.TickSteps+1)
		s.record(Event{Kind: EvClient, Note: fmt.Sprintf("c%d#%d return %s", c.id, c.seq, rep.Result)})
		return
	case kv.NotLeader:
		if rep.Leader != raft.None && rep.Leader != e.node {
			c.target, c.sendAt = rep.Leader, s.now
		} else {
			// Nobody known to lead: wait a tick, then ask around.
			c.target, c.sendAt = s.nextPeer(e.node), s.now+s.cfg.TickSteps
		}
	case kv.Retry:
		c.target, c.sendAt = e.node, s.now
	}
	c.timedOut = false
}

// History returns every client operation so far, in the order they began.
// Operations still outstanding are pending.
func (s *Sim) History() []lincheck.KVOp { return append([]lincheck.KVOp(nil), s.history...) }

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

// Store returns a running node's key-value store, or nil if the node is down
// or the simulation has no clients.
func (s *Sim) Store(id raft.ID) *kv.Store {
	n := s.node(id)
	if n.r == nil || n.kv == nil {
		return nil
	}
	return n.kv.Store()
}
