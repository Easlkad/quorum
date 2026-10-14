// Package sim runs a cluster of raft.Nodes on a simulated clock and network.
//
// Everything that varies between runs — election timeouts, message delays,
// drops, duplicates, the phase at which each node ticks — is drawn from one
// seeded generator, so a seed replays a run step for step. Safety invariants
// are checked after every event; the first violation stops the simulation and
// is returned by Step together with the seed.
package sim

import (
	"container/heap"
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"strings"

	"github.com/Easlkad/quorum/raft"
)

// Network describes how messages travel. Delays are in steps.
type Network struct {
	MinDelay int // at least 1
	MaxDelay int
	DropRate float64
	DupRate  float64
}

// Config configures a Sim. Zero fields take the defaults noted.
type Config struct {
	Seed          uint64
	Nodes         int // 3
	ElectionTick  int // 10
	HeartbeatTick int // 2
	TickSteps     int // steps per tick, 10
	Network       Network
	TraceLen      int // events kept for Trace, 400
}

// DefaultNetwork delivers every message once, within one tick.
var DefaultNetwork = Network{MinDelay: 1, MaxDelay: 10}

func (c *Config) defaults() {
	if c.Nodes == 0 {
		c.Nodes = 3
	}
	if c.ElectionTick == 0 {
		c.ElectionTick = 10
	}
	if c.HeartbeatTick == 0 {
		c.HeartbeatTick = 2
	}
	if c.TickSteps == 0 {
		c.TickSteps = 10
	}
	if c.Network == (Network{}) {
		c.Network = DefaultNetwork
	}
	if c.TraceLen == 0 {
		c.TraceLen = 400
	}
}

// Sim is a simulated cluster. It is not safe for concurrent use.
type Sim struct {
	cfg   Config
	rng   *rand.Rand
	net   Network
	now   int
	nodes []*node // index id-1
	peers []raft.ID
	group []int // partition group per node; nodes talk only within a group

	queue msgQueue
	seq   uint64

	leaders map[uint64]raft.ID             // term → the node that led it
	votes   map[uint64]map[raft.ID]raft.ID // term → voter → persisted vote

	trace  []Event // ring buffer
	events int
	hash   uint64
	err    error
}

type node struct {
	id    raft.ID
	r     *raft.Node // nil while crashed
	disk  raft.HardState
	phase int
	last  raft.Status
}

// New builds a cluster of cfg.Nodes followers with IDs 1..Nodes.
func New(cfg Config) *Sim {
	cfg.defaults()
	s := &Sim{
		cfg:     cfg,
		rng:     rand.New(rand.NewPCG(cfg.Seed, 0x9e3779b97f4a7c15)),
		net:     cfg.Network,
		group:   make([]int, cfg.Nodes),
		leaders: map[uint64]raft.ID{},
		votes:   map[uint64]map[raft.ID]raft.ID{},
		trace:   make([]Event, cfg.TraceLen),
	}
	s.checkNetwork(s.net)
	for i := range cfg.Nodes {
		s.peers = append(s.peers, raft.ID(i+1))
	}
	for _, id := range s.peers {
		n := &node{id: id}
		s.nodes = append(s.nodes, n)
		s.start(n)
	}
	return s
}

func (s *Sim) checkNetwork(nw Network) {
	if nw.MinDelay < 1 || nw.MaxDelay < nw.MinDelay {
		panic(fmt.Sprintf("sim: need 1 <= MinDelay <= MaxDelay, got %d..%d", nw.MinDelay, nw.MaxDelay))
	}
}

// start boots n from its disk with a fresh random source and tick phase.
func (s *Sim) start(n *node) {
	r, err := raft.New(raft.Config{
		ID:            n.id,
		Peers:         s.peers,
		ElectionTick:  s.cfg.ElectionTick,
		HeartbeatTick: s.cfg.HeartbeatTick,
		Rand:          rand.New(rand.NewPCG(s.rng.Uint64(), s.rng.Uint64())),
		HardState:     n.disk,
	})
	if err != nil {
		panic(err)
	}
	n.r = r
	n.phase = s.rng.IntN(s.cfg.TickSteps)
	n.last = r.Status()
}

// Seed returns the seed the simulation was built with.
func (s *Sim) Seed() uint64 { return s.cfg.Seed }

// Now returns the current step.
func (s *Sim) Now() int { return s.now }

// IDs returns the IDs of all nodes, alive or not.
func (s *Sim) IDs() []raft.ID { return append([]raft.ID(nil), s.peers...) }

// Err returns the first invariant violation, if any.
func (s *Sim) Err() error { return s.err }

// Step advances the simulation by one step: it delivers the messages due now
// and ticks the nodes whose tick falls on this step.
func (s *Sim) Step() error {
	if s.err != nil {
		return s.err
	}
	for s.queue.Len() > 0 && s.queue[0].at <= s.now && s.err == nil {
		s.deliver(heap.Pop(&s.queue).(*envelope).m)
	}
	for _, n := range s.nodes {
		if n.r != nil && (s.now+n.phase)%s.cfg.TickSteps == 0 && s.err == nil {
			n.r.Tick()
			s.process(n)
		}
	}
	s.now++
	return s.err
}

// RunTicks runs for the given number of ticks.
func (s *Sim) RunTicks(ticks int) error {
	for range ticks * s.cfg.TickSteps {
		if err := s.Step(); err != nil {
			return err
		}
	}
	return nil
}

// RunUntil runs until done reports true, checking it before the first step
// and after every step, for at most the given number of ticks. It reports
// whether done became true.
func (s *Sim) RunUntil(ticks int, done func() bool) (bool, error) {
	for range ticks * s.cfg.TickSteps {
		if done() {
			return true, nil
		}
		if err := s.Step(); err != nil {
			return false, err
		}
	}
	return done(), s.err
}

// Status returns a node's status and whether it is running. A crashed node
// reports the status it had when it crashed.
func (s *Sim) Status(id raft.ID) (raft.Status, bool) {
	n := s.node(id)
	return n.last, n.r != nil
}

// Alive reports whether a node is running.
func (s *Sim) Alive(id raft.ID) bool { return s.node(id).r != nil }

// Crash stops a node. Its volatile state is lost; its disk is kept, and
// messages it already sent stay in flight. Crashing a crashed node is a no-op.
func (s *Sim) Crash(id raft.ID) {
	n := s.node(id)
	if n.r == nil {
		return
	}
	n.r = nil
	s.record(Event{Kind: EvCrash, Node: id})
}

// Restart boots a crashed node from its disk. Restarting a running node is a
// no-op.
func (s *Sim) Restart(id raft.ID) {
	n := s.node(id)
	if n.r != nil {
		return
	}
	s.start(n)
	s.record(Event{Kind: EvRestart, Node: id, Status: n.last})
}

// Partition splits the network: nodes talk only to nodes in the same group.
// Nodes not listed end up alone. Messages already in flight across the new
// boundaries are lost.
func (s *Sim) Partition(groups ...[]raft.ID) {
	for i := range s.group {
		s.group[i] = -1 - i // alone
	}
	for g, ids := range groups {
		for _, id := range ids {
			s.node(id) // validate
			s.group[id-1] = g
		}
	}
	s.record(Event{Kind: EvPartition, Note: s.describeGroups()})
}

// Isolate cuts one node off from all others.
func (s *Sim) Isolate(id raft.ID) {
	var rest []raft.ID
	for _, p := range s.peers {
		if p != id {
			rest = append(rest, p)
		}
	}
	s.Partition([]raft.ID{id}, rest)
}

// Heal reconnects every node.
func (s *Sim) Heal() {
	clear(s.group)
	s.record(Event{Kind: EvHeal})
}

// Connected reports whether a and b can currently exchange messages.
func (s *Sim) Connected(a, b raft.ID) bool { return s.group[a-1] == s.group[b-1] }

// SetNetwork changes delays, drops and duplication for messages sent from now on.
func (s *Sim) SetNetwork(nw Network) {
	s.checkNetwork(nw)
	s.net = nw
}

// StableLeader returns the leader that a quorum of the cluster currently
// follows: a running leader L in term T such that a majority of all nodes,
// L included, are running, connected to L, in term T and know L as leader.
// At most one node can satisfy this at a time.
func (s *Sim) StableLeader() (raft.ID, bool) {
	return s.leaderWith(len(s.nodes)/2 + 1)
}

// AgreedLeader returns the leader that every running node follows, provided
// the running nodes form a quorum.
func (s *Sim) AgreedLeader() (raft.ID, bool) {
	alive := 0
	for _, n := range s.nodes {
		if n.r != nil {
			alive++
		}
	}
	if alive < len(s.nodes)/2+1 {
		return raft.None, false
	}
	return s.leaderWith(alive)
}

func (s *Sim) leaderWith(need int) (raft.ID, bool) {
	for _, l := range s.nodes {
		if l.r == nil || l.last.State != raft.Leader {
			continue
		}
		count := 0
		for _, n := range s.nodes {
			if n.r != nil && s.Connected(n.id, l.id) && n.last.Term == l.last.Term && n.last.Lead == l.id {
				count++
			}
		}
		if count >= need {
			return l.id, true
		}
	}
	return raft.None, false
}

func (s *Sim) node(id raft.ID) *node {
	if id < 1 || int(id) > len(s.nodes) {
		panic(fmt.Sprintf("sim: no node %d", id))
	}
	return s.nodes[id-1]
}

func (s *Sim) deliver(m raft.Message) {
	to := s.node(m.To)
	if to.r == nil || !s.Connected(m.From, m.To) {
		s.record(Event{Kind: EvLost, Node: m.To, Msg: m})
		return
	}
	s.record(Event{Kind: EvDeliver, Node: m.To, Msg: m})
	to.r.Step(m)
	s.process(to)
}

// process persists and sends a node's Ready, in that order, then checks the
// invariants against its new status.
func (s *Sim) process(n *node) {
	rd := n.r.Ready()
	if rd.HardState != nil {
		s.persist(n, *rd.HardState)
	}
	for _, m := range rd.Messages {
		s.send(m)
	}
	s.observe(n)
}

func (s *Sim) persist(n *node, hs raft.HardState) {
	if hs.Term < n.disk.Term {
		s.fail("node %d persisted term %d after term %d", n.id, hs.Term, n.disk.Term)
	}
	if hs.Vote != raft.None {
		byVoter := s.votes[hs.Term]
		if byVoter == nil {
			byVoter = map[raft.ID]raft.ID{}
			s.votes[hs.Term] = byVoter
		}
		if prev, ok := byVoter[n.id]; ok && prev != hs.Vote {
			s.fail("node %d voted for %d and then %d in term %d", n.id, prev, hs.Vote, hs.Term)
		}
		byVoter[n.id] = hs.Vote
	}
	n.disk = hs
}

func (s *Sim) send(m raft.Message) {
	if s.rng.Float64() < s.net.DropRate {
		s.record(Event{Kind: EvDrop, Node: m.From, Msg: m})
		return
	}
	s.enqueue(m)
	if s.rng.Float64() < s.net.DupRate {
		s.enqueue(m)
	}
}

func (s *Sim) enqueue(m raft.Message) {
	delay := s.net.MinDelay + s.rng.IntN(s.net.MaxDelay-s.net.MinDelay+1)
	s.seq++
	heap.Push(&s.queue, &envelope{at: s.now + delay, seq: s.seq, m: m})
}

// observe records state transitions and checks election safety: at most one
// leader per term, and only with a quorum of persisted votes behind it.
func (s *Sim) observe(n *node) {
	st := n.r.Status()
	if st == n.last {
		return
	}
	n.last = st
	s.record(Event{Kind: EvState, Node: n.id, Status: st})
	if st.State != raft.Leader {
		return
	}
	if l, ok := s.leaders[st.Term]; ok {
		if l != n.id {
			s.fail("election safety: nodes %d and %d both lead term %d", l, n.id, st.Term)
		}
		return
	}
	s.leaders[st.Term] = n.id
	votes := 0
	for _, v := range s.votes[st.Term] {
		if v == n.id {
			votes++
		}
	}
	if votes < len(s.nodes)/2+1 {
		s.fail("node %d leads term %d with only %d persisted votes", n.id, st.Term, votes)
	}
}

func (s *Sim) fail(format string, args ...any) {
	if s.err == nil {
		s.err = fmt.Errorf("seed %d, step %d: %s", s.cfg.Seed, s.now, fmt.Sprintf(format, args...))
		s.record(Event{Kind: EvFail, Note: s.err.Error()})
	}
}

func (s *Sim) describeGroups() string {
	byGroup := map[int][]string{}
	var order []int
	for i, g := range s.group {
		if _, ok := byGroup[g]; !ok {
			order = append(order, g)
		}
		byGroup[g] = append(byGroup[g], fmt.Sprint(i+1))
	}
	var parts []string
	for _, g := range order {
		parts = append(parts, "{"+strings.Join(byGroup[g], ",")+"}")
	}
	return strings.Join(parts, " ")
}

// EventKind classifies trace events.
type EventKind uint8

const (
	EvDeliver EventKind = iota + 1 // message handed to its recipient
	EvDrop                         // message dropped by the network on send
	EvLost                         // message lost: recipient down or partitioned away
	EvState                        // node changed role, term, vote or leader
	EvCrash
	EvRestart
	EvPartition
	EvHeal
	EvFail // invariant violation
)

// Event is one entry of the simulation trace.
type Event struct {
	At     int
	Kind   EventKind
	Node   raft.ID
	Msg    raft.Message
	Status raft.Status
	Note   string
}

func (e Event) String() string {
	prefix := fmt.Sprintf("%6d ", e.At)
	switch e.Kind {
	case EvDeliver:
		return prefix + "deliver " + e.Msg.String()
	case EvDrop:
		return prefix + "drop    " + e.Msg.String()
	case EvLost:
		return prefix + "lost    " + e.Msg.String()
	case EvState:
		return prefix + fmt.Sprintf("n%d %s t%d vote=%d lead=%d", e.Node, e.Status.State, e.Status.Term, e.Status.Vote, e.Status.Lead)
	case EvCrash:
		return prefix + fmt.Sprintf("n%d crash", e.Node)
	case EvRestart:
		return prefix + fmt.Sprintf("n%d restart t%d vote=%d", e.Node, e.Status.Term, e.Status.Vote)
	case EvPartition:
		return prefix + "partition " + e.Note
	case EvHeal:
		return prefix + "heal"
	case EvFail:
		return prefix + "FAIL " + e.Note
	}
	return prefix + fmt.Sprintf("event(%d)", e.Kind)
}

func (s *Sim) record(e Event) {
	e.At = s.now
	s.trace[s.events%len(s.trace)] = e
	s.events++
	s.mix(e)
}

// mix folds an event into the run's fingerprint.
func (s *Sim) mix(e Event) {
	var b [64]byte
	p := binary.LittleEndian.AppendUint64(b[:0], s.hash)
	p = binary.LittleEndian.AppendUint64(p, uint64(e.At))
	p = append(p, byte(e.Kind), byte(e.Msg.Type), byte(e.Status.State))
	p = binary.LittleEndian.AppendUint64(p, uint64(e.Node)<<32|uint64(e.Msg.From)<<16|uint64(e.Msg.To))
	p = binary.LittleEndian.AppendUint64(p, e.Msg.Term^e.Status.Term<<32)
	p = binary.LittleEndian.AppendUint64(p, uint64(e.Status.Vote)<<32|uint64(e.Status.Lead))
	h := fnv.New64a()
	h.Write(p)
	h.Write([]byte(e.Note))
	s.hash = h.Sum64()
}

// Fingerprint summarizes every event so far. Two runs with the same seed and
// the same sequence of fault calls have the same fingerprint.
func (s *Sim) Fingerprint() uint64 { return s.hash }

// Trace returns the most recent events, oldest first, one per line.
func (s *Sim) Trace() string {
	var b strings.Builder
	n := min(s.events, len(s.trace))
	fmt.Fprintf(&b, "seed %d, last %d of %d events:\n", s.cfg.Seed, n, s.events)
	for i := s.events - n; i < s.events; i++ {
		b.WriteString(s.trace[i%len(s.trace)].String())
		b.WriteByte('\n')
	}
	return b.String()
}

type envelope struct {
	at  int
	seq uint64 // breaks ties so equal delivery times keep send order
	m   raft.Message
}

type msgQueue []*envelope

func (q msgQueue) Len() int { return len(q) }
func (q msgQueue) Less(i, j int) bool {
	if q[i].at != q[j].at {
		return q[i].at < q[j].at
	}
	return q[i].seq < q[j].seq
}
func (q msgQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *msgQueue) Push(x any)   { *q = append(*q, x.(*envelope)) }
func (q *msgQueue) Pop() any {
	old := *q
	e := old[len(old)-1]
	*q = old[:len(old)-1]
	return e
}
