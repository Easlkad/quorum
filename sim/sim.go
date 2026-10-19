// Package sim runs a cluster of raft.Nodes on a simulated clock and network.
//
// Everything that varies between runs — election timeouts, message delays,
// drops, duplicates, the phase at which each node ticks — is drawn from one
// seeded generator, so a seed replays a run step for step. Safety invariants
// are checked after every event; the first violation, or a panic inside a
// node, stops the simulation and is returned by Step together with the seed.
//
// With Config.Clients set, every node also runs an rsm.Server and simulated
// clients send it requests over the same network, recording a history of
// operations for a linearizability check.
package sim

import (
	"bytes"
	"container/heap"
	"encoding/binary"
	"fmt"
	"hash/fnv"
	"math/rand/v2"
	"path/filepath"
	"slices"
	"strings"

	"github.com/Easlkad/quorum/raft"
	"github.com/Easlkad/quorum/rsm"
	"github.com/Easlkad/quorum/storage"
)

// Network describes how messages travel. Delays are in steps.
type Network struct {
	MinDelay int // at least 1
	MaxDelay int
	DropRate float64
	DupRate  float64
	// SlowRate is the share of messages that take up to SlowDelay more
	// steps: long enough, at the defaults, to arrive after an election.
	SlowRate  float64
	SlowDelay int
}

// Config configures a Sim. Zero fields take the defaults noted.
type Config struct {
	Seed          uint64
	Nodes         int // 3
	ElectionTick  int // 10
	HeartbeatTick int // 2
	TickSteps     int // steps per tick, 10
	// MaxAppendEntries is passed to every node: 8, or negative for no limit.
	MaxAppendEntries int
	Network          Network
	TraceLen         int // events kept for Trace, 400
	// SnapshotEvery, when positive, has every node compact its log each
	// time that many entries have been applied since its latest snapshot.
	// Without clients the snapshot holds a digest of the applied entries.
	SnapshotEvery int
	// StorageDir, when set, has every node also persist to a storage.Storage
	// in a directory of its own under it, unsynced. A restarted node boots
	// from what that storage reads back, which must match the simulated disk.
	StorageDir string

	// Clients, when positive, runs that many clients; every node then
	// serves an rsm.Server for Workload, and its log may only hold the
	// workload's commands.
	Clients int
	// Workload is what the clients do: by default, key-value operations on
	// Keys keys.
	Workload      Workload
	Keys          int // keys the clients use, 3
	ClientTimeout int // ticks before a client resends to the next node, 20
	ClientThink   int // most ticks a client idles between operations, 2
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
	switch {
	case c.MaxAppendEntries == 0:
		c.MaxAppendEntries = 8
	case c.MaxAppendEntries < 0:
		c.MaxAppendEntries = 0
	}
	if c.Network == (Network{}) {
		c.Network = DefaultNetwork
	}
	if c.TraceLen == 0 {
		c.TraceLen = 400
	}
	if c.Keys == 0 {
		c.Keys = 3
	}
	if c.Workload == nil {
		c.Workload = KVWorkload{Keys: c.Keys}
	}
	if c.ClientTimeout == 0 {
		c.ClientTimeout = 20
	}
	if c.ClientThink == 0 {
		c.ClientThink = 2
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
	// committed holds every entry some node has applied, entry i at i-1;
	// digests[i-1] is the digest of applying entries 1..i.
	committed []raft.Entry
	digests   []uint64
	// entries maps every (index, term) ever persisted to what it stands for.
	entries map[[2]uint64]entryID
	// snaps maps the index of every snapshot persisted to its data.
	snaps map[uint64]string
	// installs counts snapshots loaded into a state machine from a leader.
	installs int

	clients []*client
	stopped bool // clients start no new operations
	history []ClientOp
	opClock int64   // orders history events
	trace   []Event // ring buffer
	events  int
	hash    uint64
	err     error
}

type node struct {
	id      raft.ID
	r       *raft.Node  // nil while crashed
	srv     *rsm.Server // with clients only
	disk    raft.Restore
	store   *storage.Storage // with StorageDir only, nil while crashed
	applied uint64           // last index the node's state machine reflects
	// digest is the state machine without clients: a hash chained over
	// the entries applied, so equal digests mean equal histories.
	digest uint64
	phase  int
	last   raft.Status
}

// diskEntry returns the entry n has stored at index i, unless i is past the
// end of its log or compacted into its snapshot.
func (n *node) diskEntry(i uint64) (raft.Entry, bool) {
	base := n.disk.Snapshot.Index
	if i <= base || i > base+uint64(len(n.disk.Entries)) {
		return raft.Entry{}, false
	}
	return n.disk.Entries[i-base-1], true
}

// diskLast returns the index and term of the last entry n has stored, in its
// log or as its snapshot's last.
func (n *node) diskLast() (index, term uint64) {
	if l := len(n.disk.Entries); l > 0 {
		e := n.disk.Entries[l-1]
		return e.Index, e.Term
	}
	return n.disk.Snapshot.Index, n.disk.Snapshot.Term
}

// entryID is what the Log Matching Property pins down for an (index, term):
// the entry's data and the term of the entry before it.
type entryID struct {
	prevTerm uint64
	data     string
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
		entries: map[[2]uint64]entryID{},
		snaps:   map[uint64]string{},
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
	for i := range cfg.Clients {
		s.clients = append(s.clients, &client{id: uint64(i + 1), target: s.peers[i%len(s.peers)]})
	}
	return s
}

func (s *Sim) checkNetwork(nw Network) {
	if nw.MinDelay < 1 || nw.MaxDelay < nw.MinDelay {
		panic(fmt.Sprintf("sim: need 1 <= MinDelay <= MaxDelay, got %d..%d", nw.MinDelay, nw.MaxDelay))
	}
	if nw.SlowDelay < 0 {
		panic("sim: negative SlowDelay")
	}
}

// start boots n from its disk with a fresh random source and tick phase.
func (s *Sim) start(n *node) {
	if s.cfg.StorageDir != "" {
		st, restore, err := storage.Open(filepath.Join(s.cfg.StorageDir, fmt.Sprintf("node-%d", n.id)), storage.Options{NoSync: true})
		switch {
		case err != nil:
			s.fail("node %d: %v", n.id, err)
		case !sameRestore(restore, n.disk):
			st.Close()
			s.fail("node %d read back %s from storage, simulated disk holds %s", n.id, describeRestore(restore), describeRestore(n.disk))
		default:
			n.store, n.disk = st, restore
		}
	}
	r, err := raft.New(raft.Config{
		ID:               n.id,
		Peers:            s.peers,
		ElectionTick:     s.cfg.ElectionTick,
		HeartbeatTick:    s.cfg.HeartbeatTick,
		MaxAppendEntries: s.cfg.MaxAppendEntries,
		Rand:             rand.New(rand.NewPCG(s.rng.Uint64(), s.rng.Uint64())),
		Restore:          n.disk,
	})
	if err != nil {
		panic(err)
	}
	n.r = r
	if s.cfg.Clients > 0 {
		if n.srv, err = rsm.NewServer(r, s.cfg.Workload.Machine(), uint64(s.cfg.SnapshotEvery)); err != nil {
			panic(err)
		}
	} else {
		n.digest = decodeDigest(n.disk.Snapshot.Data)
	}
	n.applied = n.disk.Snapshot.Index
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
		s.deliver(heap.Pop(&s.queue).(*envelope))
	}
	for _, n := range s.nodes {
		if n.r != nil && (s.now+n.phase)%s.cfg.TickSteps == 0 && s.err == nil {
			s.call(n, n.r.Tick)
		}
	}
	s.runClients()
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

// Propose hands data to a running node as a client request and returns where
// the entry landed; see raft.Node.Propose.
func (s *Sim) Propose(id raft.ID, data []byte) (index, term uint64, err error) {
	n := s.node(id)
	switch {
	case s.err != nil:
		return 0, 0, s.err
	case n.r == nil:
		return 0, 0, fmt.Errorf("sim: node %d is down", id)
	}
	s.call(n, func() {
		index, term, err = n.r.Propose(bytes.Clone(data))
		if err == nil {
			s.record(Event{Kind: EvPropose, Node: id, Note: fmt.Sprintf("%d/t%d %q", index, term, data)})
		}
	})
	return index, term, err
}

// Log returns a node's persisted log: the entries after its snapshot.
func (s *Sim) Log(id raft.ID) []raft.Entry {
	return append([]raft.Entry(nil), s.node(id).disk.Entries...)
}

// Snapshot returns a node's persisted snapshot, zero if it has none.
func (s *Sim) Snapshot(id raft.ID) raft.Snapshot { return s.node(id).disk.Snapshot }

// Installs returns how many snapshots nodes have received from a leader and
// loaded into their state machine.
func (s *Sim) Installs() int { return s.installs }

// Applied returns the last index a node's state machine reflects, through
// its snapshot or entries applied since it (re)started.
func (s *Sim) Applied(id raft.ID) uint64 { return s.node(id).applied }

// Committed returns, in log order, every entry that some node has applied.
func (s *Sim) Committed() []raft.Entry { return append([]raft.Entry(nil), s.committed...) }

// Converged reports whether every node is running, all logs end in the same
// entry and every node has applied its whole log. Snapshots may differ.
func (s *Sim) Converged() bool {
	wantIndex, wantTerm := s.nodes[0].diskLast()
	for _, n := range s.nodes {
		// Equal last entries mean equal logs, by Log Matching (checked).
		index, term := n.diskLast()
		if n.r == nil || index != wantIndex || term != wantTerm || n.applied != index {
			return false
		}
	}
	return true
}

// Crash stops a node. Its volatile state is lost; its disk is kept, and
// messages it already sent stay in flight. Crashing a crashed node is a no-op.
func (s *Sim) Crash(id raft.ID) {
	n := s.node(id)
	if n.r == nil {
		return
	}
	n.r = nil
	if n.store != nil {
		n.store.Close()
		n.store = nil
	}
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

// Close releases the nodes' storage files, if any. The simulation cannot run
// afterwards.
func (s *Sim) Close() {
	for _, n := range s.nodes {
		if n.store != nil {
			n.store.Close()
			n.store = nil
		}
	}
}

// Partition splits the network: nodes talk only to nodes in the same group.
// Nodes not listed end up alone. The cut applies to messages sent from now
// on; those already in flight still arrive, like packets already past it.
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

func (s *Sim) deliver(e *envelope) {
	switch {
	case e.req != nil:
		s.deliverRequest(e)
		return
	case e.rep != nil:
		s.deliverReply(e)
		return
	}
	m := e.m
	to := s.node(m.To)
	if to.r == nil {
		s.record(Event{Kind: EvLost, Node: m.To, Msg: m})
		return
	}
	s.record(Event{Kind: EvDeliver, Node: m.To, Msg: m})
	s.call(to, func() { to.r.Step(m) })
}

// call runs f against a node and then processes its Ready. A panic inside
// the node becomes a violation, so it is reported with seed and trace.
func (s *Sim) call(n *node, f func()) {
	defer func() {
		if p := recover(); p != nil {
			s.fail("node %d panicked: %v", n.id, p)
		}
	}()
	f()
	s.process(n)
}

// process persists, sends and applies a node's Ready, in that order, then
// checks the invariants against its new status.
func (s *Sim) process(n *node) {
	rd := n.r.Ready()
	if rd.Snapshot != nil {
		s.persistSnapshot(n, *rd.Snapshot)
	}
	if rd.HardState != nil {
		s.persist(n, *rd.HardState)
	}
	if len(rd.Entries) > 0 {
		s.persistEntries(n, rd.Entries)
	}
	if n.store != nil {
		if err := n.store.Save(rd); err != nil {
			s.fail("node %d: %v", n.id, err)
		}
	}
	for _, m := range rd.Messages {
		s.send(m)
	}
	if snap := rd.Snapshot; snap != nil && snap.Index > n.applied {
		s.installs++
		n.applied = snap.Index
		if n.srv == nil {
			n.digest = decodeDigest(snap.Data)
		}
	}
	s.apply(n, rd.CommittedEntries)
	if n.srv != nil {
		if err := n.srv.Apply(rd); err != nil {
			s.fail("node %d: %v", n.id, err)
		}
		for _, rep := range n.srv.Replies() {
			s.transmit(envelope{rep: &rep, node: n.id})
		}
	} else if every := uint64(s.cfg.SnapshotEvery); every > 0 && n.applied-n.r.Status().Snapshot >= every {
		if err := n.r.Compact(n.applied, encodeDigest(n.digest)); err != nil {
			s.fail("node %d: compact at %d: %v", n.id, n.applied, err)
		}
	}
	s.observe(n)
}

// persistSnapshot stores a snapshot and drops the entries it covers, or the
// whole log if the log does not hold the snapshot's last entry. It checks
// that snapshots only move forward and hold committed entries only, that
// every snapshot taken at an index holds the same data and, without
// clients, the digest of the committed entries up to it, and that no entry
// dropped past the snapshot was applied.
func (s *Sim) persistSnapshot(n *node, snap raft.Snapshot) {
	s.record(Event{Kind: EvSnapshot, Node: n.id, Note: fmt.Sprintf("%d/t%d", snap.Index, snap.Term)})
	switch {
	case snap.Index <= n.disk.Snapshot.Index:
		s.fail("node %d persisted snapshot %d after snapshot %d", n.id, snap.Index, n.disk.Snapshot.Index)
		return
	case snap.Index > uint64(len(s.committed)) || s.committed[snap.Index-1].Term != snap.Term:
		s.fail("node %d persisted snapshot %d/t%d of uncommitted entries", n.id, snap.Index, snap.Term)
		return
	}
	if prev, ok := s.snaps[snap.Index]; ok && prev != string(snap.Data) {
		s.fail("node %d persisted snapshot %d with data differing from another node's", n.id, snap.Index)
	}
	s.snaps[snap.Index] = string(snap.Data)
	if n.srv == nil && decodeDigest(snap.Data) != s.digests[snap.Index-1] {
		s.fail("node %d persisted snapshot %d whose digest does not match the committed entries", n.id, snap.Index)
	}
	var kept []raft.Entry
	if e, ok := n.diskEntry(snap.Index); ok && e.Term == snap.Term {
		kept = n.disk.Entries[snap.Index-n.disk.Snapshot.Index:]
	} else {
		for _, old := range n.disk.Entries {
			if old.Index > snap.Index && s.isCommitted(old) {
				s.fail("node %d dropped committed entry %d/t%d for snapshot %d/t%d", n.id, old.Index, old.Term, snap.Index, snap.Term)
			}
		}
	}
	n.disk.Snapshot = snap
	n.disk.Entries = append([]raft.Entry(nil), kept...)
}

func (s *Sim) isCommitted(e raft.Entry) bool {
	return e.Index <= uint64(len(s.committed)) && sameEntry(e, s.committed[e.Index-1])
}

func (s *Sim) persist(n *node, hs raft.HardState) {
	if hs.Term < n.disk.HardState.Term {
		s.fail("node %d persisted term %d after term %d", n.id, hs.Term, n.disk.HardState.Term)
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
	n.disk.HardState = hs
}

// persistEntries writes ents to n's log, replacing whatever was stored from
// the first one on. It checks that a leader only appends to its log, that no
// applied entry is ever overwritten, and the Log Matching Property: an
// (index, term) always stands for the same data after the same term, so by
// induction two logs that share an entry share everything before it.
func (s *Sim) persistEntries(n *node, ents []raft.Entry) {
	log, base := n.disk.Entries, n.disk.Snapshot.Index
	first := ents[0].Index
	if first <= base || first > base+uint64(len(log))+1 {
		s.fail("node %d persisted entries from %d onto snapshot %d and a log of %d", n.id, first, base, len(log))
		return
	}
	keep := first - base - 1
	for _, old := range log[keep:] {
		if st := n.r.Status(); st.State == raft.Leader {
			s.fail("leader %d overwrote its entry %d/t%d in term %d", n.id, old.Index, old.Term, st.Term)
		}
		if s.isCommitted(old) {
			s.fail("node %d overwrote committed entry %d/t%d", n.id, old.Index, old.Term)
		}
	}
	log = append(log[:keep:keep], ents...)
	n.disk.Entries = log
	for i, e := range ents {
		if e.Index != first+uint64(i) {
			s.fail("node %d persisted entry %d at index %d", n.id, e.Index, first+uint64(i))
			return
		}
		id := entryID{data: string(e.Data), prevTerm: n.disk.Snapshot.Term}
		if e.Index > base+1 {
			id.prevTerm = log[e.Index-base-2].Term
		}
		key := [2]uint64{e.Index, e.Term}
		if prev, ok := s.entries[key]; !ok {
			s.entries[key] = id
		} else if prev != id {
			s.fail("log matching: node %d has %d/t%d = %q after t%d, another node %q after t%d",
				n.id, e.Index, e.Term, id.data, id.prevTerm, prev.data, prev.prevTerm)
		}
	}
}

// apply checks state machine safety: a node applies persisted entries in
// index order, and no two nodes ever apply different entries at one index.
func (s *Sim) apply(n *node, ents []raft.Entry) {
	for _, e := range ents {
		stored, ok := n.diskEntry(e.Index)
		switch {
		case e.Index != n.applied+1:
			s.fail("node %d applied %d after %d", n.id, e.Index, n.applied)
		case !ok || !sameEntry(e, stored):
			s.fail("node %d applied %d/t%d without persisting it", n.id, e.Index, e.Term)
		case e.Index <= uint64(len(s.committed)):
			if c := s.committed[e.Index-1]; !sameEntry(e, c) {
				s.fail("state machine safety: node %d applied %d/t%d %q, another node %d/t%d %q",
					n.id, e.Index, e.Term, e.Data, c.Index, c.Term, c.Data)
			}
		default:
			s.committed = append(s.committed, e)
			s.digests = append(s.digests, chain(s.lastDigest(), e))
		}
		n.applied = e.Index
		if n.srv == nil {
			n.digest = chain(n.digest, e)
		}
	}
}

func (s *Sim) lastDigest() uint64 {
	if len(s.digests) == 0 {
		return 0
	}
	return s.digests[len(s.digests)-1]
}

// chain folds an applied entry into a digest.
func chain(d uint64, e raft.Entry) uint64 {
	h := fnv.New64a()
	var b [24]byte
	h.Write(binary.LittleEndian.AppendUint64(binary.LittleEndian.AppendUint64(binary.LittleEndian.AppendUint64(b[:0], d), e.Index), e.Term))
	h.Write(e.Data)
	return h.Sum64()
}

func encodeDigest(d uint64) []byte { return binary.LittleEndian.AppendUint64(nil, d) }

// decodeDigest reads a digest snapshot; no snapshot is the empty digest.
func decodeDigest(b []byte) uint64 {
	if len(b) != 8 {
		return 0
	}
	return binary.LittleEndian.Uint64(b)
}

func sameEntry(a, b raft.Entry) bool {
	return a.Index == b.Index && a.Term == b.Term && bytes.Equal(a.Data, b.Data)
}

func sameRestore(a, b raft.Restore) bool {
	return a.HardState == b.HardState &&
		a.Snapshot.Index == b.Snapshot.Index && a.Snapshot.Term == b.Snapshot.Term &&
		bytes.Equal(a.Snapshot.Data, b.Snapshot.Data) &&
		slices.EqualFunc(a.Entries, b.Entries, sameEntry)
}

func describeRestore(r raft.Restore) string {
	last := r.Snapshot.Index + uint64(len(r.Entries))
	return fmt.Sprintf("term %d vote %d snapshot %d/t%d (%d bytes) log %d..%d",
		r.HardState.Term, r.HardState.Vote, r.Snapshot.Index, r.Snapshot.Term, len(r.Snapshot.Data), r.Snapshot.Index+1, last)
}

func (s *Sim) send(m raft.Message) { s.transmit(envelope{m: m}) }

// transmit puts a message on the network, which may drop or duplicate it. A
// message between nodes on opposite sides of a partition is lost; clients
// are never cut off.
func (s *Sim) transmit(e envelope) {
	if e.req == nil && e.rep == nil && !s.Connected(e.m.From, e.m.To) {
		s.record(e.event(EvLost))
		return
	}
	if s.rng.Float64() < s.net.DropRate {
		s.record(e.event(EvDrop))
		return
	}
	s.enqueue(e)
	if s.rng.Float64() < s.net.DupRate {
		s.enqueue(e)
	}
}

func (s *Sim) enqueue(e envelope) {
	delay := s.net.MinDelay + s.rng.IntN(s.net.MaxDelay-s.net.MinDelay+1)
	if s.net.SlowRate > 0 && s.rng.Float64() < s.net.SlowRate {
		delay += s.rng.IntN(s.net.SlowDelay + 1)
	}
	s.seq++
	e.at, e.seq = s.now+delay, s.seq
	heap.Push(&s.queue, &e)
}

// observe records role changes and checks the commit rule (a leader commits
// only what a quorum has persisted), election safety (at most one leader per
// term, and only with a quorum of persisted votes behind it) and leader
// completeness (a new leader holds every committed entry).
func (s *Sim) observe(n *node) {
	st, prev := n.r.Status(), n.last
	n.last = st
	if st.State == raft.Leader && st.Commit > prev.Commit {
		s.checkCommit(n, st.Commit)
	}
	if st.State == prev.State && st.Term == prev.Term && st.Vote == prev.Vote && st.Lead == prev.Lead {
		return
	}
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
	// Entries up to the snapshot were committed when it was persisted.
	for _, c := range s.committed[n.disk.Snapshot.Index:] {
		if e, ok := n.diskEntry(c.Index); !ok || !sameEntry(c, e) {
			s.fail("leader completeness: node %d leads term %d without committed entry %d/t%d", n.id, st.Term, c.Index, c.Term)
			return
		}
	}
}

// checkCommit verifies that the leader's entry at index c, and with it by Log
// Matching everything before it, is on the disks of a quorum. A snapshot
// past c counts: it holds only entries committed earlier.
func (s *Sim) checkCommit(l *node, c uint64) {
	e, ok := l.diskEntry(c)
	if !ok {
		s.fail("leader %d committed %d, which it has not stored", l.id, c)
		return
	}
	copies := 0
	for _, n := range s.nodes {
		if stored, ok := n.diskEntry(c); c <= n.disk.Snapshot.Index || ok && sameEntry(stored, e) {
			copies++
		}
	}
	if copies < len(s.nodes)/2+1 {
		s.fail("leader %d committed %d/t%d with only %d persisted copies", l.id, e.Index, e.Term, copies)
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
	EvPropose  // a leader accepted a client proposal
	EvFail     // invariant violation or panic
	EvClient   // a key-value client started, resent or finished an operation
	EvSnapshot // a node persisted a snapshot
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
	msg := e.Note // client traffic
	if e.Msg.Type != 0 {
		msg = e.Msg.String()
	}
	switch e.Kind {
	case EvDeliver:
		return prefix + "deliver " + msg
	case EvDrop:
		return prefix + "drop    " + msg
	case EvLost:
		return prefix + "lost    " + msg
	case EvClient:
		return prefix + e.Note
	case EvState:
		return prefix + fmt.Sprintf("n%d %s t%d vote=%d lead=%d last=%d commit=%d",
			e.Node, e.Status.State, e.Status.Term, e.Status.Vote, e.Status.Lead, e.Status.LastIndex, e.Status.Commit)
	case EvCrash:
		return prefix + fmt.Sprintf("n%d crash", e.Node)
	case EvRestart:
		return prefix + fmt.Sprintf("n%d restart t%d vote=%d last=%d", e.Node, e.Status.Term, e.Status.Vote, e.Status.LastIndex)
	case EvPartition:
		return prefix + "partition " + e.Note
	case EvHeal:
		return prefix + "heal"
	case EvPropose:
		return prefix + fmt.Sprintf("n%d propose %s", e.Node, e.Note)
	case EvSnapshot:
		return prefix + fmt.Sprintf("n%d snapshot %s", e.Node, e.Note)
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
	var b [80]byte
	p := binary.LittleEndian.AppendUint64(b[:0], s.hash)
	p = binary.LittleEndian.AppendUint64(p, uint64(e.At))
	p = append(p, byte(e.Kind), byte(e.Msg.Type), byte(e.Status.State))
	p = binary.LittleEndian.AppendUint64(p, uint64(e.Node)<<32|uint64(e.Msg.From)<<16|uint64(e.Msg.To))
	p = binary.LittleEndian.AppendUint64(p, e.Msg.Term^e.Status.Term<<32)
	p = binary.LittleEndian.AppendUint64(p, uint64(e.Status.Vote)<<32|uint64(e.Status.Lead))
	p = binary.LittleEndian.AppendUint64(p, e.Msg.Index^e.Msg.Commit<<24^uint64(len(e.Msg.Entries))<<48^e.Msg.Snapshot.Index<<56)
	p = binary.LittleEndian.AppendUint64(p, e.Status.LastIndex^e.Status.Commit<<32)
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
	// Client traffic instead of m: a request to node, or a reply from it.
	req  *rsm.Request
	rep  *rsm.Reply
	node raft.ID
}

// event describes the envelope for the trace.
func (e *envelope) event(kind EventKind) Event {
	switch {
	case e.req != nil:
		return Event{Kind: kind, Node: e.node, Note: fmt.Sprintf("c%d→n%d %s", e.req.Client, e.node, e.req)}
	case e.rep != nil:
		return Event{Kind: kind, Node: e.node, Note: fmt.Sprintf("n%d→c%d %s", e.node, e.rep.Client, e.rep)}
	}
	node := e.m.To
	if kind == EvDrop {
		node = e.m.From
	}
	return Event{Kind: kind, Node: node, Msg: e.m}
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
