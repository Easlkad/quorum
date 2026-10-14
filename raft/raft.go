// Package raft implements the Raft consensus algorithm (Ongaro & Ousterhout,
// "In Search of an Understandable Consensus Algorithm") as a deterministic
// state machine.
//
// A Node never starts goroutines, reads a clock or touches the network. Time
// arrives as Tick calls, messages arrive through Step, and the caller drains
// what must be persisted, sent and applied with Ready. The same code therefore
// runs unchanged in a seeded simulation and behind a real transport.
package raft

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
)

// ID identifies a node in the cluster. Zero is reserved for None.
type ID uint64

// None is the zero ID: no vote cast, no leader known.
const None ID = 0

// State is the role a node currently plays.
type State uint8

const (
	Follower State = iota
	Candidate
	Leader
)

func (s State) String() string {
	switch s {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return fmt.Sprintf("State(%d)", uint8(s))
}

var (
	// ErrNotLeader is returned by Propose on a node that does not lead.
	ErrNotLeader = errors.New("raft: not the leader")
	// ErrEmptyProposal is returned by Propose for empty data, which is
	// reserved for the no-op entry a new leader appends.
	ErrEmptyProposal = errors.New("raft: empty proposal")
	// ErrCompacted is returned by Compact for an index the latest snapshot
	// already covers.
	ErrCompacted = errors.New("raft: index already compacted")
	// ErrUnapplied is returned by Compact for an index past the entries
	// handed out for applying.
	ErrUnapplied = errors.New("raft: index not applied yet")
)

// HardState is the term and vote that must reach stable storage before any
// message produced alongside it is sent (Figure 2, "Persistent state on all
// servers"; the log is persisted through Ready.Entries).
type HardState struct {
	Term uint64
	Vote ID
}

// Entry is a single log entry. An entry with empty Data is the no-op a leader
// appends when it takes office; it carries no command.
type Entry struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// Snapshot is the state machine after applying every entry up to Index,
// whose term is Term (§7). It replaces those entries in the log. The zero
// Snapshot stands for the empty state before index 1.
type Snapshot struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// Restore is the durable state a node restarts from.
type Restore struct {
	HardState HardState
	// Snapshot is the latest persisted snapshot, zero if none. The caller
	// loads it into the state machine itself before applying anything.
	Snapshot Snapshot
	// Entries is the persisted log after the snapshot, starting at
	// Snapshot.Index+1.
	Entries []Entry
}

// Config configures a Node.
type Config struct {
	ID ID
	// Peers lists every member of the cluster, including ID.
	Peers []ID
	// ElectionTick is the minimum election timeout in ticks; each timeout is
	// drawn uniformly from [ElectionTick, 2*ElectionTick).
	ElectionTick int
	// HeartbeatTick is how often a leader sends heartbeats. It must be smaller
	// than ElectionTick, in practice by a wide margin.
	HeartbeatTick int
	// MaxAppendEntries caps the entries in one AppendEntries; zero means no
	// limit.
	MaxAppendEntries int
	// Rand randomizes election timeouts. Giving each node its own seeded
	// source keeps a run reproducible.
	Rand *rand.Rand
	// Restore is the durable state to start from; zero for a new node.
	Restore Restore
}

// Ready is the output of a Node since the previous Ready call. The caller
// handles it in field order: persist Snapshot, HardState and Entries, then
// send Messages, then apply Snapshot and CommittedEntries.
type Ready struct {
	// Snapshot is non-nil when the node took a new snapshot, from Compact
	// or from the leader. Persisting it replaces the stored snapshot and
	// drops the stored entries up to its Index; if the stored log has no
	// entry at Index with Term, it drops every stored entry. If the state
	// machine has not applied up to Index, it must load Data before
	// CommittedEntries, which then continue from Index+1.
	Snapshot *Snapshot
	// HardState is non-nil when the term or vote changed. A vote that is
	// sent but lost in a crash would let the node vote twice in one term.
	HardState *HardState
	// Entries are log entries to persist. If Entries[0].Index is not past
	// the end of the stored log, the stored entries from that index on are
	// replaced. An entry acknowledged but lost in a crash could be counted
	// toward a commit it is no longer part of.
	Entries  []Entry
	Messages []Message
	// CommittedEntries are entries to apply to the state machine, in order.
	// After a restart they start again just past the restored snapshot.
	CommittedEntries []Entry
	// ReadStates are confirmed ReadIndex requests. Each may be served once
	// the state machine has applied up to its Index.
	ReadStates []ReadState
}

// ReadState answers a ReadIndex request. When it was confirmed this node
// still led and Index was its commit index, so a state machine that has
// applied at least Index reflects every write completed before the request.
type ReadState struct {
	Ctx   uint64
	Index uint64
}

// Status is a snapshot of a node's role and log, for inspection only.
type Status struct {
	ID        ID
	State     State
	Term      uint64
	Vote      ID
	Lead      ID
	LastIndex uint64
	Commit    uint64
	// Snapshot is the index of the latest snapshot; the log holds only the
	// entries after it.
	Snapshot uint64
}

// progress is the leader's view of one follower (Figure 2, "Volatile state
// on leaders").
type progress struct {
	match uint64 // highest index known to match our log
	next  uint64 // index of the next entry to send
	// wait is set while an append is in flight; new entries then wait for
	// its reply or the next heartbeat instead of being sent again.
	wait bool
	// acked is the highest read round the follower has answered.
	acked uint64
}

// readReq is a ReadIndex request waiting for a quorum to answer its round.
type readReq struct {
	ctx   uint64
	round uint64
}

// Node is a single Raft participant. It is not safe for concurrent use.
type Node struct {
	id    ID
	peers []ID // sorted, includes id

	term  uint64
	vote  ID
	state State
	lead  ID

	// snap replaces the log up to snap.Index, so log[i] has index
	// snap.Index+i+1. Only committed entries are ever compacted, so
	// snap.Index <= commit.
	snap    Snapshot
	log     []Entry
	commit  uint64
	applied uint64 // last index handed out in Ready.CommittedEntries or Ready.Snapshot
	stable  uint64 // last index handed out in Ready.Entries and still in the log
	// newSnap is set while snap has not yet been handed out by Ready.
	newSnap bool

	votes map[ID]bool      // candidate only: responses received this term
	prs   map[ID]*progress // leader only: every peer but us

	// readRound numbers ReadIndex requests. Every AppendEntries carries the
	// latest and its answer echoes it back. It never goes back, even across
	// terms, so an echo of round r answers a message sent after request r.
	readRound  uint64
	reads      []readReq // leader only: unconfirmed reads, oldest first
	readStates []ReadState

	electionTick     int
	heartbeatTick    int
	maxAppend        int
	electionTimeout  int // randomized, in [electionTick, 2*electionTick)
	electionElapsed  int
	heartbeatElapsed int

	rand  *rand.Rand
	msgs  []Message
	saved HardState // last HardState handed out by Ready
}

// New returns a follower restored from cfg.Restore.
func New(cfg Config) (*Node, error) {
	peers := slices.Clone(cfg.Peers)
	slices.Sort(peers)
	hs := cfg.Restore.HardState
	switch {
	case cfg.ID == None:
		return nil, errors.New("raft: ID must not be zero")
	case !slices.Contains(peers, cfg.ID):
		return nil, errors.New("raft: Peers must include ID")
	case slices.Contains(peers, None):
		return nil, errors.New("raft: peer ID must not be zero")
	case len(slices.Compact(slices.Clone(peers))) != len(peers):
		return nil, errors.New("raft: duplicate peer ID")
	case cfg.HeartbeatTick <= 0 || cfg.ElectionTick <= cfg.HeartbeatTick:
		return nil, errors.New("raft: need 0 < HeartbeatTick < ElectionTick")
	case cfg.MaxAppendEntries < 0:
		return nil, errors.New("raft: MaxAppendEntries must not be negative")
	case cfg.Rand == nil:
		return nil, errors.New("raft: Rand is required")
	case hs.Vote != None && !slices.Contains(peers, hs.Vote):
		return nil, errors.New("raft: restored vote is not a peer")
	}
	snap := cfg.Restore.Snapshot
	if (snap.Index == 0) != (snap.Term == 0) || snap.Term > hs.Term {
		return nil, fmt.Errorf("raft: restored snapshot %d/t%d invalid at term %d", snap.Index, snap.Term, hs.Term)
	}
	prevTerm := snap.Term
	for i, e := range cfg.Restore.Entries {
		switch {
		case e.Index != snap.Index+uint64(i)+1:
			return nil, fmt.Errorf("raft: restored entry %d has index %d", snap.Index+uint64(i)+1, e.Index)
		case e.Term == 0 || e.Term < prevTerm || e.Term > hs.Term:
			return nil, fmt.Errorf("raft: restored entry %d has term %d after term %d, current term %d", e.Index, e.Term, prevTerm, hs.Term)
		}
		prevTerm = e.Term
	}
	n := &Node{
		id:            cfg.ID,
		peers:         peers,
		term:          hs.Term,
		vote:          hs.Vote,
		snap:          snap,
		log:           slices.Clone(cfg.Restore.Entries),
		commit:        snap.Index,
		applied:       snap.Index,
		electionTick:  cfg.ElectionTick,
		heartbeatTick: cfg.HeartbeatTick,
		maxAppend:     cfg.MaxAppendEntries,
		rand:          cfg.Rand,
		saved:         hs,
	}
	n.stable = n.lastIndex()
	n.becomeFollower(n.term, None)
	return n, nil
}

// Tick advances the node's logical clock by one tick.
func (n *Node) Tick() {
	if n.state == Leader {
		n.heartbeatElapsed++
		if n.heartbeatElapsed >= n.heartbeatTick {
			n.heartbeatElapsed = 0
			n.broadcastAppend()
		}
		return
	}
	n.electionElapsed++
	if n.electionElapsed >= n.electionTimeout {
		n.campaign()
	}
}

// Propose appends data to the leader's log and starts replicating it. It
// returns the new entry's index and term: the proposal takes effect if and
// only if the entry eventually applied at that index has that term. The node
// keeps data, so the caller must not modify it afterwards.
func (n *Node) Propose(data []byte) (index, term uint64, err error) {
	if n.state != Leader {
		return 0, 0, ErrNotLeader
	}
	if len(data) == 0 {
		return 0, 0, ErrEmptyProposal
	}
	e := n.appendEntry(data)
	for _, p := range n.peers {
		if p != n.id && !n.prs[p].wait {
			n.sendAppend(p)
		}
	}
	return e.Index, e.Term, nil
}

// ReadIndex asks the leader to confirm a linearizable read identified by ctx
// (§6.4 of the Raft dissertation). Once the leader has committed an entry of
// its own term and a quorum has answered an AppendEntries sent after this
// call, Ready returns a ReadState with ctx and the commit index. If the node
// loses leadership first, the request is dropped without an answer.
func (n *Node) ReadIndex(ctx uint64) error {
	if n.state != Leader {
		return ErrNotLeader
	}
	n.readRound++
	n.reads = append(n.reads, readReq{ctx: ctx, round: n.readRound})
	// Heartbeat now instead of at the next tick: the first round trip that
	// starts after the request confirms it.
	n.broadcastAppend()
	n.releaseReads()
	return nil
}

// Compact replaces the log up to index with a snapshot whose data is the state
// machine after applying exactly the entries up to index; the next Ready hands
// it out for persisting. The index must already have been handed out for
// applying. The node keeps data, so the caller must not modify it afterwards.
func (n *Node) Compact(index uint64, data []byte) error {
	switch {
	case index <= n.snap.Index:
		return ErrCompacted
	case index > n.applied:
		return ErrUnapplied
	}
	// Applied entries were handed out for persisting no later than for
	// applying, so the stored log holds the entry at index too.
	term, rest := n.termAt(index), slices.Clone(n.log[n.offset(index+1):])
	n.snap = Snapshot{Index: index, Term: term, Data: data}
	n.log = rest
	n.newSnap = true
	return nil
}

// Step processes a message from a peer. Messages addressed to another node or
// sent by a non-member are ignored.
func (n *Node) Step(m Message) {
	if m.To != n.id || m.From == n.id || !slices.Contains(n.peers, m.From) {
		return
	}
	switch {
	case m.Term > n.term:
		// Rule for all servers: a newer term always wins. Only an
		// AppendEntries or InstallSnapshot tells us who leads it.
		lead := None
		if m.Type == MsgApp || m.Type == MsgSnap {
			lead = m.From
		}
		// The election timer keeps running: only granting a vote or
		// hearing from the leader restarts it (Figure 2). Otherwise a
		// candidate whose log is too stale to win could hold off, forever,
		// the one node that would.
		elapsed := n.electionElapsed
		n.becomeFollower(m.Term, lead)
		n.electionElapsed = elapsed
	case m.Term < n.term:
		// Answer stale requests so their sender learns the current term;
		// stale responses carry nothing we need.
		switch m.Type {
		case MsgVote:
			n.send(Message{Type: MsgVoteResp, To: m.From})
		case MsgApp, MsgSnap:
			n.send(Message{Type: MsgAppResp, To: m.From})
		}
		return
	}

	switch m.Type {
	case MsgVote:
		n.handleVote(m)
	case MsgVoteResp:
		if n.state == Candidate {
			n.handleVoteResp(m)
		}
	case MsgApp:
		n.handleApp(m)
	case MsgSnap:
		n.handleSnap(m)
	case MsgAppResp:
		if n.state == Leader {
			n.handleAppResp(m)
		}
	}
}

// Ready drains the messages and state changes produced since the last call.
func (n *Node) Ready() Ready {
	rd := Ready{Messages: n.msgs}
	n.msgs = nil
	if n.newSnap {
		snap := n.snap
		rd.Snapshot = &snap
		n.newSnap = false
	}
	if hs := n.hardState(); hs != n.saved {
		n.saved = hs
		rd.HardState = &hs
	}
	if n.stable < n.lastIndex() {
		rd.Entries = slices.Clone(n.log[n.offset(n.stable+1):])
		n.stable = n.lastIndex()
	}
	if n.applied < n.commit {
		rd.CommittedEntries = slices.Clone(n.log[n.offset(n.applied+1):n.offset(n.commit+1)])
		n.applied = n.commit
	}
	rd.ReadStates = n.readStates
	n.readStates = nil
	return rd
}

// Status reports the node's current role and log position.
func (n *Node) Status() Status {
	return Status{
		ID: n.id, State: n.state, Term: n.term, Vote: n.vote, Lead: n.lead,
		LastIndex: n.lastIndex(), Commit: n.commit, Snapshot: n.snap.Index,
	}
}

// Snapshot returns the node's latest snapshot. Its Data must not be modified.
func (n *Node) Snapshot() Snapshot { return n.snap }

func (n *Node) hardState() HardState { return HardState{Term: n.term, Vote: n.vote} }

func (n *Node) quorum() int { return len(n.peers)/2 + 1 }

// reset moves to term, clearing the vote only when the term actually changes,
// and starts a fresh randomized election timeout.
func (n *Node) reset(term uint64) {
	if term != n.term {
		n.term = term
		n.vote = None
	}
	n.lead = None
	n.votes = nil
	n.prs = nil
	n.reads = nil
	n.electionElapsed = 0
	n.heartbeatElapsed = 0
	n.electionTimeout = n.electionTick + n.rand.IntN(n.electionTick)
}

func (n *Node) becomeFollower(term uint64, lead ID) {
	n.reset(term)
	n.state = Follower
	n.lead = lead
}

func (n *Node) becomeCandidate() {
	n.reset(n.term + 1)
	n.state = Candidate
	n.vote = n.id
	n.votes = map[ID]bool{n.id: true}
}

func (n *Node) becomeLeader() {
	n.reset(n.term)
	n.state = Leader
	n.lead = n.id
	n.prs = map[ID]*progress{}
	for _, p := range n.peers {
		if p != n.id {
			n.prs[p] = &progress{next: n.lastIndex() + 1}
		}
	}
	// Entries from earlier terms only commit underneath one from ours
	// (§5.4.2), so start the term with a no-op instead of waiting for a
	// client (§8). Sending it also announces the new term.
	n.appendEntry(nil)
	n.broadcastAppend()
}

func (n *Node) campaign() {
	n.becomeCandidate()
	if n.quorum() == 1 {
		n.becomeLeader()
		return
	}
	lastIndex, lastTerm := n.lastIndex(), n.lastTerm()
	for _, p := range n.peers {
		if p != n.id {
			n.send(Message{Type: MsgVote, To: p, LastLogIndex: lastIndex, LastLogTerm: lastTerm})
		}
	}
}

func (n *Node) handleVote(m Message) {
	free := n.vote == None || n.vote == m.From
	if !free || !upToDate(n.lastIndex(), n.lastTerm(), m.LastLogIndex, m.LastLogTerm) {
		n.send(Message{Type: MsgVoteResp, To: m.From})
		return
	}
	n.vote = m.From
	// Granting a vote counts as hearing from a would-be leader (§5.2).
	n.electionElapsed = 0
	n.send(Message{Type: MsgVoteResp, To: m.From, Granted: true})
}

func (n *Node) handleVoteResp(m Message) {
	n.votes[m.From] = m.Granted
	granted := 0
	for _, g := range n.votes {
		if g {
			granted++
		}
	}
	if granted >= n.quorum() {
		n.becomeLeader()
	}
}

// followLeader handles an AppendEntries or InstallSnapshot from the leader of
// our term.
func (n *Node) followLeader(m Message) {
	switch n.state {
	case Leader:
		// Election safety (§5.2) makes this impossible: some majority
		// would have voted for both of us in one term.
		panic(fmt.Sprintf("raft: node %d leads term %d but got %s from %d", n.id, n.term, m.Type, m.From))
	case Candidate:
		// Someone else won this term (§5.2).
		n.becomeFollower(n.term, m.From)
	}
	n.lead = m.From
	n.electionElapsed = 0
}

// handleApp is the receiver side of AppendEntries (Figure 2).
func (n *Node) handleApp(m Message) {
	n.followLeader(m)

	// Everything up to our snapshot is committed, so it is in the leader's
	// log too; resume right after it.
	if m.Index < n.snap.Index {
		n.send(Message{Type: MsgAppResp, To: m.From, Index: n.snap.Index, Success: true, ReadRound: m.ReadRound})
		return
	}

	// Consistency check: our log must contain the entry before Entries.
	if m.Index > n.lastIndex() {
		n.send(Message{Type: MsgAppResp, To: m.From, Index: m.Index, ConflictIndex: n.lastIndex() + 1, ReadRound: m.ReadRound})
		return
	}
	if t := n.termAt(m.Index); t != m.LogTerm {
		first := m.Index
		for first > n.snap.Index+1 && n.termAt(first-1) == t {
			first--
		}
		n.send(Message{Type: MsgAppResp, To: m.From, Index: m.Index, ConflictTerm: t, ConflictIndex: first, ReadRound: m.ReadRound})
		return
	}

	// Skip what we already have, cut our log at the first conflict and
	// append the rest. Entries past a matching prefix are kept: this message
	// may be older than one that already delivered them.
	for i, e := range m.Entries {
		if e.Index <= n.lastIndex() {
			if n.termAt(e.Index) == e.Term {
				continue
			}
			if e.Index <= n.commit {
				panic(fmt.Sprintf("raft: node %d would overwrite committed entry %d (commit %d)", n.id, e.Index, n.commit))
			}
			n.log = n.log[:n.offset(e.Index)]
			n.stable = min(n.stable, e.Index-1)
		}
		n.log = append(n.log, m.Entries[i:]...)
		break
	}

	// Entries past last may be stale leftovers that the leader has not
	// vouched for, so the commit index never goes beyond it.
	last := m.Index + uint64(len(m.Entries))
	if c := min(m.Commit, last); c > n.commit {
		n.commit = c
	}
	n.send(Message{Type: MsgAppResp, To: m.From, Index: last, Success: true, ReadRound: m.ReadRound})
}

// handleSnap is the receiver side of InstallSnapshot (§7). A snapshot is
// answered like an AppendEntries that delivered every entry up to its index.
func (n *Node) handleSnap(m Message) {
	n.followLeader(m)
	s := m.Snapshot
	// A snapshot within our commit index brings nothing new: it may be a
	// stale or duplicate message.
	if s.Index > n.commit {
		if s.Index <= n.lastIndex() && n.termAt(s.Index) == s.Term {
			// We hold its last entry, and by Log Matching everything
			// before it: keep the entries that follow (§7).
			n.log = slices.Clone(n.log[n.offset(s.Index+1):])
			n.stable = max(n.stable, s.Index)
		} else {
			n.log = nil
			n.stable = s.Index
		}
		n.snap = s
		n.commit, n.applied = s.Index, s.Index
		n.newSnap = true
	}
	n.send(Message{Type: MsgAppResp, To: m.From, Index: s.Index, Success: true, ReadRound: m.ReadRound})
}

func (n *Node) handleAppResp(m Message) {
	pr := n.prs[m.From]
	// Any answer in our term, even a rejection, shows that the follower
	// still took us for its leader when the message reached it.
	if m.ReadRound > pr.acked {
		pr.acked = m.ReadRound
		n.releaseReads()
	}
	if m.Success {
		pr.wait = false
		if m.Index > pr.match {
			pr.match = m.Index
			n.maybeCommit()
		}
		pr.next = max(pr.next, pr.match+1)
	} else {
		if m.Index != pr.next-1 {
			return // rejects an append we have already moved past
		}
		pr.wait = false
		pr.next = max(n.backtrack(m), pr.match+1)
	}
	if !pr.wait && pr.next <= n.lastIndex() {
		n.sendAppend(m.From)
	}
}

// backtrack returns the next index to try after a follower rejected the
// append at m.Index. Using the follower's hint it skips a whole conflicting
// term per round trip instead of one entry (end of §5.3).
func (n *Node) backtrack(m Message) uint64 {
	if m.ConflictTerm != 0 {
		// Terms grow along the log, so stop once they drop below the hint,
		// or at the snapshot, before which terms are unknown.
		for i := m.Index - 1; i > 0 && i >= n.snap.Index && n.termAt(i) >= m.ConflictTerm; i-- {
			if n.termAt(i) == m.ConflictTerm {
				return i + 1 // we share that term up to i: resume after it
			}
		}
	}
	return m.ConflictIndex
}

// maybeCommit advances the commit index to the highest entry of the current
// term stored on a quorum. Earlier entries are committed along with it by
// the Log Matching Property but never by counting replicas (§5.4.2).
func (n *Node) maybeCommit() {
	matches := make([]uint64, 0, len(n.peers))
	for _, p := range n.peers {
		if p == n.id {
			matches = append(matches, n.lastIndex())
		} else {
			matches = append(matches, n.prs[p].match)
		}
	}
	slices.Sort(matches)
	c := matches[len(matches)-n.quorum()]
	if c > n.commit && n.termAt(c) == n.term {
		n.commit = c
		n.releaseReads()
	}
}

// releaseReads turns the reads whose round a quorum has answered into
// ReadStates. Until the leader commits an entry of its own term its commit
// index may lag behind writes that earlier leaders completed, so until then
// every read waits.
func (n *Node) releaseReads() {
	if len(n.reads) == 0 || n.termAt(n.commit) != n.term {
		return
	}
	acks := make([]uint64, 0, len(n.peers))
	for _, p := range n.peers {
		if p == n.id {
			acks = append(acks, n.readRound)
		} else {
			acks = append(acks, n.prs[p].acked)
		}
	}
	slices.Sort(acks)
	confirmed := acks[len(acks)-n.quorum()]
	i := 0
	for ; i < len(n.reads) && n.reads[i].round <= confirmed; i++ {
		n.readStates = append(n.readStates, ReadState{Ctx: n.reads[i].ctx, Index: n.commit})
	}
	n.reads = n.reads[i:]
}

// appendEntry appends an entry of the current term to the leader's log.
func (n *Node) appendEntry(data []byte) Entry {
	e := Entry{Index: n.lastIndex() + 1, Term: n.term, Data: data}
	n.log = append(n.log, e)
	n.maybeCommit() // a single node is its own quorum
	return e
}

func (n *Node) broadcastAppend() {
	for _, p := range n.peers {
		if p != n.id {
			n.sendAppend(p)
		}
	}
}

// sendAppend sends to a follower the entries from its next index on, up to
// the batch limit; with none to send it is a heartbeat. Either way it probes
// the follower's log at next-1. If those entries are compacted, it sends the
// snapshot instead.
func (n *Node) sendAppend(to ID) {
	pr := n.prs[to]
	prev := pr.next - 1
	if prev < n.snap.Index {
		// Data is never modified, so the message can share it.
		n.send(Message{Type: MsgSnap, To: to, Snapshot: n.snap, ReadRound: n.readRound})
		pr.wait = true
		return
	}
	hi := n.lastIndex()
	if n.maxAppend > 0 {
		hi = min(hi, prev+uint64(n.maxAppend))
	}
	m := Message{Type: MsgApp, To: to, Index: prev, LogTerm: n.termAt(prev), Commit: n.commit, ReadRound: n.readRound}
	if prev < hi {
		// A copy: the message may outlive this slice of our log.
		m.Entries = slices.Clone(n.log[n.offset(prev+1):n.offset(hi+1)])
	}
	n.send(m)
	pr.wait = true
}

// send stamps every outgoing message with our identity and current term.
func (n *Node) send(m Message) {
	m.From = n.id
	m.Term = n.term
	n.msgs = append(n.msgs, m)
}

func (n *Node) lastIndex() uint64 { return n.snap.Index + uint64(len(n.log)) }

func (n *Node) lastTerm() uint64 { return n.termAt(n.lastIndex()) }

// offset returns the position in n.log of index i, which must come after
// the snapshot.
func (n *Node) offset(i uint64) int {
	if i <= n.snap.Index {
		panic(fmt.Sprintf("raft: node %d: index %d is compacted (snapshot %d)", n.id, i, n.snap.Index))
	}
	return int(i - n.snap.Index - 1)
}

// termAt returns the term of the entry at index i, which must be in the log
// or be the snapshot's last index. Without a snapshot that is index 0, the
// empty position before the first entry, with term 0.
func (n *Node) termAt(i uint64) uint64 {
	if i == n.snap.Index {
		return n.snap.Term
	}
	return n.log[n.offset(i)].Term
}

// upToDate reports whether a candidate's log (candIndex, candTerm) is at least
// as up-to-date as ours (§5.4.1): the later last term wins, and with equal
// terms the longer log wins.
func upToDate(lastIndex, lastTerm, candIndex, candTerm uint64) bool {
	if candTerm != lastTerm {
		return candTerm > lastTerm
	}
	return candIndex >= lastIndex
}
