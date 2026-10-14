// Package raft implements the Raft consensus algorithm (Ongaro & Ousterhout,
// "In Search of an Understandable Consensus Algorithm") as a deterministic
// state machine.
//
// A Node never starts goroutines, reads a clock or touches the network. Time
// arrives as Tick calls, messages arrive through Step, and the caller drains
// what must be persisted and sent with Ready. The same code therefore runs
// unchanged in a seeded simulation and behind a real transport.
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

// HardState is the state that must reach stable storage before any message
// produced alongside it is sent (Figure 2, "Persistent state on all servers").
type HardState struct {
	Term uint64
	Vote ID
}

// Entry is a single log entry.
type Entry struct {
	Index uint64
	Term  uint64
	Data  []byte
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
	// Rand randomizes election timeouts. Giving each node its own seeded
	// source keeps a run reproducible.
	Rand *rand.Rand
	// HardState is the durable state restored after a restart.
	HardState HardState
}

// Ready is the output of a Node since the previous Ready call.
type Ready struct {
	// HardState is non-nil when the durable state changed. It must be
	// persisted before any of Messages is sent: a vote that is sent but lost
	// in a crash lets the node vote twice in one term.
	HardState *HardState
	Messages  []Message
}

// Status is a snapshot of a node's role and term, for inspection only.
type Status struct {
	ID    ID
	State State
	Term  uint64
	Vote  ID
	Lead  ID
}

// Node is a single Raft participant. It is not safe for concurrent use.
type Node struct {
	id    ID
	peers []ID // sorted, includes id

	term  uint64
	vote  ID
	state State
	lead  ID
	log   []Entry

	votes map[ID]bool // candidate only: responses received this term

	electionTick     int
	heartbeatTick    int
	electionTimeout  int // randomized, in [electionTick, 2*electionTick)
	electionElapsed  int
	heartbeatElapsed int

	rand  *rand.Rand
	msgs  []Message
	saved HardState // last HardState handed out by Ready
}

// New returns a follower restored from cfg.HardState.
func New(cfg Config) (*Node, error) {
	peers := slices.Clone(cfg.Peers)
	slices.Sort(peers)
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
	case cfg.Rand == nil:
		return nil, errors.New("raft: Rand is required")
	case cfg.HardState.Vote != None && !slices.Contains(peers, cfg.HardState.Vote):
		return nil, errors.New("raft: restored vote is not a peer")
	}
	n := &Node{
		id:            cfg.ID,
		peers:         peers,
		term:          cfg.HardState.Term,
		vote:          cfg.HardState.Vote,
		electionTick:  cfg.ElectionTick,
		heartbeatTick: cfg.HeartbeatTick,
		rand:          cfg.Rand,
		saved:         cfg.HardState,
	}
	n.becomeFollower(n.term, None)
	return n, nil
}

// Tick advances the node's logical clock by one tick.
func (n *Node) Tick() {
	if n.state == Leader {
		n.heartbeatElapsed++
		if n.heartbeatElapsed >= n.heartbeatTick {
			n.heartbeatElapsed = 0
			n.broadcastHeartbeat()
		}
		return
	}
	n.electionElapsed++
	if n.electionElapsed >= n.electionTimeout {
		n.campaign()
	}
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
		// AppendEntries tells us who leads it.
		lead := None
		if m.Type == MsgApp {
			lead = m.From
		}
		n.becomeFollower(m.Term, lead)
	case m.Term < n.term:
		// Answer stale requests so their sender learns the current term;
		// stale responses carry nothing we need.
		switch m.Type {
		case MsgVote:
			n.send(Message{Type: MsgVoteResp, To: m.From})
		case MsgApp:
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
	case MsgAppResp:
		// Heartbeat acknowledgements; replication progress uses them later.
	}
}

// Ready drains the messages and state changes produced since the last call.
func (n *Node) Ready() Ready {
	rd := Ready{Messages: n.msgs}
	n.msgs = nil
	if hs := n.hardState(); hs != n.saved {
		n.saved = hs
		rd.HardState = &hs
	}
	return rd
}

// Status reports the node's current role and term.
func (n *Node) Status() Status {
	return Status{ID: n.id, State: n.state, Term: n.term, Vote: n.vote, Lead: n.lead}
}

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
	// Announce the new term at once instead of waiting for the first tick.
	n.broadcastHeartbeat()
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

func (n *Node) handleApp(m Message) {
	switch n.state {
	case Leader:
		// Election safety (§5.2) makes this impossible: some majority
		// would have voted for both of us in one term.
		panic(fmt.Sprintf("raft: node %d leads term %d but got AppendEntries from %d", n.id, n.term, m.From))
	case Candidate:
		// Someone else won this term (§5.2).
		n.becomeFollower(n.term, m.From)
	}
	n.lead = m.From
	n.electionElapsed = 0
	n.send(Message{Type: MsgAppResp, To: m.From, Success: true})
}

func (n *Node) broadcastHeartbeat() {
	for _, p := range n.peers {
		if p != n.id {
			n.send(Message{Type: MsgApp, To: p})
		}
	}
}

// send stamps every outgoing message with our identity and current term.
func (n *Node) send(m Message) {
	m.From = n.id
	m.Term = n.term
	n.msgs = append(n.msgs, m)
}

func (n *Node) lastIndex() uint64 {
	if len(n.log) == 0 {
		return 0
	}
	return n.log[len(n.log)-1].Index
}

func (n *Node) lastTerm() uint64 {
	if len(n.log) == 0 {
		return 0
	}
	return n.log[len(n.log)-1].Term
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
