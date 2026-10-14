package raft

import "fmt"

// MsgType is the kind of a Message.
type MsgType uint8

const (
	// MsgVote is a RequestVote RPC.
	MsgVote MsgType = iota + 1
	// MsgVoteResp answers MsgVote.
	MsgVoteResp
	// MsgApp is an AppendEntries RPC; with no entries it is a heartbeat.
	MsgApp
	// MsgAppResp answers MsgApp.
	MsgAppResp
)

func (t MsgType) String() string {
	switch t {
	case MsgVote:
		return "Vote"
	case MsgVoteResp:
		return "VoteResp"
	case MsgApp:
		return "App"
	case MsgAppResp:
		return "AppResp"
	}
	return fmt.Sprintf("MsgType(%d)", uint8(t))
}

// Message is a one-way message between two nodes. RPC requests and their
// responses are separate messages, so a transport only has to deliver
// messages, never match replies to calls.
type Message struct {
	Type MsgType
	From ID
	To   ID
	// Term is the sender's current term; every message carries it.
	Term uint64

	// MsgVote: the candidate's last log position.
	LastLogIndex uint64
	LastLogTerm  uint64

	// MsgVoteResp: whether the vote was granted.
	Granted bool
	// MsgAppResp: whether the entries were accepted.
	Success bool
}

func (m Message) String() string {
	s := fmt.Sprintf("%s %d→%d t%d", m.Type, m.From, m.To, m.Term)
	switch m.Type {
	case MsgVote:
		s += fmt.Sprintf(" last=%d/t%d", m.LastLogIndex, m.LastLogTerm)
	case MsgVoteResp:
		s += fmt.Sprintf(" granted=%t", m.Granted)
	case MsgAppResp:
		s += fmt.Sprintf(" success=%t", m.Success)
	}
	return s
}
