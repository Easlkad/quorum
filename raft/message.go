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
	// MsgAppResp answers MsgApp and MsgSnap.
	MsgAppResp
	// MsgSnap is an InstallSnapshot RPC (§7). It carries the whole
	// snapshot in one message, not in chunks.
	MsgSnap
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
	case MsgSnap:
		return "Snap"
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

	// MsgApp: the position just before Entries (prevLogIndex, prevLogTerm),
	// the entries themselves and the leader's commit index.
	// MsgAppResp: on success the last index known to match the leader's
	// log, on rejection the Index of the rejected MsgApp.
	Index   uint64
	LogTerm uint64
	Entries []Entry
	Commit  uint64

	// MsgVoteResp: whether the vote was granted.
	Granted bool
	// MsgAppResp: whether the entries were accepted.
	Success bool
	// MsgAppResp, on rejection: where the leader should look next. With
	// ConflictTerm set, the follower has that term at Index and
	// ConflictIndex is its first entry of that term; otherwise its log is
	// too short and ConflictIndex is one past its end.
	ConflictTerm  uint64
	ConflictIndex uint64

	// MsgSnap: the leader's latest snapshot.
	Snapshot Snapshot

	// MsgApp and MsgSnap: the leader's latest ReadIndex round. MsgAppResp:
	// the round of the message it answers, accepted or not.
	ReadRound uint64
}

func (m Message) String() string {
	s := fmt.Sprintf("%s %d→%d t%d", m.Type, m.From, m.To, m.Term)
	switch m.Type {
	case MsgVote:
		s += fmt.Sprintf(" last=%d/t%d", m.LastLogIndex, m.LastLogTerm)
	case MsgVoteResp:
		s += fmt.Sprintf(" granted=%t", m.Granted)
	case MsgApp:
		s += fmt.Sprintf(" prev=%d/t%d n=%d commit=%d", m.Index, m.LogTerm, len(m.Entries), m.Commit)
	case MsgSnap:
		s += fmt.Sprintf(" snap=%d/t%d", m.Snapshot.Index, m.Snapshot.Term)
	case MsgAppResp:
		if m.Success {
			s += fmt.Sprintf(" ok idx=%d", m.Index)
		} else {
			s += fmt.Sprintf(" reject idx=%d hint=%d/t%d", m.Index, m.ConflictIndex, m.ConflictTerm)
		}
	}
	if m.ReadRound > 0 {
		s += fmt.Sprintf(" read=%d", m.ReadRound)
	}
	return s
}
