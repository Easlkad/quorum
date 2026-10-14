package raft

import (
	"slices"
	"testing"
)

// ack answers every MsgApp in msgs from the given followers as if each had
// accepted it, echoing its read round.
func ack(n *Node, msgs []Message, from ...ID) {
	for _, m := range msgs {
		if m.Type == MsgApp && slices.Contains(from, m.To) {
			n.Step(Message{Type: MsgAppResp, From: m.To, To: n.id, Term: n.term,
				Index: m.Index + uint64(len(m.Entries)), Success: true, ReadRound: m.ReadRound})
		}
	}
}

func TestReadIndexNeedsLeader(t *testing.T) {
	n := newTestNode(t, 1, []ID{1, 2, 3}, HardState{})
	if err := n.ReadIndex(1); err != ErrNotLeader {
		t.Fatalf("follower ReadIndex: %v, want ErrNotLeader", err)
	}
}

func TestReadIndexSingleNode(t *testing.T) {
	n := newTestNode(t, 1, []ID{1}, HardState{})
	tickUntil(t, n, Leader, 20)
	n.Ready()
	if err := n.ReadIndex(7); err != nil {
		t.Fatal(err)
	}
	if rs := n.Ready().ReadStates; !slices.Equal(rs, []ReadState{{Ctx: 7, Index: 1}}) {
		t.Fatalf("ReadStates = %v, want [{7 1}]", rs)
	}
}

func TestReadIndexWaitsForQuorum(t *testing.T) {
	n := restoredNode(t, 1, []ID{1, 2, 3, 4, 5}, 1, 1, 1)
	rd := elect(t, n, 2, 3)
	ack(n, rd.Messages, 2, 3) // commit the no-op at 3
	n.Ready()

	if err := n.ReadIndex(7); err != nil {
		t.Fatal(err)
	}
	rd = n.Ready()
	if len(rd.ReadStates) != 0 {
		t.Fatalf("read confirmed before any follower answered: %v", rd.ReadStates)
	}
	ack(n, rd.Messages, 2)
	if rs := n.Ready().ReadStates; len(rs) != 0 {
		t.Fatalf("read confirmed by 2 of 5: %v", rs)
	}
	ack(n, rd.Messages, 4)
	if rs := n.Ready().ReadStates; !slices.Equal(rs, []ReadState{{Ctx: 7, Index: 3}}) {
		t.Fatalf("ReadStates = %v, want [{7 3}]", rs)
	}
}

// An answer to a message sent before the request says nothing about whether
// we still lead after it arrived.
func TestReadIndexIgnoresEarlierRounds(t *testing.T) {
	n := restoredNode(t, 1, []ID{1, 2, 3}, 1, 1)
	rd := elect(t, n, 2)
	ack(n, rd.Messages, 2)
	n.Ready()

	n.ReadIndex(1)
	first := n.Ready().Messages
	n.ReadIndex(2)
	second := n.Ready().Messages
	ack(n, first, 2)
	if rs := n.Ready().ReadStates; !slices.Equal(rs, []ReadState{{Ctx: 1, Index: 2}}) {
		t.Fatalf("after first round: %v, want only ctx 1", rs)
	}
	ack(n, second, 3)
	if rs := n.Ready().ReadStates; !slices.Equal(rs, []ReadState{{Ctx: 2, Index: 2}}) {
		t.Fatalf("after second round: %v, want ctx 2", rs)
	}
}

// A new leader's commit index may still be behind writes its predecessor
// completed, so reads wait until its own no-op commits.
func TestReadIndexWaitsForTermCommit(t *testing.T) {
	n := restoredNode(t, 1, []ID{1, 2, 3}, 1, 1)
	elect(t, n, 2)
	n.ReadIndex(7)
	rd := n.Ready()
	for _, m := range rd.Messages {
		if m.To == 2 {
			// Rejected, yet in our term: it confirms leadership but
			// commits nothing.
			n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: n.term,
				Index: m.Index, ConflictIndex: 1, ReadRound: m.ReadRound})
		}
	}
	if rs := n.Ready().ReadStates; len(rs) != 0 {
		t.Fatalf("read confirmed before the term's first commit: %v", rs)
	}
	n.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: n.term, Index: 2, Success: true})
	if rs := n.Ready().ReadStates; !slices.Equal(rs, []ReadState{{Ctx: 7, Index: 2}}) {
		t.Fatalf("ReadStates = %v, want [{7 2}]", rs)
	}
}

func TestReadIndexDroppedOnStepDown(t *testing.T) {
	n := restoredNode(t, 1, []ID{1, 2, 3}, 1, 1)
	rd := elect(t, n, 2)
	ack(n, rd.Messages, 2)
	n.Ready()
	n.ReadIndex(7)
	rd = n.Ready()
	n.Step(Message{Type: MsgVote, From: 3, To: 1, Term: n.term + 1, LastLogIndex: 9, LastLogTerm: 9})
	ack(n, rd.Messages, 2) // stale now: from an older term
	if rs := n.Ready().ReadStates; len(rs) != 0 || n.state != Follower {
		t.Fatalf("state %s, ReadStates %v after stepping down", n.state, rs)
	}
}

func TestFollowerEchoesReadRound(t *testing.T) {
	n := restoredNode(t, 2, []ID{1, 2, 3}, 1, 1, 1)
	for _, m := range []Message{
		{Type: MsgApp, From: 1, To: 2, Term: 1, Index: 2, LogTerm: 1, ReadRound: 5}, // accepted
		{Type: MsgApp, From: 1, To: 2, Term: 1, Index: 9, LogTerm: 1, ReadRound: 6}, // too far
		{Type: MsgApp, From: 1, To: 2, Term: 2, Index: 2, LogTerm: 2, ReadRound: 7}, // term mismatch
	} {
		n.Step(m)
		out := n.Ready().Messages
		if len(out) != 1 || out[0].ReadRound != m.ReadRound {
			t.Fatalf("answer to %v: %v, want read round %d", m, out, m.ReadRound)
		}
	}
}
