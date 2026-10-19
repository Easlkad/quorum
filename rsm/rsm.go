// Package rsm replicates a deterministic state machine with Raft.
//
// A Machine knows only its own commands, as bytes. This package does the
// rest: writes go through the log and a Store applies them in log order,
// keeping per client the result of its latest write so that a request
// retried after a timeout takes effect only once (§6.3 of the Raft
// dissertation). Reads skip the log: the leader confirms with ReadIndex that
// it still leads and serves the read once its state machine has caught up.
// A Server ties a raft.Node to a Store and to the clients waiting for
// answers; like the node it runs no goroutines.
package rsm

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/Easlkad/quorum/raft"
)

// Machine is a deterministic state machine. Every replica applies the same
// commands in the same order and must end in the same state.
type Machine interface {
	// Apply applies a write and returns its result. An error means cmd is
	// malformed: the log holds something no client could have sent, and the
	// replica stops.
	Apply(cmd []byte) ([]byte, error)
	// Read answers a query from the applied state without changing it.
	Read(query []byte) []byte
	// Snapshot encodes the state. Equal states must encode to equal bytes.
	Snapshot() []byte
	// Restore replaces the state with a snapshot's. On error the state is
	// unchanged.
	Restore(data []byte) error
}

// Request is a client operation. Client and Seq identify it across retries:
// a client numbers its operations 1, 2, ..., resends one under the same
// number until it gets an answer and has at most one outstanding at a time.
// A read is served from the state without going through the log.
type Request struct {
	Client uint64
	Seq    uint64
	Read   bool
	Cmd    []byte
}

func (r Request) String() string {
	kind := "write"
	if r.Read {
		kind = "read"
	}
	return fmt.Sprintf("c%d#%d %s(%d bytes)", r.Client, r.Seq, kind, len(r.Cmd))
}

// Status says whether a Reply carries a result.
type Status uint8

const (
	// OK: the operation took effect and Result is its outcome.
	OK Status = iota + 1
	// NotLeader: this node cannot serve requests; Leader is a hint, possibly
	// None, at who can.
	NotLeader
	// Retry: the operation lost its place in the log to another leader's
	// entry; resend it under the same Seq.
	Retry
)

func (s Status) String() string {
	switch s {
	case OK:
		return "ok"
	case NotLeader:
		return "not-leader"
	case Retry:
		return "retry"
	}
	return fmt.Sprintf("Status(%d)", uint8(s))
}

// Reply answers a Request.
type Reply struct {
	Client uint64
	Seq    uint64
	Status Status
	Leader raft.ID
	Result []byte
}

func (r Reply) String() string {
	switch r.Status {
	case OK:
		return fmt.Sprintf("c%d#%d ok (%d bytes)", r.Client, r.Seq, len(r.Result))
	case NotLeader:
		return fmt.Sprintf("c%d#%d not-leader lead=%d", r.Client, r.Seq, r.Leader)
	}
	return fmt.Sprintf("c%d#%d %s", r.Client, r.Seq, r.Status)
}

// EncodeEntry returns the log entry data for a write: client and seq as uvarints,
// then the command. Client is positive, so the data is never empty, which
// would mean a leader's no-op.
func EncodeEntry(r Request) []byte {
	b := make([]byte, 0, 2*binary.MaxVarintLen64+len(r.Cmd))
	b = binary.AppendUvarint(b, r.Client)
	b = binary.AppendUvarint(b, r.Seq)
	return append(b, r.Cmd...)
}

var errCorrupt = errors.New("rsm: malformed entry")

func decode(b []byte) (client, seq uint64, cmd []byte, err error) {
	rd := Reader{B: b, OK: true}
	client, seq = rd.Uvarint(), rd.Uvarint()
	if !rd.OK || client == 0 {
		return 0, 0, nil, errCorrupt
	}
	return client, seq, rd.B, nil
}

// AppendBytes appends b prefixed by its length, as Reader.Bytes reads it.
func AppendBytes(dst, b []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(b)))
	return append(dst, b...)
}

// AppendString appends s prefixed by its length, as Reader.String reads it.
func AppendString(dst []byte, s string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(s)))
	return append(dst, s...)
}

// Reader decodes uvarints and length-prefixed fields, for machines that
// encode their commands and state the same way. After the first malformed
// field OK is false and every read returns zero.
type Reader struct {
	B  []byte
	OK bool
}

// Uvarint reads a uvarint.
func (r *Reader) Uvarint() uint64 {
	if !r.OK {
		return 0
	}
	v, n := binary.Uvarint(r.B)
	if n <= 0 {
		r.OK = false
		return 0
	}
	r.B = r.B[n:]
	return v
}

// Byte reads a single byte.
func (r *Reader) Byte() byte {
	if !r.OK || len(r.B) == 0 {
		r.OK = false
		return 0
	}
	c := r.B[0]
	r.B = r.B[1:]
	return c
}

// Bytes reads a length-prefixed field. The result aliases the input.
func (r *Reader) Bytes() []byte {
	l := r.Uvarint()
	if !r.OK || l > uint64(len(r.B)) {
		r.OK = false
		return nil
	}
	b := r.B[:l:l]
	r.B = r.B[l:]
	return b
}

// String reads a length-prefixed string.
func (r *Reader) String() string { return string(r.Bytes()) }

// Count reads a count of items that each take at least one more byte, which
// bounds it by what is left before anything is allocated.
func (r *Reader) Count() int {
	n := r.Uvarint()
	if n > uint64(len(r.B)) {
		r.OK = false
		return 0
	}
	return int(n)
}

// Done reports whether every read succeeded and consumed the whole input.
func (r *Reader) Done() bool { return r.OK && len(r.B) == 0 }
