// Package kv is a key-value state machine replicated with Raft.
//
// Writes go through the log; a Store applies them in log order and keeps,
// per client, the result of its latest write, so a request retried after a
// timeout takes effect only once. Reads skip the log: the leader confirms
// with ReadIndex that it still leads and serves the read once its state
// machine has caught up. A Server ties a raft.Node to a Store and to the
// clients waiting for answers; like the node it runs no goroutines.
package kv

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/Easlkad/quorum/raft"
)

// OpKind is the kind of a client operation.
type OpKind uint8

const (
	Get OpKind = iota + 1
	Put
	Delete
)

func (k OpKind) String() string {
	switch k {
	case Get:
		return "get"
	case Put:
		return "put"
	case Delete:
		return "delete"
	}
	return fmt.Sprintf("OpKind(%d)", uint8(k))
}

// Op is a single client operation.
type Op struct {
	Kind  OpKind
	Key   string
	Value string // Put only
}

func (o Op) String() string {
	if o.Kind == Put {
		return fmt.Sprintf("put(%s=%s)", o.Key, o.Value)
	}
	return fmt.Sprintf("%s(%s)", o.Kind, o.Key)
}

// Result is what an operation returns. Found reports whether the key existed
// before the operation; for a Get that found it, Value is its value.
type Result struct {
	Value string
	Found bool
}

func (r Result) String() string {
	if !r.Found {
		return "absent"
	}
	if r.Value == "" {
		return "found"
	}
	return fmt.Sprintf("%q", r.Value)
}

// Request is a client operation. Client and Seq identify it across retries:
// a client numbers its operations 1, 2, ..., resends one under the same
// number until it gets an answer and has at most one outstanding at a time.
type Request struct {
	Client uint64
	Seq    uint64
	Op     Op
}

func (r Request) String() string { return fmt.Sprintf("c%d#%d %s", r.Client, r.Seq, r.Op) }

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
	Result Result
}

func (r Reply) String() string {
	switch r.Status {
	case OK:
		return fmt.Sprintf("c%d#%d ok %s", r.Client, r.Seq, r.Result)
	case NotLeader:
		return fmt.Sprintf("c%d#%d not-leader lead=%d", r.Client, r.Seq, r.Leader)
	}
	return fmt.Sprintf("c%d#%d %s", r.Client, r.Seq, r.Status)
}

// encode returns the log entry data for a write: kind, client, seq, then the
// key and the value, each prefixed by its length. Uvarints throughout.
func encode(r Request) []byte {
	b := make([]byte, 0, 1+3*binary.MaxVarintLen64+len(r.Op.Key)+len(r.Op.Value))
	b = append(b, byte(r.Op.Kind))
	b = binary.AppendUvarint(b, r.Client)
	b = binary.AppendUvarint(b, r.Seq)
	b = appendString(b, r.Op.Key)
	b = appendString(b, r.Op.Value)
	return b
}

var errCorrupt = errors.New("kv: malformed command")

func decode(b []byte) (Request, error) {
	if len(b) == 0 {
		return Request{}, errCorrupt
	}
	r := Request{Op: Op{Kind: OpKind(b[0])}}
	rd := reader{b: b[1:], ok: true}
	r.Client = rd.uvarint()
	r.Seq = rd.uvarint()
	r.Op.Key = rd.string()
	r.Op.Value = rd.string()
	if !rd.done() {
		return Request{}, errCorrupt
	}
	return r, nil
}

func appendString(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

// reader decodes uvarints and length-prefixed strings. After the first
// malformed field ok is false and every read returns zero.
type reader struct {
	b  []byte
	ok bool
}

func (r *reader) uvarint() uint64 {
	if !r.ok {
		return 0
	}
	v, n := binary.Uvarint(r.b)
	if n <= 0 {
		r.ok = false
		return 0
	}
	r.b = r.b[n:]
	return v
}

func (r *reader) string() string {
	l := r.uvarint()
	if !r.ok || l > uint64(len(r.b)) {
		r.ok = false
		return ""
	}
	s := string(r.b[:l])
	r.b = r.b[l:]
	return s
}

// done reports whether every read succeeded and consumed the whole input.
func (r *reader) done() bool { return r.ok && len(r.b) == 0 }
