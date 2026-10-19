// Package kv is a key-value state machine replicated with Raft.
//
// A Store is the map; package rsm replicates it, applies each write once per
// client request and serves reads with ReadIndex. A Server is an rsm.Server
// that speaks key-value operations.
package kv

import (
	"errors"
	"fmt"

	"github.com/Easlkad/quorum/raft"
	"github.com/Easlkad/quorum/rsm"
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

// Request is a client operation, numbered as rsm.Request describes.
type Request struct {
	Client uint64
	Seq    uint64
	Op     Op
}

func (r Request) String() string { return fmt.Sprintf("c%d#%d %s", r.Client, r.Seq, r.Op) }

// Status says whether a Reply carries a result.
type Status = rsm.Status

const (
	OK        = rsm.OK
	NotLeader = rsm.NotLeader
	Retry     = rsm.Retry
)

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

// EncodeOp returns the command for op: its kind, then the key and the value,
// each prefixed by its length.
func EncodeOp(op Op) []byte {
	b := make([]byte, 0, 3+len(op.Key)+len(op.Value))
	b = append(b, byte(op.Kind))
	b = rsm.AppendString(b, op.Key)
	return rsm.AppendString(b, op.Value)
}

var errCorrupt = errors.New("kv: malformed command")

// DecodeOp decodes a command made by EncodeOp.
func DecodeOp(b []byte) (Op, error) {
	if len(b) == 0 {
		return Op{}, errCorrupt
	}
	rd := rsm.Reader{B: b[1:], OK: true}
	op := Op{Kind: OpKind(b[0]), Key: rd.String(), Value: rd.String()}
	if !rd.Done() || op.Kind < Get || op.Kind > Delete {
		return Op{}, errCorrupt
	}
	return op, nil
}

// EncodeResult returns the bytes a Result travels as: a found flag, then the
// value.
func EncodeResult(r Result) []byte {
	b := []byte{0}
	if r.Found {
		b[0] = 1
	}
	return append(b, r.Value...)
}

// DecodeResult decodes what EncodeResult made. Anything else, an empty
// result included, reads as absent.
func DecodeResult(b []byte) Result {
	if len(b) == 0 || b[0] != 1 {
		return Result{}
	}
	return Result{Found: true, Value: string(b[1:])}
}

// Command returns the rsm request carrying r.
func (r Request) Command() rsm.Request {
	return rsm.Request{Client: r.Client, Seq: r.Seq, Read: r.Op.Kind == Get, Cmd: EncodeOp(r.Op)}
}

// ReplyOf converts an rsm reply to a key-value one.
func ReplyOf(r rsm.Reply) Reply {
	return Reply{Client: r.Client, Seq: r.Seq, Status: r.Status, Leader: r.Leader, Result: DecodeResult(r.Result)}
}
