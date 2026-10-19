package lincheck

import (
	"cmp"
	"fmt"
	"slices"
	"strings"

	"github.com/Easlkad/quorum/kv"
)

// KVOp is an operation on the key-value store.
type KVOp = Op[kv.Op, kv.Result]

// register is the state of one key.
type register struct {
	value  string
	exists bool
}

// KV models the store one key at a time. Every result reports whether the
// key existed before the operation, and a Get also what it held.
var KV = Model[register, kv.Op, kv.Result]{
	Init: func() register { return register{} },
	Step: func(r register, op KVOp) (bool, register) {
		ok := op.Pending || op.Output.Found == r.exists
		switch op.Input.Kind {
		case kv.Get:
			return ok && (op.Pending || !r.exists || op.Output.Value == r.value), r
		case kv.Put:
			return ok, register{value: op.Input.Value, exists: true}
		case kv.Delete:
			return ok, register{}
		}
		return false, r
	},
	Partition: func(ops []KVOp) [][]KVOp {
		byKey := map[string][]KVOp{}
		var keys []string
		for _, op := range ops {
			if op.Pending && op.Input.Kind == kv.Get {
				continue // changed nothing and told nobody anything
			}
			k := op.Input.Key
			if _, ok := byKey[k]; !ok {
				keys = append(keys, k)
			}
			byKey[k] = append(byKey[k], op)
		}
		slices.Sort(keys)
		parts := make([][]KVOp, len(keys))
		for i, k := range keys {
			parts[i] = byKey[k]
		}
		return parts
	},
}

// Describe lists a history in call order, one operation per line.
func Describe(ops []KVOp) string {
	ops = slices.Clone(ops)
	slices.SortFunc(ops, func(a, b KVOp) int { return cmp.Compare(a.Call, b.Call) })
	var b strings.Builder
	for _, op := range ops {
		ret, out := fmt.Sprint(op.Return), op.Output.String()
		if op.Pending {
			ret, out = "…", "?"
		}
		fmt.Fprintf(&b, "  [%d, %s] c%d %s -> %s\n", op.Call, ret, op.Client, op.Input, out)
	}
	return b.String()
}
