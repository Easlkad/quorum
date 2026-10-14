package lincheck

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/Easlkad/quorum/kv"
)

func get(call, ret int64, value string, found bool) KVOp {
	return KVOp{Input: kv.Op{Kind: kv.Get, Key: "k"}, Output: kv.Result{Value: value, Found: found}, Call: call, Return: ret}
}

func put(call, ret int64, value string, found bool) KVOp {
	return KVOp{Input: kv.Op{Kind: kv.Put, Key: "k", Value: value}, Output: kv.Result{Found: found}, Call: call, Return: ret}
}

func del(call, ret int64, found bool) KVOp {
	return KVOp{Input: kv.Op{Kind: kv.Delete, Key: "k"}, Output: kv.Result{Found: found}, Call: call, Return: ret}
}

func pending(op KVOp) KVOp {
	op.Pending = true
	op.Output = kv.Result{}
	return op
}

func TestKVHistories(t *testing.T) {
	for _, c := range []struct {
		name string
		ok   bool
		ops  []KVOp
	}{
		{"empty", true, nil},
		{"sequential", true, []KVOp{put(0, 1, "a", false), get(2, 3, "a", true), del(4, 5, true), get(6, 7, "", false)}},
		{"wrong value", false, []KVOp{put(0, 1, "a", false), get(2, 3, "b", true)}},
		{"stale read", false, []KVOp{put(0, 1, "a", false), get(2, 3, "", false)}},
		{"read before concurrent write", true, []KVOp{put(0, 10, "a", false), get(1, 2, "", false)}},
		{"read after concurrent write", true, []KVOp{put(0, 10, "a", false), get(1, 2, "a", true)}},
		{"new then old", false, []KVOp{
			put(0, 1, "a", false), put(2, 10, "b", true),
			get(3, 4, "b", true), get(5, 6, "a", true)}},
		{"old then new", true, []KVOp{
			put(0, 1, "a", false), put(2, 10, "b", true),
			get(3, 4, "a", true), get(5, 6, "b", true)}},
		{"found flag", false, []KVOp{del(0, 1, true)}},
		{"put found flag", false, []KVOp{put(0, 1, "a", false), put(2, 3, "b", false)}},
		{"pending write seen", true, []KVOp{pending(put(0, 0, "a", false)), get(5, 6, "a", true)}},
		{"pending write not seen", true, []KVOp{pending(put(0, 0, "a", false)), get(5, 6, "", false)}},
		{"pending write unseen after seen", false, []KVOp{
			pending(put(0, 0, "a", false)), get(5, 6, "a", true), get(7, 8, "", false)}},
		{"tie counts as concurrent", true, []KVOp{put(0, 5, "a", false), get(5, 6, "", false)}},
	} {
		if ok, _ := Check(KV, c.ops); ok != c.ok {
			t.Errorf("%s: linearizable = %t, want %t\n%s", c.name, ok, c.ok, Describe(c.ops))
		}
	}
}

func TestKVPartitionsByKey(t *testing.T) {
	a := put(0, 1, "x", false)
	b := get(2, 3, "", false) // fine for key b, a stale read for key a
	b.Input.Key = "b"
	if ok, _ := Check(KV, []KVOp{a, b}); !ok {
		t.Fatal("independent keys were mixed")
	}
	b.Input.Key = "k"
	if ok, bad := Check(KV, []KVOp{a, b}); ok || len(bad) != 2 {
		t.Fatalf("stale read on one key: ok=%t bad=%v", ok, bad)
	}
}

// bruteForce tries every order of ops that respects real time.
func bruteForce(ops []KVOp) bool {
	used := make([]bool, len(ops))
	var try func(r register, n int) bool
	try = func(r register, n int) bool {
		if n == len(ops) {
			return true
		}
		for i, op := range ops {
			if used[i] {
				continue
			}
			// op may go next only if no unplaced op returned before it began.
			first := true
			for j, o := range ops {
				if !used[j] && j != i && !o.Pending && o.Return < op.Call {
					first = false
				}
			}
			if !first {
				continue
			}
			if ok, next := KV.Step(r, op); ok {
				used[i] = true
				if try(next, n+1) {
					return true
				}
				used[i] = false
			}
		}
		return false
	}
	return try(register{}, 0)
}

func TestAgreesWithBruteForce(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	seen := map[bool]int{}
	for i := range 20000 {
		ops := make([]KVOp, 1+r.IntN(6))
		for j := range ops {
			call := int64(r.IntN(20))
			op := KVOp{Call: call, Return: call + int64(r.IntN(8)), Output: kv.Result{Found: r.IntN(2) == 0}}
			v := fmt.Sprint(r.IntN(3))
			switch r.IntN(3) {
			case 0:
				op.Input = kv.Op{Kind: kv.Get, Key: "k"}
				if op.Output.Found {
					op.Output.Value = v
				}
			case 1:
				op.Input = kv.Op{Kind: kv.Put, Key: "k", Value: v}
			case 2:
				op.Input = kv.Op{Kind: kv.Delete, Key: "k"}
			}
			if r.IntN(8) == 0 {
				op = pending(op)
			}
			ops[j] = op
		}
		want := bruteForce(ops)
		if got, _ := Check(KV, ops); got != want {
			t.Fatalf("history %d: Check = %t, brute force = %t\n%s", i, got, want, Describe(ops))
		}
		seen[want]++
	}
	if seen[true] < 1000 || seen[false] < 1000 {
		t.Fatalf("unbalanced sample: %v", seen)
	}
}
