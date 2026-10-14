// Package lincheck decides whether a concurrent history is linearizable:
// whether every operation can be given a single instant between its call and
// its return such that, taken in that order, the operations behave as the
// sequential model says.
//
// The search is the Wing & Gong algorithm with Lowe's memoization, the one
// Porcupine uses: walk the history in time order, tentatively linearize any
// operation whose call has been seen, backtrack when an operation returns
// before it was placed, and never revisit a (set of placed operations,
// model state) pair. Linearizability is local, so a model that partitions
// the history (for a key-value store, by key) checks each part on its own.
package lincheck

import (
	"cmp"
	"encoding/binary"
	"math"
	"slices"
)

// Op is one operation of a history. Times only need to be comparable: Op A
// happened before Op B when A.Return < B.Call. A pending operation never
// returned; it may or may not have taken effect, and its Output is unknown.
type Op[I, O any] struct {
	Client  uint64
	Input   I
	Output  O
	Call    int64
	Return  int64
	Pending bool
}

// Model is a sequential specification.
type Model[S comparable, I, O any] struct {
	Init func() S
	// Step applies op to state and reports whether its output is the one
	// the model allows; for a pending op any output is allowed.
	Step func(state S, op Op[I, O]) (bool, S)
	// Partition optionally splits a history into histories that can be
	// checked independently.
	Partition func(ops []Op[I, O]) [][]Op[I, O]
}

// Check reports whether ops is linearizable under m. When it is not, bad is
// the smallest partition that failed.
func Check[S comparable, I, O any](m Model[S, I, O], ops []Op[I, O]) (ok bool, bad []Op[I, O]) {
	parts := [][]Op[I, O]{ops}
	if m.Partition != nil {
		parts = m.Partition(ops)
	}
	for _, p := range parts {
		if !checkOne(m, p) && (bad == nil || len(p) < len(bad)) {
			bad = p
		}
	}
	return bad == nil, bad
}

// event is a call or a return in the time-ordered, doubly linked history.
type event struct {
	op         int
	call       bool
	match      *event // the return of a call, the call of a return
	prev, next *event
}

type frame[S comparable] struct {
	call  *event
	state S
}

type cacheKey[S comparable] struct {
	placed string
	state  S
}

func checkOne[S comparable, I, O any](m Model[S, I, O], ops []Op[I, O]) bool {
	type stamp struct {
		t    int64
		call bool
		ev   *event
	}
	stamps := make([]stamp, 0, 2*len(ops))
	for i, op := range ops {
		c := &event{op: i, call: true}
		r := &event{op: i, match: c}
		c.match = r
		ret := op.Return
		if op.Pending {
			ret = math.MaxInt64
		}
		stamps = append(stamps, stamp{op.Call, true, c}, stamp{ret, false, r})
	}
	// On a tie, calls go first: such operations count as concurrent.
	slices.SortStableFunc(stamps, func(a, b stamp) int {
		if c := cmp.Compare(a.t, b.t); c != 0 {
			return c
		}
		switch {
		case a.call == b.call:
			return 0
		case a.call:
			return -1
		}
		return 1
	})
	head := &event{}
	prev := head
	for _, s := range stamps {
		prev.next, s.ev.prev = s.ev, prev
		prev = s.ev
	}

	placed := make([]uint64, (len(ops)+63)/64)
	key := func(state S) cacheKey[S] {
		b := make([]byte, 0, 8*len(placed))
		for _, w := range placed {
			b = binary.LittleEndian.AppendUint64(b, w)
		}
		return cacheKey[S]{string(b), state}
	}
	seen := map[cacheKey[S]]bool{}
	var stack []frame[S]
	state := m.Init()

	e := head.next
	for head.next != nil {
		if !e.call {
			// An operation returned before we found a place for it:
			// undo the latest choice and try the next one.
			if len(stack) == 0 {
				return false
			}
			f := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			state = f.state
			placed[f.call.op/64] &^= 1 << (f.call.op % 64)
			unlift(f.call)
			e = f.call.next
			continue
		}
		if ok, next := m.Step(state, ops[e.op]); ok {
			placed[e.op/64] |= 1 << (e.op % 64)
			if k := key(next); !seen[k] {
				seen[k] = true
				stack = append(stack, frame[S]{e, state})
				state = next
				lift(e)
				e = head.next
				continue
			}
			placed[e.op/64] &^= 1 << (e.op % 64)
		}
		e = e.next
	}
	return true
}

// lift removes a call and its return from the list.
func lift(c *event) {
	c.prev.next = c.next
	if c.next != nil {
		c.next.prev = c.prev
	}
	r := c.match
	r.prev.next = r.next
	if r.next != nil {
		r.next.prev = r.prev
	}
}

// unlift puts back what lift removed, in reverse order.
func unlift(c *event) {
	r := c.match
	r.prev.next = r
	if r.next != nil {
		r.next.prev = r
	}
	c.prev.next = c
	if c.next != nil {
		c.next.prev = c
	}
}
