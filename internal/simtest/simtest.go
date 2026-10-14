// Package simtest holds what simulation tests share: seed selection,
// failure reports that carry the seed and trace, waiting helpers and a random
// fault schedule.
package simtest

import (
	"math/rand/v2"
	"os"
	"strconv"
	"testing"

	"github.com/Easlkad/quorum/internal/sim"
	"github.com/Easlkad/quorum/raft"
)

// Seeds returns the seeds a scenario runs with: QUORUM_SEED replays a single
// seed, QUORUM_SEEDS overrides the count, -short divides it by ten.
func Seeds(t *testing.T, n int) []uint64 {
	t.Helper()
	if v := os.Getenv("QUORUM_SEED"); v != "" {
		s, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			t.Fatalf("QUORUM_SEED: %v", err)
		}
		return []uint64{s}
	}
	if v := os.Getenv("QUORUM_SEEDS"); v != "" {
		c, err := strconv.Atoi(v)
		if err != nil {
			t.Fatalf("QUORUM_SEEDS: %v", err)
		}
		n = c
	}
	if testing.Short() {
		n = max(1, n/10)
	}
	out := make([]uint64, n)
	for i := range out {
		out[i] = uint64(i + 1)
	}
	return out
}

// Fatal fails the test with the seed, how to replay it and the trace.
func Fatal(t *testing.T, s *sim.Sim, format string, args ...any) {
	t.Helper()
	args = append([]any{s.Seed()}, args...)
	t.Fatalf("seed %d: "+format+"\n(replay with QUORUM_SEED=%d)\n%s", append(args, s.Seed(), s.Trace())...)
}

// Check fails the test if err, an invariant violation, is set.
func Check(t *testing.T, s *sim.Sim, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("%v\n(replay with QUORUM_SEED=%d)\n%s", err, s.Seed(), s.Trace())
	}
}

// Wait runs until done reports true, for at most the given ticks.
func Wait(t *testing.T, s *sim.Sim, ticks int, what string, done func() bool) {
	t.Helper()
	ok, err := s.RunUntil(ticks, done)
	Check(t, s, err)
	if !ok {
		Fatal(t, s, "%s within %d ticks", what, ticks)
	}
}

// WaitStable runs until a quorum follows one leader and returns it.
func WaitStable(t *testing.T, s *sim.Sim, ticks int) raft.ID {
	t.Helper()
	Wait(t, s, ticks, "no stable leader", func() bool { _, ok := s.StableLeader(); return ok })
	l, _ := s.StableLeader()
	return l
}

// WaitAgreed runs until every running node follows one leader and returns it.
func WaitAgreed(t *testing.T, s *sim.Sim, ticks int) raft.ID {
	t.Helper()
	Wait(t, s, ticks, "running nodes did not agree on a leader", func() bool { _, ok := s.AgreedLeader(); return ok })
	l, _ := s.AgreedLeader()
	return l
}

// ChaosNetwork is the network a chaos run starts with.
var ChaosNetwork = sim.Network{MinDelay: 1, MaxDelay: 15, DropRate: 0.05, DupRate: 0.02}

// Chaos runs a random schedule of crashes, restarts, partitions and network
// changes, drawn from r, calling each (if not nil) after every tick.
// Afterwards it heals everything, restarts every node and waits for a leader
// they all follow.
func Chaos(t *testing.T, s *sim.Sim, r *rand.Rand, ticks int, each func()) {
	t.Helper()
	ids := s.IDs()
	n := len(ids)
	pick := func(want bool) (raft.ID, bool) {
		var c []raft.ID
		for _, id := range ids {
			if s.Alive(id) == want {
				c = append(c, id)
			}
		}
		if len(c) == 0 {
			return raft.None, false
		}
		return c[r.IntN(len(c))], true
	}
	for range ticks {
		Check(t, s, s.RunTicks(1))
		if each != nil {
			each()
		}
		if r.Float64() >= 0.03 {
			continue
		}
		switch r.IntN(6) {
		case 0:
			if id, ok := pick(true); ok {
				s.Crash(id)
			}
		case 1, 2:
			if id, ok := pick(false); ok {
				s.Restart(id)
			}
		case 3:
			perm := r.Perm(n)
			cut := 1 + r.IntN(n-1)
			var a, b []raft.ID
			for i, p := range perm {
				if i < cut {
					a = append(a, ids[p])
				} else {
					b = append(b, ids[p])
				}
			}
			s.Partition(a, b)
		case 4:
			s.Heal()
		case 5:
			s.SetNetwork(sim.Network{MinDelay: 1, MaxDelay: 1 + r.IntN(30), DropRate: r.Float64() * 0.3, DupRate: r.Float64() * 0.1})
		}
	}
	s.Heal()
	s.SetNetwork(sim.DefaultNetwork)
	for _, id := range ids {
		s.Restart(id)
	}
	WaitAgreed(t, s, 300)
}
