package raft_test

import (
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strconv"
	"testing"

	"github.com/Easlkad/quorum/internal/sim"
	"github.com/Easlkad/quorum/raft"
)

// seeds returns the seeds a scenario runs with: QUORUM_SEED replays a single
// seed, QUORUM_SEEDS overrides the count, -short divides it by ten.
func seeds(t *testing.T, n int) []uint64 {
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

func fatal(t *testing.T, s *sim.Sim, format string, args ...any) {
	t.Helper()
	args = append([]any{s.Seed()}, args...)
	t.Fatalf("seed %d: "+format+"\n(replay with QUORUM_SEED=%d)\n%s", append(args, s.Seed(), s.Trace())...)
}

func check(t *testing.T, s *sim.Sim, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("%v\n(replay with QUORUM_SEED=%d)\n%s", err, s.Seed(), s.Trace())
	}
}

// waitStable runs until a quorum follows one leader and returns it.
func waitStable(t *testing.T, s *sim.Sim, ticks int) raft.ID {
	t.Helper()
	ok, err := s.RunUntil(ticks, func() bool { _, ok := s.StableLeader(); return ok })
	check(t, s, err)
	if !ok {
		fatal(t, s, "no stable leader within %d ticks", ticks)
	}
	l, _ := s.StableLeader()
	return l
}

// waitAgreed runs until every running node follows one leader and returns it.
func waitAgreed(t *testing.T, s *sim.Sim, ticks int) raft.ID {
	t.Helper()
	ok, err := s.RunUntil(ticks, func() bool { _, ok := s.AgreedLeader(); return ok })
	check(t, s, err)
	if !ok {
		fatal(t, s, "running nodes did not agree on a leader within %d ticks", ticks)
	}
	l, _ := s.AgreedLeader()
	return l
}

func term(s *sim.Sim, id raft.ID) uint64 {
	st, _ := s.Status(id)
	return st.Term
}

func sizes() []int { return []int{3, 5} }

func TestInitialElectionIsStable(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range seeds(t, 300) {
			s := sim.New(sim.Config{Seed: seed, Nodes: n})
			l := waitAgreed(t, s, 100)
			lt := term(s, l)
			// With a reliable network faster than the heartbeat nobody
			// should ever time out again.
			check(t, s, s.RunTicks(500))
			if got, ok := s.AgreedLeader(); !ok || got != l || term(s, l) != lt {
				fatal(t, s, "leader %d (term %d) did not hold; now %d/%t term %d", l, lt, got, ok, term(s, got))
			}
		}
	}
}

func TestLeaderCrashElectsNewLeader(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range seeds(t, 300) {
			s := sim.New(sim.Config{Seed: seed, Nodes: n})
			old := waitAgreed(t, s, 100)
			oldTerm := term(s, old)

			s.Crash(old)
			l := waitAgreed(t, s, 200)
			if l == old || term(s, l) <= oldTerm {
				fatal(t, s, "after crashing %d (term %d) leader is %d in term %d", old, oldTerm, l, term(s, l))
			}

			// The old leader comes back as a follower of the new one.
			s.Restart(old)
			if got := waitAgreed(t, s, 50); got != l {
				fatal(t, s, "restarted %d disturbed leader %d, now %d", old, l, got)
			}
			if st, _ := s.Status(old); st.State != raft.Follower || st.Lead != l {
				fatal(t, s, "restarted node %+v, want follower of %d", st, l)
			}
		}
	}
}

func TestMinorityCannotElect(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range seeds(t, 200) {
			s := sim.New(sim.Config{Seed: seed, Nodes: n})
			old := waitAgreed(t, s, 100)
			oldTerm := term(s, old)

			// Old leader plus as many followers as still leaves it a minority.
			ids := s.IDs()
			minority := []raft.ID{old}
			var majority []raft.ID
			for _, id := range ids {
				if id == old {
					continue
				}
				if len(minority) < (n-1)/2 {
					minority = append(minority, id)
				} else {
					majority = append(majority, id)
				}
			}
			s.Partition(minority, majority)

			l := waitStable(t, s, 200)
			if !slices.Contains(majority, l) || term(s, l) <= oldTerm {
				fatal(t, s, "stable leader %d (term %d) after partition, want one from %v above term %d", l, term(s, l), majority, oldTerm)
			}

			// However long it lasts, nobody in the minority wins a newer term.
			bad, err := s.RunUntil(300, func() bool {
				for _, id := range minority {
					if st, _ := s.Status(id); st.State == raft.Leader && st.Term > oldTerm {
						return true
					}
				}
				return false
			})
			check(t, s, err)
			if bad {
				fatal(t, s, "minority %v elected a leader", minority)
			}

			// After healing the whole cluster converges on one leader.
			s.Heal()
			waitAgreed(t, s, 300)
		}
	}
}

func TestNoLeaderWithoutQuorum(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range seeds(t, 100) {
			s := sim.New(sim.Config{Seed: seed, Nodes: n})
			old := waitAgreed(t, s, 100)
			// Crash the leader and enough followers to lose the quorum.
			crashed := []raft.ID{old}
			for _, id := range s.IDs() {
				if id != old && len(crashed) < n/2+1 {
					crashed = append(crashed, id)
				}
			}
			for _, id := range crashed {
				s.Crash(id)
			}
			bad, err := s.RunUntil(500, func() bool {
				for _, id := range s.IDs() {
					if st, alive := s.Status(id); alive && st.State == raft.Leader {
						return true
					}
				}
				return false
			})
			check(t, s, err)
			if bad {
				fatal(t, s, "a leader was elected with %v down", crashed)
			}
			// Bringing one back restores the quorum.
			s.Restart(crashed[len(crashed)-1])
			waitAgreed(t, s, 300)
		}
	}
}

// chaos runs a random schedule of crashes, restarts, partitions and network
// changes, all derived from the seed, while the simulator checks safety after
// every event. With proposeRate > 0 it also sends client proposals to whoever
// believes it leads. Afterwards it heals everything and requires a leader.
func chaos(t *testing.T, seed uint64, n, ticks int, proposeRate float64) *sim.Sim {
	t.Helper()
	s := sim.New(sim.Config{Seed: seed, Nodes: n, Network: sim.Network{MinDelay: 1, MaxDelay: 15, DropRate: 0.05, DupRate: 0.02}})
	r := rand.New(rand.NewPCG(seed, 7))
	ids := s.IDs()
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
		check(t, s, s.RunTicks(1))
		if proposeRate > 0 && r.Float64() < proposeRate {
			for _, id := range ids {
				if st, alive := s.Status(id); alive && st.State == raft.Leader {
					s.Propose(id, []byte(fmt.Sprintf("n%d@%d", id, s.Now())))
				}
			}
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
	waitAgreed(t, s, 300)
	return s
}

func TestElectionChaos(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range seeds(t, 300) {
			chaos(t, seed, n, 1000, 0)
		}
	}
}

func TestSimulationIsDeterministic(t *testing.T) {
	a := chaos(t, 42, 5, 500, 0.2).Fingerprint()
	b := chaos(t, 42, 5, 500, 0.2).Fingerprint()
	c := chaos(t, 43, 5, 500, 0.2).Fingerprint()
	if a != b {
		t.Fatalf("same seed, different runs: %x vs %x", a, b)
	}
	if a == c {
		t.Fatalf("different seeds produced the same run %x", a)
	}
}
