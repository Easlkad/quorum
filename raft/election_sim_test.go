package raft_test

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/Easlkad/quorum/internal/sim"
	"github.com/Easlkad/quorum/internal/simtest"
	"github.com/Easlkad/quorum/raft"
)

func term(s *sim.Sim, id raft.ID) uint64 {
	st, _ := s.Status(id)
	return st.Term
}

func sizes() []int { return []int{3, 5} }

func TestInitialElectionIsStable(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 300) {
			s := sim.New(sim.Config{Seed: seed, Nodes: n})
			l := simtest.WaitAgreed(t, s, 100)
			lt := term(s, l)
			// With a reliable network faster than the heartbeat nobody
			// should ever time out again.
			simtest.Check(t, s, s.RunTicks(500))
			if got, ok := s.AgreedLeader(); !ok || got != l || term(s, l) != lt {
				simtest.Fatal(t, s, "leader %d (term %d) did not hold; now %d/%t term %d", l, lt, got, ok, term(s, got))
			}
		}
	}
}

func TestLeaderCrashElectsNewLeader(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 300) {
			s := sim.New(sim.Config{Seed: seed, Nodes: n})
			old := simtest.WaitAgreed(t, s, 100)
			oldTerm := term(s, old)

			s.Crash(old)
			l := simtest.WaitAgreed(t, s, 200)
			if l == old || term(s, l) <= oldTerm {
				simtest.Fatal(t, s, "after crashing %d (term %d) leader is %d in term %d", old, oldTerm, l, term(s, l))
			}

			// The old leader comes back as a follower of the new one.
			s.Restart(old)
			if got := simtest.WaitAgreed(t, s, 50); got != l {
				simtest.Fatal(t, s, "restarted %d disturbed leader %d, now %d", old, l, got)
			}
			if st, _ := s.Status(old); st.State != raft.Follower || st.Lead != l {
				simtest.Fatal(t, s, "restarted node %+v, want follower of %d", st, l)
			}
		}
	}
}

func TestMinorityCannotElect(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 200) {
			s := sim.New(sim.Config{Seed: seed, Nodes: n})
			old := simtest.WaitAgreed(t, s, 100)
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

			l := simtest.WaitStable(t, s, 200)
			if !slices.Contains(majority, l) || term(s, l) <= oldTerm {
				simtest.Fatal(t, s, "stable leader %d (term %d) after partition, want one from %v above term %d", l, term(s, l), majority, oldTerm)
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
			simtest.Check(t, s, err)
			if bad {
				simtest.Fatal(t, s, "minority %v elected a leader", minority)
			}

			// After healing the whole cluster converges on one leader.
			s.Heal()
			simtest.WaitAgreed(t, s, 300)
		}
	}
}

func TestNoLeaderWithoutQuorum(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 100) {
			s := sim.New(sim.Config{Seed: seed, Nodes: n})
			old := simtest.WaitAgreed(t, s, 100)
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
			simtest.Check(t, s, err)
			if bad {
				simtest.Fatal(t, s, "a leader was elected with %v down", crashed)
			}
			// Bringing one back restores the quorum.
			s.Restart(crashed[len(crashed)-1])
			simtest.WaitAgreed(t, s, 300)
		}
	}
}

// chaos runs simtest.Chaos on a fresh cluster of n nodes. With proposeRate
// > 0 it also sends client proposals to whoever believes it leads.
func chaos(t *testing.T, seed uint64, n, ticks int, proposeRate float64) *sim.Sim {
	t.Helper()
	return chaosWith(t, sim.Config{Seed: seed, Nodes: n}, ticks, proposeRate)
}

// chaosWith is chaos on a cluster built from cfg, on the chaos network.
func chaosWith(t *testing.T, cfg sim.Config, ticks int, proposeRate float64) *sim.Sim {
	t.Helper()
	cfg.Network = simtest.ChaosNetwork
	s := sim.New(cfg)
	r := rand.New(rand.NewPCG(cfg.Seed, 7))
	var each func()
	if proposeRate > 0 {
		each = func() {
			if r.Float64() >= proposeRate {
				return
			}
			for _, id := range s.IDs() {
				if st, alive := s.Status(id); alive && st.State == raft.Leader {
					s.Propose(id, []byte(fmt.Sprintf("n%d@%d", id, s.Now())))
				}
			}
		}
	}
	simtest.Chaos(t, s, r, ticks, each)
	return s
}

func TestElectionChaos(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 300) {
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
