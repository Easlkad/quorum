package raft_test

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/Easlkad/quorum/internal/sim"
	"github.com/Easlkad/quorum/internal/simtest"
	"github.com/Easlkad/quorum/raft"
)

// waitConverged runs until every node runs, holds the same log and has
// applied all of it.
func waitConverged(t *testing.T, s *sim.Sim, ticks int) {
	t.Helper()
	ok, err := s.RunUntil(ticks, s.Converged)
	simtest.Check(t, s, err)
	if !ok {
		simtest.Fatal(t, s, "cluster did not converge within %d ticks", ticks)
	}
}

// waitCommitted runs until some node has applied every value in want.
func waitCommitted(t *testing.T, s *sim.Sim, ticks int, want []string) {
	t.Helper()
	ok, err := s.RunUntil(ticks, func() bool {
		got := committedValues(s)
		for _, v := range want {
			if !slices.Contains(got, v) {
				return false
			}
		}
		return true
	})
	simtest.Check(t, s, err)
	if !ok {
		simtest.Fatal(t, s, "%v not committed within %d ticks; committed %v", want, ticks, committedValues(s))
	}
}

// propose sends data to l, which must accept it as leader.
func propose(t *testing.T, s *sim.Sim, l raft.ID, data string) {
	t.Helper()
	if _, _, err := s.Propose(l, []byte(data)); err != nil {
		simtest.Fatal(t, s, "propose %q to %d: %v", data, l, err)
	}
}

// committedValues lists the client data applied so far, in log order,
// leaving out leader no-ops.
func committedValues(s *sim.Sim) []string {
	var vs []string
	for _, e := range s.Committed() {
		if len(e.Data) > 0 {
			vs = append(vs, string(e.Data))
		}
	}
	return vs
}

func values(prefix string, n int) []string {
	vs := make([]string, n)
	for i := range vs {
		vs[i] = fmt.Sprintf("%s%d", prefix, i)
	}
	return vs
}

// wantCommitted fails unless the committed client data is exactly want.
func wantCommitted(t *testing.T, s *sim.Sim, want []string) {
	t.Helper()
	if got := committedValues(s); !slices.Equal(got, want) {
		simtest.Fatal(t, s, "committed %v, want %v", got, want)
	}
}

func TestReplication(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 200) {
			s := sim.New(sim.Config{Seed: seed, Nodes: n})
			l := simtest.WaitAgreed(t, s, 100)
			want := values("v", 30)
			for i, v := range want {
				propose(t, s, l, v)
				if i%3 == 2 { // some in bursts, some spread out
					simtest.Check(t, s, s.RunTicks(1))
				}
			}
			waitConverged(t, s, 200)
			wantCommitted(t, s, want)
		}
	}
}

func TestFollowerCatchesUp(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 200) {
			s := sim.New(sim.Config{Seed: seed, Nodes: n})
			l := simtest.WaitAgreed(t, s, 100)
			// Take down as many followers as the quorum can spare.
			var down []raft.ID
			for _, id := range s.IDs() {
				if id != l && len(down) < (n-1)/2 {
					s.Crash(id)
					down = append(down, id)
				}
			}
			want := values("v", 40)
			for _, v := range want {
				propose(t, s, l, v)
				simtest.Check(t, s, s.RunTicks(1))
			}
			waitCommitted(t, s, 100, want)
			// They come back far behind and catch up in batches.
			for _, id := range down {
				s.Restart(id)
			}
			waitConverged(t, s, 300)
			wantCommitted(t, s, want)
		}
	}
}

func TestLeaderCrashKeepsCommitted(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 200) {
			s := sim.New(sim.Config{Seed: seed, Nodes: n})
			old := simtest.WaitAgreed(t, s, 100)
			before, after := values("a", 10), values("b", 10)
			for _, v := range before {
				propose(t, s, old, v)
			}
			waitCommitted(t, s, 100, before)

			s.Crash(old)
			l := simtest.WaitAgreed(t, s, 200)
			for _, v := range after {
				propose(t, s, l, v)
			}
			s.Restart(old)
			waitConverged(t, s, 300)
			wantCommitted(t, s, append(before, after...))
		}
	}
}

func TestPartitionedLeaderLosesUncommitted(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 200) {
			s := sim.New(sim.Config{Seed: seed, Nodes: n})
			old := simtest.WaitAgreed(t, s, 100)
			kept := values("kept", 5)
			for _, v := range kept[:2] {
				propose(t, s, old, v)
			}
			waitConverged(t, s, 100)

			// The old leader ends up in a minority and keeps accepting
			// proposals it can never commit.
			minority := []raft.ID{old}
			var majority []raft.ID
			for _, id := range s.IDs() {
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
			for _, v := range values("lost", 5) {
				propose(t, s, old, v)
			}
			l := simtest.WaitStable(t, s, 200)
			for _, v := range kept[2:] {
				propose(t, s, l, v)
			}
			waitCommitted(t, s, 100, kept)

			// Healing makes the minority drop its divergent entries.
			s.Heal()
			waitConverged(t, s, 300)
			wantCommitted(t, s, kept)
			for _, e := range s.Log(old) {
				if strings.HasPrefix(string(e.Data), "lost") {
					simtest.Fatal(t, s, "old leader %d still holds %q", old, e.Data)
				}
			}
		}
	}
}

// TestFigure8 hunts for the schedule of Figure 8: leaders come and go right
// after proposing, so entries from older terms sit on some logs but not
// others and keep being resent by later leaders. Sending one entry per
// message lets an old-term entry be acknowledged without the new leader's
// no-op, which is exactly when counting replicas of it would be wrong.
func TestFigure8(t *testing.T) {
	for _, seed := range simtest.Seeds(t, 200) {
		s := sim.New(sim.Config{Seed: seed, Nodes: 5, MaxAppendEntries: 1,
			Network: sim.Network{MinDelay: 1, MaxDelay: 15, DropRate: 0.02}})
		r := rand.New(rand.NewPCG(seed, 8))
		ids := s.IDs()
		for i := range 300 {
			for _, id := range ids {
				if st, alive := s.Status(id); alive && st.State == raft.Leader {
					s.Propose(id, []byte(fmt.Sprintf("v%d", i)))
				}
			}
			// Mostly short pauses, so a leader often dies mid-replication.
			steps := 1 + r.IntN(30)
			if r.IntN(10) == 0 {
				steps = 1 + r.IntN(300)
			}
			for range steps {
				simtest.Check(t, s, s.Step())
			}
			if l, ok := s.StableLeader(); ok && r.IntN(2) == 0 {
				s.Crash(l)
			}
			alive := 0
			for _, id := range ids {
				if s.Alive(id) {
					alive++
				}
			}
			if alive < 3 {
				var down []raft.ID
				for _, id := range ids {
					if !s.Alive(id) {
						down = append(down, id)
					}
				}
				s.Restart(down[r.IntN(len(down))])
			}
		}
		for _, id := range ids {
			s.Restart(id)
		}
		simtest.WaitAgreed(t, s, 300)
		waitConverged(t, s, 300)
	}
}

func TestReplicationChaos(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 300) {
			checkAfterChaos(t, chaos(t, seed, n, 1000, 0.2))
		}
	}
}

// checkAfterChaos waits for the healed cluster to converge, checks that no
// proposal committed twice and that a new one still commits.
func checkAfterChaos(t *testing.T, s *sim.Sim) {
	t.Helper()
	waitConverged(t, s, 300)
	// Every proposal is unique, so none may commit twice.
	got := committedValues(s)
	seen := map[string]bool{}
	for _, v := range got {
		if seen[v] {
			simtest.Fatal(t, s, "%q committed twice", v)
		}
		seen[v] = true
	}
	// The healed cluster still makes progress.
	l, _ := s.AgreedLeader()
	propose(t, s, l, "final")
	waitConverged(t, s, 100)
	if c := committedValues(s); len(c) == 0 || c[len(c)-1] != "final" {
		simtest.Fatal(t, s, "final proposal not committed last: %v", c[max(0, len(c)-3):])
	}
}
