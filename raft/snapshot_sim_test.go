package raft_test

import (
	"testing"

	"github.com/Easlkad/quorum/internal/sim"
	"github.com/Easlkad/quorum/internal/simtest"
	"github.com/Easlkad/quorum/raft"
)

// A follower that was down while the leader compacted past its log can only
// catch up from the snapshot.
func TestSnapshotCatchUp(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 100) {
			s := sim.New(sim.Config{Seed: seed, Nodes: n, SnapshotEvery: 5})
			l := simtest.WaitStable(t, s, 200)
			f := raft.ID(int(l)%n + 1)
			s.Crash(f)
			st, _ := s.Status(f)
			vs := values("v", 30)
			for _, v := range vs {
				propose(t, s, l, v)
				simtest.Check(t, s, s.RunTicks(1))
			}
			waitCommitted(t, s, 200, vs)
			simtest.Wait(t, s, 50, "leader did not compact past the follower", func() bool {
				return s.Snapshot(l).Index > st.LastIndex
			})
			installs := s.Installs()
			s.Restart(f)
			waitConverged(t, s, 300)
			if s.Installs() == installs {
				simtest.Fatal(t, s, "follower %d caught up without a snapshot", f)
			}
			wantCommitted(t, s, vs)
		}
	}
}

// With regular compaction no node keeps more than a snapshot interval of
// applied log.
func TestSnapshotBoundsLog(t *testing.T) {
	const every = 10
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 50) {
			s := sim.New(sim.Config{Seed: seed, Nodes: n, SnapshotEvery: every})
			l := simtest.WaitStable(t, s, 200)
			vs := values("v", 100)
			for _, v := range vs {
				propose(t, s, l, v)
				simtest.Check(t, s, s.RunTicks(1))
			}
			waitCommitted(t, s, 200, vs)
			waitConverged(t, s, 200)
			simtest.Check(t, s, s.RunTicks(5)) // let pending compactions persist
			for _, id := range s.IDs() {
				if log := s.Log(id); len(log) > every || s.Snapshot(id).Index == 0 {
					simtest.Fatal(t, s, "node %d keeps %d entries after snapshot %d", id, len(log), s.Snapshot(id).Index)
				}
			}
			wantCommitted(t, s, vs)
		}
	}
}

// Chaos with frequent compaction: crashed and partitioned nodes keep coming
// back behind the leader's snapshot.
func TestSnapshotChaos(t *testing.T) {
	installs := 0
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 300) {
			s := chaosWith(t, sim.Config{Seed: seed, Nodes: n, SnapshotEvery: 3}, 1000, 0.3)
			checkAfterChaos(t, s)
			installs += s.Installs()
		}
	}
	if installs == 0 {
		t.Fatal("no run installed a snapshot")
	}
}
