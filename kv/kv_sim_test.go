package kv_test

import (
	"maps"
	"math/rand/v2"
	"testing"

	"github.com/Easlkad/quorum/internal/lincheck"
	"github.com/Easlkad/quorum/internal/sim"
	"github.com/Easlkad/quorum/internal/simtest"
	"github.com/Easlkad/quorum/raft"
)

func sizes() []int { return []int{3, 5} }

// finish lets every outstanding operation complete, waits for the cluster to
// converge and checks that the history is linearizable and every replica
// holds the same data. It returns the number of completed operations.
func finish(t *testing.T, s *sim.Sim) int {
	t.Helper()
	s.StopClients()
	simtest.Wait(t, s, 500, "client operations still outstanding", s.ClientsIdle)
	simtest.Wait(t, s, 300, "cluster did not converge", s.Converged)

	h := s.History()
	if ok, bad := lincheck.Check(lincheck.KV, h); !ok {
		simtest.Fatal(t, s, "history of %d operations is not linearizable; key %s:\n%s",
			len(h), bad[0].Input.Key, lincheck.Describe(bad))
	}
	var want map[string]string
	for _, id := range s.IDs() {
		got := s.Store(id).Data()
		if want == nil {
			want = got
		} else if !maps.Equal(got, want) {
			simtest.Fatal(t, s, "node %d holds %v, node 1 %v", id, got, want)
		}
	}
	return len(h)
}

func TestKVLinearizable(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 100) {
			s := sim.New(sim.Config{Seed: seed, Nodes: n, Clients: 5})
			simtest.Check(t, s, s.RunTicks(300))
			if ops := finish(t, s); ops < 200 {
				simtest.Fatal(t, s, "only %d operations in 300 ticks", ops)
			}
		}
	}
}

// TestKVDeposedLeader cuts the leader off from the other nodes but not from
// the clients, again and again. Until it learns of the new term it still
// believes it leads, so a read it served without confirming its leadership
// would miss the writes the new leader has completed meanwhile. Some
// messages are slow, so acknowledgements sent before the cut keep arriving
// after it, and must not confirm reads that came in later.
func TestKVDeposedLeader(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 100) {
			s := sim.New(sim.Config{Seed: seed, Nodes: n, Clients: 5, ClientTimeout: 5,
				Network: sim.Network{MinDelay: 1, MaxDelay: 10, SlowRate: 0.05, SlowDelay: 400}})
			for range 5 {
				l := simtest.WaitStable(t, s, 200)
				simtest.Check(t, s, s.RunTicks(30))
				s.Isolate(l)
				simtest.WaitStable(t, s, 200)
				simtest.Check(t, s, s.RunTicks(40))
				s.Heal()
			}
			finish(t, s)
		}
	}
}

func TestKVChaos(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 200) {
			s := sim.New(sim.Config{Seed: seed, Nodes: n, Clients: 5, Network: simtest.ChaosNetwork})
			simtest.Chaos(t, s, rand.New(rand.NewPCG(seed, 7)), 1000, nil)
			finish(t, s)
		}
	}
}

// Heavy duplication and loss make clients resend and the network replay
// requests; each write must still take effect once.
func TestKVDuplicates(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 100) {
			s := sim.New(sim.Config{Seed: seed, Nodes: n, Clients: 5, ClientTimeout: 3,
				Network: sim.Network{MinDelay: 1, MaxDelay: 25, DropRate: 0.1, DupRate: 0.3}})
			simtest.Check(t, s, s.RunTicks(500))
			s.SetNetwork(sim.DefaultNetwork)
			finish(t, s)
		}
	}
}

// A lossy network deposes leaders without any partition, and some messages
// arrive long after an election: an old acknowledgement reaching a deposed
// leader must not confirm a read that came in after it was sent.
func TestKVSlowMessages(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 100) {
			s := sim.New(sim.Config{Seed: seed, Nodes: n, Clients: 5, ClientTimeout: 5,
				Network: sim.Network{MinDelay: 1, MaxDelay: 10, DropRate: 0.25, SlowRate: 0.1, SlowDelay: 400}})
			simtest.Check(t, s, s.RunTicks(1000))
			s.SetNetwork(sim.DefaultNetwork)
			finish(t, s)
		}
	}
}

func TestKVSimulationIsDeterministic(t *testing.T) {
	run := func(seed uint64) uint64 {
		s := sim.New(sim.Config{Seed: seed, Nodes: 5, Clients: 5, SnapshotEvery: 10, Network: simtest.ChaosNetwork})
		simtest.Chaos(t, s, rand.New(rand.NewPCG(seed, 7)), 500, nil)
		return s.Fingerprint()
	}
	if a, b := run(42), run(42); a != b {
		t.Fatalf("same seed, different runs: %x vs %x", a, b)
	}
}

// Chaos with frequent compaction: nodes restart from their snapshots, and
// those that fell behind catch up from the leader's.
func TestKVSnapshotChaos(t *testing.T) {
	installs := 0
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 200) {
			s := sim.New(sim.Config{Seed: seed, Nodes: n, Clients: 5, SnapshotEvery: 10, Network: simtest.ChaosNetwork})
			simtest.Chaos(t, s, rand.New(rand.NewPCG(seed, 7)), 1000, nil)
			finish(t, s)
			installs += s.Installs()
		}
	}
	if installs == 0 {
		t.Fatal("no run installed a snapshot")
	}
}

// A follower cut off while clients keep writing comes back behind the
// leader's snapshot and must take it, sessions included.
func TestKVSnapshotLaggingFollower(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 100) {
			s := sim.New(sim.Config{Seed: seed, Nodes: n, Clients: 5, SnapshotEvery: 10})
			l := simtest.WaitStable(t, s, 200)
			f := raft.ID(int(l)%n + 1)
			s.Isolate(f)
			simtest.Check(t, s, s.RunTicks(300))
			installs := s.Installs()
			s.Heal()
			finish(t, s)
			if s.Installs() == installs {
				simtest.Fatal(t, s, "follower %d caught up without a snapshot", f)
			}
		}
	}
}
