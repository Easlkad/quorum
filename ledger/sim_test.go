package ledger_test

import (
	"bytes"
	"math/rand/v2"
	"testing"

	"github.com/Easlkad/quorum/internal/lincheck"
	"github.com/Easlkad/quorum/internal/sim"
	"github.com/Easlkad/quorum/internal/simtest"
	"github.com/Easlkad/quorum/ledger"
)

// model is the ledger's sequential specification: the ledger itself, its
// state carried as a snapshot. Checking a replicated run against it catches
// a write applied twice or lost and a read served from stale state.
var model = lincheck.Model[string, sim.Call, []byte]{
	Init: func() string { return string(ledger.NewStore().Snapshot()) },
	Step: func(state string, op sim.ClientOp) (bool, string) {
		s := ledger.NewStore()
		if err := s.Restore([]byte(state)); err != nil {
			panic(err)
		}
		if op.Input.Read {
			return op.Pending || bytes.Equal(s.Read(op.Input.Cmd), op.Output), state
		}
		res, err := s.Apply(op.Input.Cmd)
		if err != nil {
			return false, state
		}
		return op.Pending || bytes.Equal(res, op.Output), string(s.Snapshot())
	},
}

func newSim(cfg sim.Config) *sim.Sim {
	cfg.Clients, cfg.Workload = 5, NewGen()
	return sim.New(cfg)
}

// check verifies the invariants on every running replica.
func check(t *testing.T, s *sim.Sim) {
	t.Helper()
	for _, id := range s.IDs() {
		if m := s.Machine(id); m != nil {
			if err := m.(*ledger.Store).Check(); err != nil {
				simtest.Fatal(t, s, "node %d: %v", id, err)
			}
		}
	}
}

// run runs for the given ticks, checking the invariants after each.
func run(t *testing.T, s *sim.Sim, ticks int) {
	t.Helper()
	for range ticks {
		simtest.Check(t, s, s.RunTicks(1))
		check(t, s)
	}
}

// finish lets every outstanding operation complete, waits for the cluster
// to converge and checks that the history is linearizable and that every
// replica holds the same ledger. It returns the number of operations and
// of writes that succeeded.
func finish(t *testing.T, s *sim.Sim) (ops, ok int) {
	t.Helper()
	s.StopClients()
	simtest.Wait(t, s, 500, "client operations still outstanding", s.ClientsIdle)
	simtest.Wait(t, s, 300, "cluster did not converge", s.Converged)
	check(t, s)

	h := s.Ops()
	if good, bad := lincheck.Check(model, h); !good {
		simtest.Fatal(t, s, "history of %d operations is not linearizable (%d in the failing part)", len(h), len(bad))
	}
	want := s.Machine(1).Snapshot()
	for _, id := range s.IDs() {
		if !bytes.Equal(s.Machine(id).Snapshot(), want) {
			simtest.Fatal(t, s, "node %d holds a different ledger than node 1", id)
		}
	}
	for _, op := range h {
		if !op.Input.Read && ledger.Succeeded(ledger.DecodeCodes(op.Output)) {
			ok++
		}
	}
	return len(h), ok
}

func sizes() []int { return []int{3, 5} }

func TestLedgerLinearizable(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 50) {
			s := newSim(sim.Config{Seed: seed, Nodes: n})
			run(t, s, 300)
			if ops, ok := finish(t, s); ops < 150 || ok < 10 {
				simtest.Fatal(t, s, "only %d operations, %d successful writes, in 300 ticks", ops, ok)
			}
		}
	}
}

// Crashes, restarts, partitions and a lossy network, with frequent
// compaction in half the runs: replicas restart from snapshots and catch
// up from the leader's.
func TestLedgerChaos(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 100) {
			every := 0
			if seed%2 == 0 {
				every = 10
			}
			s := newSim(sim.Config{Seed: seed, Nodes: n, SnapshotEvery: every, Network: simtest.ChaosNetwork})
			simtest.Chaos(t, s, rand.New(rand.NewPCG(seed, 7)), 1000, func() { check(t, s) })
			finish(t, s)
		}
	}
}

// Heavy duplication and loss make clients resend and the network replay
// requests; each batch must still take effect once.
func TestLedgerDuplicates(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 50) {
			s := newSim(sim.Config{Seed: seed, Nodes: n, ClientTimeout: 3,
				Network: sim.Network{MinDelay: 1, MaxDelay: 25, DropRate: 0.1, DupRate: 0.3}})
			run(t, s, 500)
			s.SetNetwork(sim.DefaultNetwork)
			finish(t, s)
		}
	}
}

// The leader is cut off from the other nodes but not from the clients, again
// and again, while slow messages arrive long after the cut: a balance it
// served without confirming its leadership would be stale.
func TestLedgerDeposedLeader(t *testing.T) {
	for _, n := range sizes() {
		for _, seed := range simtest.Seeds(t, 50) {
			s := newSim(sim.Config{Seed: seed, Nodes: n, ClientTimeout: 5,
				Network: sim.Network{MinDelay: 1, MaxDelay: 10, SlowRate: 0.05, SlowDelay: 400}})
			for range 5 {
				l := simtest.WaitStable(t, s, 200)
				run(t, s, 30)
				s.Isolate(l)
				simtest.WaitStable(t, s, 200)
				run(t, s, 40)
				s.Heal()
			}
			finish(t, s)
		}
	}
}

func TestLedgerSimulationIsDeterministic(t *testing.T) {
	fingerprint := func(seed uint64) uint64 {
		s := newSim(sim.Config{Seed: seed, Nodes: 5, SnapshotEvery: 10, Network: simtest.ChaosNetwork})
		simtest.Chaos(t, s, rand.New(rand.NewPCG(seed, 7)), 500, nil)
		return s.Fingerprint()
	}
	if a, b := fingerprint(42), fingerprint(42); a != b {
		t.Fatalf("same seed, different runs: %x vs %x", a, b)
	}
}
