package storage_test

import (
	"maps"
	"math/rand/v2"
	"testing"

	"github.com/Easlkad/quorum/internal/lincheck"
	"github.com/Easlkad/quorum/internal/sim"
	"github.com/Easlkad/quorum/internal/simtest"
)

// The simulator persists every Ready to real storage as well as to its own
// model of a disk, and boots every restarted node from what the storage reads
// back, which must equal the model. Chaos with clients and frequent
// compaction exercises truncation, snapshots from the leader and restarts
// right after a compaction.
func TestSimulationWithStorage(t *testing.T) {
	for _, n := range []int{3, 5} {
		for _, seed := range simtest.Seeds(t, 15) {
			s := sim.New(sim.Config{Seed: seed, Nodes: n, Clients: 5, SnapshotEvery: 7,
				Network: simtest.ChaosNetwork, StorageDir: t.TempDir()})
			simtest.Chaos(t, s, rand.New(rand.NewPCG(seed, 7)), 1000, nil)
			s.StopClients()
			simtest.Wait(t, s, 500, "client operations still outstanding", s.ClientsIdle)
			simtest.Wait(t, s, 300, "cluster did not converge", s.Converged)
			if h := s.History(); !ok(lincheck.Check(lincheck.KV, h)) {
				simtest.Fatal(t, s, "history of %d operations is not linearizable", len(h))
			}
			// Restart every node once more from storage alone.
			for _, id := range s.IDs() {
				s.Crash(id)
				s.Restart(id)
			}
			simtest.Wait(t, s, 300, "cluster did not converge after restarting from storage", s.Converged)
			want := s.Store(1).Data()
			for _, id := range s.IDs() {
				if got := s.Store(id).Data(); !maps.Equal(got, want) {
					simtest.Fatal(t, s, "node %d holds %v, node 1 %v", id, got, want)
				}
			}
			s.Close()
		}
	}
}

func ok(ok bool, _ []lincheck.KVOp) bool { return ok }
