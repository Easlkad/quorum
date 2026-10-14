# quorum

A Raft key-value store written from the paper (Ongaro & Ousterhout, *In Search
of an Understandable Consensus Algorithm*), without a Raft library, and tested
with a deterministic simulation.

**Status:** leader election. Log replication, persistence of the log, the KV
state machine, snapshots and the network transport come next.

## Layout

- `raft/` — the consensus core. A `Node` is a pure state machine: `Tick()`
  advances its logical clock, `Step(msg)` feeds it a message, and `Ready()`
  returns the state to persist and the messages to send, in that order. No
  goroutines, clocks or sockets, so the same code runs in the simulator and
  behind a real transport.
- `internal/sim/` — a simulated cluster: a seeded random source drives election
  timeouts, message delays, drops, duplicates and tick phases; tests inject
  crashes, restarts and partitions. After every event it checks:
  - at most one leader per term (election safety),
  - every leader has a quorum of *persisted* votes for its term,
  - no node votes for two candidates in one term, even across restarts,
  - a node's persisted term never goes back.

## Tests

```sh
go test ./...                                  # all scenarios, 100–300 seeds each
QUORUM_SEEDS=3000 go test -run Chaos ./raft/   # more seeds
QUORUM_SEED=94 go test -run Chaos -v ./raft/   # replay one seed
```

A failure prints the seed and the last few hundred events of the run.
Scenarios, each on 3- and 5-node clusters: initial election stays stable, a
crashed leader is replaced and the restarted one rejoins as a follower, a
minority partition never elects a leader while the majority does, no leader
without a quorum of live nodes, and a random chaos schedule (crashes,
restarts, partitions, lossy/duplicating/reordering network) after which the
healed cluster must agree on a leader.
