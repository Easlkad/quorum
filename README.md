# quorum

A Raft key-value store written from the paper (Ongaro & Ousterhout, *In Search
of an Understandable Consensus Algorithm*), without a Raft library, and tested
with a deterministic simulation.

**Status:** leader election, log replication and crash recovery from a
persisted log. The KV state machine, snapshots and the network transport come
next.

## Layout

- `raft/` — the consensus core. A `Node` is a pure state machine: `Tick()`
  advances its logical clock, `Step(msg)` feeds it a message, `Propose(data)`
  appends a client command on the leader, and `Ready()` returns what to do
  next, in order: the term/vote and log entries to persist, the messages to
  send, and the committed entries to apply. A restarted node is rebuilt from
  its persisted term, vote and log. No goroutines, clocks or sockets, so the
  same code runs in the simulator and behind a real transport.
- `internal/sim/` — a simulated cluster: a seeded random source drives election
  timeouts, message delays, drops, duplicates and tick phases; tests inject
  crashes, restarts, partitions and client proposals. After every event it
  checks:
  - at most one leader per term, each with a quorum of *persisted* votes,
  - no node votes for two candidates in one term, even across restarts,
  - a node's persisted term never goes back,
  - log matching: an (index, term) always names the same entry with the same
    predecessor, so logs that share an entry share everything before it,
  - a leader commits an entry only once a quorum has it on disk,
  - a leader never rewrites its own log, and no node ever overwrites an entry
    that has been applied anywhere,
  - leader completeness: a new leader already holds every applied entry,
  - state machine safety: nodes apply persisted entries in order, and no two
    nodes ever apply different entries at the same index.

A node panic inside the simulation is reported like an invariant violation,
with the seed and trace.

## Replication in brief

- A new leader appends a no-op from its term, so entries left over from
  earlier terms commit beneath it (§5.4.2, Figure 8).
- Commit counts replicas only for entries of the leader's current term.
- A follower rejects an append whose previous entry it lacks and says where to
  look next (its conflicting term and that term's first index), so the leader
  skips a whole term per round trip instead of one entry.
- Replication is stop-and-wait per follower, in batches of at most
  `MaxAppendEntries`; heartbeats resend whatever is still unacknowledged.

## Tests

```sh
go test ./...                                  # all scenarios, 100–300 seeds each
QUORUM_SEEDS=3000 go test -run Chaos ./raft/   # more seeds
QUORUM_SEED=94 go test -run Chaos -v ./raft/   # replay one seed
```

A failure prints the seed and the last few hundred events of the run.
Scenarios, on 3- and 5-node clusters:

- **election:** the initial leader stays stable, a crashed leader is replaced
  and rejoins as a follower, a minority partition never elects a leader, and
  there is no leader without a quorum of live nodes.
- **replication:** proposals reach every node in order, followers that were
  down catch up in batches, committed entries survive a leader crash, a
  leader cut off in a minority loses its uncommitted entries when the
  partition heals.
- **Figure 8:** five nodes, one entry per message, leaders crashing right after
  proposing — the schedule under which committing an old-term entry by
  counting replicas loses data.
- **chaos:** a random schedule of crashes, restarts, partitions and a lossy,
  duplicating, reordering network, with client proposals throughout; once
  healed, every log must converge and a new proposal must commit.

Deliberately broken versions of the core (commit rule, quorum size,
consistency check, truncation, election restriction, restore, no-op, hint
handling and others) were each caught by the tests.
