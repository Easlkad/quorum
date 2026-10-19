# quorum

A Raft key-value store written from the paper (Ongaro & Ousterhout, *In Search
of an Understandable Consensus Algorithm*), without a Raft library, and tested
with a deterministic simulation.

**Status:** leader election, log replication, crash recovery from a persisted
log, log compaction with snapshots and InstallSnapshot, and a key-value
store with exactly-once writes and linearizable reads, checked for
linearizability under faults. Nodes run as real processes that talk over
HTTP and keep their state in a write-ahead log on disk, and a demo page
lets visitors kill the leader and watch the cluster recover. The same
cluster also replicates a double-entry ledger, the one behind settle.

## Layout

- `raft/` — the consensus core. A `Node` is a pure state machine: `Tick()`
  advances its logical clock, `Step(msg)` feeds it a message, `Propose(data)`
  appends a client command on the leader, `ReadIndex(ctx)` asks it to confirm
  a read, `Compact(index, data)` replaces the log up to index with a snapshot,
  and `Ready()` returns what to do next, in order: the snapshot, term/vote and
  log entries to persist, the messages to send, the snapshot and committed
  entries to apply and the confirmed reads. A restarted node is rebuilt from
  its persisted snapshot, term, vote and log. No goroutines, clocks or sockets, so the same
  code runs in the simulator and behind a real transport.
- `rsm/` — replication for any deterministic state machine that speaks
  bytes: a `Server` turns client requests into proposals and ReadIndex reads
  and settles them as the node's `Ready` comes back, a `Store` keeps per
  client the result of its latest write so retries take effect once, and the
  state is snapshotted every N applied entries.
- `kv/` — the key-value store (`GET`, `PUT`, `DELETE`), one such machine.
- `ledger/` — a double-entry ledger, another: accounts with optional
  no-overdraft limits, one-step and pending transfers that are later posted
  or voided, atomic batches, idempotency by client-chosen IDs, and a check
  of its invariants (debits equal credits, no limit broken, pending amounts
  match open transfers). Its simulation tests run chaos against it with the
  same linearizability checker, using the ledger itself as the model.
- `storage/` — durable state on disk: an append-only write-ahead log of
  checksummed records (term and vote, log entries) synced once per `Ready`,
  and the latest snapshot in a file of its own, replaced atomically (temporary
  file, sync, rename), after which the log is rewritten to hold only what
  follows. On open it cuts off a torn tail, finishes a compaction that a crash
  interrupted between the two renames, and refuses anything else that is
  damaged.
- `cluster/` — a real cluster member: one goroutine owns the `Node` and its
  `rsm.Server` (the key-value store, or with `-service ledger` the ledger,
  behind `POST /rsm`) and drives them from a ticker, from peers' messages and
  from client requests, persisting each `Ready` before its messages leave.
  Peers exchange one-way messages, batched and gob-encoded, over HTTP with a
  shared token; a slow or dead peer never blocks the loop, its messages are
  dropped like any lost packet. Clients use JSON over HTTP; the `Client` keeps
  a session, follows leader hints and resends a timed-out operation under the
  same number.
- `cmd/quorum/` — the node binary. `quorum supervise` runs a node as a child
  process, restarts it whenever it exits and serves an admin API that kills
  it with SIGKILL; the node stays down for a few seconds, then comes back
  from its disk. A node can also be cut off from its peers for a while: it
  drops every message to and from them but still answers clients.
- `internal/demo/`, `cmd/quorumdemo/` — the public demo page. It polls every
  node and supervisor four times a second and shows the cluster as a
  drawing with every message the nodes send each other in flight, each
  replica's copy of the data and a log of what happened. Visitors read and
  write six fixed keys, and kill or cut off a node; those two buttons are
  shared by everyone and rest 30 s after each use. `scripts/dev.sh` runs it
  all locally on http://localhost:8086.
- `internal/sim/` — a simulated cluster: a seeded random source drives election
  timeouts, message delays (with a tail of very slow messages), drops,
  duplicates and tick phases; tests inject crashes, restarts and partitions.
  Optional key-value clients send requests over the same network and record
  a history of every operation. After every event it checks:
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
    nodes ever apply different entries at the same index,
  - snapshots only move forward, cover committed entries only, and every
    snapshot taken at an index holds the same data (without clients: a digest
    of exactly the committed entries up to it); entries a snapshot drops past
    its index were never applied.
- `internal/lincheck/` — a linearizability checker (Wing & Gong search with
  Lowe's memoization, as in Porcupine), checking a key-value history one key
  at a time. It is tested against a brute-force search over 20,000 random
  small histories.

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

## Key-value store in brief

- **Writes** go through the log. The leader proposes the command and answers
  when the entry at that index is applied. If the entry there has another
  term, another leader's entry replaced it, and the client is told to retry.
- **Exactly once:** a client numbers its operations and resends one under the
  same number until it gets an answer. The state machine keeps each client's
  latest write and its result (§6.3 of the Raft dissertation), so a write
  that lands in the log twice takes effect once and both copies get the
  first answer.
- **Reads** skip the log with ReadIndex (§6.4). The leader waits until it has
  committed an entry of its own term, then needs a quorum to answer an
  AppendEntries sent *after* the read came in. Every AppendEntries carries a
  read round and the answers echo it, so an answer to an older message
  confirms nothing. A deposed leader that still thinks it leads can't get
  that quorum, so it never serves a stale read.

## Snapshots in brief

- The application decides when to compact: the key-value server calls
  `Node.Compact` with the store's encoding every N applied entries. The
  encoding is canonical (sorted keys and clients), so replicas in the same
  state produce the same bytes, and it carries the client sessions, so
  exactly-once survives compaction.
- A follower whose next entries the leader has compacted gets the whole
  snapshot in a single InstallSnapshot message (no chunking: the demo's
  state is small). If its log holds the snapshot's last entry it keeps what
  follows; otherwise it drops its log. A snapshot within its commit index,
  stale or duplicated, changes nothing.
- An append from before a follower's snapshot is answered for the snapshot:
  everything in it is committed, so it is in every later leader's log.
- After a restart the store loads the snapshot and replays only the entries
  after it.

## Tests

```sh
go test ./...                                  # all scenarios, 100–300 seeds each
go test -race ./cluster ./cmd/... ./storage ./internal/demo  # real nodes; -race needs cgo
QUORUM_SEEDS=1000 go test ./kv/ ./raft/        # more seeds
QUORUM_SEED=94 go test -run Chaos -v ./raft/   # replay one seed
```

A failure prints the seed and the last few hundred events of the run, and
for a linearizability violation the history of the offending key.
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
- **key-value:** five clients on three keys, with a fault-free network, a
  leader repeatedly cut off from the cluster but not from clients, slow and
  lossy networks, heavy duplication, and the chaos schedule. At the end every
  operation must finish, the history must be linearizable and every replica
  must hold the same data.
- **snapshots:** a follower that was down while the leader compacted past its
  log catches up from the snapshot, regular compaction keeps every log under
  the interval, chaos with compaction every 3 entries, and the key-value
  scenarios again with compaction: chaos, and a follower cut off while
  clients write. The tests check that snapshots were actually installed.
- **storage:** a crash cut at every byte of a log (with and without zeros
  after it) reopens to the last whole record and keeps working; a damaged
  record before the end or a damaged snapshot is reported; a crash between
  the snapshot and the log rewrite is repaired. The simulator can also
  persist through real storage and restart nodes from what it reads back,
  which must equal its model of the disk; the key-value chaos scenario runs
  that way.
- **real nodes:** three in-process nodes behind real HTTP servers, with four
  clients reading and writing while the leader is stopped and restarted five
  times: the history must be linearizable. And three real processes: the
  leader is killed with SIGKILL, another takes over with every write intact,
  and the dead one restarts from its disk and catches up.
- **supervisor and demo:** a supervised node is killed, refused a second kill
  while down, reported killed with a restart time and comes back with its
  data; a cut-off leader is replaced and its messages show up as dropped. The
  demo runs against three real in-process nodes: writes reach every replica
  in its view, bad keys, values and cross-origin posts are refused, kills and
  cuts share one cooldown that a refused kill does not start, and the log
  follows a node from going down through its restart to catching up.

Deliberately broken versions of the core and the store were each caught by
the tests: commit rule, quorum size, consistency check, truncation, election
restriction, restore, no-op and hint handling, and on the read and write
path reads without ReadIndex, reads without a quorum or before the term's
first commit, reads confirmed by stale answers, no duplicate detection and
writes answered without checking their term, and for snapshots installing a
covered snapshot, keeping a log that conflicts with it, wrong offsets and
terms, a snapshot not handed out or not loaded, sessions left out of it, and
writes the snapshot covers never answered.
