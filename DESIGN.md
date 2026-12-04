# raftkv design notes

This document explains how raftkv is put together, why it is built that
way, and what testing found. Section numbers such as §5.4.2 refer to the
[Raft paper](https://raft.github.io/raft.pdf); "thesis" means Diego Ongaro's
[PhD thesis](https://github.com/ongardie/dissertation), which covers the
extensions.

## 1. The life of a write

```
client ──gRPC──> any node ──(redirect: NotLeader + leader ID)──> leader
                                                                  │
   kv.Server.Do: encode op, raft.Start(op), wait for that index   │
                                                                  ▼
                      ┌──────────── raft.Node (leader) ─────────────────┐
                      │ append to in-memory log                         │
                      │   ├─> persister: save log, count self as match  │
                      │   └─> replicator per peer: AppendEntries ───────┼──> followers persist, ack
                      │ majority stored, entry from current term        │
                      │   => commitIndex advances                       │
                      │ applier: send committed entries on ApplyCh      │
                      └──────────────────────────────┬──────────────────┘
                                                     ▼
                  kv.Server apply loop: dedup check, apply to map, wake the waiter
                                                     ▼
                                              reply to client
```

`kv.Server.Do` records the index and term that `Start` returned. When the
apply loop reaches that index, it checks that the entry there still has
the same term. If it doesn't, leadership changed and a different entry
took the slot, so the client gets `NotLeader` and retries elsewhere.
Because the operation is tagged with a client ID and sequence number, a
retry can never be applied twice (§4 below).

## 2. Concurrency model in the Raft core

One mutex guards all Raft state in a `Node`. Long-lived goroutines do the
work:

| Goroutine | Job |
|---|---|
| ticker | every 10 ms, checks the election deadline and starts a pre-vote |
| replicator (one per peer) | sends AppendEntries or InstallSnapshot, at most one RPC in flight |
| applier | the only sender on `ApplyCh`, so entries are delivered strictly in order |
| persister | saves the leader's new entries off the lock (group commit, §3) |

The rule is that nothing holds the lock while waiting on a peer or the
service. A goroutine copies what it needs under the lock, unlocks, does
the I/O, then locks again and checks that the world hasn't moved on: same
term, still leader, node not stopped. Stale replies are dropped rather
than applied to newer state.

Each peer has one replicator with **at most one RPC in flight**. That costs
some pipelining, but it means this node never reorders its own messages to
a peer, and a slow or partitioned follower ties up only its own goroutine.
When the follower is behind, the replicator loops immediately instead of
waiting for the next heartbeat, so catch-up runs at network speed.

The applier **claims a batch before it unlocks**. It sets `lastApplied` to
the end of the batch while still holding the lock, then sends. An
`InstallSnapshot` that arrives during the send therefore sees an accurate
`lastApplied`, and can't deliver an older snapshot after newer entries.

## 3. Persistence

**What's saved:** current term, vote and the log (Figure 2), plus the
latest snapshot. Both go in one file, `raft.dat`, laid out as
`magic | crc32 | len(state) | state | snapshot`. The file is replaced
atomically: write a temp file, fsync it, rename it over the old one, fsync
the directory. A crash leaves either the old pair or the new pair, never a
log that has been truncated without its matching snapshot. A bad checksum
makes startup fail with `ErrCorrupt` rather than load garbage.

**When it's saved:** before any reply that depends on it. A vote is saved
before it is granted, and appended entries are saved before the follower
acknowledges them. A stopped node refuses to answer RPCs at all, because
it can no longer save anything (see §7).

**Leader group commit** (thesis §10.2.1). Saving synchronously in `Start`
put two fsyncs inside the lock on every client write, so all writes went
through disk one at a time. Now `Start` only appends to memory, nudges the
persister, and wakes the replicators. The leader's own disk write and the
followers' writes run in parallel, and every `Start` that arrives during
one save shares the next one.

Why this is safe: the leader counts itself towards a majority only after
its save completes (`matchIndex[self]` is set by the persister). So an
entry is committed only once a majority, counting the leader only if it
has saved, has it on disk. That is exactly the normal commit rule. If the
leader crashes with unsaved entries, they are lost from its log, which is
fine: either they never committed, or a majority of followers already
holds them. Every save takes a sequence number under the main lock and is
skipped if a newer one has already been stored. This stops a slow
background save from overwriting a newer save that included a snapshot.

## 4. The key-value state machine

- **Operations** are encoded in a compact varint binary format, and the
  decoder is fuzzed.
- **Exactly-once**: each client has a random 64-bit ID and numbers its
  requests. The state machine remembers the highest sequence number
  applied for each client and skips anything at or below it. The dedup
  table is part of the snapshot, so deduplication survives restarts and
  log compaction.
- **Snapshots**: when the stored Raft state passes `-max-raft-state`
  (4 MB by default), the service serialises the map and the dedup table and
  calls `raft.Snapshot(index, data)`. Raft drops the log up to that index.
- **Reads** go through the log like writes. That is the simplest way to
  make them linearizable: a deposed leader that doesn't yet know it has
  been deposed can't serve a stale read, because it can't commit. The cost
  is a disk write per read. §8 covers the cheaper options.

## 5. Elections and PreVote

Election timeouts are drawn at random from `[T, 2T)`, with T = 300 ms by
default and a 50 ms heartbeat. A node votes only for a candidate whose log
is at least as up to date as its own (§5.4.1). A new leader immediately
appends a no-op entry. Without it, entries from earlier terms could sit
uncommitted until the next client write, because a leader may only commit
an entry from its own term directly (§5.4.2, Figure 8).

**PreVote** (thesis §9.6). Running the real cluster showed a problem.
Whenever a follower restarted, or was cut off and came back, the cluster
term jumped and the leader stepped down. While it was isolated, the node
kept timing out and raising its own term. When it rejoined, the leader saw
the higher term and stepped down, even though nothing was wrong with it.

With PreVote, a node whose timer fires first asks the others, "would you
vote for me in term T+1?" The question changes no state on either side.
Each peer answers yes only if the candidate's log is up to date **and**
the peer hasn't heard from a leader within the minimum election timeout.
The candidate raises its term and starts a real election only if a
majority says yes. An isolated node never gets a majority, so its term
stays where it was. After this change, restarting a follower on the live
cluster leaves the term at 1, and killing the leader costs exactly one
election.

`TestPreVoteRejoinDoesNotDisrupt` runs the same scenario twice. With
PreVote on, it checks that the leader and term don't change. With PreVote
off, it checks that the leader *is* deposed, which proves the test
actually triggers the problem.

## 6. Networking

`grpcnet` implements the Raft transport and the client API on gRPC with
protobuf. Connections are opened lazily and reused. Reconnect backoff is
capped at 1 s: gRPC's default of up to 120 s kept restarted peers
unreachable long after they were back up. Peers are dialled through the
`passthrough` resolver, so a hostname is looked up again on every
connection attempt. gRPC's default `dns` resolver re-resolves at most
every 30 s, which after a Kubernetes pod restart (new pod, new IP) left
the other nodes calling the old address. The client library tries
replicas in turn, follows the `leader_id` hint in `NotLeader` replies,
and backs off after a full pass over the cluster.

## 7. Testing, and what it caught

The core is tested in a simulated network (`memnet`) that can drop,
delay, reorder and partition messages. It runs whole clusters in one
process, so a test can crash and restart nodes from what they last saved
to disk. The test harness checks invariants on every applied entry, across
all restarts. KV histories are checked for linearizability with Porcupine.

After the first version passed every test, I ran an adversarial review in
four passes (safety, concurrency, persistence, stress). Each finding had
to be backed by a test that reproduces it, and a second check tried to
refute it. These were fixed. Items 1-4 each have a regression test in
[regression_test.go](internal/raft/regression_test.go) that fails on the
old code:

1. **commitIndex could go backwards.** A delayed AppendEntries carrying
   fewer entries would set `commitIndex = min(leaderCommit, last new
   index)`, which can be lower than before. A later InstallSnapshot could
   then pass its guards and roll the state machine back, or panic on an
   index underflow. The fix is to only ever raise commitIndex, as Figure 2
   intends.
2. **A stopped node still made promises.** `persist` returned early after
   `Stop`, but the RPC handlers still ran. An RPC handled during shutdown
   could grant a vote or acknowledge entries that were never saved. After
   a restart, the node could vote twice in one term, which can produce two
   leaders. The fix is that stopped nodes return a reply that grants and
   acknowledges nothing.
3. **A deposed leader timed out instantly.** Leaders don't reset their
   election timer, so a leader that stepped down still had an expired
   deadline. It started an election within 10 ms and knocked out the new
   leader.
4. **Ambiguous empty snapshot.** `Save(state, nil)` meant "keep the current
   snapshot", so an empty snapshot left the old snapshot bytes on disk,
   paired with a newer log.
5. **Durability details:** temp files left by a crash during a save were
   never cleaned up. As a hardening step, not a reproduced bug, newly
   created data directories are now also fsynced into their parent.
6. **Blind spots in the test harness itself.** It never compared no-op
   entries, accepted snapshots older than state already applied, didn't
   report failures found after a test's last check, took crash images
   before the node had stopped, and its "late delivery" path could never
   fire. The harness was rewritten so these are checked. The memnet
   network now really does deliver some messages seconds late, after newer
   ones.

The stress pass then ran 180 test executions with the race detector
(the full suite five times, plus the heaviest tests repeatedly, including
with `-cpu 1` to change the scheduling) and found no failures.

## 8. Performance and next steps

Measured on a 3-process local cluster (see the README for the table):
before group commit, 16 clients got 103 ops/s at a 289 ms median. After
it, they get 372 ops/s at 40 ms.

Where the time goes now, and what I'd do next:

- **Whole-file storage.** Each save rewrites the full state file, which
  grows until a snapshot shrinks it, and does two fsyncs. A segmented
  write-ahead log would make each save an append of just the new entries
  plus one fsync. That is the biggest remaining win, and the `Storage`
  interface was kept small so it can be swapped in.
- **Follower saves hold the lock.** A follower saves under its main lock
  before acknowledging. With a WAL, that becomes a short append.
- **Reads through the log.** ReadIndex (thesis §6.4) would serve reads
  after a single heartbeat round, with no disk write. Lease-based reads
  would cut even that, at the cost of depending on bounded clock drift.
- **Pipelining.** Allowing several AppendEntries in flight per peer would
  help on high-latency links.

## 9. Not implemented

- **Cluster membership changes** (joint consensus or single-server
  changes). The cluster size is fixed at deploy time.
- **Leadership transfer and CheckQuorum.** A leader cut off in a minority
  keeps believing it leads until it hears a higher term. Linearizability is
  unaffected, because it can't commit anything, but its clients wait for
  their timeout.
- **TLS between nodes.** Traffic is plaintext, so run it on a private
  network.
