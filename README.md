# raftkv

[![CI](https://github.com/Iyad-Abdelkhalek/raftkv/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Iyad-Abdelkhalek/raftkv/actions/workflows/ci.yml)

A replicated, strongly consistent key-value store built on my own
implementation of the [Raft consensus algorithm](https://raft.github.io/raft.pdf),
written in Go.

A cluster of 3 or 5 nodes keeps the same data on every node. Writes are
acknowledged only once a majority has them on disk, so the cluster survives
crashes and network partitions without losing an acknowledged write, and
every operation is linearizable: clients see one up-to-date copy of the data,
whichever node they reach.

```
$ raftkvctl put greeting hello
$ raftkvctl status
ID  ADDRESS         ROLE      TERM  LEADER  COMMIT  APPLIED  LAST LOG  SNAPSHOT
1   127.0.0.1:7001  follower  1     3       10627   10627    10627     0
2   127.0.0.1:7002  follower  1     3       10627   10627    10627     0
3   127.0.0.1:7003  leader    1     3       10627   10627    10627     0
$ kill -9 <leader pid>      # a new leader is elected within about a second
$ raftkvctl get greeting
hello
```

## What's in it

**Raft core** ([internal/raft](internal/raft))
- Leader election, log replication and commitment, as in Figure 2 of the paper
- Snapshots and log compaction, with `InstallSnapshot` for followers that fall behind
- PreVote, so a node that was partitioned away can't depose a healthy leader when it rejoins
- Fast log backtracking using conflict term/index hints
- Leader group commit: the leader writes to disk and replicates in parallel, and batches concurrent writes into one fsync
- Crash-safe storage: atomic file replacement (write, fsync, rename, fsync dir) with a CRC32 checksum

**Key-value service** ([internal/kv](internal/kv))
- `Get`, `Put`, `Append` and `Delete`
- Exactly-once semantics: client IDs and sequence numbers deduplicate retried requests, and the dedup table is included in snapshots
- A client library that finds the leader, follows redirects and retries with backoff

**Running it**
- gRPC for both node-to-node traffic and client traffic ([api/raftkv/v1/raftkv.proto](api/raftkv/v1/raftkv.proto))
- `raftkv` server binary, plus `raftkvctl`, a CLI with a built-in load generator
- Prometheus metrics, `/healthz` and `/readyz` probes, `/status`, structured logs
- Distroless Docker image and a Helm chart that runs the cluster as a Kubernetes StatefulSet
- GitHub Actions CI: gofmt, vet, staticcheck, race-detector tests, fuzzing, and an end-to-end test on a [kind](https://kind.sigs.k8s.io/) cluster that deletes the leader pod and checks no data was lost

## How it's tested

Distributed systems bugs hide in rare interleavings, so most of the testing
is aimed at producing those interleavings deliberately.

- **Simulated network** ([memnet](internal/transport/memnet/memnet.go)). Tests
  run whole clusters in one process over a network that can partition nodes,
  drop 10% of messages, add random delays, and deliver messages seconds
  late, after newer ones. Every message is deep-copied through `encoding/gob`,
  so nodes share no memory.
- **Fault scenarios.** These include repeated leader crashes, partitions that
  leave a stale leader taking writes it can never commit, the Figure 8 case
  from the paper under crashes and an unreliable network, and nodes that
  restart from disk mid-test.
- **Invariant checking on every applied entry.** The harness checks that no
  two nodes ever apply different commands at the same log index, across all
  restarts, and that entries are applied strictly in order.
- **Linearizability checking.** The KV tests record every client operation
  with its start and end times and check the whole history with
  [Porcupine](https://github.com/anishathalye/porcupine). This covers
  reliable and unreliable networks, partitions, and crash-restarts with
  snapshots.
- **Regression tests for every bug found in review.** Each was confirmed to
  fail before its fix ([regression_test.go](internal/raft/regression_test.go)).
- **Fuzzing** of the command decoder, and the race detector on every run.

```
go test -race ./...
```

## Performance

Measured with `raftkvctl bench`: 3 nodes as separate processes on one macOS
laptop, 50% writes, 64-byte values, 1,000 keys. Every write and every read
goes through the Raft log, and each node fsyncs before acknowledging.

| Clients | Throughput  | p50     | p99     |
|--------:|------------:|--------:|--------:|
| 1       | 61 ops/s    | 16 ms   | 23 ms   |
| 16      | 372 ops/s   | 40 ms   | 85 ms   |
| 64      | 627 ops/s   | 96 ms   | 237 ms  |

Leader group commit took the 16-client figure from 103 to 372 ops/s and cut
p50 latency from 289 ms to 40 ms. The main remaining cost is that storage
rewrites the whole state file on each save. [DESIGN.md](DESIGN.md#performance)
covers that and the next steps (a segmented write-ahead log, and ReadIndex
reads).

## Running it

You need Go 1.27+.

**Local 3-node cluster**

```
scripts/local-cluster.sh start      # builds and starts nodes 1-3
export RAFTKV_PEERS=1=127.0.0.1:7001,2=127.0.0.1:7002,3=127.0.0.1:7003
bin/raftkvctl put city Melbourne
bin/raftkvctl get city
bin/raftkvctl bench -clients 16 -duration 10s

scripts/local-cluster.sh kill 3     # crash node 3
scripts/local-cluster.sh run 3      # bring it back; it catches up
scripts/local-cluster.sh clean      # stop everything and delete the data
```

Each node serves Prometheus metrics at `http://localhost:900N/metrics`.

**Kubernetes**

```
docker build -t raftkv:dev .
helm install kv deploy/helm/raftkv --set image.repository=raftkv --set image.tag=dev
scripts/e2e-k8s.sh kv-raftkv        # write, delete the leader pod, verify, benchmark
```

Each pod takes its node ID from its StatefulSet ordinal and keeps its log on
a PersistentVolume. A PodDisruptionBudget stops voluntary evictions from
taking out a majority.

## Layout

```
api/raftkv/v1/        protobuf definitions
cmd/raftkv/           server binary
cmd/raftkvctl/        CLI and load generator
internal/raft/        Raft: election, replication, snapshots, storage
internal/kv/          replicated state machine, server and client
internal/transport/   grpcnet (production) and memnet (simulated, for tests)
internal/metrics/     Prometheus collectors
deploy/helm/raftkv/   Helm chart
scripts/              local cluster and Kubernetes end-to-end test
```

[DESIGN.md](DESIGN.md) explains the design decisions and the bugs that the
testing caught.
