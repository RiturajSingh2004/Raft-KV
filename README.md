# Raft + Linearizable KV Store (Go)

A Raft consensus library (leader election, log replication, persistence, snapshots)
and a linearizable key-value service built on it.

## Layout

```
raft/      Raft core, persister, in-process cluster with partition/loss/crash injection
kvraft/    KV state machine (duplicate detection), clerk (retries + leader discovery)
cmd/bench/ closed-loop benchmark: throughput and latency percentiles
```

## Run

```sh
go test -race ./...
go run ./cmd/bench -nodes 3 -clients 32 -writes 30 -duration 10s
go run ./cmd/bench -clients 32 -drop 0.05        # 5% message loss
go run ./cmd/bench -clients 32 -snapshot 0       # disable snapshots
go run ./cmd/bench -clients 32 -cpuprofile cpu.prof
```

## Design

- All Raft state changes happen under one mutex per node. RPCs run in their own
  goroutines with no lock held, so nodes cannot deadlock on each other.
- Writes and reads both go through the log, so reads are linearizable.
- Each client has a `(ClientId, Seq)` pair. The state machine applies a write at most
  once, so retries after timeouts are safe.
- The leader appends a no-op on election so it can commit entries from earlier terms
  (`raft.LeaderNoOp`, default on).

## Results

Benchmark numbers and MIT 6.5840 verification results have been moved to separate files
to keep this README focused on usage and design:

- [personalrun.md](personalrun.md) — results on AMD Ryzen 5 5600H (Windows 11, Go 1.22.5)
- [clauderun.md](clauderun.md) — sandbox results + MIT test verification summary

## Known limitations

- **Persistence re-encodes the whole log on every change.** This is the main
  throughput limit (about 88% of CPU in profiling). The fix is an append-only WAL.
  The small default snapshot threshold works around it for now.
- Networking is in-process. Latency does not include real network round trips.
- Dropped messages are not counted as errors. Clerks retry until success, so latency
  includes retry time.
- No dynamic membership and no sharding.

## System Architecture

![System Architecture](system_architecture_diagram.png)
