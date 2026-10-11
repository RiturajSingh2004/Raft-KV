# Measured Benchmark Results

> Sandbox results from the author. Single host, 3 nodes in one process,
> 32 clients, 30% writes, 10k keys, 2s warm-up, 8s measured.

## Throughput & Latency

| Configuration              | Throughput  | p50    | p99    |
|----------------------------|-------------|--------|--------|
| Baseline                   | 2272 ops/s  | 16 ms  | 38 ms  |
| 5% message loss            | 2382 ops/s  | 15 ms  | 38 ms  |
| 5 nodes, 48 clients        | 1341 ops/s  | 37 ms  | 58 ms  |

## Snapshot Threshold Impact

Snapshot threshold matters a lot (3 nodes, 32 clients, 5s):

| Snapshot threshold | Throughput   |
|--------------------|--------------|
| 1 MB               | ~330 ops/s   |
| 64 KB              | ~880 ops/s   |
| 16 KB              | ~2500 ops/s  |

## Verification Against MIT 6.5840 Tests

Run through a small adapter (wraps `labrpc` ends as `Peer`; the wrapper type must be
named `Raft` because labrpc names services after the Go type). One run each, not 100.

| Configuration            | Result |
|--------------------------|--------|
| `LeaderNoOp = true`      | 3A pass; 3B: 5 of 13 fail, all from the extra log entry (tests assert first command is index 1) |
| `LeaderNoOp = false`     | 3A, 3B, 3C (Figure 8, unreliable, churn), 3D all pass (299 s) |

`_mit-adapter/` runs the Raft and KV design under the official 2025 tests with `-race`
(`sh _mit-adapter/install.sh <labs>/src`). Raft 3A-3D: 28/28. kvraft 4B/4C: 22/22, and 66/66
over three repeats, including the Porcupine linearizability tests. rsm 4A: 8/8, 39/40 over
five repeats; the one failure is a data race in the test own `Restore`, which also hits
the abdellani reference.

Not done: the 500-run gate. The in-process cluster delivers calls
synchronously with no delay or reordering and passes pointers without serialization,
so it hides bugs the official network simulation exposes.

---

See also [personalrun.md](personalrun.md) for results on an AMD Ryzen 5 5600H (Windows 11).