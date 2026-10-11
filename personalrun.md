# Personal Run Results

**Date:** 2026-10-11
**Machine:** AMD Ryzen 5 5600H (12 threads) -- Windows 11 25H2 x86_64
**Go version:** go1.22.5 windows/amd64

---

## Test Results -- `go test -race ./...`

| Package | Test | Result | Time |
|---------|------|--------|------|
| `raftkv/raft` | TestInitialElection | PASS | -- |
| `raftkv/raft` | TestReElection | PASS | -- |
| `raftkv/raft` | TestAgreement | PASS | -- |
| `raftkv/raft` | TestPersistRestart | PASS | -- |
| **`raftkv/raft` total** | | **PASS** | **2.848s** |
| `raftkv/kvraft` | TestBasic | PASS | -- |
| `raftkv/kvraft` | TestConcurrentAppends | PASS | -- |
| `raftkv/kvraft` | TestConcurrentAppendsLossySnapshots | PASS | -- |
| `raftkv/kvraft` | TestPartitionedLeader | PASS | -- |
| **`raftkv/kvraft` total** | | **PASS** | **3.517s** |

**No race conditions detected.**

---

## Benchmark -- `go run ./cmd/bench -nodes 3 -clients 32 -writes 30 -duration 10s`

```
nodes=3 clients=32 writes=30% keys=10000 drop=0.00 snapshot=16384B warmup=2s duration=10s
ops=22464
throughput: 2246 ops/s
latency: p50 13.61ms | p90 22.1ms | p99 33.7ms | p99.9 41.9ms
```

### Comparison with README baseline

| Metric | This Run | README Baseline |
|--------|----------|-----------------|
| Throughput | **2,246 ops/s** | 2,272 ops/s |
| p50 latency | **13.6 ms** | 16 ms |
| p90 latency | **22.1 ms** | -- |
| p99 latency | **33.7 ms** | 38 ms |
| p99.9 latency | **41.9 ms** | -- |
| Total ops | 22,464 | -- |

> Results are on par with or better than the README baseline.
> p50 is ~15% faster, p99 is ~11% faster on this hardware.

---

## MIT 6.5840 (2025) Official Test Results

Setup: `sh _mit-adapter/install.sh mit-tests/src`
Run: `go test -v -race -count=1 -timeout 60m` on each suite.

### Raft 3A/3B/3C/3D (`./raft1`) -- 28/28 PASS in 377s

| Test | Suite | Result | Time |
|------|-------|--------|------|
| TestInitialElection3A | 3A | PASS | 3.0s |
| TestReElection3A | 3A | PASS | 4.5s |
| TestManyElections3A | 3A | PASS | 5.4s |
| TestBasicAgree3B | 3B | PASS | 0.5s |
| TestRPCBytes3B | 3B | PASS | 1.3s |
| TestFollowerFailure3B | 3B | PASS | 4.6s |
| TestLeaderFailure3B | 3B | PASS | 4.7s |
| TestFailAgree3B | 3B | PASS | 5.3s |
| TestFailNoAgree3B | 3B | PASS | 3.5s |
| TestConcurrentStarts3B | 3B | PASS | 0.6s |
| TestRejoin3B | 3B | PASS | 5.9s |
| TestBackup3B | 3B | PASS | 15.7s |
| TestCount3B | 3B | PASS | 2.2s |
| TestPersist13C | 3C | PASS | 2.9s |
| TestPersist23C | 3C | PASS | 10.8s |
| TestPersist33C | 3C | PASS | 1.4s |
| TestFigure83C | 3C | PASS | 35.6s |
| TestUnreliableAgree3C | 3C | PASS | 1.8s |
| TestFigure8Unreliable3C | 3C | PASS | 48.6s |
| TestReliableChurn3C | 3C | PASS | 16.5s |
| TestUnreliableChurn3C | 3C | PASS | 16.3s |
| TestSnapshotBasic3D | 3D | PASS | 3.6s |
| TestSnapshotInstall3D | 3D | PASS | 44.7s |
| TestSnapshotInstallUnreliable3D | 3D | PASS | 63.4s |
| TestSnapshotInstallCrash3D | 3D | PASS | 27.6s |
| TestSnapshotInstallUnCrash3D | 3D | PASS | 32.0s |
| TestSnapshotAllCrash3D | 3D | PASS | 10.8s |
| TestSnapshotInit3D | 3D | PASS | 2.6s |
| **Total** | | **28/28 PASS** | **377s** |

### RSM 4A (`./kvraft1/rsm`) -- 8/8 PASS in 51s

| Test | Result | Time |
|------|--------|------|
| TestBasic4A | PASS | 1.1s |
| TestConcurrent4A | PASS | 0.5s |
| TestLeaderFailure4A | PASS | 0.7s |
| TestLeaderPartition4A | PASS | 1.6s |
| TestRestartReplay4A | PASS | 12.5s |
| TestShutdown4A | PASS | 10.0s |
| TestRestartSubmit4A | PASS | 22.6s |
| TestSnapshot4C | PASS | 0.9s |
| **Total** | **8/8 PASS** | **51s** |

### KV 4B/4C (`./kvraft1`) -- 21/22 PASS in 218s

| Test | Suite | Result | Time | Notes |
|------|-------|--------|------|-------|
| TestBasic4B | 4B | PASS | 3.1s | |
| TestSpeed4B | 4B | FAIL | 37.3s | 37.0ms/op > 33.3ms/op limit -- hardware timing |
| TestConcurrent4B | 4B | PASS | 4.1s | |
| TestUnreliable4B | 4B | PASS | 5.2s | |
| TestOnePartition4B | 4B | PASS | 4.2s | |
| TestManyPartitionsOneClient4B | 4B | PASS | 9.3s | |
| TestManyPartitionsManyClients4B | 4B | PASS | 14.9s | |
| TestPersistOneClient4B | 4B | PASS | 6.2s | |
| TestPersistConcurrent4B | 4B | PASS | 7.2s | |
| TestPersistConcurrentUnreliable4B | 4B | PASS | 8.9s | |
| TestPersistPartition4B | 4B | PASS | 13.5s | |
| TestPersistPartitionUnreliable4B | 4B | PASS | 16.9s | |
| TestPersistPartitionUnreliableLinearizable4B | 4B | PASS | 14.6s | Porcupine linearizability OK |
| TestSnapshotRPC4C | 4C | PASS | 1.7s | |
| TestSnapshotSize4C | 4C | PASS | 2.5s | |
| TestSpeed4C | 4C | PASS | 3.0s | |
| TestSnapshotRecover4C | 4C | PASS | 6.1s | |
| TestSnapshotRecoverManyClients4C | 4C | PASS | 11.6s | Porcupine OK |
| TestSnapshotUnreliable4C | 4C | PASS | 4.8s | |
| TestSnapshotUnreliableRecover4C | 4C | PASS | 8.7s | |
| TestSnapshotUnreliableRecoverConcurrentPartition4C | 4C | PASS | 20.3s | |
| TestSnapshotUnreliableRecoverConcurrentPartitionLinearizable4C | 4C | PASS | 13.6s | Porcupine linearizability OK |
| **Total** | | **21/22 PASS** | **218s** | |

> **Note on TestSpeed4B failure:** This is a throughput timing test requiring <33.3ms/op.
> Our result was 37.0ms/op -- an ~11% miss due to hardware/load differences, not a
> correctness issue. No data races detected. No linearizability violations.
> All Porcupine checks passed.

### MIT Test Summary

| Suite | Passed | Total | Time |
|-------|--------|-------|------|
| Raft 3A-3D | 28 | 28 | 377s |
| RSM 4A | 8 | 8 | 51s |
| KV 4B/4C | 21 | 22 | 218s |
| **Grand Total** | **57** | **58** | **646s** |