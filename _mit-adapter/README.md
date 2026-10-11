# MIT 6.5840 adapter

Runs this repo's Raft and KV design under the official lab tests (2025 layout).

- `raft1/adapter.go`: wraps labrpc ends as `Peer`; wrapper type is named `Raft`; sets
  `LeaderNoOp = false` (the tests assert the first command is index 1); closes `applyCh` on `Kill()`.
- `kvraft1/rsm/rsm.go`: generic replicated-state-machine layer (`Submit` / `DoOp` / `Snapshot` / `Restore`).
- `kvraft1/server.go`, `client.go`: versioned Get/Put with `(ClientId, Seq)` dedup that replays the stored reply.
- `install.sh` (run `sh _mit-adapter/install.sh <labs>/src`): copies everything into a labs checkout (generates `raft1/myraft.go` from `../raft/raft.go`).

Known: `TestSnapshot4C` in `kvraft1/rsm` can report a data race in the *test's own*
`Restore` (unlocked) vs `countValue` (locked). It also occurs with the abdellani reference.
