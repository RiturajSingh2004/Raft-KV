# Official MIT 6.5840 (2025) tests only

Tests and tester only: no solution code. Course material, so keep it private.

Contents (`src/`): `raft1` (3A-3D tests), `kvraft1` (4B/4C tests), `kvraft1/rsm` (4A tests),
plus the tester packages `labrpc`, `labgob`, `tester1`, `kvtest1`, `models1`, `raftapi`, `kvsrv1/rpc`.

It will not compile until a Raft/KV implementation is installed:

```sh
sh raft-kv/_mit-adapter/install.sh /path/to/mit-tests/src   # from the raft-kv project zip
sh run.sh            # all three suites with -race (raft, rsm, kv); also: sh run.sh raft 3
```

Needs Go 1.22+ and network once (Porcupine module).
