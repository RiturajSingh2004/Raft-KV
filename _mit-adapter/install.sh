#!/bin/sh
# Install this Raft + KV into a MIT 6.5840 labs checkout and print the test commands.
# Usage: ./install.sh /path/to/labs/src
# Existing skeleton/solution files are renamed to *.orig, never deleted.
set -e
SRC="$1"; [ -d "$SRC/raft1" ] || { echo "usage: $0 <labs>/src (needs raft1/)"; exit 1; }
HERE="$(cd "$(dirname "$0")" && pwd)"
RAFT="$HERE/../raft/raft.go"

# 1. Raft: keep the tester files, move everything else in raft1 aside.
for f in "$SRC"/raft1/*.go; do
  case "$(basename "$f")" in server.go|test.go|raft_test.go|myraft.go|adapter.go) ;; *) mv "$f" "$f.orig";; esac
done
# The wrapper must be named Raft (labrpc names services after the Go type), so our
# type is renamed to core, and the persister becomes an interface the tester's satisfies.
sed -e 's/\bRaft\b/core/g' -e 's/persister \*Persister/persister Store/g' "$RAFT" > "$SRC/raft1/myraft.go"
cat >> "$SRC/raft1/myraft.go" <<'EOT'

type Store interface {
	Save(raftstate, snapshot []byte)
	ReadRaftState() []byte
	ReadSnapshot() []byte
	RaftStateSize() int
}
EOT
cp "$HERE/raft1/adapter.go" "$SRC/raft1/adapter.go"

# 2. KV layer: RSM + versioned KV server + clerk.
for f in kvraft1/server.go kvraft1/client.go kvraft1/rsm/rsm.go; do
  [ -f "$SRC/$f" ] && [ ! -f "$SRC/$f.orig" ] && mv "$SRC/$f" "$SRC/$f.orig"
  cp "$HERE/$f" "$SRC/$f"
done

cat <<EOT
Installed. From $SRC run (use -race):
  go test -v -race ./raft1            # 3A-3D
  go test -v -race ./kvraft1/rsm      # 4A (+ 4C snapshot)
  go test -v -race ./kvraft1          # 4B, 4C
EOT
