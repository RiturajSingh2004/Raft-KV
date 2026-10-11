#!/bin/sh
# Run the official suites with the race detector. Usage: sh run.sh [raft|rsm|kv|all] [count]
cd "$(dirname "$0")/src" || exit 1
what="${1:-all}"; n="${2:-1}"
case "$what" in raft|all) go test -v -race -count="$n" -timeout 60m ./raft1 ;; esac
case "$what" in rsm|all)  go test -v -race -count="$n" -timeout 60m ./kvraft1/rsm ;; esac
case "$what" in kv|all)   go test -v -race -count="$n" -timeout 60m ./kvraft1 ;; esac
