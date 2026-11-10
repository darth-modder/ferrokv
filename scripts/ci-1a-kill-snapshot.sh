#!/usr/bin/env bash
# ADR-0010 (c) step 2b: the `kill_snapshot_for` inventory (Opus item 5).
#
# Every flush, swap or load path must classify the kill BEFORE the Db changes,
# so a running save is marked `killed` instead of turning the writer's clone
# abort into `lastbgsave_status=err` (G8/A2). Today there are four low-level
# sites in server/src:
#   - commands.rs `flush`      (FLUSHALL/FLUSHDB sync and async)
#   - commands.rs `swapdb`     (SWAPDB)
#   - rdb_load.rs `load_rdb`   (a flushing load; DEBUG RELOAD goes through it)
#
# The guard fails if a `Db::flush`, `Db::flush_async` or `KvStore::swap_dbs`
# call appears in a function that has not already called `kill_snapshot_for`
# in the same function body (including nested blocks). A new path therefore
# cannot silently skip the kill classification.
#
# This is a grep guard, not an allowlist: adding a helper that performs the
# destructive op must call `kill_snapshot_for` itself (or stay in a function
# that does), which is the safest reading of "every path calls it first".
set -u
export LC_ALL=C
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/.." && pwd)
PATTERN='\.flush_async\(\)|\.flush\(\)|\.swap_dbs\('
fail=0
for f in $(cd "$root" && grep -rEl "$PATTERN" crates/server/src | sort); do
    out=$(awk -v file="$f" '
        /^[[:space:]]*(pub(\([^)]*\))?[[:space:]]+)?(unsafe[[:space:]]+)?(async[[:space:]]+)?fn[[:space:]]+[A-Za-z0-9_]+/ {
            line=$0; sub(/.*fn[[:space:]]+/, "", line); sub(/[^A-Za-z0-9_].*/, "", line); fn=line; kill_line=0
        }
        /kill_snapshot_for[[:space:]]*\(/ { kill_line=NR }
        /'"$PATTERN"'/ {
            if (kill_line == 0) {
                print file ":" NR ": " fn ": destructive Db op without a preceding kill_snapshot_for"
            }
        }' "$root/$f")
    if [ -n "$out" ]; then
        printf '%s\n' "$out"
        fail=1
    fi
done
if [ "$fail" -eq 0 ]; then
    echo "ci-1a-kill-snapshot: every flush/swap/load site calls kill_snapshot_for first"
fi
exit $fail
