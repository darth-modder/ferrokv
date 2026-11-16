#!/usr/bin/env bash
# ADR-0010 (c) step 1a CI greps. Runs all five checks; exits non-zero on the
# first failure. Usage: scripts/ci-1a.sh  (from the worktree root)
# With REGEN=1, the content-keyed data files are regenerated instead of
# checked (review the git diff before committing).
set -u
here=$(cd "$(dirname "$0")" && pwd)
fail=0
# L12: `clippy.toml` marks `keyspace::Db::start_thread_snapshot_run` with
# `allow-invalid = true` because the method is `cfg`-gated out of the default
# build. That would silently mask a rename/typo, so the method name must still
# exist in the source. (The `--features snapshot-thread` clippy run enforces the
# ban itself.)
if ! grep -qE '^[[:space:]]*(pub[[:space:]]+)?fn[[:space:]]+start_thread_snapshot_run([^A-Za-z0-9_]|$)' \
    "$here/../crates/keyspace/src/lib.rs"; then
    echo "ci-1a: fn start_thread_snapshot_run is missing from crates/keyspace/src/lib.rs; the clippy allow-invalid would mask a rename" >&2
    fail=1
else
    echo "ci-1a: start-snapshot-run present ok"
fi
for check in free-sites ptr-casts blocking-calls seams kill-snapshot forge-red legacy-owner; do
    if ! "$here/ci-1a-$check.sh"; then
        echo "ci-1a: $check FAILED"
        fail=1
    else
        echo "ci-1a: $check ok"
    fi
done
exit $fail
