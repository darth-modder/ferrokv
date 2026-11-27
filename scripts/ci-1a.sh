#!/usr/bin/env bash
# ADR-0010 (c) step 1a CI greps. Runs the step-1a seam checks and the feature
# clippy builds below; exits non-zero on the first failure. Usage:
# scripts/ci-1a.sh  (from the worktree root)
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
# ADR-0010 (c) 4e-2h: keep the server's non-default `gate-negative-hooks`
# feature compiling where CI actually runs. CI invokes this script, not
# `scripts/check.sh`, so the feature (and the `snapshot-thread` combination
# that also compiles the BGSAVE-start sleep) must be compile-checked here.
export PATH="$HOME/.cargo/bin:${PATH:-/usr/bin:/bin}"
if ! cargo clippy -p server --all-targets --features gate-negative-hooks -- -D warnings; then
    echo "ci-1a: clippy -p server --features gate-negative-hooks FAILED" >&2
    fail=1
else
    echo "ci-1a: clippy gate-negative-hooks ok"
fi
if ! cargo clippy -p server --all-targets --features gate-negative-hooks,snapshot-thread -- -D warnings; then
    echo "ci-1a: clippy -p server --features gate-negative-hooks,snapshot-thread FAILED" >&2
    fail=1
else
    echo "ci-1a: clippy gate-negative-hooks+snapshot-thread ok"
fi
# ADR-0010 (c) 4e-2i fix1 F2: the non-default G9 writer-throttle feature must
# compile clean on its own, in the thread build, and alongside 4e-2h's hooks.
if ! cargo clippy -p server --all-targets --features gate-g9-throttle -- -D warnings; then
    echo "ci-1a: clippy -p server --features gate-g9-throttle FAILED" >&2
    fail=1
else
    echo "ci-1a: clippy gate-g9-throttle ok"
fi
if ! cargo clippy -p server --all-targets --features gate-g9-throttle,snapshot-thread -- -D warnings; then
    echo "ci-1a: clippy -p server --features gate-g9-throttle,snapshot-thread FAILED" >&2
    fail=1
else
    echo "ci-1a: clippy gate-g9-throttle+snapshot-thread ok"
fi
if ! cargo clippy -p server --all-targets --features gate-negative-hooks,gate-g9-throttle -- -D warnings; then
    echo "ci-1a: clippy -p server --features gate-negative-hooks,gate-g9-throttle FAILED" >&2
    fail=1
else
    echo "ci-1a: clippy gate-negative-hooks+gate-g9-throttle ok"
fi
exit $fail
