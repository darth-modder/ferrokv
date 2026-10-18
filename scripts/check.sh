#!/usr/bin/env bash
# Full local gate: fmt, clippy (3 allocators), tests (default + jemalloc), Miri.
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH="$HOME/.cargo/bin:$PATH"
export CARGO_HOME="${CARGO_HOME:-$PWD/../artifacts/p0-4/cargo-home}"
step() { echo; echo "=== $* ==="; }

step "cargo fmt --check"
timeout 300 cargo fmt --all --check
step "clippy (default)"
timeout 1200 cargo clippy --workspace --all-targets -- -D warnings
step "clippy (snapshot-thread)"
timeout 1200 cargo clippy --workspace --all-targets --features snapshot-thread -- -D warnings
step "clippy (jemalloc)"
timeout 1200 cargo clippy -p keyspace --all-targets --features jemalloc -- -D warnings
step "clippy (mimalloc)"
timeout 1200 cargo clippy -p keyspace --all-targets --features mimalloc -- -D warnings
step "nextest (release, workspace)"
timeout 2400 cargo nextest run --workspace --release
step "nextest (release, snapshot-thread)"
timeout 2400 cargo nextest run --workspace --release --features snapshot-thread
step "nextest (release, jemalloc)"
timeout 2400 cargo nextest run -p keyspace --release --features jemalloc
step "miri (keyspace)"
# Miri is ~1000x slower and can exceed the default budget on a shared/contended host;
# allow an override without weakening the checks.
MIRI_TIMEOUT="${MIRI_TIMEOUT:-3600}"
MIRIFLAGS="${MIRIFLAGS:--Zmiri-disable-isolation}"
MIRIFLAGS="$MIRIFLAGS" timeout "$MIRI_TIMEOUT" cargo +nightly miri test -p keyspace
step "miri (keyspace, snapshot-thread)"
MIRIFLAGS="$MIRIFLAGS -Zmiri-strict-provenance" timeout "$MIRI_TIMEOUT" cargo +nightly miri test -p keyspace --features snapshot-thread
echo; echo "check.sh: ALL PASSED"
