#!/usr/bin/env bash
# Full local gate: fmt, clippy (3 allocators), tests (default + jemalloc), Miri.
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH="$HOME/.cargo/bin:$PATH"
export CARGO_HOME="${CARGO_HOME:-$PWD/../artifacts/p0-4/cargo-home}"
# L5: the keyspace oracle tests read the reference tree from the environment
# (the source has no repo-relative fallback). Point it at the sibling checkout
# when the caller did not set it.
if [ -z "${FERROKV_VALKEY_REF_DIR:-}" ] && [ -d "$PWD/../reference/valkey-9.1.2/src" ]; then
    export FERROKV_VALKEY_REF_DIR="$(cd "$PWD/../reference/valkey-9.1.2/src" && pwd)"
fi
# L4: the server oracle/parity tests (hexpire_parity, the G12 oracle) take the
# binary from VALKEY_SERVER with no repo-relative fallback.
if [ -z "${VALKEY_SERVER:-}" ] && [ -x "$PWD/../reference/valkey-9.1.2/src/valkey-server" ]; then
    export VALKEY_SERVER="$(cd "$PWD/../reference/valkey-9.1.2/src" && pwd)/valkey-server"
fi
step() { echo; echo "=== $* ==="; }

step "quicklist unshare/release sites (ADR-0008 CI grep)"
scripts/check_quicklist_sites.sh --selftest
scripts/check_quicklist_sites.sh
step "ADR-0010 (c) step 1a guards (funnel seams, forge REDs, free/ptr/blocking)"
# Runs scripts/ci-1a.sh: the seam allowlist (including the clippy.toml ban
# pins and the defrag sites), the clippy forge REDs (run A: production bans
# in every spelling; run A2: gated seams E0599 downstream; run B: gated seams
# denied under oracle-seams), and the free-site / ptr-cast / blocking-call
# inventories. This is what makes the H1 funnel-boundary claim CI-enforced
# rather than manual-only (round-3 review F1).
timeout 1800 scripts/ci-1a.sh
step "workflows are valid YAML"
python3 -I -c "import yaml" || { echo "PyYAML missing: cannot validate workflow YAML"; exit 1; }
for f in .github/workflows/*.yml; do
  python3 -I -c "import yaml,sys; yaml.safe_load(open(sys.argv[1]))" "$f" || { echo "INVALID YAML: $f"; exit 1; }
done
step "zsl span0 discipline (ADR-0012 Q2(b) CI grep + oracle manifest)"
scripts/check_zsl_span0.sh --selftest
scripts/check_zsl_span0.sh
step "port citations (every citation names a real C file/symbol)"
python3 -I scripts/check-citations.py
step "oracle-seams isolation (H2: default-members excludes encodings-oracle)"
# Root resolve with no -p: the inverted feature tree of encodings must not
# mention the dev-only oracle crate or its oracle-seams feature.
if cargo tree -e features -i encodings | grep -E "encodings-oracle|oracle-seams"; then
  echo "H2 violation: default-members pulls oracle-seams into normal builds" >&2
  exit 1
fi
step "encodings tree: no oracle-seams in the keyspace/server normal+dev graph (ADR-0010 (c) step 1d R1)"
# The F12 step below builds keyspace + server test binaries with the production
# feature set; that only means something if no dev-dependency unifies
# `oracle-seams` into the single `encodings` unit of that invocation. Query the
# normal AND dev edges, for both packages, so the regression cannot recur
# silently.
tree_out=$(cargo tree -e features,normal,dev -i encodings -p keyspace -p server)
printf '%s\n' "$tree_out"
if printf '%s\n' "$tree_out" | grep -q 'oracle-seams'; then
  echo "oracle-seams leaked into the keyspace/server normal+dev graph"
  exit 1
fi
step "cargo fmt --check"
timeout 300 cargo fmt --all --check
step "clippy (default)"
timeout 1200 cargo clippy --workspace --all-targets -- -D warnings
step "clippy (encodings-oracle: not a default workspace member, clip explicitly)"
timeout 1200 cargo clippy -p encodings-oracle --all-targets -- -D warnings
step "clippy (snapshot-thread)"
timeout 1200 cargo clippy --workspace --all-targets --features snapshot-thread -- -D warnings
step "clippy (jemalloc)"
timeout 1200 cargo clippy -p keyspace -p encodings -p encodings-oracle --all-targets --features jemalloc -- -D warnings
step "clippy (mimalloc)"
timeout 1200 cargo clippy -p keyspace -p encodings -p encodings-oracle --all-targets --features mimalloc -- -D warnings
step "clippy (server, jemalloc: AccountedAllocator is the global allocator)"
timeout 1200 cargo clippy -p server --all-targets --features jemalloc -- -D warnings
step "clippy (server, mimalloc)"
timeout 1200 cargo clippy -p server --all-targets --features mimalloc -- -D warnings
step "clippy (keyspace + server together: feature unification must not give two global allocators)"
timeout 1200 cargo clippy -p keyspace -p server --features mimalloc -- -D warnings
timeout 1200 cargo clippy -p keyspace -p server --features mimalloc --all-targets -- -D warnings
timeout 1200 cargo clippy -p keyspace -p server --features jemalloc --all-targets -- -D warnings
timeout 1200 cargo clippy -p keyspace -p server --all-targets -- -D warnings
step "nextest (release, workspace)"
# Includes crates/encodings (listpack, LZF and quicklist unit tests) and crates/encodings-oracle: the differential
# tests against Valkey's C listpack.c, quicklist.c and lzf (vendored, compiled for those tests
# only; skipped on Windows) and the 1M-op fuzzes.
# NOTE (ADR-0010 (c) step 1a H1b/F12): a `--workspace` test build unifies the
# `oracle-seams` cargo feature into the `encodings` rlib that the
# keyspace/server test binaries link. Production builds never do this
# (`default-members` excludes the oracle; the CI tree gate pins it), and the
# step below exercises the production feature set explicitly.
timeout 2400 cargo nextest run --workspace --release
step "test binaries (keyspace + server, production feature set: no oracle)"
# F12 companion to the workspace run above: builds and runs the keyspace and
# server tests WITHOUT the oracle in the unit, so no `oracle-seams`
# unification can leak into the tested `encodings` rlib. nextest (one process
# per test, same package selection and feature resolution as `cargo test`):
# the view/snapshot tests assert process-global accounting (qlist orphan bytes,
# the SnapshotBuffer category), which parallel threads in one process corrupt
# (ci 9b42416: two default_view_tests saw each other's orphans).
timeout 2400 cargo nextest run -p keyspace -p server
step "nextest (release, encodings-oracle: not a default member, run explicitly)"
# ADR-0010 (c) step 1a H1b: `default-members` excludes the oracle so plain
# workspace builds cannot unify `oracle-seams` into production crates.
timeout 2400 cargo nextest run -p encodings-oracle --release
step "nextest (release, snapshot-thread)"
timeout 2400 cargo nextest run --workspace --release --features snapshot-thread
step "nextest (release, server, jemalloc and mimalloc)"
# The server binary with AccountedAllocator installed by alloc-acct itself (the `global` feature).
timeout 2400 cargo nextest run -p server --release --features jemalloc
timeout 2400 cargo nextest run -p server --release --features mimalloc
step "nextest (release, jemalloc)"
timeout 2400 cargo nextest run -p keyspace --release --features jemalloc
step "nextest (encodings, jemalloc)"
# Size-class path: the listpack queries the block's size class, so the test binaries install
# AccountedAllocator as the global allocator. Blobs are compared with the C oracle; request
# traces are off because in-class growth skips realloc.
timeout 2400 cargo nextest run -p encodings -p encodings-oracle --release --features jemalloc
# Same listpack tests plus the large grow/shrink test under the Layout-size-checking allocator.
timeout 2400 cargo nextest run -p encodings --release --features jemalloc,size-check --lib
step "nextest (encodings, mimalloc)"
timeout 2400 cargo nextest run -p encodings -p encodings-oracle --release --features mimalloc
# Same listpack tests plus the large grow/shrink test under the Layout-size-checking allocator.
timeout 2400 cargo nextest run -p encodings --release --features mimalloc,size-check --lib
step "nextest (encodings + oracle, debug profile)"
# Release runs compile out debug_assert!; run the listpack, LZF and quicklist tests (and the
# C-oracle comparisons, with smaller case counts) once with debug assertions on.
LP_PROPTEST_CASES=2000 QL_PROPTEST_CASES=1000 LZF_PROPTEST_CASES=2000 \
  timeout 2400 cargo nextest run -p encodings -p encodings-oracle
step "doc tests (encodings: the ViewSlot lifetime compile_fail)"
timeout 1200 cargo test --doc -p encodings --release
step "nextest (alloc-acct guard, debug, jemalloc)"
timeout 1200 cargo nextest run -p alloc-acct --features jemalloc
step "nextest (debug, snapshot-thread)"
# The release runs compile out debug_assert!, so run the thread snapshot tests once in the
# debug profile to execute the debug-only invariants natively.
timeout 2400 cargo nextest run -p keyspace --features snapshot-thread thread_snapshot
step "miri (keyspace)"
# Miri is ~1000x slower and can exceed the default budget on a shared/contended host;
# allow an override without weakening the checks.
MIRI_TIMEOUT="${MIRI_TIMEOUT:-3600}"
export MIRI_TIMEOUT
MIRIFLAGS="${MIRIFLAGS:--Zmiri-disable-isolation}"
MIRIFLAGS="$MIRIFLAGS" timeout "$MIRI_TIMEOUT" cargo +nightly miri test -p keyspace
step "miri (keyspace, snapshot-thread)"
# One invocation (and one MIRI_TIMEOUT) per test binary: the library tests (with the ADR-0008 view
# storms), the scan property test and the snapshot-stream tests together outgrew a single budget.
# `--doc` keeps a future keyspace doctest from being skipped silently (review 2b L4).
for target in --lib "--test properties" "--test snapshot_stream" --doc; do
  # shellcheck disable=SC2086
  MIRIFLAGS="$MIRIFLAGS -Zmiri-strict-provenance" timeout "$MIRI_TIMEOUT" cargo +nightly miri test -p keyspace --features snapshot-thread $target
done
step "miri (keyspace, snapshot-thread two-thread tests, 64 seeds)"
# The two-thread tests (small table, chained table, chain created during the scan, the ADR-0008 view storms
# incl. the LZF depth-1 case, the visited-list DEL/SET and the abort/flush ones) race a real reader against the executor.
# Many seeds with a high preemption rate explore far more schedules than the default one.
# The scheme-C clone writer tests have their own dedicated step below, so skip
# them here (they are unmarshalled plan tests, not snapshot-thread reader races).
MIRIFLAGS="-Zmiri-disable-isolation -Zmiri-strict-provenance -Zmiri-many-seeds=0..64 -Zmiri-preemption-rate=0.5" \
  timeout "$MIRI_TIMEOUT" cargo +nightly miri test -p keyspace --features snapshot-thread -- miri_two_thread --skip miri_two_thread_clone
step "miri (keyspace, clone writer two-thread tests, SB 64 seeds and TB 16 seeds)"
# Map §E: the scheme-C clone writer/pump/abort/pin races get their own
# many-seeds runs in both models. The filter is an exact prefix group
# (`miri_two_thread_clone_*`), separate from the snapshot-thread step above.
MIRIFLAGS="-Zmiri-disable-isolation -Zmiri-strict-provenance -Zmiri-many-seeds=0..64 -Zmiri-preemption-rate=0.5" \
  timeout "$MIRI_TIMEOUT" cargo +nightly miri test -p keyspace --lib -- miri_two_thread_clone
MIRIFLAGS="-Zmiri-tree-borrows -Zmiri-disable-isolation -Zmiri-strict-provenance -Zmiri-many-seeds=0..16 -Zmiri-preemption-rate=0.5" \
  timeout "$MIRI_TIMEOUT" cargo +nightly miri test -p keyspace --lib -- miri_two_thread_clone
step "loom (green run and every RED must fail)"
scripts/loom.sh
step "miri (encodings unit tests, sharded; encodings-oracle is a C-linked test crate, not run under Miri)"
# ADR-0010 (c) 2a-i gate infrastructure: eight disjoint shards, each with its
# own MIRI_TIMEOUT, plus a coverage guard that every test lands in exactly one
# shard. The old catch-all shard 4 was split into 4/7/8 by name group.
# The ADR-0010 exactly-once proptest runs in no shard (shard 8 skips it): under
# Miri even 2 cases x 50 ops of the default value generator run for tens of
# minutes. Its tree-borrows 500-op run is the dedicated PC gate
# (pc-miri-gate.sh, -Zmiri-disable-isolation so the VIEW_PROPTEST_* knobs
# apply); the guard accepts exactly that one test in no shard.
bash scripts/miri-encodings-shard.sh guard
for shard in 1 2 3 4 5 6 7 8; do
  MIRIFLAGS="$MIRIFLAGS -Zmiri-strict-provenance" bash scripts/miri-encodings-shard.sh "$shard"
done
echo; echo "check.sh: ALL PASSED"
