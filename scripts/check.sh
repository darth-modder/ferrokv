#!/usr/bin/env bash
# Full local gate: fmt, clippy (3 allocators), tests (default + jemalloc), Miri.
#
# Resumable runs (power-cut recovery; see artifacts/ci-pipeline/RESUME.md):
#   CHECK_STATE_DIR=<dir>  after a step fully succeeds, write <dir>/<n>-<slug>.ok
#                          containing the HEAD sha. Nothing is ever deleted.
#   CHECK_RESUME=1         skip a step whose marker carries the SAME HEAD sha
#                          and print "skip (done)". A marker from another sha is
#                          ignored (never trusted, never removed).
#   CHECK_ONLY=<regex>     run only steps whose "<slug> <title>" matches (test
#                          aid; unset = all steps).
# With neither CHECK_STATE_DIR nor CHECK_RESUME set, this script behaves exactly
# as it always has: same steps, same order, same output, same exit codes.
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
# M3: when a reference tree is configured, the G12 oracle must RUN, not skip.
# Every nextest step below that reaches the oracle is then mandatory.
if [ -n "${FERROKV_VALKEY_REF_DIR:-}" ]; then
    export FERROKV_REQUIRE_ORACLE="${FERROKV_REQUIRE_ORACLE:-1}"
fi
# L4: the server oracle/parity tests (hexpire_parity, the G12 oracle) take the
# binary from VALKEY_SERVER with no repo-relative fallback.
if [ -z "${VALKEY_SERVER:-}" ] && [ -x "$PWD/../reference/valkey-9.1.2/src/valkey-server" ]; then
    export VALKEY_SERVER="$(cd "$PWD/../reference/valkey-9.1.2/src" && pwd)/valkey-server"
fi
# Miri defaults live here (not in one step) so a resumed run that skips the
# first Miri step still has the same MIRI_TIMEOUT/MIRIFLAGS for later steps.
MIRI_TIMEOUT="${MIRI_TIMEOUT:-3600}"
export MIRI_TIMEOUT
MIRIFLAGS="${MIRIFLAGS:--Zmiri-disable-isolation}"

HEAD_SHA="$(git rev-parse HEAD 2>/dev/null || true)"
# L5: markers are written under CHECK_STATE_DIR; a relative value would move
# with the caller's cwd. Require an absolute path.
if [ -n "${CHECK_STATE_DIR:-}" ] && [ "${CHECK_STATE_DIR#/}" = "$CHECK_STATE_DIR" ]; then
  echo "check.sh: CHECK_STATE_DIR must be an absolute path: $CHECK_STATE_DIR" >&2
  exit 2
fi
# L1: an empty HEAD must never match an empty marker. Only refuse when a marker
# or resume was actually requested; the plain gate keeps its old behaviour.
if [ -z "$HEAD_SHA" ] && { [ -n "${CHECK_STATE_DIR:-}" ] || [ "${CHECK_RESUME:-0}" = "1" ]; }; then
  echo "check.sh: cannot resolve HEAD, but CHECK_STATE_DIR/CHECK_RESUME is set; refusing" >&2
  exit 2
fi
# M5: a resumed/stateful run must describe exactly this tree. Refuse a dirty
# worktree up front, and re-check before every success marker, so a step that
# passed on a different tree can never be skipped (a false green).
ensure_clean_tree() {
  [ -n "${CHECK_STATE_DIR:-}" ] || [ "${CHECK_RESUME:-0}" = "1" ] || return 0
  local dirty
  dirty=$(git status --porcelain 2>/dev/null || true)
  if [ -n "$dirty" ]; then
    echo "check.sh: working tree is dirty; refusing (a skipped step would not describe this tree)" >&2
    printf '%s\n' "$dirty" >&2
    exit 2
  fi
}
ensure_clean_tree
# M4: a marker also names the exact gate that wrote it. A step is skipped only
# when both the HEAD sha and this script's hash match; an edited check.sh at the
# same sha therefore re-runs instead of skipping.
CHECK_SCRIPT_HASH="$(sha256sum scripts/check.sh 2>/dev/null | awk '{print $1}')"
[ -n "$CHECK_SCRIPT_HASH" ] || CHECK_SCRIPT_HASH="unknown"
marker_payload() { printf '%s %s' "$HEAD_SHA" "$CHECK_SCRIPT_HASH"; }
step_num=0
step_slug=""

step() { echo; echo "=== $* ==="; }

step_marker_path() { printf '%s/%02d-%s.ok' "$1" "$2" "$3"; }
substep_marker_path() { printf '%s/%02d-%s.%s.ok' "$1" "$2" "$3" "$4"; }

resume_enabled() { [ "${CHECK_RESUME:-0}" = "1" ] && [ -n "${CHECK_STATE_DIR:-}" ]; }

marker_ok() { # path
  [ -n "${CHECK_STATE_DIR:-}" ] && [ -f "$1" ] && [ "$(cat "$1" 2>/dev/null)" = "$(marker_payload)" ]
}

marker_matches() { # dir num slug
  marker_ok "$(step_marker_path "$1" "$2" "$3")"
}

write_marker() { # dir num slug
  [ -n "${CHECK_STATE_DIR:-}" ] || return 0
  ensure_clean_tree
  mkdir -p "$CHECK_STATE_DIR"
  printf '%s\n' "$(marker_payload)" > "$(step_marker_path "$1" "$2" "$3")"
}

substep_done() { # dir num slug sub
  marker_ok "$(substep_marker_path "$1" "$2" "$3" "$4")"
}

mark_substep_done() { # dir num slug sub
  [ -n "${CHECK_STATE_DIR:-}" ] || return 0
  ensure_clean_tree
  mkdir -p "$CHECK_STATE_DIR"
  printf '%s\n' "$(marker_payload)" > "$(substep_marker_path "$1" "$2" "$3" "$4")"
}

# L7: run_step must be called at top level, never inside `if`, `||` or `!`.
# Those contexts suspend `set -e`, so a failing step could fall through to the
# next call (and its success marker).
matched_steps=0
run_step() { # slug title function
  local slug=$1 title=$2 fn=$3
  step_num=$((step_num + 1))
  if [ -n "${CHECK_ONLY:-}" ] && ! [[ "$slug $title" =~ $CHECK_ONLY ]]; then
    return 0
  fi
  matched_steps=$((matched_steps + 1))
  step_slug=$slug
  if resume_enabled && marker_matches "${CHECK_STATE_DIR:-}" "$step_num" "$slug"; then
    step "$title"
    echo "skip (done)"
    return 0
  fi
  step "$title"
  "$fn"
  write_marker "${CHECK_STATE_DIR:-}" "$step_num" "$slug"
}

step_01_quicklist() {
  scripts/check_quicklist_sites.sh --selftest
  scripts/check_quicklist_sites.sh
}

step_02_adr0010_1a() {
  # Runs scripts/ci-1a.sh: the seam allowlist (including the clippy.toml ban
  # pins and the defrag sites), the clippy forge REDs (run A: production bans
  # in every spelling; run A2: gated seams E0599 downstream; run B: gated seams
  # denied under oracle-seams), and the free-site / ptr-cast / blocking-call
  # inventories. This is what makes the H1 funnel-boundary claim CI-enforced
  # rather than manual-only (round-3 review F1).
  timeout 1800 scripts/ci-1a.sh
}

step_03_workflows_yaml() {
  python3 -I -c "import yaml" || { echo "PyYAML missing: cannot validate workflow YAML"; exit 1; }
  for f in .github/workflows/*.yml; do
    python3 -I -c "import yaml,sys; yaml.safe_load(open(sys.argv[1]))" "$f" || { echo "INVALID YAML: $f"; exit 1; }
  done
}

step_04_zsl_span0() {
  scripts/check_zsl_span0.sh --selftest
  scripts/check_zsl_span0.sh
}

step_05_port_citations() {
  python3 -I scripts/check-citations.py
}

step_06_oracle_seams_isolation() {
  # Root resolve with no -p: the inverted feature tree of encodings must not
  # mention the dev-only oracle crate or its oracle-seams feature.
  # M1: capture cargo's own status first. `if cargo tree ... | grep` would treat
  # a failed cargo (empty stdout, grep exit 1) as "no violation" and write the
  # success marker; that is a false green. Step 07 has always done it this way.
  local tree_out
  if ! tree_out=$(cargo tree -e features -i encodings); then
    echo "cargo tree -e features -i encodings failed" >&2
    return 1
  fi
  if printf '%s\n' "$tree_out" | grep -E "encodings-oracle|oracle-seams"; then
    echo "H2 violation: default-members pulls oracle-seams into normal builds" >&2
    exit 1
  fi
}

step_07_encodings_tree() {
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
}

step_08_cargo_fmt() {
  timeout 300 cargo fmt --all --check
}

step_09_clippy_default() {
  timeout 1200 cargo clippy --workspace --all-targets -- -D warnings
}

step_10_clippy_encodings_oracle() {
  timeout 1200 cargo clippy -p encodings-oracle --all-targets -- -D warnings
}

step_11_clippy_snapshot_thread() {
  timeout 1200 cargo clippy --workspace --all-targets --features snapshot-thread -- -D warnings
}

step_12_clippy_jemalloc() {
  timeout 1200 cargo clippy -p keyspace -p encodings -p encodings-oracle --all-targets --features jemalloc -- -D warnings
}

step_13_clippy_mimalloc() {
  timeout 1200 cargo clippy -p keyspace -p encodings -p encodings-oracle --all-targets --features mimalloc -- -D warnings
}

step_14_clippy_server_jemalloc() {
  timeout 1200 cargo clippy -p server --all-targets --features jemalloc -- -D warnings
}

step_15_clippy_server_mimalloc() {
  timeout 1200 cargo clippy -p server --all-targets --features mimalloc -- -D warnings
}

step_16_clippy_keyspace_server() {
  timeout 1200 cargo clippy -p keyspace -p server --features mimalloc -- -D warnings
  timeout 1200 cargo clippy -p keyspace -p server --features mimalloc --all-targets -- -D warnings
  timeout 1200 cargo clippy -p keyspace -p server --features jemalloc --all-targets -- -D warnings
  timeout 1200 cargo clippy -p keyspace -p server --all-targets -- -D warnings
}

step_17_nextest_workspace_release() {
  # Includes crates/encodings (listpack, LZF and quicklist unit tests) and crates/encodings-oracle: the differential
  # tests against Valkey's C listpack.c, quicklist.c and lzf (vendored, compiled for those tests
  # only; skipped on Windows) and the 1M-op fuzzes.
  # NOTE (ADR-0010 (c) step 1a H1b/F12): a `--workspace` test build unifies the
  # `oracle-seams` cargo feature into the `encodings` rlib that the
  # keyspace/server test binaries link. Production builds never do this
  # (`default-members` excludes the oracle; the CI tree gate pins it), and the
  # step below exercises the production feature set explicitly.
  timeout 2400 cargo nextest run --workspace --release
}

step_18_nextest_keyspace_server_prod() {
  # F12 companion to the workspace run above: builds and runs the keyspace and
  # server tests WITHOUT the oracle in the unit, so no `oracle-seams`
  # unification can leak into the tested `encodings` rlib. nextest (one process
  # per test, same package selection and feature resolution as `cargo test`):
  # the view/snapshot tests assert process-global accounting (qlist orphan bytes,
  # the SnapshotBuffer category), which parallel threads in one process corrupt
  # (ci 9b42416: two default_view_tests saw each other's orphans).
  timeout 2400 cargo nextest run -p keyspace -p server
}

step_19_nextest_encodings_oracle_release() {
  # ADR-0010 (c) step 1a H1b: `default-members` excludes the oracle so plain
  # workspace builds cannot unify `oracle-seams` into production crates.
  timeout 2400 cargo nextest run -p encodings-oracle --release
}

step_20_nextest_snapshot_thread_release() {
  timeout 2400 cargo nextest run --workspace --release --features snapshot-thread
}

step_21_nextest_server_allocators() {
  # The server binary with AccountedAllocator installed by alloc-acct itself (the `global` feature).
  timeout 2400 cargo nextest run -p server --release --features jemalloc
  timeout 2400 cargo nextest run -p server --release --features mimalloc
}

step_22_nextest_keyspace_jemalloc() {
  timeout 2400 cargo nextest run -p keyspace --release --features jemalloc
}

step_23_nextest_encodings_jemalloc() {
  # Size-class path: the listpack queries the block's size class, so the test binaries install
  # AccountedAllocator as the global allocator. Blobs are compared with the C oracle; request
  # traces are off because in-class growth skips realloc.
  timeout 2400 cargo nextest run -p encodings -p encodings-oracle --release --features jemalloc
  # Same listpack tests plus the large grow/shrink test under the Layout-size-checking allocator.
  timeout 2400 cargo nextest run -p encodings --release --features jemalloc,size-check --lib
}

step_24_nextest_encodings_mimalloc() {
  timeout 2400 cargo nextest run -p encodings -p encodings-oracle --release --features mimalloc
  # Same listpack tests plus the large grow/shrink test under the Layout-size-checking allocator.
  timeout 2400 cargo nextest run -p encodings --release --features mimalloc,size-check --lib
}

step_25_nextest_encodings_oracle_debug() {
  # Release runs compile out debug_assert!; run the listpack, LZF and quicklist tests (and the
  # C-oracle comparisons, with smaller case counts) once with debug assertions on.
  LP_PROPTEST_CASES=2000 QL_PROPTEST_CASES=1000 LZF_PROPTEST_CASES=2000 \
    timeout 2400 cargo nextest run -p encodings -p encodings-oracle
}

step_26_doc_tests_encodings() {
  timeout 1200 cargo test --doc -p encodings --release
}

step_27_nextest_alloc_acct_guard() {
  timeout 1200 cargo nextest run -p alloc-acct --features jemalloc
}

step_28_nextest_snapshot_thread_debug() {
  # The release runs compile out debug_assert!, so run the thread snapshot tests once in the
  # debug profile to execute the debug-only invariants natively. `thread_` covers the 3-ii
  # thread-build attach/detach tests.
  timeout 2400 cargo nextest run -p keyspace --features snapshot-thread thread_
  # 3-iv: the server's real thread-build attach/kill tests. The filter selects
  # every `thread_*` test, including the native `thread_c5_server_tests`; no
  # `--no-tests=pass`, so an empty selection is a failure.
  timeout 2400 cargo nextest run -p server --features snapshot-thread thread_
}

step_29_miri_keyspace() {
  # Miri is ~1000x slower and can exceed the default budget on a shared/contended host;
  # allow an override without weakening the checks.
  echo "MIRIFLAGS=$MIRIFLAGS"
  MIRIFLAGS="$MIRIFLAGS" timeout "$MIRI_TIMEOUT" cargo +nightly miri test -p keyspace
  # FU-RDB-LOAD-LEAK: the RDB hash/set builder finish tests also pin both
  # aliasing models with strict provenance. Miri's leak check is on by default
  # (no -Zmiri-ignore-leaks), so a builder that skips Drop is reported here.
  local filter flags
  for filter in rdb_hash_builder rdb_set_builder; do
    flags="-Zmiri-disable-isolation -Zmiri-strict-provenance"
    echo "MIRIFLAGS=$flags"
    MIRIFLAGS="$flags" \
      timeout "$MIRI_TIMEOUT" cargo +nightly miri test -p keyspace --lib -- "$filter"
    flags="-Zmiri-tree-borrows -Zmiri-disable-isolation -Zmiri-strict-provenance"
    echo "MIRIFLAGS=$flags"
    MIRIFLAGS="$flags" \
      timeout "$MIRI_TIMEOUT" cargo +nightly miri test -p keyspace --lib -- "$filter"
  done
}

step_30_miri_keyspace_snapshot_thread() {
  # One invocation (and one MIRI_TIMEOUT) per test binary: the library tests (with the ADR-0008 view
  # storms), the scan property test and the snapshot-stream tests together outgrew a single budget.
  # `--doc` keeps a future keyspace doctest from being skipped silently (review 2b L4).
  local target sub skip flags
  for target in --lib "--test properties" "--test snapshot_stream" --doc; do
    sub=$(printf '%s' "$target" | tr -c 'A-Za-z0-9._-' '_')
    if resume_enabled && substep_done "${CHECK_STATE_DIR:-}" "$step_num" "$step_slug" "target-$sub"; then
      echo "target $target: skip (done)"
      continue
    fi
    # The rclone tests have a 3 h `MIRI_WAIT_SECS` bound each and their own
    # many-seeds step (37); skip them here so the `--lib` target stays in budget.
    skip=""
    [ "$target" = "--lib" ] && skip="-- --skip miri_two_thread_rclone"
    flags="$MIRIFLAGS -Zmiri-strict-provenance"
    echo "MIRIFLAGS=$flags"
    # shellcheck disable=SC2086
    MIRIFLAGS="$flags" timeout "$MIRI_TIMEOUT" cargo +nightly miri test -p keyspace --features snapshot-thread $target $skip
    mark_substep_done "${CHECK_STATE_DIR:-}" "$step_num" "$step_slug" "target-$sub"
  done
}

step_31_miri_keyspace_two_thread_64() {
  # The two-thread tests (small table, chained table, chain created during the scan, the ADR-0008 view storms
  # incl. the LZF depth-1 case, the visited-list DEL/SET and the abort/flush ones) race a real reader against the executor.
  # Many seeds with a high preemption rate explore far more schedules than the default one.
  # The scheme-C clone writer tests have their own dedicated step below, so skip
  # them here (they are unmarshalled plan tests, not snapshot-thread reader races).
  local flags="-Zmiri-disable-isolation -Zmiri-strict-provenance -Zmiri-many-seeds=0..64 -Zmiri-preemption-rate=0.5"
  echo "MIRIFLAGS=$flags"
  MIRIFLAGS="$flags" \
    timeout "$MIRI_TIMEOUT" cargo +nightly miri test -p keyspace --features snapshot-thread -- miri_two_thread --skip miri_two_thread_clone --skip miri_two_thread_rclone
}

step_32_miri_keyspace_clone_writer() {
  # Map §E: the scheme-C clone writer/pump/abort/pin races get their own
  # many-seeds runs in both models. The filter is an exact prefix group
  # (`miri_two_thread_clone_*`), separate from the snapshot-thread step above.
  local flags_sb flags_tb
  flags_sb="-Zmiri-disable-isolation -Zmiri-strict-provenance -Zmiri-many-seeds=0..64 -Zmiri-preemption-rate=0.5"
  echo "MIRIFLAGS=$flags_sb"
  MIRIFLAGS="$flags_sb" \
    timeout "$MIRI_TIMEOUT" cargo +nightly miri test -p keyspace --lib -- miri_two_thread_clone
  flags_tb="-Zmiri-tree-borrows -Zmiri-disable-isolation -Zmiri-strict-provenance -Zmiri-many-seeds=0..16 -Zmiri-preemption-rate=0.5"
  echo "MIRIFLAGS=$flags_tb"
  MIRIFLAGS="$flags_tb" \
    timeout "$MIRI_TIMEOUT" cargo +nightly miri test -p keyspace --lib -- miri_two_thread_clone
}

step_33_loom() {
  scripts/loom.sh
}

step_34_miri_encodings_shards() {
  # ADR-0010 (c) 2a-i gate infrastructure: eight disjoint shards, each with its
  # own MIRI_TIMEOUT, plus a coverage guard that every test lands in exactly one
  # shard. The old catch-all shard 4 was split into 4/7/8 by name group.
  # The ADR-0010 exactly-once proptest runs in no shard (shard 8 skips it): under
  # Miri even 2 cases x 50 ops of the default value generator run for tens of
  # minutes. Its tree-borrows 500-op run is the dedicated PC gate
  # (pc-miri-gate.sh, -Zmiri-disable-isolation so the VIEW_PROPTEST_* knobs
  # apply); the guard accepts exactly that one test in no shard.
  bash scripts/miri-encodings-shard.sh guard
  local shard flags
  flags="$MIRIFLAGS -Zmiri-strict-provenance"
  for shard in 1 2 3 4 5 6 7 8; do
    if resume_enabled && substep_done "${CHECK_STATE_DIR:-}" "$step_num" "$step_slug" "shard-$shard"; then
      echo "shard $shard: skip (done)"
      continue
    fi
    echo "MIRIFLAGS=$flags"
    MIRIFLAGS="$flags" bash scripts/miri-encodings-shard.sh "$shard"
    mark_substep_done "${CHECK_STATE_DIR:-}" "$step_num" "$step_slug" "shard-$shard"
  done
}

step_35_nextest_g14_100mb() {
  # L6: the Q8 ignored G14 acceptance tests (keyspace + server `/_100mb$/`)
  # never ran automatically, and the server's `< 1 s` assert used to fire in
  # the always-run 1 MiB release variant. Run the ignored 100 MiB tests once,
  # serial (`-j 1`) and in release, at the very end so they do not overlap
  # another heavy step.
  timeout 2400 cargo nextest run --release -j 1 --run-ignored only -E 'test(/_100mb$/)'
  # 3-iii: the three keyspace C5 `_100mb` tests live in the `snapshot-thread`
  # build, so the default run above cannot see them. A second, keyspace-only
  # run with the feature exercises their `< 1 s` cells; the server is left out
  # so this stays the keyspace C5 gate (the server's C5 100 MB cell is 3-iv).
  timeout 2400 cargo nextest run --release -j 1 -p keyspace --features snapshot-thread \
    --run-ignored only -E 'test(/_100mb$/)'
  # 3-iv: the server-level C5 100 MB cells (claim, limit, executor over-cap)
  # run on the thread build; keyspace-only above does not see them.
  timeout 2400 cargo nextest run --release -j 1 -p server --features snapshot-thread \
    --run-ignored only -E 'test(/_100mb$/)'
}

step_36_nextest_snapshot_thread_allocators() {
  # 3-ii: no check.sh step covered the thread build with an allocator. Both
  # allocators, release, keyspace + server together (feature unification must
  # not install two global allocators).
  timeout 2400 cargo nextest run -p keyspace -p server --release -j 2 --features snapshot-thread,jemalloc
  timeout 2400 cargo nextest run -p server --release -j 2 --features snapshot-thread,mimalloc
}

step_37_miri_keyspace_rclone() {
  # 3-ii/3-iii: the three-thread (reader, executor, file writer) clone tests, SB
  # and TB. Full debug ranges (Fable fix2): SB seeds 0..64 and TB seeds 0..16,
  # run as sequential windows (SB 0..32 then 32..64; TB 0..8 then 8..16) so each
  # window has its own MIRI_TIMEOUT and resume marker. The earlier halving was
  # not ratified: the 1 h laptop timeout was box thrashing (concurrent
  # interpreters), not Miri CPU. Measured laptop total: 152 min for the four
  # debug windows, 158 min for all six. On the fix1 head (with the new M3(b)
  # live-claim test) the same windows measure 189 min and 199 min. (The PC CI
  # wraps check.sh in `timeout 43200`; raised from 30000 in the PC tooling, not
  # in-repo.)
  #
  # L4: step 37's windows use their own MIRI_TIMEOUT_RCLONE (default 14400), not
  # the repo-wide MIRI_TIMEOUT (default 3600). The SB debug windows alone take
  # ~70 min each, so a stock local `check.sh` would otherwise fail step 37. The
  # PC CI may still set MIRI_TIMEOUT/MIRI_TIMEOUT_RCLONE explicitly.
  #
  # The two `--release` windows (M2) are the only ones that exercise the
  # marked-unvisited backstop under a live reader claim: the debug profile's G11
  # guard panics the reader before the DEL, so the release-only backstop path is
  # not reached there. They run `_under_claim`, which selects
  # `miri_two_thread_rclone_orphan_del_under_claim` and the M3(b) live-claim
  # residual `miri_two_thread_rclone_bypassed_belt_hset_under_claim`.
  local window flags seeds filter release
  local rclone_timeout="${MIRI_TIMEOUT_RCLONE:-14400}"
  for window in sb-0-32 sb-32-64 tb-0-8 tb-8-16 sb-release-0-8 tb-release-0-4; do
    if resume_enabled && substep_done "${CHECK_STATE_DIR:-}" "$step_num" "$step_slug" "seeds-$window"; then
      echo "seeds $window: skip (done)"
      continue
    fi
    release=""
    case "$window" in
      sb-0-32)
        flags="-Zmiri-disable-isolation -Zmiri-strict-provenance"
        seeds="-Zmiri-many-seeds=0..32 -Zmiri-preemption-rate=0.5"
        filter="miri_two_thread_rclone"
        ;;
      sb-32-64)
        flags="-Zmiri-disable-isolation -Zmiri-strict-provenance"
        seeds="-Zmiri-many-seeds=32..64 -Zmiri-preemption-rate=0.5"
        filter="miri_two_thread_rclone"
        ;;
      tb-0-8)
        flags="-Zmiri-tree-borrows -Zmiri-disable-isolation -Zmiri-strict-provenance"
        seeds="-Zmiri-many-seeds=0..8 -Zmiri-preemption-rate=0.5"
        filter="miri_two_thread_rclone"
        ;;
      tb-8-16)
        flags="-Zmiri-tree-borrows -Zmiri-disable-isolation -Zmiri-strict-provenance"
        seeds="-Zmiri-many-seeds=8..16 -Zmiri-preemption-rate=0.5"
        filter="miri_two_thread_rclone"
        ;;
      sb-release-0-8)
        flags="-Zmiri-disable-isolation -Zmiri-strict-provenance"
        seeds="-Zmiri-many-seeds=0..8 -Zmiri-preemption-rate=0.5"
        filter="_under_claim"
        release="--release"
        ;;
      tb-release-0-4)
        flags="-Zmiri-tree-borrows -Zmiri-disable-isolation -Zmiri-strict-provenance"
        seeds="-Zmiri-many-seeds=0..4 -Zmiri-preemption-rate=0.5"
        filter="_under_claim"
        release="--release"
        ;;
      *) echo "unknown rclone window: $window" >&2; return 1 ;;
    esac
    echo "MIRIFLAGS=$flags $seeds"
    MIRIFLAGS="$flags $seeds" \
      timeout "$rclone_timeout" cargo +nightly miri test $release -p keyspace --features snapshot-thread --lib -- $filter
    mark_substep_done "${CHECK_STATE_DIR:-}" "$step_num" "$step_slug" "seeds-$window"
  done
}

step_38_clippy_gate_negative_hooks() {
  # ADR-0010 (c) step 4e-2h: the non-default test-only hook feature must keep
  # compiling clean under the full lint set. The feature is a server-only
  # debug surface; the release binary is exercised by step 39's nextest run.
  timeout 1200 cargo clippy -p server --all-targets --features gate-negative-hooks -- -D warnings
}

step_39_nextest_gate_negative_hooks() {
  # ADR-0010 (c) step 4e-2h: the gate negative-proof hooks and the proofs that
  # without the feature the CONFIG names are rejected. Both profiles, because
  # the copy-step and attach-sleep assertions are timing assertions.
  timeout 2400 cargo nextest run -p server --features gate-negative-hooks \
    -E 'test(disabled_counter_is_omitted_from_info) | test(attach_sleep_raises_bgsave_start_cost) | test(copy_step_sleep_raises_copy_and_pump_maxima) | test(copy_step_spin_raises_copy_step_max_on_cpu) | test(copy_step_sleep_is_never_voidable) | test(copy_step_spin_and_sleep_are_exclusive)'
  timeout 2400 cargo nextest run -p server --release --features gate-negative-hooks \
    -E 'test(disabled_counter_is_omitted_from_info) | test(attach_sleep_raises_bgsave_start_cost) | test(copy_step_sleep_raises_copy_and_pump_maxima) | test(copy_step_spin_raises_copy_step_max_on_cpu) | test(copy_step_sleep_is_never_voidable) | test(copy_step_spin_and_sleep_are_exclusive)'
  timeout 2400 cargo nextest run -p server \
    -E 'test(gate_negative_config_names_are_rejected_without_the_feature)'
}

step_40_nextest_gate_g9_throttle() {
  # ADR-0010 (c) step 4e-2i fix1 F2: the G9 writer-throttle feature must run in
  # both profiles (the timing assertions differ under optimisation) and in the
  # thread build, where the same writer thread is fed by the reader. The
  # no-feature rejection test runs in the default server set (step 18/20).
  local filter='test(g9_) | test(with_feature_the_throttle_name_is_accepted_and_applied)'
  timeout 2400 cargo nextest run -p server --features gate-g9-throttle -E "$filter"
  timeout 2400 cargo nextest run -p server --release --features gate-g9-throttle -E "$filter"
  timeout 2400 cargo nextest run -p server --release --features gate-g9-throttle,snapshot-thread -E "$filter"
}

run_step quicklist-sites "quicklist unshare/release sites (ADR-0008 CI grep)" step_01_quicklist
run_step adr-0010-1a-guards "ADR-0010 (c) step 1a guards (funnel seams, forge REDs, free/ptr/blocking)" step_02_adr0010_1a
run_step workflows-yaml "workflows are valid YAML" step_03_workflows_yaml
run_step zsl-span0 "zsl span0 discipline (ADR-0012 Q2(b) CI grep + oracle manifest)" step_04_zsl_span0
run_step port-citations "port citations (every citation names a real C file/symbol)" step_05_port_citations
run_step oracle-seams-isolation "oracle-seams isolation (H2: default-members excludes encodings-oracle)" step_06_oracle_seams_isolation
run_step encodings-tree "encodings tree: no oracle-seams in the keyspace/server normal+dev graph (ADR-0010 (c) step 1d R1)" step_07_encodings_tree
run_step cargo-fmt "cargo fmt --check" step_08_cargo_fmt
run_step clippy-default "clippy (default)" step_09_clippy_default
run_step clippy-encodings-oracle "clippy (encodings-oracle: not a default workspace member, clip explicitly)" step_10_clippy_encodings_oracle
run_step clippy-snapshot-thread "clippy (snapshot-thread)" step_11_clippy_snapshot_thread
run_step clippy-jemalloc "clippy (jemalloc)" step_12_clippy_jemalloc
run_step clippy-mimalloc "clippy (mimalloc)" step_13_clippy_mimalloc
run_step clippy-server-jemalloc "clippy (server, jemalloc: AccountedAllocator is the global allocator)" step_14_clippy_server_jemalloc
run_step clippy-server-mimalloc "clippy (server, mimalloc)" step_15_clippy_server_mimalloc
run_step clippy-keyspace-server "clippy (keyspace + server together: feature unification must not give two global allocators)" step_16_clippy_keyspace_server
run_step nextest-workspace-release "nextest (release, workspace)" step_17_nextest_workspace_release
run_step nextest-keyspace-server-prod "test binaries (keyspace + server, production feature set: no oracle)" step_18_nextest_keyspace_server_prod
run_step nextest-encodings-oracle-release "nextest (release, encodings-oracle: not a default member, run explicitly)" step_19_nextest_encodings_oracle_release
run_step nextest-snapshot-thread-release "nextest (release, snapshot-thread)" step_20_nextest_snapshot_thread_release
run_step nextest-server-allocators "nextest (release, server, jemalloc and mimalloc)" step_21_nextest_server_allocators
run_step nextest-keyspace-jemalloc "nextest (release, jemalloc)" step_22_nextest_keyspace_jemalloc
run_step nextest-encodings-jemalloc "nextest (encodings, jemalloc)" step_23_nextest_encodings_jemalloc
run_step nextest-encodings-mimalloc "nextest (encodings, mimalloc)" step_24_nextest_encodings_mimalloc
run_step nextest-encodings-oracle-debug "nextest (encodings + oracle, debug profile)" step_25_nextest_encodings_oracle_debug
run_step doc-tests-encodings "doc tests (encodings: the ViewSlot lifetime compile_fail)" step_26_doc_tests_encodings
run_step nextest-alloc-acct-guard "nextest (alloc-acct guard, debug, jemalloc)" step_27_nextest_alloc_acct_guard
run_step nextest-snapshot-thread-debug "nextest (debug, snapshot-thread)" step_28_nextest_snapshot_thread_debug
run_step miri-keyspace "miri (keyspace)" step_29_miri_keyspace
run_step miri-keyspace-snapshot-thread "miri (keyspace, snapshot-thread)" step_30_miri_keyspace_snapshot_thread
run_step miri-keyspace-two-thread-64 "miri (keyspace, snapshot-thread two-thread tests, 64 seeds)" step_31_miri_keyspace_two_thread_64
run_step miri-keyspace-clone-writer "miri (keyspace, clone writer two-thread tests, SB 64 seeds and TB 16 seeds)" step_32_miri_keyspace_clone_writer
run_step loom "loom (green run and every RED must fail)" step_33_loom
run_step miri-encodings-shards "miri (encodings unit tests, sharded; encodings-oracle is a C-linked test crate, not run under Miri)" step_34_miri_encodings_shards
run_step nextest-g14-100mb "nextest (release, ignored 100 MiB G14 Q8 acceptance, serial, at the very end)" step_35_nextest_g14_100mb
run_step nextest-snapshot-thread-allocators "nextest (release, snapshot-thread + jemalloc/mimalloc; ADR-0010 (c) 3-ii)" step_36_nextest_snapshot_thread_allocators
run_step miri-keyspace-rclone "miri (keyspace, snapshot-thread three-thread rclone tests, SB 64 seeds and TB 16 seeds in two windows each; ADR-0010 (c) 3-ii)" step_37_miri_keyspace_rclone
run_step clippy-gate-negative-hooks "clippy (server, gate-negative-hooks; ADR-0010 (c) 4e-2h)" step_38_clippy_gate_negative_hooks
run_step nextest-gate-negative-hooks "nextest (server, gate-negative-hooks proofs and the no-feature rejection; ADR-0010 (c) 4e-2h)" step_39_nextest_gate_negative_hooks
run_step nextest-gate-g9-throttle "nextest (server, gate-g9-throttle debug/release plus the thread build; ADR-0010 (c) 4e-2i fix1)" step_40_nextest_gate_g9_throttle
# M8: a CHECK_ONLY run tested only the selected steps; never claim the full gate.
# M6: a CHECK_ONLY filter that matches nothing (including an invalid regex) is
# a failed run, not a vacuous success.
if [ -n "${CHECK_ONLY:-}" ]; then
  if [ "$matched_steps" -eq 0 ]; then
    echo "check.sh: CHECK_ONLY matched no steps ($CHECK_ONLY); failing" >&2
    exit 3
  fi
  echo; echo "check.sh: ALL SELECTED STEPS PASSED"
else
  echo; echo "check.sh: ALL PASSED"
fi
