#!/usr/bin/env bash
# ADR-0010 (c) 2a-i gate infrastructure: shard the encodings Miri step.
#
#   scripts/miri-encodings-shard.sh guard   # coverage guard (all tests)
#   scripts/miri-encodings-shard.sh N       # run shard N (1..8)
#
# Each shard is one `cargo +nightly miri test -p encodings --lib` invocation,
# so each gets its own `timeout "$MIRI_TIMEOUT"`. The shards are disjoint by
# construction (shard 8 skips exactly the prefixes of shards 1-4/7; shard 5
# skips every view test; shard 6 skips every hashtable test).
#
# The old shard-4 catch-all is split into three name groups (shards 4, 7 and
# 8) because it no longer fit one budget on the laptop. Grouped by laptop
# per-test Miri timings (2026-11-09; the PC runs ~2-3x faster): shard 4 holds the
# abort-shrink/shrink family (~1745 s), shard 7 the block-by-index/copy-step
# family (~957 s), and shard 8 the remainder (~300 s).
#
# `hashtable::view::tests::proptest_exactly_once` is the documented PC
# tree-borrows gate, not part of this step; the guard asserts it is assigned to
# no shard and shard 8 skips it, so it can never silently escape Miri.
#
# MIRI_TIMEOUT and MIRIFLAGS are taken from the environment (check.sh exports
# them; phase1-gate passes its own).
set -u
export LC_ALL=C
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/.." && pwd)
cd "$root"

# Shard 3: the adopt/reclaim/pin/free family. Shard 8 skips exactly these
# prefixes, so they stay in step.
SHARD3=(
  "hashtable::view::tests::adopt_"
  "hashtable::view::tests::reclaim_"
  "hashtable::view::tests::pinned_"
  "hashtable::view::tests::in_flight"
  "hashtable::view::tests::bio_hooks"
  "hashtable::view::tests::red_reclaim"
  "hashtable::view::tests::red_adopt"
  "hashtable::view::tests::red_pin"
  "hashtable::view::tests::red_free"
  "hashtable::view::tests::red_abort_free"
  "hashtable::view::tests::red_pinned"
)

# Shard 4: the abort-shrink/shrink family (the laptop's heaviest tests).
SHARD4=(
  "hashtable::view::tests::red_abort_shrink_"
  "hashtable::view::tests::red_shrink_"
)

# Shard 7: the block-by-index and copy-step family.
SHARD7=(
  "hashtable::view::tests::red_block_"
  "hashtable::view::tests::copy_step_"
  "hashtable::view::tests::copy_range_"
)

list_tests() {
  cargo test -p encodings --lib -- --list 2>/dev/null | sed -n 's/: test$//p'
}

guard() {
  list_tests | python3 "$here/miri-encodings-shard-guard.py" \
    --shard3 "${SHARD3[@]}" --shard4 "${SHARD4[@]}" --shard7 "${SHARD7[@]}"
}

run_shard() {
  local shard=$1
  local timeout_s=${MIRI_TIMEOUT:-3600}
  case "$shard" in
    1)
      MIRIFLAGS="$MIRIFLAGS" timeout "$timeout_s" cargo +nightly miri test \
        -p encodings --lib -- "hashtable::view::tests::retire_"
      ;;
    2)
      MIRIFLAGS="$MIRIFLAGS" timeout "$timeout_s" cargo +nightly miri test \
        -p encodings --lib -- "hashtable::view::tests::partial_"
      ;;
    3)
      MIRIFLAGS="$MIRIFLAGS" timeout "$timeout_s" cargo +nightly miri test \
        -p encodings --lib -- "${SHARD3[@]}"
      ;;
    4)
      MIRIFLAGS="$MIRIFLAGS" timeout "$timeout_s" cargo +nightly miri test \
        -p encodings --lib -- "${SHARD4[@]}"
      ;;
    7)
      MIRIFLAGS="$MIRIFLAGS" timeout "$timeout_s" cargo +nightly miri test \
        -p encodings --lib -- "${SHARD7[@]}"
      ;;
    8)
      local skips=()
      local p
      skips+=(--skip "hashtable::view::tests::retire_")
      skips+=(--skip "hashtable::view::tests::partial_")
      for p in "${SHARD3[@]}" "${SHARD4[@]}" "${SHARD7[@]}"; do
        skips+=(--skip "$p")
      done
      skips+=(--skip "hashtable::view::tests::proptest_exactly_once")
      MIRIFLAGS="$MIRIFLAGS" timeout "$timeout_s" cargo +nightly miri test \
        -p encodings --lib -- "hashtable::view::tests::" "${skips[@]}"
      ;;
    5)
      MIRIFLAGS="$MIRIFLAGS" timeout "$timeout_s" cargo +nightly miri test \
        -p encodings --lib -- "hashtable::" --skip "hashtable::view::tests::"
      ;;
    6)
      MIRIFLAGS="$MIRIFLAGS" timeout "$timeout_s" cargo +nightly miri test \
        -p encodings --lib -- --skip "hashtable::"
      ;;
    *)
      echo "usage: $0 {guard|1|2|3|4|5|6|7|8}" >&2
      return 2
      ;;
  esac
}

case "${1:-}" in
  guard) guard ;;
  1|2|3|4|5|6|7|8) run_shard "$1" ;;
  *)
    echo "usage: $0 {guard|1|2|3|4|5|6|7|8}" >&2
    exit 2
    ;;
esac
