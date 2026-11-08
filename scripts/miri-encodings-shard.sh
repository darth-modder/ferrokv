#!/usr/bin/env bash
# ADR-0010 (c) 2a-i gate infrastructure: shard the encodings Miri step.
#
#   scripts/miri-encodings-shard.sh guard   # coverage guard (all tests)
#   scripts/miri-encodings-shard.sh N       # run shard N (1..6)
#
# Each shard is one `cargo +nightly miri test -p encodings --lib` invocation,
# so each gets its own `timeout "$MIRI_TIMEOUT"`. The shards are disjoint by
# construction (shard 4 skips exactly the prefixes of shards 1-3; shard 5 skips
# every view test; shard 6 skips every hashtable test).
#
# `hashtable::view::tests::proptest_exactly_once` is the documented PC
# tree-borrows gate, not part of this step; the guard asserts it is assigned to
# shard 4 and shard 4 skips it, so it can never silently escape Miri.
#
# MIRI_TIMEOUT and MIRIFLAGS are taken from the environment (check.sh sets
# them; phase1-gate passes its own).
set -u
export LC_ALL=C
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/.." && pwd)
cd "$root"

# Shard 3: the adopt/reclaim/pin/free family. Shard 4 skips exactly these
# prefixes, so the two stay in step.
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

list_tests() {
  cargo test -p encodings --lib -- --list 2>/dev/null | sed -n 's/: test$//p'
}

guard() {
  list_tests | python3 "$here/miri-encodings-shard-guard.py" "${SHARD3[@]}"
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
      local skips=()
      local p
      skips+=(--skip "hashtable::view::tests::retire_")
      skips+=(--skip "hashtable::view::tests::partial_")
      for p in "${SHARD3[@]}"; do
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
      echo "usage: $0 {guard|1|2|3|4|5|6}" >&2
      return 2
      ;;
  esac
}

case "${1:-}" in
  guard) guard ;;
  1|2|3|4|5|6) run_shard "$1" ;;
  *)
    echo "usage: $0 {guard|1|2|3|4|5|6}" >&2
    exit 2
    ;;
esac
