#!/usr/bin/env bash
# ADR-0010 (c) step 4e-2b: the seeded-mutation REDs for the three benches.
#
# Each RED removes one production line, runs the bench at reduced scale, and
# restores the file from a backup under --scratch. No file is deleted; the
# backup is restored with `cp`. The script exits 0 only when the mutation made
# the bench fail (the visible RED), and nonzero otherwise.
#
#   scripts/adr10-4e2b-reds.sh --red g2b --scratch DIR --valkey-fork-min-ms 10 \
#       [--sweep 1,2] [--100b-mb 1]
#   scripts/adr10-4e2b-reds.sh --red g10 --scratch DIR [--g10-mib 64]
#   scripts/adr10-4e2b-reds.sh --red g1b --scratch DIR [--keys 200]
#
# Run it under the memory scope like the benches themselves.
set -euo pipefail

red=""
scratch=""
spec=""
fork_min=""
fork_min_source=""
g10_mib=""
keys=""

usage() {
  sed -n '2,19p' "$0" >&2
  exit 2
}

while [ $# -gt 0 ]; do
  case "$1" in
    --red) red="${2:?--red needs a value}"; shift 2 ;;
    --scratch) scratch="${2:?--scratch needs a value}"; shift 2 ;;
    --spec) spec="${2:?--spec needs a value}"; shift 2 ;;
    --valkey-fork-min-ms) fork_min="${2:?--valkey-fork-min-ms needs a value}"; shift 2 ;;
    --fork-min-source) fork_min_source="${2:?--fork-min-source needs a value}"; shift 2 ;;
    --g10-mib) g10_mib="${2:?--g10-mib needs a value}"; shift 2 ;;
    --keys) keys="${2:?--keys needs a value}"; shift 2 ;;
    -h|--help) usage ;;
    *) echo "adr10-4e2b-reds.sh: unknown argument: $1" >&2; usage ;;
  esac
done

[ -n "$red" ] && [ -n "$scratch" ] || usage
mkdir -p "$scratch"
here=$(cd "$(dirname "$0")" && pwd)

MUT_FILE=""
MUT_ORIG=""
restore_mutation() {
  if [ -n "$MUT_ORIG" ] && [ -n "$MUT_FILE" ]; then
    cp "$MUT_ORIG" "$MUT_FILE"
  fi
}

mutate() {
  local file="$1" old="$2" new="$3" tag="$4"
  MUT_FILE="$file"
  MUT_ORIG="$scratch/$tag.orig"
  cp "$file" "$MUT_ORIG"
  # Restore on every exit path, including a panic/timeout in the bench.
  trap restore_mutation EXIT
  python3 -I - "$file" "$old" "$new" <<'PY'
import sys
path, old, new = sys.argv[1], sys.argv[2], sys.argv[3]
text = open(path).read()
count = text.count(old)
if count != 1:
    raise SystemExit(f"RED mutation: expected 1 occurrence, found {count}")
open(path, "w").write(text.replace(old, new))
PY
}

restore_and_check() {
  local expect="$1" log="$2"
  restore_mutation
  trap - EXIT
  if grep -qF "$expect" "$log"; then
    echo "RED OK: $expect"
  else
    echo "RED NOT SHOWN: expected '$expect' in:" >&2
    cat "$log" >&2
    return 1
  fi
}

run_bench() {
  local log="$1"; shift
  if "$here/adr10-4e2b.sh" "$@" >"$log" 2>&1; then
    echo "RED NOT SHOWN: the mutated bench passed" >&2
    cat "$log" >&2
    return 1
  fi
  return 0
}

case "$red" in
  g2b)
    [ -n "$spec" ] || { echo "g2b RED requires --spec" >&2; exit 2; }
    [ -n "$fork_min" ] || { echo "g2b RED requires --valkey-fork-min-ms" >&2; exit 2; }
    file="crates/encodings/src/hashtable_view.rs"
    log="$scratch/g2b.log"
    mutate "$file" \
      '            touch_slot(st, ht, blk_pos, root);' \
      '            let _ = (st, ht, blk_pos, root); // RED: capture skipped' \
      g2b
    args=(--bench g2b --spec "$spec" --valkey-fork-min-ms "$fork_min" \
      --fork-min-source "${fork_min_source:-red}" --k-levels 1)
    run_bench "$log" "${args[@]}"
    restore_and_check "the capture copied the crafted chain(s)" "$log"
    ;;
  g10)
    [ -n "$spec" ] || { echo "g10 RED requires --spec" >&2; exit 2; }
    file="crates/encodings/src/hashtable_view.rs"
    log="$scratch/g10.log"
    mutate "$file" \
      'pub(crate) const PARTIAL_STEP_MAX: usize = if cfg!(miri) { 16 * 1024 } else { 256 * 1024 };' \
      'pub(crate) const PARTIAL_STEP_MAX: usize = if cfg!(miri) { 16 * 1024 } else { 256 * 1024 * 1024 };' \
      g10
    args=(--bench g10 --spec "$spec" --g10-mib "${g10_mib:-64}" --reps 1 --strict)
    run_bench "$log" "${args[@]}"
    restore_and_check "G10: g10_invariant_pass is false" "$log"
    ;;
  g1b)
    file="crates/keyspace/src/lib.rs"
    log="$scratch/g1b.log"
    mutate "$file" \
      '            if entry.allocation_bytes() <= 64 * 1024 {' \
      '            if entry.allocation_bytes() <= usize::MAX / 2 { // RED: nothing attaches' \
      g1b
    args=(--bench g1b --keys "${keys:-200}")
    run_bench "$log" "${args[@]}"
    restore_and_check "every table must attach" "$log"
    ;;
  g1b-thread)
    file="crates/keyspace/src/lib.rs"
    log="$scratch/g1b-thread.log"
    mutate "$file" \
      '            if entry.allocation_bytes() <= 64 * 1024 {' \
      '            if entry.allocation_bytes() <= usize::MAX / 2 { // RED: nothing attaches' \
      g1b-thread
    args=(--bench g1b-thread --keys "${keys:-200}")
    run_bench "$log" "${args[@]}"
    restore_and_check "G1b thread: every table must attach" "$log"
    ;;
  *) echo "adr10-4e2b-reds.sh: unknown --red '$red' (g2b|g10|g1b|g1b-thread)" >&2; exit 2 ;;
esac
