#!/usr/bin/env bash
# ADR-0010 (c) step 4e-2b fix1: run one in-process gate bench and print its JSON.
#
#   scripts/adr10-4e2b.sh --bench g2b --gate-spec GATE_SPEC.md \
#       --valkey-fork-min-ms 10 --fork-min-source laptop-smoke [--smoke] [--strict] [--json OUT]
#   scripts/adr10-4e2b.sh --bench g10 --spec GATE_SPEC.md [--g10-mib 16] [--json OUT]
#   scripts/adr10-4e2b.sh --bench g1b [--keys 16000] [--json OUT]
#   scripts/adr10-4e2b.sh --bench g1b-thread [--keys 16000] [--json OUT]
#
# The spec path is mandatory for g2b/g10: every threshold (ceiling, trigger,
# floor, fit validity, pump budgets, reps) is read from that file, never from a
# constant. g2b also requires --valkey-fork-min-ms and its provenance.
#
# The benches are `#[ignore]` release tests; this script only supplies the
# inputs and runs them with --nocapture. Run the script itself under the memory
# scope, e.g.
#   systemd-run --user --scope -q -p MemoryMax=2500M -p MemorySwapMax=512M \
#       scripts/adr10-4e2b.sh --bench g2b --spec GATE_SPEC.md \
#       --valkey-fork-min-ms 10 --fork-min-source laptop-smoke --smoke
set -euo pipefail

bench=""
json=""
spec=""
fork_min=""
fork_min_source=""
g10_mib=""
keys=""
k_levels=""
reps=""
smoke=""
strict=""
llc_bytes=""

usage() {
  sed -n '2,21p' "$0" >&2
  exit 2
}

while [ $# -gt 0 ]; do
  case "$1" in
    --bench) bench="${2:?--bench needs a value}"; shift 2 ;;
    --json) json="${2:?--json needs a value}"; shift 2 ;;
    --spec) spec="${2:?--spec needs a value}"; shift 2 ;;
    --gate-spec) spec="${2:?--gate-spec needs a value}"; shift 2 ;;
    --valkey-fork-min-ms) fork_min="${2:?--valkey-fork-min-ms needs a value}"; shift 2 ;;
    --fork-min-source) fork_min_source="${2:?--fork-min-source needs a value}"; shift 2 ;;
    --g10-mib) g10_mib="${2:?--g10-mib needs a value}"; shift 2 ;;
    --keys) keys="${2:?--keys needs a value}"; shift 2 ;;
    --k-levels) k_levels="${2:?--k-levels needs a value}"; shift 2 ;;
    --llc-bytes) llc_bytes="${2:?--llc-bytes needs a value}"; shift 2 ;;
    --reps) reps="${2:?--reps needs a value}"; shift 2 ;;
    --smoke) smoke=1; shift ;;
    --strict) strict=1; shift ;;
    -h|--help) usage ;;
    *) echo "adr10-4e2b.sh: unknown argument: $1" >&2; usage ;;
  esac
done

[ -n "$bench" ] || usage
[ -z "$json" ] || export ADR10_OUT="$json"
[ -z "$spec" ] || export ADR10_SPEC="$spec"

run() {
  local pkg="$1" test_name="$2"
  cargo test --release -p "$pkg" --lib "$test_name" -- --ignored --nocapture
}

case "$bench" in
  g2b)
    [ -n "${ADR10_SPEC:-}" ] || { echo "g2b requires --spec (the gate spec is never guessed)" >&2; exit 2; }
    [ -n "$fork_min" ] || { echo "g2b requires --valkey-fork-min-ms (no constant default)" >&2; exit 2; }
    [ -n "$fork_min_source" ] || { echo "g2b requires --fork-min-source (provenance is mandatory)" >&2; exit 2; }
    export ADR10_G2B_VALKEY_FORK_MIN_MS="$fork_min"
    export ADR10_G2B_FORK_MIN_SOURCE="$fork_min_source"
    [ -z "$k_levels" ] || export ADR10_G2B_K_LEVELS="$k_levels"
    [ -z "$llc_bytes" ] || export ADR10_G2B_LLC_BYTES="$llc_bytes"
    [ -z "$smoke" ] || export ADR10_G2B_SMOKE=1
    [ -z "$strict" ] || export ADR10_G2B_STRICT=1
    run encodings g2b_capture_bench
    ;;
  g10)
    [ -n "${ADR10_SPEC:-}" ] || { echo "g10 requires --spec (the gate spec is never guessed)" >&2; exit 2; }
    [ -z "$g10_mib" ] || export ADR10_G10_MIB="$g10_mib"
    [ -z "$reps" ] || export ADR10_G10_REPS="$reps"
    [ -z "$strict" ] || export ADR10_G10_STRICT=1
    run encodings g10_step_bench
    ;;
  g1b)
    [ -z "$keys" ] || export ADR10_G1B_KEYS="$keys"
    run keyspace g1b_attach_bench
    ;;
  g1b-thread)
    [ -z "$keys" ] || export ADR10_G1B_KEYS="$keys"
    cargo test --release -p keyspace --features snapshot-thread --lib g1b_thread_attach_bench \
      -- --ignored --nocapture
    ;;
  *) echo "adr10-4e2b.sh: unknown --bench '$bench' (g2b|g10|g1b|g1b-thread)" >&2; exit 2 ;;
esac
