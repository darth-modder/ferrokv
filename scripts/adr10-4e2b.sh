#!/usr/bin/env bash
# ADR-0010 (c) step 4e-2b: run one in-process gate bench and print its JSON.
#
#   scripts/adr10-4e2b.sh --bench g2b --valkey-fork-min-ms 10 [--sweep 1,2,4,8]
#                          [--100b-mb 8] [--json OUT]
#   scripts/adr10-4e2b.sh --bench g10 [--g10-mib 16] [--json OUT]
#   scripts/adr10-4e2b.sh --bench g1b [--keys 16000] [--json OUT]
#
# The benches are `#[ignore]` release tests; this script only supplies the
# inputs (there is no default fork minimum) and runs them with --nocapture.
# Run the script itself under the memory scope, e.g.
#   systemd-run --user --scope -q -p MemoryMax=2500M -p MemorySwapMax=512M \
#       scripts/adr10-4e2b.sh --bench g2b --valkey-fork-min-ms 10 --sweep 1,2,4,8
set -euo pipefail

bench=""
json=""
fork_min=""
sweep=""
one_100b=""
g10_mib=""
keys=""

usage() {
  sed -n '2,17p' "$0" >&2
  exit 2
}

while [ $# -gt 0 ]; do
  case "$1" in
    --bench) bench="${2:?--bench needs a value}"; shift 2 ;;
    --json) json="${2:?--json needs a value}"; shift 2 ;;
    --valkey-fork-min-ms) fork_min="${2:?--valkey-fork-min-ms needs a value}"; shift 2 ;;
    --sweep) sweep="${2:?--sweep needs a value}"; shift 2 ;;
    --100b-mb) one_100b="${2:?--100b-mb needs a value}"; shift 2 ;;
    --g10-mib) g10_mib="${2:?--g10-mib needs a value}"; shift 2 ;;
    --keys) keys="${2:?--keys needs a value}"; shift 2 ;;
    -h|--help) usage ;;
    *) echo "adr10-4e2b.sh: unknown argument: $1" >&2; usage ;;
  esac
done

[ -n "$bench" ] || usage
[ -z "$json" ] || export ADR10_OUT="$json"

run() {
  local pkg="$1" test_name="$2"
  cargo test --release -p "$pkg" --lib "$test_name" -- --ignored --nocapture
}

case "$bench" in
  g2b)
    [ -n "$fork_min" ] || { echo "g2b requires --valkey-fork-min-ms (no constant default)" >&2; exit 2; }
    export ADR10_G2B_VALKEY_FORK_MIN_MS="$fork_min"
    [ -z "$sweep" ] || export ADR10_G2B_SWEEP_MB="$sweep"
    [ -z "$one_100b" ] || export ADR10_G2B_100B_MB="$one_100b"
    run encodings g2b_capture_bench
    ;;
  g10)
    [ -z "$g10_mib" ] || export ADR10_G10_MIB="$g10_mib"
    run encodings g10_step_bench
    ;;
  g1b)
    [ -z "$keys" ] || export ADR10_G1B_KEYS="$keys"
    run keyspace g1b_attach_bench
    ;;
  *) echo "adr10-4e2b.sh: unknown --bench '$bench' (g2b|g10|g1b)" >&2; exit 2 ;;
esac
