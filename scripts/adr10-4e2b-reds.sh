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
#   scripts/adr10-4e2b-reds.sh --red g2b-two-chain|g2b-2d|g2b-warm|g2b-publication|g2b-ladders|g2b-mallopt --scratch DIR --spec SPEC --valkey-fork-min-ms N
#   scripts/adr10-4e2b-reds.sh --red g2b-standardised|g2b-negative-rate|g2b-chain-length|g2b-thp|g2b-point-chain|g2b-se|g2b-warm-unverified --scratch DIR
#   scripts/adr10-4e2b-reds.sh --red g2b-spec-constants|g2b-n-source|g2b-t-e-se|g2b-top-level-rates|g2b-warm-median|g2b-byte-faults --scratch DIR
#   scripts/adr10-4e2b-reds.sh --red g2b-ladders --scratch DIR --spec SPEC
#   scripts/adr10-4e2b-reds.sh --red wording --scratch DIR --report OLD_REPORT.md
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
report=""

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
    --report) report="${2:?--report needs a value}"; shift 2 ;;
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

# A deterministic addendum RED: the focused unit test drives the extracted decision
# function, so noise cannot mask the mutation (unlike the timing benches).
run_named_test() {
  local log="$1" pkg="$2" test_name="$3"
  if cargo test --release -p "$pkg" --lib "$test_name" -- --nocapture >"$log" 2>&1; then
    echo "RED NOT SHOWN: the mutated test passed" >&2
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
    restore_and_check "the capture copied" "$log"
    ;;
  g2b-two-chain)
    [ -n "$spec" ] || { echo "g2b-two-chain RED requires --spec" >&2; exit 2; }
    [ -n "$fork_min" ] || { echo "g2b-two-chain RED requires --valkey-fork-min-ms" >&2; exit 2; }
    file="crates/encodings/src/hashtable_view.rs"
    log="$scratch/g2b-two-chain.log"
    mutate "$file" \
      '            let big_value = (sigma_bytes / 2) as usize;' \
      '            let big_value = 64 * 1024usize; // RED: not Sigma/2' \
      g2b-two-chain
    args=(--bench g2b --spec "$spec" --valkey-fork-min-ms "$fork_min" \
      --fork-min-source "${fork_min_source:-red}" --llc-bytes 524288 --k-levels 1,4,16)
    run_bench "$log" "${args[@]}"
    restore_and_check "two_chain: each target value must be Sigma/2 bytes" "$log"
    ;;
  g2b-2d)
    [ -n "$spec" ] || { echo "g2b-2d RED requires --spec" >&2; exit 2; }
    [ -n "$fork_min" ] || { echo "g2b-2d RED requires --valkey-fork-min-ms" >&2; exit 2; }
    file="crates/encodings/src/hashtable_view.rs"
    log="$scratch/g2b-2d.log"
    # The fit uses the measured N (v8.4), so duplicating a chain length no longer
    # makes K and N exactly collinear. The guard is exercised deterministically by
    # forcing the standardised condition number to infinity.
    mutate "$file" \
      '        Some((hi / lo).sqrt())' \
      '        Some(f64::INFINITY) // RED: rank-deficient design' \
      g2b-2d
    args=(--bench g2b --spec "$spec" --valkey-fork-min-ms "$fork_min" \
      --fork-min-source "${fork_min_source:-red}" --llc-bytes 524288 --k-levels 1,4,16 --strict)
    run_bench "$log" "${args[@]}"
    restore_and_check "G2b: the rate design is not identifiable" "$log"
    ;;
  g2b-warm)
    [ -n "$spec" ] || { echo "g2b-warm RED requires --spec" >&2; exit 2; }
    [ -n "$fork_min" ] || { echo "g2b-warm RED requires --valkey-fork-min-ms" >&2; exit 2; }
    file="crates/encodings/src/hashtable_view.rs"
    log="$scratch/g2b-warm.log"
    mutate "$file" \
      '                let (db, _dms, _df) = bn_capture_huge(&source);' \
      '                let (db, _dms, _df) = (1u64, 0.0f64, None::<u64>); // RED: no discarded warm capture' \
      g2b-warm
    args=(--bench g2b --spec "$spec" --valkey-fork-min-ms "$fork_min" \
      --fork-min-source "${fork_min_source:-red}" --llc-bytes 524288 --k-levels 1,4,16)
    run_bench "$log" "${args[@]}"
    restore_and_check "the warm capture must reuse the freed pages" "$log"
    ;;
  g2b-publication)
    [ -n "$spec" ] || { echo "g2b-publication RED requires --spec" >&2; exit 2; }
    [ -n "$fork_min" ] || { echo "g2b-publication RED requires --valkey-fork-min-ms" >&2; exit 2; }
    file="crates/encodings/src/hashtable_view.rs"
    log="$scratch/g2b-publication.log"
    mutate "$file" \
      '        if !v.is_finite() || v < lo || v > hi {' \
      '        if false { // RED: publish a bound outside the measured range' \
      g2b-publication
    args=(--bench g2b --spec "$spec" --valkey-fork-min-ms "$fork_min" \
      --fork-min-source "${fork_min_source:-red}" --llc-bytes 524288 --k-levels 1,4,16)
    run_bench "$log" "${args[@]}"
    restore_and_check "published outside the measured" "$log"
    ;;
  g2b-ladders)
    [ -n "$spec" ] || { echo "g2b-ladders RED requires --spec" >&2; exit 2; }
    file="crates/encodings/src/hashtable_view.rs"
    log="$scratch/g2b-ladders.log"
    mutate "$file" \
      '    const G2B_HUGE_MIB: &[usize] = &[4, 8, 16];' \
      '    const G2B_HUGE_MIB: &[usize] = &[4]; // RED: hard-coded ladder' \
      g2b-ladders
    ADR10_SPEC="$spec" run_named_test "$log" encodings g2b_ladders_match_the_gate_spec
    restore_and_check "the gate spec's huge ladder is the bench's huge ladder" "$log"
    ;;
  g2b-thp)
    # Fix 1: THP=always means 2 MiB pages, so the cold threshold is 0.95*s/2MiB.
    file="crates/encodings/src/hashtable_view.rs"
    log="$scratch/g2b-thp.log"
    mutate "$file" \
      '        if selected == "always" {' \
      '        if false { // RED: THP=always treated as 4 KiB' \
      g2b-thp
    run_named_test "$log" encodings g2b_page_size_follows_thp
    restore_and_check "THP=always must use 2 MiB pages" "$log"
    ;;
  g2b-point-chain)
    # Fix 4: a K>=16 point whose mean N is 11% off K*L is unverified.
    file="crates/encodings/src/hashtable_view.rs"
    log="$scratch/g2b-point-chain.log"
    mutate "$file" \
      '        mean_n.is_finite() && target > 0.0 && ((mean_n - target).abs() / target) <= tol_pct / 100.0' \
      '        mean_n.is_finite() && target > 0.0 && ((mean_n - target).abs() / target) <= 1.0 // RED: no per-point guard' \
      g2b-point-chain
    run_named_test "$log" encodings g2b_point_chain_verified
    restore_and_check "a mean N 11% off K*L must be unverified" "$log"
    ;;
  g2b-se)
    # Fix 4: the coefficient standard errors must be real, not zeroed.
    file="crates/encodings/src/hashtable_view.rs"
    log="$scratch/g2b-se.log"
    mutate "$file" \
      '        let var = if dof > 0.0 { ss_res / dof } else { f64::NAN };' \
      '        let var = 0.0; // RED: standard errors forced to zero' \
      g2b-se
    run_named_test "$log" encodings g2b_coefficient_standard_errors
    restore_and_check "t_c SE is positive and finite" "$log"
    ;;
  g2b-warm-unverified)
    # Fix 2: an unverified warm capture is never published as valid.
    file="crates/encodings/src/hashtable_view.rs"
    log="$scratch/g2b-warm-unverified.log"
    mutate "$file" \
      '            None => (false, "freshness_unverified"),' \
      '            None => (true, "ok"), // RED: unverified warm published as valid' \
      g2b-warm-unverified
    run_named_test "$log" encodings g2b_warm_freshness_publication
    restore_and_check "an unverified warm capture must not be published as valid" "$log"
    ;;
  g2b-mallopt)
    # Fix 3: every section sets its allocator mode; a warm byte sweep is not cold.
    [ -n "$spec" ] || { echo "g2b-mallopt RED requires --spec" >&2; exit 2; }
    [ -n "$fork_min" ] || { echo "g2b-mallopt RED requires --valkey-fork-min-ms" >&2; exit 2; }
    file="crates/encodings/src/hashtable_view.rs"
    log="$scratch/g2b-mallopt.log"
    mutate "$file" \
      '                bn_section_cold();
                let faults_before = bn_minor_faults();' \
      '                bn_alloc_warm(); // RED: byte sweep leaks warm pages
                let faults_before = bn_minor_faults();' \
      g2b-mallopt
    args=(--bench g2b --spec "$spec" --valkey-fork-min-ms "$fork_min" \
      --fork-min-source "${fork_min_source:-red}" --llc-bytes 524288 --k-levels 1,4,16)
    run_bench "$log" "${args[@]}"
    restore_and_check "g2b byte sweep: every rep must fault its fresh pages" "$log"
    ;;
  g2b-spec-constants)
    # v8.4 item 1: kappa_max is read from the spec, not hard-coded.
    file="crates/encodings/src/hashtable_view.rs"
    log="$scratch/g2b-spec-constants.log"
    mutate "$file" \
      '            kappa_max: bn_spec_f64(spec, "cells.G2b.fit_validity.kappa_max"),' \
      '            kappa_max: 1000.0, // RED: hard-coded kappa_max' \
      g2b-spec-constants
    run_named_test "$log" encodings g2b_method_constants_from_spec
    restore_and_check "kappa_max must come from the spec" "$log"
    ;;
  g2b-n-source)
    # v8.4 item 2: the fit uses the measured N, never K*L.
    file="crates/encodings/src/hashtable_view.rs"
    log="$scratch/g2b-n-source.log"
    mutate "$file" \
      '        (measured_n, nominal_n, ratio)' \
      '        (nominal_n, nominal_n, ratio) // RED: the fit uses the nominal N' \
      g2b-n-source
    run_named_test "$log" encodings g2b_fit_uses_measured_n
    restore_and_check "the fit uses the measured N" "$log"
    ;;
  g2b-t-e-se)
    # v8.4 item 3: 100*se(t_e)/t_e above the max invalidates the fit.
    file="crates/encodings/src/hashtable_view.rs"
    log="$scratch/g2b-t-e-se.log"
    mutate "$file" \
      '        } else if t_e_rel_se_pct.is_some_and(|p| p > t_e_rel_se_max_pct) {' \
      '        } else if false { // RED: no t_e SE rule' \
      g2b-t-e-se
    run_named_test "$log" encodings g2b_t_e_rel_se_rule
    restore_and_check "100*se(t_e)/t_e above the max invalidates the fit" "$log"
    ;;
  g2b-top-level-rates)
    # v8.4 item 4: an invalid shape blocks the top-level rates and bounds.
    file="crates/encodings/src/hashtable_view.rs"
    log="$scratch/g2b-top-level-rates.log"
    mutate "$file" \
      '            .find(|(_, valid)| !valid)' \
      '            .find(|(_, valid)| !valid && false) // RED: no shape gate' \
      g2b-top-level-rates
    run_named_test "$log" encodings g2b_top_level_rates_gate
    restore_and_check "an invalid shape must block the top-level rate" "$log"
    ;;
  g2b-warm-median)
    # Review note: the legacy warm_median_ms is null when the warm object is null.
    file="crates/encodings/src/hashtable_view.rs"
    log="$scratch/g2b-warm-median.log"
    mutate "$file" \
      '        warm_valid.then_some(median)' \
      '        Some(median) // RED: warm_median_ms never null' \
      g2b-warm-median
    run_named_test "$log" encodings g2b_warm_median_null
    restore_and_check "an invalid warm must null warm_median_ms" "$log"
    ;;
  g2b-byte-faults)
    # Review note: the byte sweep's per-rep fault delta must be serialised.
    file="crates/encodings/src/hashtable_view.rs"
    log="$scratch/g2b-byte-faults.log"
    mutate "$file" \
      '            bn_opt(faults.map(|f| f as f64))' \
      '            "null".to_string() // RED: fault delta not serialised' \
      g2b-byte-faults
    run_named_test "$log" encodings g2b_byte_sweep_faults_serialized
    restore_and_check "the byte-sweep point must serialise its fault delta" "$log"
    ;;
  g2b-standardised)
    # Addendum §4.1: κ on the standardised (centred, unit-norm) design, not the
    # raw columns; raw K/N scales alone push κ over 1e3.
    file="crates/encodings/src/hashtable_view.rs"
    log="$scratch/g2b-standardised.log"
    mutate "$file" \
      '            let x = [1.0 / norm0, (k - kbar) / nk, (nv - nbar) / nn];' \
      '            let x = [1.0, k, nv]; // RED: raw columns, no standardisation' \
      g2b-standardised
    run_named_test "$log" encodings g2b_rate_validity_rules
    restore_and_check "standardised condition number must stay below 1e3" "$log"
    ;;
  g2b-negative-rate)
    # Addendum §4.2: a negative t_c or t_e must invalidate the fit.
    file="crates/encodings/src/hashtable_view.rs"
    log="$scratch/g2b-negative-rate.log"
    mutate "$file" \
      '        } else if t_c.unwrap_or(0.0) < 0.0 || t_e.unwrap_or(0.0) < 0.0 {' \
      '        } else if false { // RED: no sign check' \
      g2b-negative-rate
    run_named_test "$log" encodings g2b_rate_validity_rules
    restore_and_check "a negative t_c must invalidate the fit" "$log"
    ;;
  g2b-chain-length)
    # Addendum §4.3: a built table whose measured mean chain length is outside 10%
    # of the target L must invalidate the fit.
    file="crates/encodings/src/hashtable_view.rs"
    log="$scratch/g2b-chain-length.log"
    mutate "$file" \
      '        } else if !chains_ok {' \
      '        } else if false { // RED: no chain-length check' \
      g2b-chain-length
    run_named_test "$log" encodings g2b_rate_validity_rules
    restore_and_check "an unverified chain length must invalidate the fit" "$log"
    ;;
  wording)
    [ -n "$report" ] || { echo "wording RED requires --report (the old report)" >&2; exit 2; }
    if grep -qF "one non-cfg(test) structural change" "$report"; then
      echo "RED NOT SHOWN: the report already states the CopyStepTimer structural change" >&2
      exit 1
    fi
    echo "RED OK: the report does not state the CopyStepTimer structural change"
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
