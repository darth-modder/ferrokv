#!/usr/bin/env bash
# Usage: scripts/new-tests-ran.sh <check.log> [out.txt]
# Counts, per named test, how many times a check.sh log shows it passing: nextest
# lines ("PASS ... name") and Miri / libtest lines ("test ...name ... ok"). Every count
# must be at least 1, otherwise exit status 1.
set -euo pipefail
log="${1:?check.log}"; out="${2:-/dev/stdout}"
tests=(
  output_stall_does_not_hold_the_executor_exact_limit
  output_stall_does_not_hold_the_executor_large_values
  output_stall_does_not_hold_the_executor_many_small_values
  drain_wakes_executor_that_crossed_the_limit_during_a_free
  drain_frees_done_entries_before_blocking_on_unvisited_ones
  miri_two_thread_free_recorded_with_held_batch
  miri_two_thread_chain_created_during_scan
  flush_or_swapdb_during_bgsave_leaves_last_bgsave_status_unchanged
  unrequested_snapshot_failure_still_sets_status_err
  end_thread_snapshot_before_scan_done_refuses_and_keeps_state
)
rc=0
: > "$out"
for t in "${tests[@]}"; do
  n=$(grep -cE "(PASS .*$t)|(test .*$t \.\.\. ok)" "$log" || true)
  echo "$t: $n" >> "$out"
  [ "$n" -ge 1 ] || rc=1
done
exit $rc
