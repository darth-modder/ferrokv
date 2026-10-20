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
  random_ops_match_model
  validate_rejects_corruption_without_ub
  numele_unknown_over_65535
  sequences_from_empty_are_byte_identical
  sequences_across_the_count_sentinel
  sequences_with_preallocated_capacity
  corrupted_listpacks_validate_identically
  random_selection_matches_with_same_seed
  large_entries_at_backlen_thresholds
  fuzz_one_million_ops
  lp_new_with_capacity_append_shrink_free
  large_listpack_grow_shrink_free_keeps_layouts_and_accounting_exact
  append_rejects_bytes_that_point_into_the_listpack
  replace_rejects_bytes_that_point_into_the_listpack
  merge_with_large_second_list_and_at_the_count_sentinel
  merges_with_large_second_list_and_at_the_count_sentinel
  insert_past_the_four_gib_limit_returns_null_and_changes_nothing
  rejecting_validation_callback_fails_validation
  rejecting_validation_callback_matches_c
  block_usable_size_without_accounted_global_allocator_panics
  ll2string_nul_position_when_the_buffer_is_too_small_matches_util_c
  ll2string_matches_util_c_for_every_buffer_length
)
rc=0
: > "$out"
for t in "${tests[@]}"; do
  n=$(grep -cE "(PASS .*$t)|(test .*$t \.\.\. ok)" "$log" || true)
  echo "$t: $n" >> "$out"
  [ "$n" -ge 1 ] || rc=1
done
exit $rc
