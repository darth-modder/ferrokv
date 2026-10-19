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
  miri_two_thread_claim_strings_and_objects_exactly_once
  miri_two_thread_executor_write_waits_for_the_readers_claim
  miri_two_thread_reader_skips_a_value_the_executor_claimed
  thread_snapshot_proptest_exactly_once_with_objects
  thread_snapshot_frozen_value_write_without_preparation_asserts
  small_unvisited_object_is_cloned_into_a_new_entry_and_the_old_one_retired
  large_unvisited_object_is_recorded_before_the_write_under_a_claim
  deleting_or_overwriting_an_unvisited_value_neither_records_nor_charges
  the_hook_signals_the_key_and_counts_dirty_without_a_propagation_consumer
  string_commands_fire_the_valkey_events_in_order
  matches_the_fips_test_vectors
  loads_strings_expires_databases_and_checks_the_crc
)
rc=0
: > "$out"
for t in "${tests[@]}"; do
  n=$(grep -cE "(PASS .*$t)|(test .*$t \.\.\. ok)" "$log" || true)
  echo "$t: $n" >> "$out"
  [ "$n" -ge 1 ] || rc=1
done
exit $rc
