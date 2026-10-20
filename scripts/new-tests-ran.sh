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
  miri_two_thread_del_of_a_claimed_value_does_not_wait_and_keeps_the_pre_image
  miri_two_thread_set_over_a_claimed_value_does_not_wait_and_keeps_the_pre_image
  miri_two_thread_reader_panic_with_a_claim_releases_the_waiting_executor
  miri_two_thread_abort_while_the_executor_waits_runs_abort_and_wait_first
  foreign_rdb_versions_are_rejected_with_the_valkey_error
  a_reload_forgets_fixture_lists_it_flushes_or_overwrites
  an_expire_of_minus_one_means_no_expire
  expiry_does_not_count_as_dirty_but_the_overwrite_variant_does
  multi_key_commands_count_dirty_per_key
  dbfilename_must_be_a_plain_file_name
  protected_configs_need_enable_protected_configs
  debug_is_gated_by_enable_debug_command
  info_reports_snapshot_uncharged_retired_peak_bytes
  set_version_with_a_claim_set_asserts
  del_fires_each_key_event_after_its_deletion
  db_get_on_an_object_entry_is_a_type_error_in_the_digest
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
  compresses_and_roundtrips_repetitive_data
  decompress_rejects_hostile_input_without_panicking
  random_garbage_never_panics
  node_is_32_bytes_and_the_header_48
  a_frozen_quicklist_panics_on_push
  every_mutator_panics_when_frozen_and_reads_still_work
  frozen_reads_never_change_a_node
  frozen_reads_from_two_threads_are_safe
  random_operations_match_a_model
  byte_counter_is_exact_and_matches_the_allocator_slot
  big_quicklist_nodes_keep_layouts_and_accounting_exact
  compress_matches_c_on_structured_data
  decompress_matches_c_on_mutated_streams
  decompress_matches_c_on_arbitrary_input
  fuzz_compress_and_decompress
  sequences_with_compression_match_c
  sequences_without_compression_match_c
  ql_fuzz_one_million_ops
  packed_threshold_makes_plain_nodes_in_both
)
rc=0
: > "$out"
for t in "${tests[@]}"; do
  n=$(grep -cE "(PASS .*$t)|(test .*$t( - should panic)? \.\.\. ok)" "$log" || true)
  echo "$t: $n" >> "$out"
  [ "$n" -ge 1 ] || rc=1
done
exit $rc
