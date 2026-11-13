#!/usr/bin/env bash
# Loom models: the green run must pass and every injected fault (RED) must fail.
set -euo pipefail
cd "$(dirname "$0")/.."
export PATH="$HOME/.cargo/bin:$PATH"
export CARGO_HOME="${CARGO_HOME:-$PWD/../artifacts/p0-4/cargo-home}"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$PWD/target}-loom"
export RUSTFLAGS="--cfg loom"
run() { LOOM_FAULT="$1" timeout 1700 cargo test -p keyspace --release loom_ >"$2" 2>&1; }
out="$(mktemp)"
trap 'rm -f "$out"' EXIT
run "" "$out" || { cat "$out"; echo "loom: green run FAILED"; exit 1; }
# The green run's per-test lines go into check.log, so scripts/new-tests-ran.sh
# can see that each loom model ran (they read 0 before, a long-standing blind
# spot that the machine verdict now treats as red).
grep -E '^test .* \.\.\. ok$|^test result:' "$out" || true
for fault in nofence mutate seqlock claim_nocas append_early finish_relaxed size_before_claim release_no_wake wake_nofence_both wake_no_waiter_fence wake_no_notifier_fence late_view_dropped done_outside_lock stale_tag_shared mark_skipped orphan_freed_early registry_index_only view_slot_early writer_drop_first writer_exit_early writer_reads_after_slot_finished abort_checked_once overcap_notify_outside_lock overcap_untimed_wait; do
  if run "$fault" "$out"; then
    echo "loom: RED $fault did not fail"
    exit 1
  fi
  echo "loom: RED $fault fails as required"
done
echo "loom: ALL PASSED"
