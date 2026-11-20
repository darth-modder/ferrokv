#!/usr/bin/env bash
# Q5 gate (ADR-0010 (c) 3-iv): per-test parity of the Valkey Tcl suites
# unit/keyspace, unit/multi, unit/other and integration/rdb between the default
# server and the `--features snapshot-thread,jemalloc` server (clone attach ON,
# the production default).
#
# Both release binaries are built from THIS tree. Each suite runs through the
# existing scripts/tcl_gate.py mechanism (`--parity`): per-unit invocations,
# per-suite skipfiles from the committed exclusions, and abort-restart. An
# aborting test (a client exception, e.g. PUBSUB HELP or XADD) is recorded as
# `abort` and re-run under a generated skipfile so the rest of the suite is
# attempted; no exclusion-file entry is added.
#
# The gate passes only if every test that passes on the default build also
# passes on the thread build, and every must-pass.txt entry in these four
# suites passes on the thread build. The per-test table is
# OUT_DIR/parity-outcomes.tsv; the per-suite counts are OUT_DIR/parity-summary.md.
#
# Usage: VALKEY_TREE=/path/to/valkey-9.1.2 scripts/tcl-thread-build.sh [OUT_DIR]
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
: "${VALKEY_TREE:?set VALKEY_TREE to the Valkey 9.1.2 tree with runtest}"
tree=$(cd "$VALKEY_TREE" && pwd)
out=${1:-"$root/target/tcl-thread-build"}
mkdir -p "$out"
out=$(cd "$out" && pwd)
log="$out/tcl-parity-gate.log"
: >"$log"
say() { printf '%s\n' "$*" | tee -a "$log"; }

sha=$(git -C "$root" rev-parse HEAD)
say "git rev-parse HEAD: $sha"
say "VALKEY_TREE: $tree"
say "OUT_DIR: $out"

target="${CARGO_TARGET_DIR:-$root/target}"
export CARGO_TARGET_DIR="$target"

say "== building default release server (-p server --features jemalloc)"
cargo build --release -p server --features jemalloc --manifest-path "$root/Cargo.toml" 2>&1 | tee -a "$log"
mkdir -p "$out/default" "$out/thread"
cp "$target/release/server" "$out/default/server"

say "== building thread release server (-p server --features snapshot-thread,jemalloc)"
cargo build --release -p server --features snapshot-thread,jemalloc --manifest-path "$root/Cargo.toml" 2>&1 | tee -a "$log"
cp "$target/release/server" "$out/thread/server"

# M1: the Tcl suites do not build a >64 KiB table before a save, so they do not
# exercise clone attach. This end-to-end check drives the thread binary over the
# wire with attach on: large hashes and sets in two Dbs, five saves each
# pipelined with DEBUG DIGEST + BGSAVE + mutations, snapshot_clones_open > 0
# during the save, valkey-check-rdb, and a Valkey 9.x load whose DEBUG DIGEST
# must equal FerroKV's pre-image digest. Any failed check fails the gate.
ref="${FERROKV_VALKEY_REF_DIR:-$tree/src}"
say "== end-to-end thread-build BGSAVE with clone attach (ref: $ref)"
python3 "$root/scripts/e2e-thread-bgsave.py" "$out/thread/server" "$out/e2e-thread" "$ref" 2>&1 | tee -a "$log"

say "== running the four suites against the default build"
python3 "$root/scripts/tcl_gate.py" --parity "$out/default/server" "$tree" "$out/default" 17200 2>&1 | tee -a "$log"

say "== running the four suites against the thread build (attach on)"
python3 "$root/scripts/tcl_gate.py" --parity "$out/thread/server" "$tree" "$out/thread" 17300 2>&1 | tee -a "$log"

say "== comparing per-test outcomes"
set +e
python3 "$root/scripts/tcl_gate.py" --parity-compare "$out/default" "$out/thread" "$out" --require-must-pass 2>&1 | tee -a "$log"
rc=${PIPESTATUS[0]}
set -e
say "== parity gate rc=$rc"
exit "$rc"
