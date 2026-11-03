#!/usr/bin/env bash
# Derive the ADR-0011 scripting-eval applicable list and S1/S2/S3 splits from a
# mechanical is_eval {1} sub-suite run (ADR §8 gate (a)).
#
# 1. Asserts reference tests/unit/scripting.tcl line 1 is exactly
#    `foreach is_eval {0 1} {` and records its sha256.
# 2. Copies the tests/ tree to a scratch dir (outside the repo) and rewrites
#    only that line to `foreach is_eval {1 1} {`, so every executed test is an
#    is_eval=1 (EVAL) test; both script_compatibility_api passes still run and
#    are deduplicated by name.
# 3. Runs the patched file against a Valkey 9.1.2 control server (external mode)
#    and classifies the result with testkit/valkey-suite/derive-scripting-eval.py.
#
# Usage: derive-scripting-eval.sh VALKEY_SRC OUTDIR PORT
set -euo pipefail
vsrc="$1"; outdir="$2"; port="$3"
here="$(cd "$(dirname "$0")/.." && pwd)"
tcl="$vsrc/tests/unit/scripting.tcl"
[ "$(sed -n '1p' "$tcl")" = 'foreach is_eval {0 1} {' ] || {
  echo "derive: line 1 changed, update the classifier" >&2; exit 2; }
# Pinned scripting.tcl content (fix round 2, L-1); the classifier asserts the
# same value. S2_EXTRA/S3_MULTI in the classifier are hand-maintained, not
# derived: tests from other suite files (or restart-only variants) the control
# run can never emit.
expected_sha="f1a409082d42f58fc801c2b58a75fb35b24db4afcd6f39141750352092e57812"
sha=$(sha256sum "$tcl" | cut -d' ' -f1)
[ "$sha" = "$expected_sha" ] || {
  echo "derive: scripting.tcl changed (sha256=$sha), update the classifier" >&2; exit 2; }
echo "derive: scripting.tcl sha256=$sha"
scratch="$(mktemp -d --tmpdir eval-derive-XXXXXX)"
cp -r "$vsrc/tests" "$scratch/tests"
ln -s "$vsrc/runtest" "$scratch/runtest"
ln -s "$vsrc/src" "$scratch/src"
sed -i '1s/.*/foreach is_eval {1 1} {/' "$scratch/tests/unit/scripting.tcl"
[ "$(sed -n '1p' "$scratch/tests/unit/scripting.tcl")" = 'foreach is_eval {1 1} {' ]
mkdir -p "$outdir"
"$vsrc/src/valkey-server" --bind 127.0.0.1 --port "$port" --save '' --appendonly no \
  --enable-debug-command yes --daemonize yes --logfile "$outdir/valkey.log" --dir "$outdir"
sleep 1
VALKEY_TREE="$scratch" RUN_TIMEOUT=25m "$here/testkit/valkey-suite/run-external.sh" \
  127.0.0.1 "$port" "$outdir/run" --single unit/scripting --clients 2
"$vsrc/src/valkey-cli" -p "$port" shutdown nosave >/dev/null 2>&1 || true
python3 "$here/testkit/valkey-suite/derive-scripting-eval.py" \
  "$outdir/run/raw.log" "$outdir/run/exit-code.txt" "$outdir/lists" "$sha"
