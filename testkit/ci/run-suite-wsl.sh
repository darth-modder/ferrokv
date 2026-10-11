#!/usr/bin/env bash
set -uo pipefail

if (( $# < 4 || $# > 5 )); then
  echo "usage: $0 PROJECT_DIR PORT PROFILE OUTPUT_DIR [TARGET]" >&2
  exit 2
fi

project=$(realpath "$1")
port=$2
profile=$3
outdir=$(realpath -m "$4")
target=${5:-${TARGET:-}}
suite="$project/testkit/valkey-suite"
source_tree="${RUNNER_TEMP:-/tmp}/p0-3-valkey-9.1.2"

mkdir -p "$outdir" "$(dirname "$source_tree")"
rm -rf "$source_tree"
git clone --quiet --depth 1 --branch 9.1.2 https://github.com/valkey-io/valkey.git "$source_tree"
if ! (cd "$source_tree" && make -j"$(nproc)" BUILD_TLS=no); then
  echo "failed to build Valkey test harness binaries in $source_tree" >&2
  exit 1
fi

list="$suite/valkey-9.1.2/applicable-nodebug.txt"
tag_args=()
if [[ "$profile" == "E-debug" ]]; then
  list="$suite/valkey-9.1.2/applicable-debug.txt"
elif [[ "$profile" == "E-nodebug" ]]; then
  tag_args=(--tags -needs:debug)
else
  echo "unknown profile: $profile" >&2
  exit 2
fi

units_file="$suite/valkey-9.1.2/unit-files.txt"
raw_log="$outdir/raw.log"
status_file="$outdir/unit-status.tsv"
: > "$raw_log"
printf 'unit\texit_code\taborted\texception_line\n' > "$status_file"

shim_applied=no
if [[ "$target" == "garnet" ]]; then
  server_tcl="$source_tree/tests/support/server.tcl"
  if [[ $(grep -Fc '    r function flush' "$server_tcl") != 1 ]]; then
    echo "expected exactly one external function-flush call in $server_tcl" >&2
    exit 1
  fi
  sed -i 's/^    r function flush$/    catch {r function flush}/' "$server_tcl"
  shim_applied=yes
fi

export VALKEY_TREE="$source_tree"
runner_status=0
while IFS= read -r unit || [[ -n "$unit" ]]; do
  [[ -z "$unit" ]] && continue
  unit_out="$outdir/units/${unit//\//_}"
  set +e
  RUN_TIMEOUT=15m bash "$suite/run-external.sh" 127.0.0.1 "$port" "$unit_out" \
    --single "$unit" "${tag_args[@]}"
  unit_status=$?
  set -e
  cat "$unit_out/raw.log" >> "$raw_log"
  exception_line=$(grep -m1 '\[exception\]' "$unit_out/raw.log" || true)
  aborted=no
  if [[ -n "$exception_line" || "$unit_status" == 124 ]]; then
    aborted=yes
  fi
  exception_line=${exception_line//$'\t'/ }
  printf '%s\t%s\t%s\t%s\n' "$unit" "$unit_status" "$aborted" "$exception_line" >> "$status_file"
  if (( unit_status != 0 )); then
    runner_status=1
  fi
done < "$units_file"

python3 "$suite/parse-results.py" "$raw_log" --score "$list" > "$outdir/score.txt"
if [[ "$shim_applied" == yes ]]; then
  printf '\nGarnet harness shim applied: caught r function flush in cloned Valkey 9.1.2 tests/support/server.tcl.\nGarnet score without shim: 0 (function flush aborts setup in every unit).\n' >> "$outdir/score.txt"
fi
cat "$outdir/score.txt"

python3 - "$outdir/score.txt" "$runner_status" <<'PY'
import re
import sys
from pathlib import Path

score = Path(sys.argv[1]).read_text()
counts = {key: int(value) for key, value in re.findall(r"^(passed|failed|missing): (\d+)$", score, re.M)}
total = sum(counts.values())
if counts.get("missing", 0) == total:
    print("suite did not run: every applicable test is missing", file=sys.stderr)
    raise SystemExit(1)
if counts.get("failed", 0) or counts.get("missing", 0) or int(sys.argv[2]) != 0:
    raise SystemExit(1)
PY
