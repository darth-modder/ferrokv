#!/usr/bin/env bash
set -uo pipefail

if (( $# < 4 || $# > 9 )); then
  echo "usage: $0 PROJECT_DIR PORT PROFILE OUTPUT_DIR [TARGET] [MODE] [UNIT] [SERVER_RESTARTED_BEFORE]" >&2
  exit 2
fi

project=$(realpath "$1")
port=$2
profile=$3
outdir=$(realpath -m "$4")
target=${5:-${TARGET:-}}
mode=${6:-all}
unit_arg=${7:-}
restarted_before=${8:-n/a}
suite="$project/testkit/valkey-suite"
source_tree="${RUNNER_TEMP:-/tmp}/p0-3-valkey-9.1.2"
prepare_marker="$source_tree/.p0-3-prepared"
export VALKEY_TREE="$source_tree"

mkdir -p "$outdir" "$(dirname "$source_tree")"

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
crashes_file="$outdir/crashes.tsv"
printf -v status_header '%s\t%s\t%s\t%s\t%s\t%s\t%s' \
  'unit' 'exit_code' 'aborted' 'exception_line' 'server_restarted_before' 'server_alive_after' 'crash_signature'

ensure_tree() {
  [[ -f "$prepare_marker" ]] && return 0
  rm -rf "$source_tree"
  git clone --quiet --depth 1 --branch 9.1.2 https://github.com/valkey-io/valkey.git "$source_tree" || {
    echo "failed to clone Valkey 9.1.2 into $source_tree" >&2
    exit 1
  }
  if ! (cd "$source_tree" && make -j"$(nproc)" BUILD_TLS=no); then
    echo "failed to build Valkey test harness binaries in $source_tree" >&2
    exit 1
  fi
  if [[ "$target" == "garnet" ]]; then
    local server_tcl="$source_tree/tests/support/server.tcl"
    if [[ $(grep -Fc '    r function flush' "$server_tcl") != 1 ]]; then
      echo "expected exactly one external function-flush call in $server_tcl" >&2
      exit 1
    fi
    sed -i 's/^    r function flush$/    catch {r function flush}/' "$server_tcl"
  fi
  touch "$prepare_marker"
}

garnet_shim_used() {
  [[ "$target" == "garnet" ]] || return 1
  local server_tcl="$source_tree/tests/support/server.tcl"
  [[ -f "$server_tcl" ]] && [[ $(grep -Fc '    catch {r function flush}' "$server_tcl") == 1 ]]
}

strip_ansi() { sed -E 's/\x1b\[[0-9;]*m//g'; }

server_alive() {
  local reply=""
  if { exec 3<>"/dev/tcp/127.0.0.1/$port"; } 2>/dev/null; then
    printf '*1\r\n$4\r\nPING\r\n' >&3
    IFS= read -r -t 2 reply <&3
    exec 3>&-
    if [[ "$reply" == *PONG* ]]; then
      return 0
    fi
  fi
  if [[ -x "$source_tree/src/valkey-cli" ]]; then
    local cli_out
    cli_out=$(timeout 3 "$source_tree/src/valkey-cli" -h 127.0.0.1 -p "$port" ping 2>/dev/null)
    [[ "$cli_out" == *PONG* ]] && return 0
  fi
  return 1
}

crash_signature() {
  # Prefer the most specific crash line. Patterns are ordered most specific
  # first: a signal/assertion is a definite crash, "Guru Meditation" names the
  # failing source location, and "Child failed reporting" is a fork-emulation
  # symptom that can appear without the server itself dying.
  # Search the live log first, then any rotated logs from earlier restarts.
  local pattern sig="" scope logs=()
  for scope in live rotated; do
    if [[ "$scope" == live ]]; then
      logs=("$outdir/server.stdout.log" "$outdir/server.stderr.log")
    else
      logs=("$outdir"/server.stdout.*.log "$outdir"/server.stderr.*.log)
    fi
    for pattern in 'crashed by signal' 'ASSERTION FAILED' 'Guru Meditation' 'Child failed reporting'; do
      sig=$(grep -h "$pattern" "${logs[@]}" 2>/dev/null | tail -n1)
      if [[ -n "$sig" ]]; then
        sig=${sig%$'\r'}
        printf '%s' "$sig"
        return 0
      fi
    done
  done
  printf '%s' ""
}

last_test_before_crash() {
  local log="$outdir/units/${1//\//_}/raw.log"
  [[ -f "$log" ]] || return 0
  local line
  line=$(strip_ansi < "$log" | grep -E '^starting test ' | tail -n1)
  if [[ -z "$line" ]]; then
    line=$(strip_ansi < "$log" | grep -E '^\[ok\]:' | tail -n1)
  fi
  [[ -n "$line" ]] || return 0
  printf '%s\n' "$line" | sed -E 's/^\[ok\]:[[:space:]]*//; s/^starting test[[:space:]]+//; s/[[:space:]]+\([0-9]+ ms\)$//'
}

record_crash() {
  local unit="$1" sig="$2"
  [[ -n "$sig" ]] || return 0
  [[ -f "$crashes_file" ]] || printf 'unit\ttest\tsignature\n' > "$crashes_file"
  local test_name
  test_name=$(last_test_before_crash "$unit" || true)
  test_name=${test_name//$'\t'/ }
  test_name=${test_name%$'\r'}
  sig=${sig//$'\t'/ }
  printf '%s\t%s\t%s\n' "$unit" "$test_name" "$sig" >> "$crashes_file"
}

run_one_unit() {
  local unit="$1" restarted="$2"
  local unit_out="$outdir/units/${unit//\//_}"
  RUN_TIMEOUT=15m bash "$suite/run-external.sh" 127.0.0.1 "$port" "$unit_out" \
    --single "$unit" "${tag_args[@]}"
  local unit_status=$?
  cat "$unit_out/raw.log" >> "$raw_log"
  local exception_line
  exception_line=$(strip_ansi < "$unit_out/raw.log" | grep -m1 '\[exception\]' || true)
  local aborted=no
  if [[ -n "$exception_line" || "$unit_status" == 124 ]]; then
    aborted=yes
  fi
  exception_line=${exception_line//$'\t'/ }
  local alive=yes sig=""
  if ! server_alive; then
    sleep 1
    alive=no
    sig=$(crash_signature)
  fi
  printf '%s\t%s\t%s\t%s\t%s\t%s\t%s\n' \
    "$unit" "$unit_status" "$aborted" "$exception_line" "$restarted" "$alive" "$sig" >> "$status_file"
  if [[ "$alive" == no ]]; then
    record_crash "$unit" "$sig"
  fi
  return "$unit_status"
}

run_all_units() {
  : > "$raw_log"
  printf '%s\n' "$status_header" > "$status_file"
  local runner_status=0 unit unit_status
  while IFS= read -r unit || [[ -n "$unit" ]]; do
    [[ -z "$unit" ]] && continue
    run_one_unit "$unit" n/a
    unit_status=$?
    if (( unit_status != 0 )); then
      runner_status=1
    fi
  done < "$units_file"
  return "$runner_status"
}

finalize_score() {
  local runner_status=0
  if [[ -f "$status_file" ]] && awk -F'\t' 'NR>1 && $1 != "unit" && $2 != 0 { found=1 } END { exit !found }' "$status_file"; then
    runner_status=1
  fi
  [[ -f "$crashes_file" ]] || printf 'unit\ttest\tsignature\n' > "$crashes_file"
  python3 "$suite/parse-results.py" "$raw_log" --score "$list" > "$outdir/score.txt"
  if garnet_shim_used; then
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
}

case "$mode" in
  all)
    ensure_tree
    run_all_units || true
    finalize_score
    exit $?
    ;;
  unit)
    if [[ -z "$unit_arg" ]]; then
      echo "unit mode requires a unit name" >&2
      exit 2
    fi
    ensure_tree
    if [[ ! -f "$status_file" ]]; then
      printf '%s\n' "$status_header" > "$status_file"
    fi
    run_one_unit "$unit_arg" "$restarted_before"
    exit $?
    ;;
  score)
    finalize_score
    exit $?
    ;;
  *)
    echo "unknown mode: $mode" >&2
    exit 2
    ;;
esac
