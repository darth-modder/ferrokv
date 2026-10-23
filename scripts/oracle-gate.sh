#!/usr/bin/env bash
# Differential oracle + replay against Valkey 9.1.2 with the registered fixed seeds.
# Usage: scripts/oracle-gate.sh FERRO_BIN VALKEY_SRC_DIR OUT_DIR   (ports ORACLE_PORT_BASE .. +6, default 17100-17106)
set -uo pipefail
ferro=$(realpath "$1"); vsrc=$(realpath "$2"); out=$3
PB=${ORACLE_PORT_BASE:-17100}  # first of 7 consecutive ports; set it when another gate may be running
here=$(cd "$(dirname "$0")/.." && pwd)
mkdir -p "$out"; out=$(realpath "$out")
cd "$here"
cfg() { python3 -I -c "import json,sys;c=json.load(open('testkit/oracle/registers.json'))['gate_config'];print(c[sys.argv[1]][sys.argv[2]])" "$1" "$2"; }
# Only the FerroKV servers this script started are stopped, by PID (never by pattern: the dev
# box is shared and a pattern kill would take down other workers' servers).
ferro_pids=()
start_ferro() { mkdir -p "$2.dir"; rm -f "$2.dir/dump.rdb"; "$ferro" --port "$1" --enable-debug-command yes --dir "$2.dir" > "$2" 2>&1 & ferro_pids+=($!); }
stop_ferros() { for pid in "${ferro_pids[@]}"; do kill "$pid" 2>/dev/null; done; for pid in "${ferro_pids[@]}"; do wait "$pid" 2>/dev/null; done; ferro_pids=(); }
cleanup() { for p in $((PB+0)) $((PB+1)) $((PB+2)) $((PB+3)) $((PB+4)) $((PB+5)); do timeout 5 "$vsrc/valkey-cli" -p $p shutdown nosave >/dev/null 2>&1; done; stop_ferros; true; }
trap cleanup EXIT
python3 -I testkit/oracle/differential.py --self-test || exit 1
python3 -I testkit/oracle/replay.py --self-test || exit 1
python3 -I scripts/oracle_check.py --self-test || exit 1
startv() { mkdir -p "$out/v$1"; (cd "$out/v$1" && "$vsrc/valkey-server" --bind 127.0.0.1 --port "$1" --dir "$out/v$1" --save '' --appendonly no --enable-debug-command yes --logfile "$out/v$1/log" --daemonize yes >/dev/null); }
for p in $((PB+0)) $((PB+1)); do startv $p; done
start_ferro $((PB+2)) "$out/ferro-$((PB+2)).log"
sleep 2
timeout 3000 python3 -I testkit/oracle/differential.py --valkey-port $((PB+0)) --ferro-port $((PB+2)) --control-valkey-port $((PB+1)) \
  --seeds "$(cfg differential seeds)" --commands-per-seed "$(cfg differential commands_per_seed)" --seed-base "$(cfg differential seed_base)" \
  --minimize --output "$out/diff" > "$out/diff.log" 2>&1
echo "differential exit $?"
cleanup; sleep 1
for p in $((PB+3)) $((PB+4)) $((PB+5)); do startv $p; done   # replay needs three more Valkeys and two Ferros
startv $((PB+0))
start_ferro $((PB+2)) "$out/ferro-$((PB+2))b.log"
start_ferro $((PB+6)) "$out/ferro-$((PB+6)).log"
sleep 2
timeout 3000 python3 -I testkit/oracle/replay.py --valkey-port $((PB+0)) --ferro-port $((PB+2)) --replay-valkey-port $((PB+3)) --replay-ferro-valkey-port $((PB+4)) --replay-ferro-port $((PB+6)) \
  --seeds "$(cfg replay seeds)" --commands-per-seed "$(cfg replay commands_per_seed)" --seed-base "$(cfg replay seed_base)" \
  --minimize --output "$out/replay" > "$out/replay.log" 2>&1
echo "replay exit $?"
cleanup
python3 -I scripts/oracle_check.py testkit/oracle/registers.json "$out/diff/differential-summary.json" "$out/replay/replay-summary.json"
