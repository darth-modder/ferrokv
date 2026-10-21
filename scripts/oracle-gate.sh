#!/usr/bin/env bash
# Differential oracle + replay against Valkey 9.1.2 with the registered fixed seeds.
# Usage: scripts/oracle-gate.sh FERRO_BIN VALKEY_SRC_DIR OUT_DIR   (ports 17100-17109)
set -uo pipefail
ferro=$(realpath "$1"); vsrc=$(realpath "$2"); out=$3
here=$(cd "$(dirname "$0")/.." && pwd)
mkdir -p "$out"; out=$(realpath "$out")
cd "$here"
cfg() { python3 -I -c "import json,sys;c=json.load(open('testkit/oracle/registers.json'))['gate_config'];print(c[sys.argv[1]][sys.argv[2]])" "$1" "$2"; }
# Only the FerroKV servers this script started are stopped, by PID (never by pattern: the dev
# box is shared and a pattern kill would take down other workers' servers).
ferro_pids=()
start_ferro() { mkdir -p "$2.dir"; rm -f "$2.dir/dump.rdb"; "$ferro" --port "$1" --enable-debug-command yes --dir "$2.dir" > "$2" 2>&1 & ferro_pids+=($!); }
stop_ferros() { for pid in "${ferro_pids[@]}"; do kill "$pid" 2>/dev/null; done; for pid in "${ferro_pids[@]}"; do wait "$pid" 2>/dev/null; done; ferro_pids=(); }
cleanup() { for p in 17100 17101 17102 17103 17104 17105; do timeout 5 "$vsrc/valkey-cli" -p $p shutdown nosave >/dev/null 2>&1; done; stop_ferros; true; }
trap cleanup EXIT
python3 -I testkit/oracle/differential.py --self-test || exit 1
python3 -I testkit/oracle/replay.py --self-test || exit 1
python3 -I scripts/oracle_check.py --self-test || exit 1
startv() { mkdir -p "$out/v$1"; (cd "$out/v$1" && "$vsrc/valkey-server" --bind 127.0.0.1 --port "$1" --dir "$out/v$1" --save '' --appendonly no --enable-debug-command yes --logfile "$out/v$1/log" --daemonize yes >/dev/null); }
for p in 17100 17101; do startv $p; done
start_ferro 17102 "$out/ferro-17102.log"
sleep 2
timeout 3000 python3 -I testkit/oracle/differential.py --valkey-port 17100 --ferro-port 17102 --control-valkey-port 17101 \
  --seeds "$(cfg differential seeds)" --commands-per-seed "$(cfg differential commands_per_seed)" --seed-base "$(cfg differential seed_base)" \
  --minimize --output "$out/diff" > "$out/diff.log" 2>&1
echo "differential exit $?"
cleanup; sleep 1
for p in 17103 17104 17105; do startv $p; done   # replay needs three more Valkeys and two Ferros
startv 17100
start_ferro 17102 "$out/ferro-17102b.log"
start_ferro 17106 "$out/ferro-17106.log"
sleep 2
timeout 3000 python3 -I testkit/oracle/replay.py --valkey-port 17100 --ferro-port 17102 --replay-valkey-port 17103 --replay-ferro-valkey-port 17104 --replay-ferro-port 17106 \
  --seeds "$(cfg replay seeds)" --commands-per-seed "$(cfg replay commands_per_seed)" --seed-base "$(cfg replay seed_base)" \
  --minimize --output "$out/replay" > "$out/replay.log" 2>&1
echo "replay exit $?"
cleanup
python3 -I scripts/oracle_check.py testkit/oracle/registers.json "$out/diff/differential-summary.json" "$out/replay/replay-summary.json"
