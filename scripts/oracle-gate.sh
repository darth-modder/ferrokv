#!/usr/bin/env bash
# Differential oracle + replay against Valkey 9.1.2 with the registered fixed seeds.
# Usage: scripts/oracle-gate.sh FERRO_BIN VALKEY_SRC_DIR OUT_DIR   (ports 17100-17109)
set -uo pipefail
ferro=$(realpath "$1"); vsrc=$(realpath "$2"); out=$3
here=$(cd "$(dirname "$0")/.." && pwd)
mkdir -p "$out"; out=$(realpath "$out")
cd "$here"
cfg() { python3 -I -c "import json,sys;c=json.load(open('testkit/oracle/registers.json'))['gate_config'];print(c[sys.argv[1]][sys.argv[2]])" "$1" "$2"; }
cleanup() { for p in 17100 17101 17102 17103 17104 17105; do timeout 5 "$vsrc/valkey-cli" -p $p shutdown nosave >/dev/null 2>&1; done; pkill -f "$ferro --port 171" 2>/dev/null; true; }
trap cleanup EXIT
python3 -I testkit/oracle/differential.py --self-test || exit 1
python3 -I testkit/oracle/replay.py --self-test || exit 1
python3 -I scripts/oracle_check.py --self-test || exit 1
startv() { mkdir -p "$out/v$1"; (cd "$out/v$1" && "$vsrc/valkey-server" --bind 127.0.0.1 --port "$1" --dir "$out/v$1" --save '' --appendonly no --enable-debug-command yes --logfile "$out/v$1/log" --daemonize yes >/dev/null); }
for p in 17100 17101; do startv $p; done
"$ferro" --port 17102 > "$out/ferro-17102.log" 2>&1 &
sleep 2
timeout 3000 python3 -I testkit/oracle/differential.py --valkey-port 17100 --ferro-port 17102 --control-valkey-port 17101 \
  --seeds "$(cfg differential seeds)" --commands-per-seed "$(cfg differential commands_per_seed)" --seed-base "$(cfg differential seed_base)" \
  --minimize --output "$out/diff" > "$out/diff.log" 2>&1
echo "differential exit $?"
cleanup; sleep 1
for p in 17103 17104 17105; do startv $p; done   # replay needs three more Valkeys and two Ferros
startv 17100
"$ferro" --port 17102 > "$out/ferro-17102b.log" 2>&1 &
"$ferro" --port 17106 > "$out/ferro-17106.log" 2>&1 &
sleep 2
timeout 3000 python3 -I testkit/oracle/replay.py --valkey-port 17100 --ferro-port 17102 --replay-valkey-port 17103 --replay-ferro-valkey-port 17104 --replay-ferro-port 17106 \
  --seeds "$(cfg replay seeds)" --commands-per-seed "$(cfg replay commands_per_seed)" --seed-base "$(cfg replay seed_base)" \
  --minimize --output "$out/replay" > "$out/replay.log" 2>&1
echo "replay exit $?"
cleanup; pkill -f "$ferro --port 17106" 2>/dev/null
python3 -I scripts/oracle_check.py testkit/oracle/registers.json "$out/diff/differential-summary.json" "$out/replay/replay-summary.json"
