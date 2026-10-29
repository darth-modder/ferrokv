#!/usr/bin/env bash
# PC-side helper: run one Tcl suite file against a fresh FerroKV server in the
# background (survives the launching ssh session). Not part of any gate.
# Usage: scripts/pc-triage-set.sh PORT OUTDIR TAGEXPR
# Writes $OUTDIR/suite.log and $OUTDIR/DONE when finished.
set -u
port=$1; out=$2; tags=$3
SRV=/mnt/d/Stuff/Code/git/valkey-project/_work/pcrun-target/engine-p1-3a/debug/server
rm -rf "$out"; mkdir -p "$out/run"
# shellcheck disable=SC2094
(nohup "$SRV" --port "$port" --enable-debug-command yes --dir "$out/run" > "$out/server.log" 2>&1 &)
sleep 5
RUN_TIMEOUT=50m VALKEY_TREE="$PWD/../reference/valkey-9.1.2" ./testkit/valkey-suite/run-external.sh \
  127.0.0.1 "$port" "$out" --single unit/type/set --clients 1 \
  --tags "$tags" --skipfile "$PWD/testkit/valkey-suite/valkey-9.1.2/set-skipfile.txt" \
  > "$out/suite.log" 2>&1
echo "DONE-RC=$?" > "$out/DONE"
../reference/valkey-9.1.2/src/valkey-cli -p "$port" SHUTDOWN NOSAVE 2>/dev/null
true
