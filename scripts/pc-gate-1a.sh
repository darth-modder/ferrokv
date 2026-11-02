#!/usr/bin/env bash
# PC-side fix-round-1 gate driver for lua-1a. Runs DETACHED on the PC under
# BENCH.lock (the launcher returns immediately; poll GATE/gate.log and GATE/DONE).
# usage (on the PC): pc-gate-1a.sh GATEDIR SRCDIR
#   GATEDIR persists under _work/lua-1a-gate; SRCDIR is the copied engine worktree.
set -u
GATE="$1"; SRC="$2"
mkdir -p "$GATE"
log() { echo "$@" | tee -a "$GATE/gate.log"; }
record() { printf '%s\t%s\n' "$1" "$2" >> "$GATE/stage-status.tsv"; }
: >> "$GATE/stage-status.tsv" 2>/dev/null || touch "$GATE/stage-status.tsv"
log "gate start $(date -u) src=$SRC"
stage_done() { grep -q "^$1[[:space:]]" "$GATE/stage-status.tsv" 2>/dev/null; }
SRC="$(realpath "$SRC")"
if [ -d "$SRC/../reference/valkey-9.1.2" ]; then
  REF="$SRC/../reference/valkey-9.1.2"
else
  REF=/mnt/d/Stuff/Code/git/valkey-project/_work/../reference/valkey-9.1.2
fi
log "reference: $REF"

# 0. Valkey tree binaries (shared; build only if missing).
if [ ! -x "$REF/src/valkey-server" ]; then
  log "building reference tree"
  (cd "$REF" && make -j12 > "$GATE/ref-make.log" 2>&1)
  record "ref-make" "$?"
else
  log "reference binaries present"
  record "ref-make" "skipped"
fi

cd "$SRC"

# 1. check.sh remainder (lines 68-92: the full gate's first stages are green in
#    step0-1a-pclogs/check-sh3.log on fix1 code; this completes it verbatim).
#    Split into per-step resumable stages (the PC reboots every few hours and a
#    monolithic check-tail never survives): each stage runs the exact check.sh
#    commands for its step, with the same MIRI_TIMEOUT/MIRIFLAGS defaults.
ck_run() { # ck_run <stage> <cmd...>: run check.sh-equivalent step, resumable
  local stage="$1"; shift
  if stage_done "$stage"; then
    log "$stage already recorded, skipping"
  else
  ( set -euo pipefail
    MIRI_TIMEOUT="${MIRI_TIMEOUT:-3600}"
    MIRIFLAGS="${MIRIFLAGS:--Zmiri-disable-isolation}"
    export MIRI_TIMEOUT MIRIFLAGS
    "$@" >> "$GATE/$stage.log" 2>&1
  )
  rc=$?
  log "$stage exit $rc"
  record "$stage" "$rc"
  fi
}
ck_run ck-miri-keyspace bash -c 'echo; echo "=== miri (keyspace) ==="; MIRIFLAGS="$MIRIFLAGS" timeout "$MIRI_TIMEOUT" cargo +nightly miri test -p keyspace'
ck_run ck-miri-snap-lib bash -c 'echo; echo "=== miri (keyspace, snapshot-thread --lib) ==="; MIRIFLAGS="$MIRIFLAGS -Zmiri-strict-provenance" timeout "$MIRI_TIMEOUT" cargo +nightly miri test -p keyspace --features snapshot-thread --lib'
ck_run ck-miri-snap-properties bash -c 'echo; echo "=== miri (keyspace, snapshot-thread --test properties) ==="; MIRIFLAGS="$MIRIFLAGS -Zmiri-strict-provenance" timeout "$MIRI_TIMEOUT" cargo +nightly miri test -p keyspace --features snapshot-thread --test properties'
ck_run ck-miri-snap-stream bash -c 'echo; echo "=== miri (keyspace, snapshot-thread --test snapshot_stream) ==="; MIRIFLAGS="$MIRIFLAGS -Zmiri-strict-provenance" timeout "$MIRI_TIMEOUT" cargo +nightly miri test -p keyspace --features snapshot-thread --test snapshot_stream'
ck_run ck-miri-snap-doc bash -c 'echo; echo "=== miri (keyspace, snapshot-thread --doc) ==="; MIRIFLAGS="$MIRIFLAGS -Zmiri-strict-provenance" timeout "$MIRI_TIMEOUT" cargo +nightly miri test -p keyspace --features snapshot-thread --doc'
ck_run ck-miri-two-thread bash -c 'echo; echo "=== miri (keyspace, snapshot-thread two-thread tests, 64 seeds) ==="; MIRIFLAGS="-Zmiri-disable-isolation -Zmiri-strict-provenance -Zmiri-many-seeds=0..64 -Zmiri-preemption-rate=0.5" timeout "$MIRI_TIMEOUT" cargo +nightly miri test -p keyspace --features snapshot-thread -- miri_two_thread'
ck_run ck-loom bash -c 'echo; echo "=== loom (green run and every RED must fail) ==="; scripts/loom.sh'
ck_run ck-miri-encodings bash -c 'echo; echo "=== miri (encodings unit tests) ==="; MIRIFLAGS="$MIRIFLAGS -Zmiri-strict-provenance" timeout "$MIRI_TIMEOUT" cargo +nightly miri test -p encodings --lib'

# 1b. Rerun of the single failed miri invocation (snapshot-thread two-thread,
#    64 seeds; seed 56 failed once under load in the run above; keyspace is
#    untouched by fix1). Green here + the red run above = load flake.
if stage_done miri-rerun; then
  log "miri-rerun already recorded, skipping"
else
MIRIFLAGS="-Zmiri-disable-isolation -Zmiri-strict-provenance -Zmiri-many-seeds=0..64 -Zmiri-preemption-rate=0.5" \
  timeout "${MIRI_TIMEOUT:-3600}" cargo +nightly miri test -p keyspace --features snapshot-thread -- miri_two_thread >> "$GATE/miri-rerun.log" 2>&1
rc=$?
log "miri rerun exit $rc"; record "miri-rerun" "$rc"
fi

# 2. Release binary for the Tcl/oracle stages. CI builds with jemalloc
# (AccountedAllocator is the global allocator, so INFO used_memory is real;
# the list tests read it).
if stage_done build-release-1a-jem; then
  log "ferro-1a already built, skipping"
else
cargo build --release -p server --features jemalloc >> "$GATE/build-release.log" 2>&1
rc=$?
cp "$CARGO_TARGET_DIR/release/server" "$GATE/ferro-1a" 2>/dev/null || cp target/release/server "$GATE/ferro-1a"
log "ferro-1a build exit $rc: $(ls -la "$GATE/ferro-1a" 2>/dev/null)"
record "build-release-1a-jem" "$rc"
fi
[ -x "$GATE/ferro-main" ] && log "ferro-main present" || log "ferro-main MISSING (stage 0 failed?)"

# 3. Full Tcl must-pass gate on 1a.
python3 scripts/tcl_gate.py "$GATE/ferro-1a" "$REF" "$GATE/tcl-1a-jem" 17200 >> "$GATE/tcl-1a-jem.log" 2>&1
rc=$?
log "tcl_gate 1a exit $rc"
record "tcl-1a-jem" "$rc"
tail -5 "$GATE/tcl-1a-jem.log" >> "$GATE/gate.log" || true

# 3b. RDB cross-checks (the "ziplist" part of the gate): Redis 6.2 dump load
# and hash RDB round-trips, DEBUG DIGEST against Valkey, jemalloc build.
VALKEY_SERVER="$REF/src/valkey-server" timeout 1500 cargo test --release -p server --features jemalloc --test ziplist_rdb >> "$GATE/ziplist.log" 2>&1
rc=$?
log "ziplist_rdb exit $rc"; record "ziplist" "$rc"
VALKEY_SERVER="$REF/src/valkey-server" timeout 1500 cargo test --release -p server --features jemalloc --test hash_rdb >> "$GATE/hash-rdb.log" 2>&1
rc=$?
log "hash_rdb exit $rc"; record "hash-rdb" "$rc"

# 4. Extras on 1a AND main: pause, introspection, introspection-2, multi, scripting.
run_suite() {
  local bin="$1" tag="$2" port="$3"
  local rundir="$GATE/ext-$tag-run"
  mkdir -p "$rundir"
  "$bin" --port "$port" --enable-debug-command yes --dir "$rundir" > "$rundir/server.log" 2>&1 &
  local pid=$!
  local i
  for i in $(seq 1 100); do
    "$REF/src/valkey-cli" -p "$port" ping > /dev/null 2>&1 && break
    sleep 0.3
  done
  VALKEY_TREE="$REF" RUN_TIMEOUT=25m bash testkit/valkey-suite/run-external.sh 127.0.0.1 "$port" \
    "$GATE/ext-$tag" --single unit/pause --single unit/introspection \
    --single unit/introspection-2 --single unit/multi \
    --skipfile testkit/valkey-suite/valkey-9.1.2/multi-skipfile.txt \
    --single unit/scripting --clients 2 >> "$GATE/ext-$tag.log" 2>&1
  local rc=$?
  kill "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
  python3 testkit/valkey-suite/parse-results.py "$GATE/ext-$tag/raw.log" \
    --exit-code "$GATE/ext-$tag/exit-code.txt" > "$GATE/ext-$tag.tsv" 2>/dev/null || true
  return "$rc"
}
if stage_done extras-1a; then
  log "extras-1a already done, skipping"
else
run_suite "$GATE/ferro-1a" "1a" 17310; rc=$?; log "extras 1a exit $rc"; record "extras-1a" "$rc"
fi
if [ -x "$GATE/ferro-main" ] && ! stage_done extras-main; then
  run_suite "$GATE/ferro-main" "main" 17320; rc=$?; log "extras main exit $rc"; record "extras-main" "$rc"
  python3 - "$GATE/ext-1a.tsv" "$GATE/ext-main.tsv" > "$GATE/ext-diff.txt" 2>&1 <<'EOF' || true
import sys
def fails(p):
    out = set()
    for line in open(p):
        c = line.rstrip("\n").split("\t")
        if len(c) > 3 and c[3] not in ("ok", "skip"):
            out.add((c[0], c[2], c[3]))
    return out
a, b = fails(sys.argv[1]), fails(sys.argv[2])
print(f"1a-only failures: {sorted(a - b)}")
print(f"main-only failures: {sorted(b - a)}")
print("IDENTICAL" if a == b else "DIFFERENT")
EOF
  log "extras diff: $(tail -3 "$GATE/ext-diff.txt" | tr '\n' ' ')"
fi

# 5. Oracle + full differential on 1a, then on main.
export ORACLE_PORT_BASE=17100
if stage_done oracle-1a; then
  log "oracle-1a already done, skipping"
else
scripts/oracle-gate.sh "$GATE/ferro-1a" "$REF" "$GATE/oracle-1a" >> "$GATE/oracle-1a.log" 2>&1
log "oracle 1a exit $?"; record "oracle-1a" "$?"
fi
export ORACLE_PORT_BASE=17200
if stage_done oracle-main; then
  log "oracle-main already done, skipping"
else
scripts/oracle-gate.sh "$GATE/ferro-main" "$REF" "$GATE/oracle-main" >> "$GATE/oracle-main.log" 2>&1
log "oracle main exit $?"; record "oracle-main" "$?"
fi

log "gate done $(date -u)"
echo DONE > "$GATE/DONE"
