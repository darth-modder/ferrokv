#!/usr/bin/env bash
# Phase 1 per-type gate runner: one report (markdown + JSON) for hash or set.
#
# Usage: scripts/phase1-gate.sh hash|set OUT_DIR [--reuse PREV_OUT] [--skip STEPS]
#   OUT_DIR is created (anywhere, never in the repo). --reuse PREV_OUT reuses the
#   commit-level sections (a Tcl, b oracle, f mutation/miri/loom) of a previous
#   run of the same commit instead of re-running them. --skip STEPS (e.g. "f"
#   or "d,e") skips sections entirely (reported as SKIPPED, fails the gate).
#
# Env: FERRO_BIN (else built: cargo build --release -p server --features jemalloc),
#   VALKEY_TREE (default /home/tarzan/valkey-project/reference/valkey-9.1.2),
#   TCL_PORT (17200), ORACLE_PORT_BASE (17100), PERF_ARGS (extra perf_gate.py args),
#   PHASE1_NO_LOCK=1 (pass NO_LOCK=1 to perf-gate.sh: set when the caller already
#   holds BENCH.lock, e.g. under pc-run, where a nested flock would deadlock),
#   MIRI_TIMEOUT (3600), PERF_GATE_TIMEOUT (perf-gate.sh default 14400).
#
# Exit 0 only when every section passes. A failing baseline still writes the
# complete report: expect failures, report them honestly, never loosen the gate.
set -uo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/.." && pwd)
TYPE=${1:?usage: phase1-gate.sh hash\|set OUT_DIR [--reuse PREV_OUT] [--skip STEPS]}
OUT=${2:?usage: phase1-gate.sh hash\|set OUT_DIR [--reuse PREV_OUT] [--skip STEPS]}
REUSE=""
SKIP=""
shift 2 || true
while (( $# )); do
  case "$1" in
    --reuse) REUSE=$2; shift 2;;
    --skip) SKIP=$2; shift 2;;
    *) echo "unknown arg $1" >&2; exit 2;;
  esac
done
[[ "$TYPE" == hash || "$TYPE" == set ]] || { echo "type must be hash or set" >&2; exit 2; }
VTREE=${VALKEY_TREE:-/home/tarzan/valkey-project/reference/valkey-9.1.2}
VSRC=$VTREE/src
TCL_PORT=${TCL_PORT:-17200}
export ORACLE_PORT_BASE=${ORACLE_PORT_BASE:-17100}
MIRI_TIMEOUT=${MIRI_TIMEOUT:-3600}
# Mutation floor: combined applicable non-equivalent kill rate of
# scripts/mutants.py (listpack) and scripts/mutants-ht.py (hashtable/entry),
# the encodings hashes and sets are built on. Measured 2026-10-31 on the PC:
# listpack 8/8 applicable killed (1 equivalent survived as expected, 1 stale
# SKIPPED pattern `merge: count saturates...` with 0 occurrences — pre-existing
# script drift, reported separately, not counted); hashtable/entry 4/4 in the
# completed prefix, full run pending. Floor 1.00 = every applicable
# non-equivalent mutant killed.
MUT_FLOOR=${MUT_FLOOR:-1.00}

mkdir -p "$OUT"
OUT=$(cd "$OUT" && pwd)
SEC="$OUT/sections"
mkdir -p "$SEC"
export PATH="$HOME/.cargo/bin:$PATH"

SHA=$(git -C "$REPO" rev-parse --short HEAD)
DATE=$(date -u +%Y-%m-%dT%H:%M:%SZ)
HOST=$(hostname)

log() { echo "[phase1-gate:$TYPE] $*"; }
skip_p() { [[ ",$SKIP," == *",$1,"* ]]; }

# --- ferro binary ---
if [[ -z "${FERRO_BIN:-}" ]]; then
  log "building ferro (release, jemalloc)"
  ( cd "$REPO" && cargo build --release -p server --features jemalloc > "$SEC/build.log" 2>&1 )
  echo "build rc=$? (see sections/build.log)"
  FERRO_BIN=$(cd "$REPO" && ls -d "${CARGO_TARGET_DIR:-$REPO/target}/release/server")
fi
FERRO_SHA=$(sha256sum "$FERRO_BIN" | cut -d' ' -f1)
VVER=$("$VSRC/valkey-server" --version 2>/dev/null | grep -o 'v=[^ ]*' || echo "v=?")
log "sha=$SHA ferro=$FERRO_SHA valkey=$VVER host=$HOST"

declare -A VERD=() NOTE=()

reuse_sec() { # $1 = section dir name; copies from REUSE when set
  if [[ -n "$REUSE" && -d "$REUSE/sections/$1" ]]; then
    rm -rf "$SEC/$1"; cp -r "$REUSE/sections/$1" "$SEC/$1"
    log "reused $1 from $REUSE"
    return 0
  fi
  return 1
}

# --- (a) Tcl ---
if skip_p a; then VERD[a]=SKIPPED; NOTE[a]="skipped by --skip";
elif reuse_sec tcl; then :;
else
  log "(a) tcl_gate.py"
  python3 -I "$REPO/scripts/tcl_gate.py" "$FERRO_BIN" "$VTREE" "$SEC/tcl" "$TCL_PORT" > "$SEC/tcl.log" 2>&1
  echo "tcl_gate rc=$? (see sections/tcl.log)"
fi
if [[ "${VERD[a]:-}" != SKIPPED ]]; then
  if [[ -d "$SEC/tcl" ]]; then
    set +e
    python3 -I "$REPO/scripts/eval_tcl.py" --type "$TYPE" --tcl-out "$SEC/tcl" \
      --exclusions "$REPO/testkit/valkey-suite/valkey-9.1.2/exclusions" \
      --valkey-tree "$VTREE" --out "$SEC/tcl-eval" > "$SEC/tcl-eval.md" 2>&1
    echo "(a) eval rc=$? (gate (a) is expected to FAIL: scan/rdb/aof uncovered)"
    set -e
    VERD[a]=FAIL
    NOTE[a]="see sections/tcl-eval.md and tcl-eval/tcl_eval.json"
  else
    VERD[a]=ERROR; NOTE[a]="no tcl output"
  fi
fi

# --- (b) differential oracle ---
if skip_p b; then VERD[b]=SKIPPED; NOTE[b]="skipped by --skip";
elif reuse_sec oracle; then :;
else
  log "(b) oracle-gate.sh"
  bash "$REPO/scripts/oracle-gate.sh" "$FERRO_BIN" "$VSRC" "$SEC/oracle" > "$SEC/oracle.log" 2>&1
  echo "oracle_gate rc=$? (see sections/oracle.log)"
fi
if [[ "${VERD[b]:-}" != SKIPPED ]]; then
  if [[ -f "$SEC/oracle/diff/differential-summary.json" ]]; then
    ORC_RC=0
    grep -q "oracle gate: PASS" "$SEC/oracle.log" 2>/dev/null || ORC_RC=1
    DEFERS=$(python3 -I - "$TYPE" "$REPO/testkit/oracle/registers.json" \
      "$SEC/oracle/diff/differential-summary.json" "$SEC/oracle/replay/replay-summary.json" <<'EOF'
import json, sys
typ, regp, dp, rp = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
reg = json.load(open(regp))
hits = []
for p in (dp, rp):
    try:
        s = json.load(open(p))
    except OSError:
        print(f"MISSING {p}"); continue
    p1 = s.get("p1_deferred", {}) or {}
    for label in p1:
        if label.rsplit(":", 1)[-1].lower() == typ.lower():
            hits.append(f"{p.split('/')[-2]}:{label}={p1[label]}")
print("DEFER-HITS:", "; ".join(hits) if hits else "none")
print("REGISTERED-DEFERRED:", ", ".join(reg.get("p1_deferred", [])))
d = json.load(open(dp))
print(f"DIFF buckets={d.get('buckets', {})} gen={str(d.get('generator_hash'))[:12]}")
EOF
)
    echo "$DEFERS" | tee "$SEC/oracle-eval.txt"
    VERD[b]=FAIL
    NOTE[b]="10M type-focused ops not implemented (oracle-gate.sh runs 20x5000+10x5000 mixed ops); P1-deferred register must close OBJECT ENCODING/MEMORY USAGE/DUMP for the type; see sections/oracle-eval.txt"
    if grep -q "DEFER-HITS: none" "$SEC/oracle-eval.txt" && [[ $ORC_RC == 0 ]]; then
      NOTE[b]="${NOTE[b]}; this run: oracle gate PASS with no deferred labels for $TYPE, 10M gap remains"
    fi
  else
    VERD[b]=ERROR; NOTE[b]="no oracle summaries"
  fi
fi

# --- (c) memory per shape ---
if skip_p c; then VERD[c]=SKIPPED; NOTE[c]="skipped by --skip";
else
  log "(c) memory"
  if [[ "$TYPE" == hash ]]; then
    python3 -I "$REPO/scripts/hash_memory_e6.py" --memory-only "$FERRO_BIN" "$VSRC" "$SEC/memory" > "$SEC/memory.log" 2>&1
  else
    python3 -I "$REPO/scripts/set_memory.py" "$FERRO_BIN" "$VSRC" "$SEC/memory" > "$SEC/memory.log" 2>&1
  fi
  echo "memory rc=$? (gate: bytes/key <= 1.0x Valkey per shape; see sections/memory.log)"
  if grep -q "memory gate: PASS" "$SEC/memory.log" 2>/dev/null; then VERD[c]=PASS; else VERD[c]=FAIL; fi
  NOTE[c]="see sections/memory.log"
fi

# --- (d) perf cells ---
if skip_p d; then VERD[d]=SKIPPED; NOTE[d]="skipped by --skip";
else
  log "(d) perf-gate cells --tags $TYPE"
  export PERF_GATE_OUT="$SEC/perf"
  if [[ "${PHASE1_NO_LOCK:-0}" == 1 ]]; then export NO_LOCK=1; fi
  # shellcheck disable=SC2086
  bash "$REPO/scripts/perf-gate.sh" --ferro "$FERRO_BIN" --valkey-src "$VSRC" --tags "$TYPE" ${PERF_ARGS:-} > "$SEC/perf.log" 2>&1
  echo "perf rc=$? (gate: >= 0.95x per cell; see sections/perf.log)"
  GJ=$(ls "$SEC/perf"/*/gate.json 2>/dev/null | head -n 1)
  if [[ -n "${GJ:-}" ]]; then
    python3 -I - "$GJ" <<'EOF' | tee "$SEC/perf-eval.txt"
import json, sys
g = json.load(open(sys.argv[1]))
for r in g["rows"]:
    print(r["cell"], r.get("verdict"), r.get("ratio"), r.get("reps_accepted"), "/", r.get("reps_total"))
print("exit", g.get("exit"))
EOF
    VERD[d]=FAIL
    grep -q "^exit 0" "$SEC/perf-eval.txt" 2>/dev/null && VERD[d]=PASS
  else
    VERD[d]=ERROR
  fi
  NOTE[d]="see sections/perf.log and sections/perf-eval.txt"
fi

# --- (e) BGSAVE cells ---
if skip_p e; then VERD[e]=SKIPPED; NOTE[e]="skipped by --skip";
else
  log "(e) bgsave_gate.py --type $TYPE"
  python3 -I "$REPO/scripts/bgsave_gate.py" "$FERRO_BIN" "$VSRC" "$SEC/bgsave" --type "$TYPE" > "$SEC/bgsave.log" 2>&1
  echo "bgsave rc=$? (stall WAIVED until ADR-0010; see sections/bgsave.log)"
  if grep -q "bgsave gate: PASS" "$SEC/bgsave.log" 2>/dev/null; then VERD[e]=PASS; else VERD[e]=FAIL; fi
  NOTE[e]="see sections/bgsave.log (stall WAIVED)"
fi

# --- (f) safety/process: Miri, loom, mutation score ---
if skip_p f; then VERD[f]=SKIPPED; NOTE[f]="skipped by --skip";
elif reuse_sec mutation && reuse_sec miri && reuse_sec loom; then :;
else
  log "(f) mutants (listpack + hashtable/entry)"
  LP_CASES=${LP_PROPTEST_CASES:-3000} HT_CASES=${HT_PROPTEST_CASES:-40}
  mkdir -p "$SEC/mutation"
  LP_PROPTEST_CASES=$LP_CASES python3 -I "$REPO/scripts/mutants.py" "$SEC/mutation/lp.log" > "$SEC/mutation/lp.stdout" 2>&1
  echo "mutants.py rc=$? (see sections/mutation/lp.log)"
  HT_PROPTEST_CASES=$HT_CASES python3 -I "$REPO/scripts/mutants-ht.py" "$SEC/mutation/ht.log" > "$SEC/mutation/ht.stdout" 2>&1
  echo "mutants-ht.py rc=$? (see sections/mutation/ht.log)"
  log "(f) miri (encodings unit tests)"
  mkdir -p "$SEC/miri"
  MIRIFLAGS="-Zmiri-disable-isolation -Zmiri-strict-provenance" timeout "$MIRI_TIMEOUT" \
    cargo +nightly miri test -p encodings --lib > "$SEC/miri/encodings.log" 2>&1
  echo "miri rc=$? (see sections/miri/encodings.log)"
  log "(f) loom"
  mkdir -p "$SEC/loom"
  bash "$REPO/scripts/loom.sh" > "$SEC/loom/loom.log" 2>&1
  echo "loom rc=$? (see sections/loom/loom.log)"
fi
if [[ "${VERD[f]:-}" != SKIPPED ]]; then
  MUT_SCORE=$(python3 -I - "$SEC" <<'EOF'
import re, sys
sec = sys.argv[1]
killed = total = 0
drift = []
for f in ("lp.log", "ht.log"):
    try:
        txt = open(f"{sec}/{f}").read()
    except OSError:
        print(f"MISSING {f}"); continue
    for ln in txt.splitlines():
        if ln.startswith("KILLED"):
            killed += 1; total += 1
        elif ln.startswith("UNEXPECTED"):
            total += 1
        elif ln.startswith("SKIPPED"):
            drift.append(f"{f}: {ln}")
        # SURVIVED non-equivalent would also count; equivalent ones say so.
        elif ln.startswith("SURVIVED") and "equivalent" not in ln:
            total += 1
print(f"SCORE {killed}/{total}")
for d in drift:
    print(f"DRIFT {d}")
EOF
)
  echo "$MUT_SCORE" | tee "$SEC/mutation-eval.txt"
  MIRI_RC=2; grep -q "test result: ok" "$SEC/miri/encodings.log" 2>/dev/null && MIRI_RC=0
  LOOM_RC=1; grep -q "loom: ALL PASSED" "$SEC/loom/loom.log" 2>/dev/null && LOOM_RC=0
  echo "miri_parsed=$MIRI_RC loom_parsed=$LOOM_RC" | tee -a "$SEC/mutation-eval.txt"
  SCORE_OK=1
  python3 -I - "$MUT_FLOOR" "$SEC/mutation-eval.txt" <<'EOF'
import sys
floor = float(sys.argv[1])
txt = open(sys.argv[2]).read()
m = [l for l in txt.splitlines() if l.startswith("SCORE")]
k, t = map(int, m[0].split()[1].split("/"))
sys.exit(0 if t > 0 and k / t >= floor else 1)
EOF
  SCORE_OK=$?
  if [[ $SCORE_OK == 0 && $MIRI_RC == 0 && $LOOM_RC == 0 ]]; then VERD[f]=PASS; else VERD[f]=FAIL; fi
  NOTE[f]="mutation floor $MUT_FLOOR (combined applicable non-equiv kill); miri encodings --lib + loom.sh; keyspace-miri not run (follow-up); see sections/mutation-eval.txt"
fi

# --- report ---
OVERALL=PASS
for s in a b c d e f; do
  [[ "${VERD[$s]:-ERROR}" == PASS ]] || OVERALL=FAIL
done
{
  echo "# Phase 1 gate: $TYPE"
  echo ""
  echo "- sha $SHA, ferro $FERRO_SHA, valkey $VVER, host $HOST, date $DATE"
  echo "- out $OUT${REUSE:+, reused commit-level sections from $REUSE}${SKIP:+, skipped: $SKIP}"
  echo ""
  echo "| gate | verdict | note |"
  echo "|---|---|---|"
  echo "| (a) Tcl | ${VERD[a]:-ERROR} | ${NOTE[a]:-} |"
  echo "| (b) differential | ${VERD[b]:-ERROR} | ${NOTE[b]:-} |"
  echo "| (c) memory | ${VERD[c]:-ERROR} | ${NOTE[c]:-} |"
  echo "| (d) perf | ${VERD[d]:-ERROR} | ${NOTE[d]:-} |"
  echo "| (e) BGSAVE | ${VERD[e]:-ERROR} | ${NOTE[e]:-} |"
  echo "| (f) safety/process | ${VERD[f]:-ERROR} | ${NOTE[f]:-} |"
  echo ""
  echo "Overall: **$OVERALL**"
} | tee "$OUT/$TYPE-report.md"
python3 -I - "$OUT" "$TYPE" "$SHA" "$FERRO_SHA" "$VVER" "$HOST" "$DATE" "$OVERALL" \
  "${VERD[a]:-ERROR}" "${NOTE[a]:-}" "${VERD[b]:-ERROR}" "${NOTE[b]:-}" \
  "${VERD[c]:-ERROR}" "${NOTE[c]:-}" "${VERD[d]:-ERROR}" "${NOTE[d]:-}" \
  "${VERD[e]:-ERROR}" "${NOTE[e]:-}" "${VERD[f]:-ERROR}" "${NOTE[f]:-}" <<'EOF'
import json, sys
o, typ, sha, fsha, vv, host, date, overall = sys.argv[1:9]
keys = ["a", "b", "c", "d", "e", "f"]
vals = sys.argv[9:]
json.dump({"type": typ, "sha": sha, "ferro_sha256": fsha, "valkey": vv,
           "host": host, "date": date, "overall": overall,
           "sections": {k: {"verdict": vals[i*2], "note": vals[i*2+1]} for i, k in enumerate(keys)}},
          open(f"{o}/{typ}-report.json", "w"), indent=1)
EOF
log "overall $OVERALL (report $OUT/$TYPE-report.md)"
[[ "$OVERALL" == PASS ]]
