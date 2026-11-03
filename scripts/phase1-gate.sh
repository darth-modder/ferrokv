#!/usr/bin/env bash
# Phase 1 per-type gate runner: one report (markdown + JSON) for hash or set.
#
# Usage: scripts/phase1-gate.sh hash|set OUT_DIR [--reuse PREV_OUT] [--skip STEPS]
#   OUT_DIR is created (anywhere, never in the repo). --reuse PREV_OUT reuses the
#   commit-level sections (a Tcl, b oracle, f mutation/miri/loom) of a previous
#   run of the same commit instead of re-running them. --skip STEPS (e.g. "f"
#   or "d,e") skips sections entirely (reported as SKIPPED, fails the gate).
#
# Env: FERRO_BIN (else built: cargo build --release -p server --features jemalloc;
#   a failed build aborts the run, H8),
#   VALKEY_TREE (default /home/tarzan/valkey-project/reference/valkey-9.1.2),
#   TCL_PORT (17200), ORACLE_PORT_BASE (17100), PERF_ARGS (extra perf_gate.py args),
#   PHASE1_NO_LOCK=1 (pass NO_LOCK=1 to perf-gate.sh: set when the caller already
#   holds BENCH.lock, e.g. under pc-run, where a nested flock would deadlock),
#   MIRI_TIMEOUT (3600), PERF_GATE_TIMEOUT (perf-gate.sh default 14400),
#   MUT_TIMEOUT (cargo-mutants per-command timeout for section (f)).
#
# Exit 0 only when every section passes. A failing baseline still writes the
# complete report: expect failures, report them honestly, never loosen the gate.
# No errexit after the setup phase (H3): every section rc is captured and the
# report is always written, even when sections fail.
set -euo pipefail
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
# Mutation floor (H4): >= 90% of non-equivalent mutants killed AND an absolute
# minimum of 100 mutants, over the crates the feature touches (keyspace +
# server + encodings, scoped to the changed modules). Absolute numbers are
# recorded; SKIPPED/missing/baseline-error is ERROR, never PASS.
MUT_FLOOR=${MUT_FLOOR:-0.90}
MUT_MIN=${MUT_MIN:-100}

TOP=$(git -C "$REPO" rev-parse --show-toplevel 2>/dev/null || echo "$REPO")
case "$(realpath -m "$OUT")" in
  "$TOP"|"$TOP"/*) echo "refusing OUT inside the repo (H10): $OUT" >&2; exit 2;;
esac
if [[ -n "$REUSE" ]]; then
  case "$(realpath -m "$REUSE")" in
    "$TOP"|"$TOP"/*) echo "refusing --reuse inside the repo (H10): $REUSE" >&2; exit 2;;
  esac
  [[ -d "$REUSE" ]] || { echo "no such --reuse dir: $REUSE" >&2; exit 2; }
fi
mkdir -p "$OUT"
if [[ -n "$(ls -A "$OUT")" ]]; then
  echo "refusing to reuse non-empty OUT (H10: fresh dir per run): $OUT" >&2; exit 2
fi
OUT=$(cd "$OUT" && pwd)
SEC="$OUT/sections"
mkdir -p "$SEC"
export PATH="$HOME/.cargo/bin:$PATH"

SHA=${GATE_SHA:-$(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo unknown)}
DATE=$(date -u +%Y-%m-%dT%H:%M:%SZ)
HOST=$(hostname)

log() { echo "[phase1-gate:$TYPE] $*"; }
skip_p() { [[ ",$SKIP," == *",$1,"* ]]; }

# --- ferro binary (a failed build aborts the run, H8) ---
if [[ -z "${FERRO_BIN:-}" ]]; then
  log "building ferro (release, jemalloc)"
  if ( cd "$REPO" && cargo build --release -p server --features jemalloc > "$SEC/build.log" 2>&1 ); then
    echo "build rc=0 (see sections/build.log)"
  else
    echo "build FAILED (see sections/build.log)" >&2
    exit 2
  fi
  FERRO_BIN=$(cd "$REPO" && ls -d "${CARGO_TARGET_DIR:-$REPO/target}/release/server")
fi
[[ -x "$FERRO_BIN" ]] || { echo "ferro binary missing: $FERRO_BIN" >&2; exit 2; }
FERRO_SHA=$(sha256sum "$FERRO_BIN" | cut -d' ' -f1)
VVER=$("$VSRC/valkey-server" --version 2>/dev/null | grep -o 'v=[^ ]*' || echo "v=?")
log "sha=$SHA ferro=$FERRO_SHA valkey=$VVER host=$HOST"

# No errexit from here on (H3): every rc below is captured explicitly.
set +e

declare -A VERD=() NOTE=()

write_identity() { # $1 = section dir name
  python3 -I - "$SHA" "$FERRO_SHA" "$SEC/$1/run-identity.json" <<'EOF'
import json, sys
json.dump({"sha": sys.argv[1], "ferro_sha256": sys.argv[2]}, open(sys.argv[3], "w"), indent=1)
EOF
}

reuse_sec() { # $1 = section dir name; copies from REUSE when identity matches (H8)
  if [[ -z "$REUSE" || ! -d "$REUSE/sections/$1" ]]; then
    return 1
  fi
  if [[ -e "$SEC/$1" ]]; then
    echo "refusing to reuse into existing section dir (H10): $SEC/$1" >&2
    return 1
  fi
  if [[ ! -f "$REUSE/sections/$1/run-identity.json" ]]; then
    log "no identity in $REUSE/sections/$1, running fresh"
    return 1
  fi
  ID_OK=$(python3 -I - "$SHA" "$FERRO_SHA" "$REUSE/sections/$1/run-identity.json" <<'EOF'
import json, sys
try:
    old = json.load(open(sys.argv[3]))
except OSError:
    print("no"); sys.exit(0)
print("yes" if old.get("sha") == sys.argv[1] and old.get("ferro_sha256") == sys.argv[2] else "no")
EOF
)
  if [[ "$ID_OK" != yes ]]; then
    log "identity mismatch for $1 ($REUSE vs sha=$SHA), running fresh"
    return 1
  fi
  cp -r "$REUSE/sections/$1" "$SEC/$1"
  log "reused $1 from $REUSE (identity verified)"
  return 0
}

# --- (a) Tcl ---
if skip_p a; then VERD[a]=SKIPPED; NOTE[a]="skipped by --skip";
elif reuse_sec tcl; then :;
else
  log "(a) tcl_gate.py"
  python3 -I "$REPO/scripts/tcl_gate.py" "$FERRO_BIN" "$VTREE" "$SEC/tcl" "$TCL_PORT" > "$SEC/tcl.log" 2>&1
  echo "tcl_gate rc=$? (see sections/tcl.log)"
  write_identity tcl
fi
if [[ "${VERD[a]:-}" != SKIPPED ]]; then
  if [[ -d "$SEC/tcl" ]]; then
    python3 -I "$REPO/scripts/eval_tcl.py" --type "$TYPE" --tcl-out "$SEC/tcl" \
      --exclusions "$REPO/testkit/valkey-suite/valkey-9.1.2/exclusions" \
      --out "$SEC/tcl-eval" > "$SEC/tcl-eval.md" 2>&1
    echo "(a) eval rc=$? (see sections/tcl-eval.md)"
    A_VERD=$(python3 -I - "$SEC/tcl-eval/tcl_eval.json" <<'EOF'
import json, sys
try:
    print(json.load(open(sys.argv[1]))["tcl_verdict"])
except (OSError, KeyError):
    print("ERROR")
EOF
)
    A_NOTE=$(python3 -I - "$SEC/tcl-eval/tcl_eval.json" <<'EOF'
import json, sys
try:
    print(json.load(open(sys.argv[1]))["tcl_note"])
except (OSError, KeyError):
    print("no tcl_eval.json")
EOF
)
    VERD[a]=$A_VERD
    NOTE[a]="$A_NOTE; see sections/tcl-eval.md and tcl-eval/tcl_eval.json"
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
  write_identity oracle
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
  bash "$REPO/scripts/perf-gate.sh" --ferro "$FERRO_BIN" --valkey-src "$VSRC" --sha "$SHA" --tags "$TYPE" ${PERF_ARGS:-} > "$SEC/perf.log" 2>&1
  echo "perf rc=$? (gate: >= 0.95x per cell; see sections/perf.log)"
  GJ=$(ls "$SEC/perf"/*/gate.json 2>/dev/null | head -n 1)
  if [[ -n "${GJ:-}" ]]; then
    python3 -I - "$GJ" <<'EOF' | tee "$SEC/perf-eval.txt"
import json, sys
g = json.load(open(sys.argv[1]))
for r in g["rows"]:
    flag = " borderline" if r.get("borderline") else ""
    print(r["cell"], r.get("verdict"), r.get("ratio"), r.get("reps_accepted"), "/", r.get("reps_total"), flag)
print("exit", g.get("exit"))
EOF
    # H11: the row set must equal the type's cells in bench/cells.json.
    ROWS_OK=$(python3 -I - "$GJ" "$REPO/bench/cells.json" "$TYPE" <<'EOF'
import json, sys
gj, cells, typ = sys.argv[1], sys.argv[2], sys.argv[3]
rows = sorted(r["cell"] for r in json.load(open(gj))["rows"])
want = sorted(c["name"] for c in json.load(open(cells))["cells"] if typ in c.get("tags", []))
print("yes" if rows == want else f"no: rows={rows} want={want}")
EOF
)
    if [[ "$ROWS_OK" != yes ]]; then
      VERD[d]=ERROR
      NOTE[d]="row set != expected $TYPE cells (H11): $ROWS_OK"
    else
      VERD[d]=FAIL
      grep -q "^exit 0" "$SEC/perf-eval.txt" 2>/dev/null && VERD[d]=PASS
      NOTE[d]="see sections/perf.log and sections/perf-eval.txt"
    fi
  else
    VERD[d]=ERROR
    NOTE[d]="no perf gate.json"
  fi
fi

# --- (e) BGSAVE cells ---
if skip_p e; then VERD[e]=SKIPPED; NOTE[e]="skipped by --skip";
else
  log "(e) bgsave_gate.py --type $TYPE"
  python3 -I "$REPO/scripts/bgsave_gate.py" "$FERRO_BIN" "$VSRC" "$SEC/bgsave" --type "$TYPE" > "$SEC/bgsave.log" 2>&1
  echo "bgsave rc=$? (stall WAIVED until ADR-0010; memory clauses NOT-APPLICABLE; see sections/bgsave.log)"
  if grep -q "bgsave gate: PASS" "$SEC/bgsave.log" 2>/dev/null; then VERD[e]=PASS; else VERD[e]=FAIL; fi
  NOTE[e]="see sections/bgsave.log (stall WAIVED; memory clauses NOT-APPLICABLE-UNTIL-ADR-0010)"
fi

# --- (f) safety/process: cargo-mutants (H4), Miri keyspace (H5), loom ---
if skip_p f; then VERD[f]=SKIPPED; NOTE[f]="skipped by --skip";
elif reuse_sec mutation && reuse_sec miri && reuse_sec loom; then :;
else
  log "(f) cargo-mutants over keyspace+server+encodings (H4)"
  # NOTE: the runner log goes beside the section dir, not inside it:
  # mutation_gate.py refuses a non-empty OUT (H10), and the shell redirect
  # would create mutation.log before that check runs.
  python3 -I "$REPO/scripts/mutation_gate.py" "$SEC/mutation" --floor "$MUT_FLOOR" --min-mutants "$MUT_MIN" > "$SEC/mutation.log" 2>&1
  echo "mutation_gate rc=$? (see sections/mutation.log)"
  if [[ -d "$SEC/mutation" ]]; then write_identity mutation; fi
  log "(f) miri (encodings unit tests)"
  mkdir -p "$SEC/miri"
  MIRIFLAGS="-Zmiri-disable-isolation -Zmiri-strict-provenance" timeout "$MIRI_TIMEOUT" \
    cargo +nightly miri test -p encodings --lib > "$SEC/miri/encodings.log" 2>&1
  echo "miri encodings rc=$? (see sections/miri/encodings.log)"
  log "(f) miri (keyspace --lib; H5: server has no unsafe code, forbid(unsafe_code))"
  MIRIFLAGS="-Zmiri-disable-isolation -Zmiri-strict-provenance" timeout "$MIRI_TIMEOUT" \
    cargo +nightly miri test -p keyspace --lib > "$SEC/miri/keyspace.log" 2>&1
  echo "miri keyspace rc=$? (see sections/miri/keyspace.log)"
  write_identity miri
  log "(f) loom"
  mkdir -p "$SEC/loom"
  bash "$REPO/scripts/loom.sh" > "$SEC/loom/loom.log" 2>&1
  echo "loom rc=$? (see sections/loom/loom.log)"
  write_identity loom
fi
if [[ "${VERD[f]:-}" != SKIPPED ]]; then
  F_EVAL=$(python3 -I - "$SEC/mutation/mutation-eval.json" <<'EOF'
import json, sys
try:
    r = json.load(open(sys.argv[1]))
    print(r.get("verdict", "ERROR"), "|", r.get("note", "no note"),
          "|", r.get("tested", "?"), r.get("caught", "?"), r.get("non_equivalent", "?"))
except (OSError, ValueError, KeyError):
    print("ERROR | no mutation-eval.json | ? ? ?")
EOF
)
  echo "mutation: $F_EVAL" | tee "$SEC/mutation-eval.txt"
  MIRI_ENC=1; grep -q "test result: ok" "$SEC/miri/encodings.log" 2>/dev/null && MIRI_ENC=0
  MIRI_KS=1; grep -q "test result: ok" "$SEC/miri/keyspace.log" 2>/dev/null && MIRI_KS=0
  LOOM_RC=1; grep -q "loom: ALL PASSED" "$SEC/loom/loom.log" 2>/dev/null && LOOM_RC=0
  echo "miri_encodings=$MIRI_ENC miri_keyspace=$MIRI_KS loom=$LOOM_RC" | tee -a "$SEC/mutation-eval.txt"
  MUT_V=$(echo "$F_EVAL" | cut -d'|' -f1 | tr -d ' ')
  if [[ ! -f "$SEC/mutation/mutation-eval.json" || ! -f "$SEC/miri/encodings.log" || ! -f "$SEC/miri/keyspace.log" || ! -f "$SEC/loom/loom.log" ]]; then
    VERD[f]=ERROR
    NOTE[f]="missing (f) section output (a missing miri run is ERROR, never PASS); see sections/mutation-eval.txt"
  elif [[ "$MUT_V" == PASS && $MIRI_ENC == 0 && $MIRI_KS == 0 && $LOOM_RC == 0 ]]; then
    VERD[f]=PASS
    NOTE[f]="mutation $F_EVAL (floor $MUT_FLOOR, min $MUT_MIN); miri encodings+keyspace --lib; loom.sh; server has no unsafe code (forbid(unsafe_code)); see sections/mutation-eval.txt"
  else
    VERD[f]=FAIL
    NOTE[f]="mutation $F_EVAL (floor $MUT_FLOOR, min $MUT_MIN); miri enc=$MIRI_ENC keyspace=$MIRI_KS loom=$LOOM_RC; see sections/mutation-eval.txt"
  fi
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
