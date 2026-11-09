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
#   VALKEY_TREE (default: the reference checkout next to the repo,
#   $REPO/../reference/valkey-9.1.2),
#   TCL_PORT (17200), ORACLE_PORT_BASE (17100), PERF_ARGS (extra perf_gate.py args:
#   H3: only --server-cpus/--client-cpus/--port-lo/--port-hi),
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
if [[ -n "${VALKEY_TREE:-}" ]]; then
  VTREE=$VALKEY_TREE
elif [[ -d "$REPO/../reference/valkey-9.1.2" ]]; then
  VTREE="$REPO/../reference/valkey-9.1.2"
else
  echo "no Valkey checkout: set VALKEY_TREE (expected $REPO/../reference/valkey-9.1.2)" >&2
  exit 2
fi
VSRC=$VTREE/src
TCL_PORT=${TCL_PORT:-17200}
export ORACLE_PORT_BASE=${ORACLE_PORT_BASE:-17100}
MIRI_TIMEOUT=${MIRI_TIMEOUT:-3600}
export MIRI_TIMEOUT
# Mutation floor (H4/H-A): >= 90% of non-equivalent mutants killed AND an
# absolute minimum of 100 non-equivalent mutants, over the type's own modules
# (set: keyspace/set.rs + server/set_cmds.rs; hash: keyspace/hash.rs +
# server/hash_cmds.rs) plus encodings listpack/hashtable/entry, with NO
# sharding (every mutant in scope runs). Absolute numbers are recorded
# (full in-scope count and tested count); SKIPPED/timeout/missing/rc != 0/
# baseline-error is ERROR, never PASS.
MUT_FLOOR=${MUT_FLOOR:-0.90}
MUT_MIN=${MUT_MIN:-100}
# H3: gate parameters cannot be loosened silently: refuse a lowered
# mutation floor/min and non-pinning/port PERF_ARGS before doing any work.
python3 -I "$REPO/scripts/gate_params.py" --check-mutation "$MUT_FLOOR" "$MUT_MIN" || exit 2
# shellcheck disable=SC2086
python3 -I "$REPO/scripts/gate_params.py" --check-perf-args -- ${PERF_ARGS:-} || exit 2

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
# M-C/N9: the reuse identity covers every section input: the gate commit,
# the ferro binary, the Valkey tree, cells.json, the TYPE, the mutation
# floor/min (a reused (f) is re-evaluated from its counts against the
# current floor, never trusted from the stored verdict), plus the sha256
# of the evaluator/runner scripts and the exclusion files (an operator-set
# GATE_SHA alone must not bless stale section outputs).
VALKEY_SHA=$(git -C "$VTREE" rev-parse --short HEAD 2>/dev/null || echo "nongit-$VVER")
CELLS_SHA=$(sha256sum "$REPO/bench/cells.json" | cut -d' ' -f1)
EVAL_SHA=$(sha256sum "$REPO/scripts/eval_tcl.py" "$REPO/scripts/tcl_gate.py" "$REPO/scripts/gen_skipfile.py" | sha256sum | cut -d' ' -f1)
EXCL_SHA=$(cat "$REPO"/testkit/valkey-suite/valkey-9.1.2/exclusions/*.txt | sha256sum | cut -d' ' -f1)
log "sha=$SHA ferro=$FERRO_SHA valkey=$VVER($VALKEY_SHA) cells=$CELLS_SHA host=$HOST"

# No errexit from here on (H3): every rc below is captured explicitly.
set +e

declare -A VERD=() NOTE=()

write_identity() { # $1 = section dir name
  python3 -I - "$SHA" "$FERRO_SHA" "$VALKEY_SHA" "$CELLS_SHA" "$TYPE" "$MUT_FLOOR" "$MUT_MIN" "$EVAL_SHA" "$EXCL_SHA" "$SEC/$1/run-identity.json" <<'EOF'
import json, sys
json.dump({"sha": sys.argv[1], "ferro_sha256": sys.argv[2], "valkey": sys.argv[3],
           "cells_sha256": sys.argv[4], "type": sys.argv[5],
           "mut_floor": float(sys.argv[6]), "mut_min": int(sys.argv[7]),
           "eval_sha256": sys.argv[8], "excl_sha256": sys.argv[9]},
          open(sys.argv[10], "w"), indent=1)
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
  ID_OK=$(python3 -I - "$SHA" "$FERRO_SHA" "$VALKEY_SHA" "$CELLS_SHA" "$TYPE" "$MUT_FLOOR" "$MUT_MIN" "$EVAL_SHA" "$EXCL_SHA" "$REUSE/sections/$1/run-identity.json" <<'EOF'
import json, sys
want = {"sha": sys.argv[1], "ferro_sha256": sys.argv[2], "valkey": sys.argv[3],
        "cells_sha256": sys.argv[4], "type": sys.argv[5],
        "mut_floor": float(sys.argv[6]), "mut_min": int(sys.argv[7]),
        "eval_sha256": sys.argv[8], "excl_sha256": sys.argv[9]}
try:
    old = json.load(open(sys.argv[10]))
except OSError:
    print("no"); sys.exit(0)
print("yes" if all(old.get(k) == v for k, v in want.items()) else "no")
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
  TCL_GATE_RC=$?
  echo "tcl_gate rc=$TCL_GATE_RC (see sections/tcl.log)"
  echo "$TCL_GATE_RC" > "$SEC/tcl/tcl_gate.rc"
  write_identity tcl
fi
if [[ "${VERD[a]:-}" != SKIPPED ]]; then
  if [[ -d "$SEC/tcl" ]]; then
    # A reused section carries its tcl_gate rc with it (M-C identity).
    # N10: no rc file means the gate never recorded a result — ERROR,
    # never a silent default 0.
    if [[ -f "$SEC/tcl/tcl_gate.rc" ]]; then
      TCL_GATE_RC=$(cat "$SEC/tcl/tcl_gate.rc")
    else
      TCL_GATE_RC="missing"
    fi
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
    # M-A: fold the tcl_gate.py rc into the verdict: must-pass regressions
    # (and missing raw logs) fail the gate even if the evaluator passes.
    # N10: a missing rc file is ERROR, never a pass.
    if [[ "${TCL_GATE_RC:-missing}" == missing ]]; then
      VERD[a]=ERROR
      NOTE[a]="${NOTE[a]}; tcl_gate.py rc missing (no recorded result)"
    elif [[ "$TCL_GATE_RC" != 0 ]]; then
      NOTE[a]="${NOTE[a]}; tcl_gate.py rc=${TCL_GATE_RC} (regressions or missing output)"
      if [[ "${VERD[a]}" == PASS ]]; then
        VERD[a]=FAIL
      fi
    fi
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
    # H3: the perf verdict must run at the pinned sensitivity
    # (threshold 0.95, at least 5 reps); anything else is ERROR, never PASS.
    META_OK=$(python3 -I "$REPO/scripts/gate_params.py" --check-gate-meta "$GJ")
    if [[ "$META_OK" != yes ]]; then
      VERD[d]=ERROR
      NOTE[d]="perf gate.json meta not pinned (threshold 0.95, reps >= 5): $META_OK"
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
  echo "bgsave rc=$? (stall WAIVED until ADR-0010; memory clauses NOT-APPLICABLE, so (e) never PASS; see sections/bgsave.log)"
  if grep -q "bgsave gate: PASS" "$SEC/bgsave.log" 2>/dev/null; then VERD[e]=PASS; else VERD[e]=FAIL; fi
  # H-C: (e) can never PASS unless the L1-L3 memory clauses were measured
  # and passed. While ADR-0010 is unimplemented the clauses are
  # NOT-APPLICABLE, so cap the verdict at FAIL (never PASS).
  MEM_OK=$(python3 -I - "$SEC/bgsave/bgsave_gate.json" <<'EOF'
import json, sys
try:
    rows = json.load(open(sys.argv[1]))
except (OSError, ValueError):
    print("no"); sys.exit(0)
print("yes" if rows and all(r.get("memory_clauses") == "PASS" for r in rows) else "no")
EOF
)
  if [[ "$MEM_OK" != yes && "${VERD[e]}" == PASS ]]; then
    VERD[e]=FAIL
  fi
  NOTE[e]="see sections/bgsave.log (stall WAIVED; memory clauses NOT-APPLICABLE-UNTIL-ADR-0010, so (e) never PASS until ADR-0010)"
fi

# --- (f) safety/process: cargo-mutants (H4/H-A), Miri keyspace (H5), loom ---
if skip_p f; then VERD[f]=SKIPPED; NOTE[f]="skipped by --skip";
else
  # Each section reuses or runs independently (LOW): a stale reused copy
  # never sits under a dir the runner then refuses to overwrite.
  if ! reuse_sec mutation; then
    log "(f) cargo-mutants over the type scope, no sharding (H-A)"
    # NOTE: the runner log goes beside the section dir, not inside it:
    # mutation_gate.py refuses a non-empty OUT (H10), and the shell redirect
    # would create mutation.log before that check runs.
    python3 -I "$REPO/scripts/mutation_gate.py" "$SEC/mutation" --type "$TYPE" --floor "$MUT_FLOOR" --min-mutants "$MUT_MIN" > "$SEC/mutation.log" 2>&1
    echo "mutation_gate rc=$? (see sections/mutation.log)"
    if [[ -d "$SEC/mutation" ]]; then write_identity mutation; fi
  fi
  if ! reuse_sec miri; then
    log "(f) miri (encodings unit tests, 8 shards)"
    mkdir -p "$SEC/miri"
    enc_rc=0
    bash "$REPO/scripts/miri-encodings-shard.sh" guard > "$SEC/miri/encodings.log" 2>&1 || enc_rc=$?
    for shard in 1 2 3 4 5 6 7 8; do
      MIRIFLAGS="-Zmiri-disable-isolation -Zmiri-strict-provenance" \
        bash "$REPO/scripts/miri-encodings-shard.sh" "$shard" >> "$SEC/miri/encodings.log" 2>&1 || enc_rc=$?
    done
    echo "$enc_rc" > "$SEC/miri/encodings.rc"
    echo "miri encodings rc=$enc_rc (see sections/miri/encodings.log)"
    log "(f) miri (keyspace --lib; H5: server has no unsafe code, forbid(unsafe_code))"
    MIRIFLAGS="-Zmiri-disable-isolation -Zmiri-strict-provenance" timeout "$MIRI_TIMEOUT" \
      cargo +nightly miri test -p keyspace --lib > "$SEC/miri/keyspace.log" 2>&1
    echo "miri keyspace rc=$? (see sections/miri/keyspace.log)"
    write_identity miri
  fi
  if ! reuse_sec loom; then
    log "(f) loom"
    mkdir -p "$SEC/loom"
    bash "$REPO/scripts/loom.sh" > "$SEC/loom/loom.log" 2>&1
    echo "loom rc=$? (see sections/loom/loom.log)"
    write_identity loom
  fi
fi
if [[ "${VERD[f]:-}" != SKIPPED ]]; then
  # M-C/N1: a reused (f) is re-evaluated from its stored counts against the
  # CURRENT floor/min, never trusted from the stored verdict — and the
  # stored completeness is enforced: verdict in {PASS,FAIL}, every group
  # with non-null tested/parts, and full == tested, else ERROR. The verdict
  # itself comes from mutation_gate.judge, not a copy of it.
  F_EVAL=$(python3 -I - "$SEC/mutation/mutation-eval.json" "$MUT_FLOOR" "$MUT_MIN" "$REPO/scripts" <<'EOF'
import json, sys
sys.path.insert(0, sys.argv[4])
from mutation_gate import judge, TYPE_SCOPE
try:
    r = json.load(open(sys.argv[1]))
    floor, mmin = float(sys.argv[2]), int(sys.argv[3])
    if r.get("verdict") not in ("PASS", "FAIL"):
        raise ValueError(f"stored verdict {r.get('verdict')!r} is not PASS/FAIL (run incomplete?)")
    typ = r.get("type")
    if typ not in TYPE_SCOPE:
        raise ValueError(f"unknown type {typ!r}")
    expected = sorted([n for n, _, _ in TYPE_SCOPE[typ]] + ["encodings-structs"])
    groups = r.get("groups") or {}
    if sorted(groups.keys()) != expected:
        raise ValueError(f"groups {sorted(groups.keys())} != expected {expected}")
    for name, g in groups.items():
        if g.get("tested") is None or g.get("parts") is None:
            raise ValueError(f"group {name} has null tested/parts (run incomplete?)")
        if g.get("rc") is None:
            raise ValueError(f"group {name} has no rc (run incomplete?)")
    if r.get("full") is None or r.get("tested") is None or r["full"] != r["tested"]:
        raise ValueError(f"full {r.get('full')} != tested {r.get('tested')}")
    tested = r["tested"]
    parts = {k: r.get(k, 0) for k in ("caught", "missed", "unviable", "timeout", "skipped")}
    rcs = [g["rc"] for g in groups.values()]
    txt_ok = True
    any_txt = any(g.get("txt_counts") for g in groups.values())
    if any_txt:
        for k in ("caught", "missed", "unviable", "timeout", "skipped"):
            if sum((g.get("txt_counts") or {}).get(k, 0) for g in groups.values()) != parts[k]:
                txt_ok = False
    agg_rc = 0 if all(c == 0 for c in rcs) else 1
    v, n, _, non_equiv = judge(tested, parts, mmin, floor, agg_rc, txt_ok)
    print(v, "|", n, "|", tested, parts["caught"], non_equiv)
except (OSError, ValueError, KeyError) as e:
    print(f"ERROR | no/incomplete mutation-eval.json ({e}) | ? ? ?")
EOF
)
  echo "mutation: $F_EVAL" | tee "$SEC/mutation-eval.txt"
  MIRI_ENC=1
  if [[ -f "$SEC/miri/encodings.rc" && "$(cat "$SEC/miri/encodings.rc")" == 0 ]]; then MIRI_ENC=0; fi
  MIRI_KS=1; grep -q "test result: ok" "$SEC/miri/keyspace.log" 2>/dev/null && MIRI_KS=0
  LOOM_RC=1; grep -q "loom: ALL PASSED" "$SEC/loom/loom.log" 2>/dev/null && LOOM_RC=0
  echo "miri_encodings=$MIRI_ENC miri_keyspace=$MIRI_KS loom=$LOOM_RC" | tee -a "$SEC/mutation-eval.txt"
  MUT_V=$(echo "$F_EVAL" | cut -d'|' -f1 | tr -d ' ')
  if [[ ! -f "$SEC/mutation/mutation-eval.json" || ! -f "$SEC/miri/encodings.log" || ! -f "$SEC/miri/encodings.rc" || ! -f "$SEC/miri/keyspace.log" || ! -f "$SEC/loom/loom.log" ]]; then
    VERD[f]=ERROR
    NOTE[f]="missing (f) section output (a missing miri run is ERROR, never PASS); see sections/mutation-eval.txt"
  elif [[ "$MUT_V" == PASS && $MIRI_ENC == 0 && $MIRI_KS == 0 && $LOOM_RC == 0 ]]; then
    VERD[f]=PASS
    NOTE[f]="mutation $F_EVAL (floor $MUT_FLOOR, min $MUT_MIN); miri encodings+keyspace --lib; loom.sh; server has no unsafe code (forbid(unsafe_code)); see sections/mutation-eval.txt"
  else
    VERD[f]=FAIL
    NOTE[f]="mutation $F_EVAL (floor $MUT_FLOOR, min $MUT_MIN); miri enc=$MIRI_ENC keyspace=$MIRI_KS loom=$LOOM_RC; see sections/mutation-eval.txt"
  fi
  # H1: (f) can never PASS until the N7 scope ruling lands (P1-G2):
  # cap the verdict below PASS, mirroring the (e) cap above.
  if [[ "${VERD[f]}" == PASS ]]; then
    VERD[f]=FAIL
    NOTE[f]="${NOTE[f]}; pre-N7 scope (P1-G2 pending)"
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
  echo "- overrides PERF_ARGS=${PERF_ARGS:-<default>} MUT_FLOOR=$MUT_FLOOR MUT_MIN=$MUT_MIN"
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
