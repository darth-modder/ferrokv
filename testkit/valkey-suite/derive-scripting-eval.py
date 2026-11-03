#!/usr/bin/env python3
"""Classify the mechanical is_eval {1} control run into the ADR-0011
scripting-eval applicable list, S1/S2/S3 and the named-exclusion list.

Every record in the input run is an is_eval=1 (EVAL) test: the runner file was
patched to `foreach is_eval {1 1} {` by scripts/derive-scripting-eval.sh
(sha256 recorded in the list headers and pinned as EXPECTED_TCL_SHA here and
in that script; both fail on mismatch). Both script_compatibility_api passes
run and are deduplicated by name.

Named exclusions (architect ruling, fix round 1): client-RESP3 (HELLO 3),
Lua-RESP3 (redis.setresp(3)), XREAD, OOM, SORT (missing features: SORT of
sets/zsets, SORT BY/GET external-key lookups), ACL, replicas, WAIT/WAITAOF
(no WAIT command), zset-dependent tests (no zset type: the two bzpop
non-blocking tests, whose setup uses ZADD/ZMPOP).
S3 = timed-out/busy scripts + the five unit/multi script-timeout tests.
S2 = FLUSH ASYNC, insecure-API reset (incl. the two restart-only variants,
which skip on external runners), script propagation.
S2_EXTRA and S3_MULTI are hand-maintained, not derived: they name tests from
other suite files (or restart-only variants) that the control run can never
emit, appended explicitly so the S2/S3 splits stay complete.

Usage: derive-scripting-eval.py RAW.LOG EXIT-CODE.TXT OUTDIR TCL_SHA
"""
from __future__ import annotations

import subprocess
import sys
from pathlib import Path

# Pinned scripting.tcl content (fix round 2, L-1). scripts/derive-scripting-eval.sh
# asserts the same value before running the control.
EXPECTED_TCL_SHA = "f1a409082d42f58fc801c2b58a75fb35b24db4afcd6f39141750352092e57812"

S3_NAMES = {
    "Timedout read-only scripts can be killed by SCRIPT KILL",
    "Timedout read-only scripts can be killed by SCRIPT KILL even when use pcall",
    "Timedout script does not cause a false dead client",
    "Timedout script link is still usable after Lua returns",
    "Timedout scripts and unblocked command",
    "Timedout scripts that modified data can't be killed by SCRIPT KILL",
    "SHUTDOWN NOSAVE can kill a timedout script anyway",
}
# unit/multi script-timeout tests (ADR-0011 §7.1; different suite file).
S3_MULTI = {
    "unit/multi MULTI and script timeout",
    "unit/multi EXEC and script timeout",
    "unit/multi MULTI-EXEC body and script timeout",
    "unit/multi just EXEC and script timeout",
    "unit/multi exec with write commands and state change",
}
S2_NAMES = {
    "Dynamic reset of lua engine with insecure API config change",
    "SCRIPTING FLUSH ASYNC",
    "MGET: mget shouldn't be propagated in Lua",
}
# The two startup-override variants skip on external runners (they need a
# server restart), so the control run never emits them; step-2 scope by
# feature, appended explicitly.
S2_EXTRA = {
    "Dynamic reset of lua engine with insecure API config change - default yes",
    "Dynamic reset of lua engine with insecure API config change - command line yes",
}
# reason -> exact test names (client/Lua RESP3 need HELLO 3 / setresp(3)).
EXCLUDED: dict[str, set[str]] = {
    "acl": {
        "Script ACL check",
    },
    "replicas": {
        "not enough good replicas",
        "not enough good replicas state change during long script",
    },
    "oom": {
        "Script - disallow write on OOM",
        "Don't stop the dirty scripts when an OOM occurs midway through execution",
        "Stop the non-dirty scripts when an OOM occurs midway through execution",
    },
    "sort": {
        "SORT BY <constant> output gets ordered for scripting",
        "SORT BY <constant> with GET gets ordered for scripting",
        "SORT is normally not alpha re-ordered for the scripting engine",
    },
    # FerroKV has no WAIT/WAITAOF commands (unrouted; L6 maps them to ENOENT).
    "wait": {
        "EVAL - Scripts do not block on wait",
        "EVAL - Scripts do not block on waitaof",
    },
    # FerroKV has no zset type. These are the only is_eval tests whose Tcl
    # setup touches a zset (ZADD/ZMPOP); the scripts then call BZPOPMIN/MAX.
    "zset": {
        "EVAL - Scripts do not block on bzpopmax command",
        "EVAL - Scripts do not block on bzpopmin command",
    },
    "xread": {
        "EVAL - Scripts do not block on XREAD with BLOCK option",
        "EVAL - Scripts do not block on XREAD with BLOCK option -- non empty stream",
        "EVAL - Scripts do not block on XREADGROUP with BLOCK option",
        "EVAL - Scripts do not block on XREADGROUP with BLOCK option -- non empty stream",
    },
}
RESP3_CLIENT_PREFIXES = ("test RESP2/3", "test RESP3/3")
RESP3_CLIENT_NAMES = {"Script with RESP3 map"}
LUA_RESP3_PREFIXES = ("test RESP3/2",)
LUA_RESP3_NAMES = {"test resp3 attribute protocol parsing"}


def main() -> None:
    raw, exit_code, outdir, tcl_sha = (
        Path(sys.argv[1]),
        Path(sys.argv[2]),
        Path(sys.argv[3]),
        sys.argv[4],
    )
    assert tcl_sha == EXPECTED_TCL_SHA, (
        f"scripting.tcl changed (sha256={tcl_sha}); update the classifier"
    )
    parse_results = Path(__file__).resolve().parent / "parse-results.py"
    proc = subprocess.run(
        [sys.executable, str(parse_results), str(raw), "--exit-code", str(exit_code)],
        capture_output=True,
        text=True,
        check=True,
    )
    rows = [line.rstrip("\n").split("\t") for line in proc.stdout.splitlines() if line]
    names = sorted({r[2] for r in rows if not r[2].startswith("(harness skip block")})
    skipped_artifacts = sorted({r[2] for r in rows if r[2].startswith("(harness skip block")})
    excluded: dict[str, str] = {}
    for name in EXCLUDED:
        for test in EXCLUDED[name]:
            excluded[test] = name
    candidates, resp3_client, lua_resp3 = [], [], []
    for name in names:
        if name.startswith(RESP3_CLIENT_PREFIXES) or name in RESP3_CLIENT_NAMES:
            resp3_client.append(name)
            excluded[name] = "resp3-client"
        elif name.startswith(LUA_RESP3_PREFIXES) or name in LUA_RESP3_NAMES:
            lua_resp3.append(name)
            excluded[name] = "lua-resp3"
        else:
            candidates.append(name)
    # Every classified name must be accounted for exactly once.
    seen = set(candidates) | set(excluded)
    assert len(seen) == len(names), "unclassified names remain"
    for test in list(S3_NAMES) + list(S2_NAMES) + [t for s in EXCLUDED.values() for t in s]:
        assert test in names or test in S2_EXTRA, f"anchor vanished from control: {test}"
    s1 = [n for n in candidates if n not in S3_NAMES and n not in S2_NAMES and n not in excluded]
    s2 = sorted((set(candidates) & S2_NAMES) | S2_EXTRA)
    s3 = sorted(set(candidates) & S3_NAMES)
    # Gate-applicable: the sub-suite minus the named exclusions.
    gate_applicable = [n for n in candidates if n not in excluded]
    assert len(gate_applicable) == len(s1) + len(s2) - len(S2_EXTRA) + len(s3)
    header = (
        f"# ADR-0011 scripting-eval lists. Control: unit/scripting with line 1 "
        f"rewritten to `foreach is_eval {{1 1}} {{` (every entry is is_eval=1).\n"
        f"# scripting.tcl sha256={tcl_sha}\n"
    )
    outdir.mkdir(parents=True, exist_ok=True)
    (outdir / "scripting-eval-applicable.txt").write_text(header + "\n".join(gate_applicable) + "\n")
    (outdir / "scripting-eval-S1.txt").write_text(header + "\n".join(s1) + "\n")
    (outdir / "scripting-eval-S2.txt").write_text(header + "\n".join(s2) + "\n")
    (outdir / "scripting-eval-S3.txt").write_text(header + "\n".join(s3 + sorted(S3_MULTI)) + "\n")
    (outdir / "scripting-eval-excluded.txt").write_text(
        header + "\n".join(f"{n} [{excluded[n]}]" for n in sorted(excluded)) + "\n"
    )
    total_excl = len(excluded)
    sub_suite = len(gate_applicable) + total_excl
    print(
        f"applicable={len(gate_applicable)} S1={len(s1)} S2={len(s2)} "
        f"S3={len(s3)}+{len(S3_MULTI)}multi excluded={total_excl} "
        f"({total_excl / sub_suite * 100:.1f}% of {sub_suite} sub-suite entries) "
        f"skipped_artifacts={len(skipped_artifacts)}"
    )


if __name__ == "__main__":
    main()
