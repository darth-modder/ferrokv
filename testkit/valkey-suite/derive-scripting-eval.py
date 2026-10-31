#!/usr/bin/env python3
"""Derive the scripting-eval applicable list and the S1/S2/S3 splits from a
Valkey 9.1.2 control run of unit/scripting (run-external.sh --single unit/scripting).

S1 = step 1b-ii scope (core EVAL: lookup, script_call, prepare_for_run, AOF verbs).
S2 = step 2 scope (FLUSH ASYNC, insecure-API reset, script propagation).
S3 = step 3 scope (timed-out/busy scripts, SCRIPT KILL, SHUTDOWN kill)
     plus the five unit/multi script-timeout tests cited by ADR-0011 §7.1.
Named exclusions (not in any S list): server ACL, replica topology, RESP3
clients (HELLO 3; FerroKV answers NOPROTO). Harness-skip artifacts are dropped:
they are not tests.

Usage: derive-scripting-eval.py RAW.LOG EXIT-CODE.TXT OUTDIR
Writes OUTDIR/scripting-eval-{applicable,S1,S2,S3,excluded}.txt (checked in).
"""
from __future__ import annotations

import subprocess
import sys
from pathlib import Path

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
# server restart), so the control run never emits them; they are step-2 scope
# by feature and are appended explicitly.
S2_EXTRA = {
    "Dynamic reset of lua engine with insecure API config change - default yes",
    "Dynamic reset of lua engine with insecure API config change - command line yes",
}
EXCLUDED = {
    # Needs server ACL users (FerroKV has no ACL).
    "Script ACL check": "acl",
    # Need replica topology / min-replicas (no replication).
    "not enough good replicas": "replicas",
    "not enough good replicas state change during long script": "replicas",
}
RESP3_CLIENT_PREFIXES = ("test RESP2/3", "test RESP3/3")
RESP3_CLIENT_NAMES = {"Script with RESP3 map"}


def main() -> None:
    raw, exit_code, outdir = Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3])
    proc = subprocess.run(
        [sys.executable, "testkit/valkey-suite/parse-results.py", str(raw),
         "--exit-code", str(exit_code)],
        capture_output=True, text=True, check=True,
    )
    rows = [line.rstrip("\n").split("\t") for line in proc.stdout.splitlines() if line]
    names = [r[2] for r in rows]
    first = names[0]
    bounds = [0] + [i for i, n in enumerate(names) if i > 0 and n == first] + [len(names)]
    assert len(bounds) == 5, f"expected 4 is_eval/api blocks, got {bounds}"
    # foreach order: (0,server) (0,redis) (1,server) (1,redis).
    eval_names = sorted(set(names[bounds[2]:bounds[3]]) | set(names[bounds[3]:bounds[4]]))
    applicable, skipped, resp3 = [], [], []
    for name in eval_names:
        if name.startswith("(harness skip block"):
            skipped.append(name)
        elif name.startswith(RESP3_CLIENT_PREFIXES) or name in RESP3_CLIENT_NAMES:
            resp3.append(name)
        else:
            applicable.append(name)
    s1, s2, s3 = [], [], []
    for name in applicable:
        if name in S3_NAMES:
            s3.append(name)
        elif name in S2_NAMES:
            s2.append(name)
        elif name in EXCLUDED:
            pass
        else:
            s1.append(name)
    s2 = sorted(set(s2) | S2_EXTRA)
    s3_multi = sorted(S3_MULTI)
    excluded = sorted(f"{n} [{EXCLUDED[n]}]" for n in applicable if n in EXCLUDED)
    excluded += sorted(f"{n} [resp3-client]" for n in resp3)
    outdir.mkdir(parents=True, exist_ok=True)
    (outdir / "scripting-eval-applicable.txt").write_text("\n".join(applicable) + "\n")
    (outdir / "scripting-eval-S1.txt").write_text("\n".join(s1) + "\n")
    (outdir / "scripting-eval-S2.txt").write_text("\n".join(s2) + "\n")
    (outdir / "scripting-eval-S3.txt").write_text("\n".join(s3 + s3_multi) + "\n")
    (outdir / "scripting-eval-excluded.txt").write_text("\n".join(excluded) + "\n")
    print(f"applicable={len(applicable)} S1={len(s1)} S2={len(s2)} "
          f"S3={len(s3)}+{len(s3_multi)}multi excluded={len(excluded)} skipped_artifacts={len(skipped)}")


if __name__ == "__main__":
    main()
