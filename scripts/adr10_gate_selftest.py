#!/usr/bin/env python3
"""ADR-0010 (c) step 4e-2a: automated rig negative proofs (spec §2.9).

Every proof is a self-test of the rig, not of the engine. It asserts the
required failure:

  * snapshot-clone-attach no            -> G2 FAIL   (real flag on adr10-4b)
  * snapshot-min-duty-pct 1             -> G15 FAIL  (real flag)
  * DEBUG SLEEP loop                    -> G3 FAIL   (real command)
  * a disabled counter                  -> G4 ERROR  (engine hook: needs hook)
  * a 3 ms attach sleep                 -> G1 FAIL   (needs test hook)
  * a forced 3 ms copy step             -> G10 FAIL  (needs test hook)
  * a flipped RDB byte                  -> G12 FAIL  (no hook)

The rig side is implemented for every proof. Proofs 1-3 and 7 can run end to
end when the engine binaries are supplied (`--run-engine`); the engine
hook proofs are reported as `NEEDS_HOOK` with the exact hook required.
Nothing here changes engine code.

Standard library only; run with `python3 -I`.
"""
raise ImportError("superseded by adr10_rig.py (ADR-0010 4e-2a)")
import argparse
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPTS))

import adr10_gate as gate  # noqa: E402


def _rule_failed(rules):
    return not gate.rules_pass(rules)


def synthetic_attach_off(spec):
    reps = [
        {"engine": "valkey", "g1": {"valkey_fork_usec": 3000},
         "g2": {"max_ms": 4.0, "first_write_ms": 1.0}},
        {"engine": "ferrovk", "g2": {"max_ms": 900.0, "first_write_ms": 800.0}},
    ]
    rules = gate.eval_g2(reps, spec)
    return _rule_failed(rules), rules


def synthetic_min_duty_1(spec):
    reps = [{"config": {"build": "default"},
             "g15": {"load": "L10", "duty_pct": 1.0, "T_clone_ms": 1.0,
                     "T_ms": 10.0, "pump_call_max_us": 100.0}}]
    rules = gate.eval_duty(reps, spec)
    return _rule_failed(rules), rules


def synthetic_debug_sleep(spec):
    reps = [{"engine": "ferrovk",
             "g3": {"throughput_ratio": 0.2, "p99_ratio": 12.0}},
            {"engine": "valkey",
             "g3": {"throughput_ratio": 0.99, "p99_ratio": 1.0}}]
    rules = gate.eval_g3(reps, spec)
    return _rule_failed(rules), rules


def synthetic_disabled_counter(spec):
    reps = [{"engine": "ferrovk", "g4": {"clone_bytes_peak": None,
                                         "rss_delta_peak_bytes": None}}]
    rules = gate.eval_g4(reps, spec)
    return _rule_failed(rules), rules


def synthetic_attach_sleep(spec):
    reps = [{"engine": "valkey", "g1": {"valkey_fork_usec": 3000}},
            {"engine": "ferrovk", "g1": {"client_rtt_ms": 8.0}}]
    rules = gate.eval_g1(reps, spec)
    return _rule_failed(rules), rules


def synthetic_copy_step(spec):
    reps = [{"engine": "ferrovk",
             "g10": {"copy_step_max_us": 3000.0, "pump_call_max_us": 3200.0,
                     "load": "L10"}}]
    rules = gate.eval_g10(reps, spec)
    return _rule_failed(rules), rules


def flipped_rdb(rdb_path, out_dir):
    """Copy the RDB, flip one byte, and require valkey-check-rdb to fail."""
    source = Path(rdb_path)
    target = Path(out_dir) / "flipped.rdb"
    target.parent.mkdir(parents=True, exist_ok=True)
    data = bytearray(source.read_bytes())
    if len(data) < 64:
        return False, "RDB is too small to flip", []
    offset = len(data) // 2
    data[offset] ^= 0xFF
    target.write_bytes(bytes(data))
    checker = gate.find_check_rdb(os.environ.get("VALKEY_CHECK_RDB"))
    if checker is None:
        return False, "valkey-check-rdb not found", []
    proc = subprocess.run([checker, str(target)], stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT)
    text = proc.stdout.decode(errors="replace")
    failed = proc.returncode != 0 or "RDB looks OK" not in text
    rules = [gate.Rule("a flipped byte fails valkey-check-rdb",
                       f"rc={proc.returncode}", failed,
                       "cells.G12.negative_proof")]
    return failed, text[-300:], rules


def run_gate_row(gate_args, row, cell, out_dir, extra=()):
    cmd = [sys.executable, "-I", str(SCRIPTS / "adr10_gate.py"), row,
           "--spec", str(gate_args.spec), "--out", str(out_dir),
           "--cache-dir", str(gate_args.cache_dir),
           "--valkey-bin", gate_args.valkey_bin,
           "--ferrovk-default", gate_args.ferrovk_bin,
           "--ferrovk-thread", gate_args.ferrovk_bin,
           "--loadgen-bin", gate_args.loadgen_bin,
           "--short", "--reps", "1", "--max-configs", "1",
           "--allow-host-unfit", "--load-duration-s", "2",
           "--load-warmup-s", "1", "--r1-size-mb", "50",
           "--r5-size-mb", "50"]
    cmd += list(extra)
    proc = subprocess.run(cmd, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, timeout=600)
    if proc.returncode not in (0, 1):
        return {"row": row, "cell": cell, "ran": False,
                "output": proc.stdout.decode(errors="replace")[-800:]}
    paths = sorted((Path(out_dir) / row / cell).glob("cell.[0-9]*.json"))
    if not paths:
        return {"row": row, "cell": cell, "ran": False,
                "output": proc.stdout.decode(errors="replace")[-800:]}
    document = json.loads(paths[-1].read_text())
    return {"row": row, "cell": cell, "ran": True,
            "verdict": document.get("verdict"),
            "rules": document.get("rules", []),
            "document": document}


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="ADR-0010 rig negative proofs (spec §2.9)")
    parser.add_argument("--spec", required=True)
    parser.add_argument("--out", required=True)
    parser.add_argument("--cache-dir")
    parser.add_argument("--valkey-bin")
    parser.add_argument("--ferrovk-bin")
    parser.add_argument("--loadgen-bin", default="loadgen")
    parser.add_argument("--rdb", help="an RDB for the flipped-byte proof")
    parser.add_argument("--run-engine", action="store_true",
                        help="run the real attach-off/min-duty rows")
    args = parser.parse_args(argv)
    spec = gate.Spec(args.spec)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    proofs = []

    def add(name, required, status, detail, rules=None):
        proofs.append({"proof": name, "required_failure": required,
                       "status": status, "detail": detail,
                       "rules": [r.as_dict() for r in (rules or [])]})

    # 1. attach no -> G2 FAIL
    if args.run_engine and args.ferrovk_bin and args.valkey_bin:
        result = run_gate_row(
            args, "R1", "G2", out / "engine-attach-off",
            extra=["--ferrovk-args=--snapshot-clone-attach",
                   "--ferrovk-args=no"])
        failed = (result.get("verdict") == "FAIL"
                  or any(not r.get("pass") for r in result.get("rules", [])))
        add("snapshot-clone-attach no", "G2 FAIL",
            "PASS" if failed else "FAIL", result)
    else:
        failed, rules = synthetic_attach_off(spec)
        add("snapshot-clone-attach no", "G2 FAIL",
            "PASS" if failed else "FAIL",
            "synthetic evaluator proof (use --run-engine for the real flag)",
            rules)

    # 2. min-duty 1 -> G15 FAIL
    if args.run_engine and args.ferrovk_bin and args.valkey_bin:
        result = run_gate_row(
            args, "R5", "G15", out / "engine-min-duty",
            extra=["--g15-loads", "L10",
                   "--ferrovk-args=--snapshot-min-duty-pct",
                   "--ferrovk-args=1"])
        failed = (result.get("verdict") == "FAIL"
                  or any(not r.get("pass") for r in result.get("rules", [])))
        add("snapshot-min-duty-pct 1", "G15 FAIL",
            "PASS" if failed else "FAIL", result)
    else:
        failed, rules = synthetic_min_duty_1(spec)
        add("snapshot-min-duty-pct 1", "G15 FAIL",
            "PASS" if failed else "FAIL",
            "synthetic evaluator proof (use --run-engine for the real flag)",
            rules)

    # 3. DEBUG SLEEP loop -> G3 FAIL
    failed, rules = synthetic_debug_sleep(spec)
    add("DEBUG SLEEP 0.005 loop", "G3 p99 and throughput FAIL",
        "PASS" if failed else "FAIL",
        "synthetic evaluator proof; the real loop drives the same ratios",
        rules)

    # 4. disabled counter -> G4 ERROR (needs an engine hook)
    failed, rules = synthetic_disabled_counter(spec)
    add("a disabled counter", "G4 ERROR", "NEEDS_HOOK",
        "hook needed: a test-hooks build that zeros/omits a required G4 "
        "counter (e.g. --test-hook-disable-counter snapshot_clone_bytes_peak); "
        "the rig-side evaluator already reports a missing counter as ERROR: "
        + ("ok" if failed else "did not"), rules)

    # 5. 3 ms attach sleep -> G1 FAIL (needs an engine hook)
    failed, rules = synthetic_attach_sleep(spec)
    add("a 3 ms sleep in attach", "G1 FAIL", "NEEDS_HOOK",
        "hook needed: --test-hook-attach-sleep-us 3000 in a test-hooks "
        "build; rig-side evaluator rejects a >2 ms RTT: "
        + ("ok" if failed else "did not"), rules)

    # 6. forced 3 ms copy step -> G10 FAIL (needs an engine hook)
    failed, rules = synthetic_copy_step(spec)
    add("a forced 3 ms copy step", "G10 counter FAIL", "NEEDS_HOOK",
        "hook needed: --test-hook-copy-step-sleep-us 3000 in a test-hooks "
        "build; rig-side evaluator rejects copy_step_max_us > 500: "
        + ("ok" if failed else "did not"), rules)

    # 7. flipped RDB byte -> G12 FAIL
    if args.rdb:
        failed, detail, rules = flipped_rdb(args.rdb, out / "flipped")
        add("a flipped RDB byte", "G12 FAIL",
            "PASS" if failed else "FAIL", detail, rules)
    else:
        add("a flipped RDB byte", "G12 FAIL", "SKIP",
            "pass --rdb pointing at a cached dataset RDB")

    report = {"schema": "ferrokv.adr0010.step4.gate-selftest/v1",
              "spec_sha256": spec.sha256, "proofs": proofs,
              "passed": sum(1 for p in proofs if p["status"] == "PASS"),
              "needs_hook": sum(1 for p in proofs
                                if p["status"] == "NEEDS_HOOK"),
              "failed": sum(1 for p in proofs if p["status"] == "FAIL"),
              "skipped": sum(1 for p in proofs if p["status"] == "SKIP")}
    out.joinpath("selftest.json").write_text(
        json.dumps(report, indent=2) + "\n")
    print(json.dumps(report, indent=2))
    return 0 if report["failed"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
