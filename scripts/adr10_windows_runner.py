#!/usr/bin/env python3
"""ADR-0010 (c) step 4e-2a: Windows W1 runner (native absolute cells).

W1 covers the Windows-native absolute cells (Fable Q12(c)):

  * the timer-resolution probe: the median of `sleep(1 ms)` (the 4c-w trigger)
  * G14 `_100mb` on both builds (completion < 1 s)
  * G15 S / L50 / L100 duty floors and the Q1(g) curve (absolute on Windows)
  * G1b (16k attaches, the G1 RTT bar)
  * the core absolute cell: FerroKV-Windows save max <= no-save max + Linux
    Valkey median fork + 2 ms

Every bar is read from the gate-spec YAML. This module is written to run on the
PC later; the parsing and the logic are unit-tested on the laptop here. The
`run` subcommand only performs the Windows-specific probes on Windows (it
refuses to pretend a laptop is the gate host).

Standard library only.
"""
raise ImportError("superseded by adr10_rig.py (ADR-0010 4e-2a)")
import argparse
import json
import statistics
import subprocess
import sys
import time
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPTS))

import adr10_gate as gate  # noqa: E402


# ---------------------------------------------------------------------------
# Timer-resolution probe
# ---------------------------------------------------------------------------
def timer_samples(sleep_s, samples, sleep_fn=time.sleep,
                  clock=time.perf_counter):
    values = []
    for _ in range(samples):
        start = clock()
        sleep_fn(sleep_s)
        values.append((clock() - start) * 1000.0)
    return values


def timer_probe(sleep_s, samples, spec, trigger_ms=None):
    values = timer_samples(sleep_s, samples)
    median = statistics.median(values) if values else None
    if trigger_ms is None:
        trigger_ms = spec.get("common", "windows_timer_probe", "trigger_ms",
                              default=None)
    return {
        "samples": len(values),
        "sleep_ms": sleep_s * 1000.0,
        "median_ms": median,
        "p99_ms": _percentile(values, 99),
        "max_ms": max(values) if values else None,
        "trigger_ms": trigger_ms,
        "triggers_4c_w": (median is not None and trigger_ms is not None
                          and median > trigger_ms),
        "values_ms": values,
    }


def _percentile(values, pct):
    ordered = sorted(values)
    if not ordered:
        return None
    rank = max(1, (int(pct * len(ordered)) + 99) // 100)
    return ordered[min(rank, len(ordered)) - 1]


# ---------------------------------------------------------------------------
# Absolute bars (all read from the YAML)
# ---------------------------------------------------------------------------
def g14_absolute(completion_s, spec, build):
    bar = spec.cell("G14")["windows_absolute_s"]
    return {
        "build": build,
        "expr": f"completion_s < {bar}",
        "value": completion_s,
        "pass": completion_s is not None and completion_s < bar,
        "source": "cells.G14.windows_absolute_s",
    }


def g15_absolute(duty_pct, T_ms, load, spec):
    cfg = spec.cell("G15")
    min_duty = spec.num("variables", "min_duty_pct", "value")
    ceiling = cfg["ceiling_us"]
    if load in ("S", "M", "L10", "L25"):
        floor = min_duty - cfg["duty_floor_pct_minus"]
        expr = (f"{load}: duty_pct >= min_duty_pct - "
                f"{cfg['duty_floor_pct_minus']}")
        source = "cells.G15.S_M_L10_L25.duty"
    else:
        if T_ms is None:
            return {"load": load, "expr": "T_ms required", "value": None,
                    "pass": False, "source": "cells.G15.T_ms_definition"}
        d_pred = 100.0 * (ceiling / 1000.0) / (T_ms + ceiling / 1000.0)
        floor = d_pred - cfg["L50_L100"]["duty_slack_pct"]
        expr = (f"{load}: duty_pct >= d_pred_pct - "
                f"{cfg['L50_L100']['duty_slack_pct']} "
                f"(d_pred_pct={d_pred:.4f})")
        source = "formulas.duty_curve_pct"
    return {
        "load": load,
        "expr": expr,
        "value": {"duty_pct": duty_pct, "floor_pct": floor},
        "pass": duty_pct is not None and duty_pct >= floor,
        "source": source,
        "windows_absolute": cfg["windows_absolute"],
    }


def g1b_absolute(open_clones, rtt_ms, linux_fork_ms, spec):
    cfg = spec.cell("G1b")
    lat = spec.cell("G1")["threshold_ms_over_fork"]
    max_open = cfg["expected_open_clones_max"]
    open_ok = open_clones is not None and open_clones <= max_open
    rtt_ok = (rtt_ms is not None and linux_fork_ms is not None
              and rtt_ms <= linux_fork_ms + lat)
    return {
        "expr": (f"open_clones <= {max_open} AND "
                 f"rtt_ms <= linux_fork_ms + {lat}"),
        "value": {"open_clones": open_clones, "rtt_ms": rtt_ms,
                  "linux_fork_ms": linux_fork_ms},
        "pass": open_ok and rtt_ok,
        "source": "cells.G1b.pass",
    }


def core_absolute(save_max_ms, no_save_max_ms, linux_fork_ms, spec):
    cfg = spec.cell("G2")
    over = cfg["windows_threshold_ms_over_no_save_fork"]
    rhs = ((no_save_max_ms or 0) + (linux_fork_ms or 0) + over)
    return {
        "expr": ("ferrovk_windows_save_max <= ferrovk_windows_no_save_max + "
                 f"linux_valkey_median_fork + {over}"),
        "value": {"save_max_ms": save_max_ms,
                  "no_save_max_ms": no_save_max_ms,
                  "linux_fork_ms": linux_fork_ms, "rhs_ms": rhs},
        "pass": save_max_ms is not None and save_max_ms <= rhs,
        "source": "cells.G2.windows_absolute_pass",
    }


# ---------------------------------------------------------------------------
# Parsers (unit-tested on the laptop)
# ---------------------------------------------------------------------------
def parse_timer_probe(text):
    """Parse `median=<ms>` / `samples=<n>` output lines."""
    result = {}
    for line in text.splitlines():
        for key in ("median_ms", "p99_ms", "max_ms", "samples"):
            if line.strip().startswith(key + "="):
                value = line.split("=", 1)[1].strip()
                result[key] = (int(value) if key == "samples" else float(value))
    return result


def parse_g14(text):
    """Parse a `_100mb` run's `completion_ms=<value>` (or `elapsed_s`)."""
    for line in text.splitlines():
        stripped = line.strip()
        if stripped.startswith("completion_ms="):
            return float(stripped.split("=", 1)[1]) / 1000.0
        if stripped.startswith("completion_s="):
            return float(stripped.split("=", 1)[1])
        if stripped.startswith("elapsed_s="):
            return float(stripped.split("=", 1)[1])
    return None


def parse_loadgen_absolute(text):
    """Parse a loadgen JSON summary into (save_max, no_save_max)."""
    doc = gate._json_from_text(text)
    if doc is None:
        return None, None
    return (doc.get("overall") or {}).get("max_ms"), None


def run_cmd(command, timeout=600):
    proc = subprocess.run(command, stdout=subprocess.PIPE,
                          stderr=subprocess.STDOUT, timeout=timeout)
    return proc.returncode, proc.stdout.decode(errors="replace")


# ---------------------------------------------------------------------------
# Windows run
# ---------------------------------------------------------------------------
def run_w1(args):
    if sys.platform != "win32" and not args.force:
        raise SystemExit(
            "W1 is a Windows-native row; run it on the PC (or pass --force "
            "to exercise the logic with simulated values)")
    spec = gate.Spec(args.spec)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    report = {"schema": "ferrokv.adr0010.step4.windows-w1/v1",
              "spec_sha256": spec.sha256, "probe": None, "cells": []}
    # 1. Timer probe.
    probe = timer_probe(0.001, args.timer_samples, spec,
                        trigger_ms=args.timer_trigger_ms)
    report["probe"] = probe
    # 2. G14 `_100mb` on both builds.
    if args.g14_cmd_default:
        rc, text = run_cmd(args.g14_cmd_default.split())
        completion = parse_g14(text)
        report["cells"].append(
            {"cell": "G14", **g14_absolute(completion, spec, "default")})
    if args.g14_cmd_thread:
        rc, text = run_cmd(args.g14_cmd_thread.split())
        completion = parse_g14(text)
        report["cells"].append(
            {"cell": "G14", **g14_absolute(completion, spec, "thread")})
    # 3. G15 S/L50/L100.
    for load in ("S", "L50", "L100"):
        value = args.g15_values.get(load, {})
        report["cells"].append({
            "cell": "G15", **g15_absolute(value.get("duty_pct"),
                                          value.get("T_ms"), load, spec)})
    # 4. G1b.
    if args.g1b_open is not None:
        report["cells"].append({
            "cell": "G1b", **g1b_absolute(args.g1b_open, args.g1b_rtt_ms,
                                          args.linux_fork_ms, spec)})
    # 5. Core absolute cell.
    if args.core_save_max is not None:
        report["cells"].append({
            "cell": "G2", **core_absolute(args.core_save_max,
                                          args.core_no_save_max,
                                          args.linux_fork_ms, spec)})
    report["verdict"] = "PASS" if all(c.get("pass") for c in report["cells"]) \
        and not probe["triggers_4c_w"] else "FAIL"
    out.joinpath("w1.json").write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({"w1": str(out / "w1.json"),
                      "verdict": report["verdict"],
                      "probe_median_ms": probe["median_ms"]}))
    return report


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="ADR-0010 W1 Windows-native runner")
    sub = parser.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run")
    run.add_argument("--spec", required=True)
    run.add_argument("--out", required=True)
    run.add_argument("--timer-samples", type=int, default=200)
    run.add_argument("--g14-cmd-default")
    run.add_argument("--g14-cmd-thread")
    run.add_argument("--g15-values", type=json.loads, default={},
                     help='e.g. {"S": {"duty_pct": 5.0}, "L50": {"duty_pct": 2.4, "T_ms": 50}}')
    run.add_argument("--g1b-open", type=int)
    run.add_argument("--g1b-rtt-ms", type=float)
    run.add_argument("--linux-fork-ms", type=float)
    run.add_argument("--core-save-max", type=float)
    run.add_argument("--core-no-save-max", type=float)
    run.add_argument("--timer-trigger-ms", type=float,
                     help="the 4c-w trigger when the YAML has no key")
    run.add_argument("--force", action="store_true")
    args = parser.parse_args(argv)
    if args.command == "run":
        report = run_w1(args)
        return 0 if report["verdict"] == "PASS" else 1
    return 2


if __name__ == "__main__":  # superseded by adr10_rig.py
    # Kept on disk (no deletes); the entry point is adr10_rig.py.
    sys.exit("superseded by adr10_rig.py")
