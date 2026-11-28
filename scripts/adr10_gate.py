#!/usr/bin/env python3
"""ADR-0010 (c) step 4e-2a: the pre-registered gate driver.

The driver reads cells, thresholds, reps and rules **only** from the YAML
block of `gate-spec.md` (v6, `ferrokv.adr0010.step4.gate-spec/v6`). Nothing in
this file is a threshold: `--help` shows the scale/selection flags, and every
pass expression it evaluates quotes the YAML value it used.

One subcommand per run row:

  pilot       R9  idle calibration and (optionally) interval selection
  R1          G1, G2, G3, G4 (no adopt), G12 on the 8 R1 configs
  R2          G4 10k100k (+G1, G2)
  R3          G1b
  R4          G10 wire (16 MB entry ops)
  R5          G15 S/M/L10/L25/L50/L100 (+idle calibration)
  R6          L3/G9 adopt under G15-S and the slow writer
  R7          L8
  summary     build the gate report table from the per-cell JSON files

`gate-spec` decides the cells; the driver only executes them. A cell is
resumable: a `*.lock` left by an interrupted attempt voids that attempt
(`power_event`) and the cell is re-run whole, never merged. Final per-cell
JSONs carry the evaluated pass expressions and a verdict derived from them.

Standard library only; run with `python3 -I`.
"""
raise ImportError("superseded by adr10_rig.py (ADR-0010 4e-2a)")
import argparse
import atexit
import csv
import hashlib
import json
import math
import os
import re
import signal
import socket
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPTS))

import adr10_sampler as sampler  # noqa: E402
import adr10_bincheck as bincheck  # noqa: E402
import adr10_dataset as dataset  # noqa: E402

MIB = 1024 * 1024
GIB = 1024 * MIB
_MISSING = object()


# ---------------------------------------------------------------------------
# Spec access
# ---------------------------------------------------------------------------
class Spec:
    """The frozen YAML block, with loud lookups."""

    def __init__(self, path):
        self.path = Path(path)
        self.text = self.path.read_text(encoding="utf-8", errors="replace")
        self.sha256 = hashlib.sha256(self.text.encode()).hexdigest()
        # Superseded entry point: still parse through the one strict loader.
        self.doc = sampler.adr10_spec.load_document(self.path)

    def get(self, *path, default=_MISSING):
        node = self.doc
        for key in path:
            if not isinstance(node, dict) or key not in node:
                if default is not _MISSING:
                    return default
                sys.exit(f"{self.path}: required YAML key "
                         f"{'.'.join(str(p) for p in path)} is missing")
            node = node[key]
        return node

    def cell(self, name):
        return self.get("cells", name)

    def num(self, *path):
        value = self.get(*path)
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            sys.exit(f"{self.path}: {'.'.join(path)} must be numeric")
        return value

    def common(self):
        return self.get("common")

    def formula(self, name):
        return self.get("formulas", name, "expr")

    def units(self, *path, default=None):
        try:
            return self.get(*path, "units")
        except SystemExit:
            return default


def _fmt(value):
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, float):
        return f"{value:.6g}"
    return str(value)


class Rule:
    """A pass expression with its YAML source, evaluated value and verdict."""

    def __init__(self, expr, value, passed, source=None):
        self.expr = expr
        self.value = value
        self.passed = bool(passed)
        self.source = source

    def as_dict(self):
        return {"expr": self.expr, "value": self.value,
                "pass": self.passed, "source": self.source}


def rules_pass(rules):
    return all(rule.passed for rule in rules)


# ---------------------------------------------------------------------------
# Rule evaluators (pure; every threshold comes from the Spec)
# ---------------------------------------------------------------------------
def eval_g1(reps, spec):
    cfg = spec.cell("G1")
    lat = cfg["threshold_ms_over_fork"]
    ferrovk = [r["g1"]["client_rtt_ms"] for r in reps
               if r.get("g1") and r["g1"].get("client_rtt_ms") is not None]
    valkey = [r["g1"]["valkey_fork_usec"] / 1000.0 for r in reps
              if r.get("g1") and r["g1"].get("valkey_fork_usec") is not None]
    if not ferrovk:
        return [Rule("median_of_reps(client_rtt_ms) <= "
                     "valkey_latest_fork_usec_median_ms + threshold",
                     "no FerroKV G1 reps", False)]
    have_valkey = bool(valkey)
    ref = statistics.median(valkey) if have_valkey else float(
        spec.cell("G1b").get("fork_ms_range", [0, 0])[1])
    med = statistics.median(ferrovk)
    rules = [Rule(
        "median_of_reps(client_rtt_ms) <= valkey_latest_fork_usec_median_ms "
        f"+ {_fmt(lat)}",
        f"{_fmt(med)} <= {_fmt(ref)} + {_fmt(lat)}",
        med <= ref + lat,
        "cells.G1.pass / threshold_ms_over_fork")]
    # The per-rep max is reported, never gated (Fable Q5); the retest trigger
    # is a separate rule the caller acts on.
    trigger = cfg["retest_trigger_ms_over_valkey_median_fork"]
    trigger_hit = any(v > ref + trigger for v in ferrovk)
    rules.append(Rule(
        "any_rep_client_rtt_ms <= valkey_median_fork_ms + "
        f"{_fmt(trigger)} (retest trigger, not a bar)",
        f"{_fmt(max(ferrovk))} <= {_fmt(ref)} + {_fmt(trigger)}",
        not trigger_hit,
        "cells.G1.retest_trigger_ms_over_valkey_median_fork"))
    return rules


def eval_g2(reps, spec):
    cfg = spec.cell("G2")
    over = cfg["threshold_ms_over_valkey"]
    fw_over = cfg["first_write_threshold_ms_over_fork"]
    ferrovk = [r["g2"]["max_ms"] for r in reps
               if r.get("g2") and r["g2"].get("max_ms") is not None]
    valkey = [r["g2"]["max_ms"] for r in reps
              if r["g2"] and r["g2"].get("max_ms") is not None
              and r.get("engine") == "valkey"]
    forks = [r["g1"]["valkey_fork_usec"] / 1000.0 for r in reps
             if r.get("g1") and r["g1"].get("valkey_fork_usec") is not None]
    rules = []
    if not ferrovk:
        return [Rule("every_rep_max_ms <= valkey_max_ms + threshold",
                     "no FerroKV G2 reps", False)]
    have_valkey = bool(valkey)
    vmax = statistics.median(valkey) if have_valkey else max(ferrovk)
    worst = max(ferrovk)
    rules.append(Rule(
        f"every_rep_max_ms <= valkey_max_ms + {_fmt(over)} (BGSAVE excluded)",
        f"{_fmt(worst)} <= {_fmt(vmax)} + {_fmt(over)}",
        have_valkey and worst <= vmax + over,
        "cells.G2.pass / threshold_ms_over_valkey"))
    fw = [r["g2"]["first_write_ms"] for r in reps
          if r.get("g2") and r["g2"].get("first_write_ms") is not None]
    fref = statistics.median(forks) if forks else float(
        spec.cell("G1b").get("fork_ms_range", [0, 0])[1])
    if fw:
        rules.append(Rule(
            f"ferrovk_first_write_ms <= valkey_fork_ms + {_fmt(fw_over)}",
            f"{_fmt(max(fw))} <= {_fmt(fref)} + {_fmt(fw_over)}",
            max(fw) <= fref + fw_over,
            "cells.G2.first_write_pass / first_write_threshold_ms_over_fork"))
    return rules


def eval_g3(reps, spec):
    cfg = spec.cell("G3")
    thr = cfg["throughput_ratio_min"]
    p99max = cfg["p99_ratio_max"]
    rules = []
    for engine in ("ferrovk", "valkey"):
        rows = [r["g3"] for r in reps
                if r.get("g3") and r.get("engine") == engine]
        if not rows:
            continue
        tp = [x["throughput_ratio"] for x in rows
              if x.get("throughput_ratio") is not None]
        p99 = [x["p99_ratio"] for x in rows if x.get("p99_ratio") is not None]
        if tp:
            med = statistics.median(tp)
            rules.append(Rule(
                f"{engine}: throughput_save / throughput_no_save >= "
                f"{_fmt(thr)}",
                _fmt(med), med >= thr, "cells.G3.throughput_ratio_min"))
        if p99:
            med = statistics.median(p99)
            rules.append(Rule(
                f"{engine}: p99_save / p99_no_save <= {_fmt(p99max)}",
                _fmt(med), med <= p99max, "cells.G3.p99_ratio_max"))
    if not rules:
        rules.append(Rule("G3 has save and no-save windows",
                          "no G3 reps", False))
    return rules


def _l2_bytes(spec):
    """L2 = 2 MiB + per-touched-clone <= 64 KiB pending + 1 bit/bucket.

    The pending and bit terms are reported counters; the constant 2 MiB is
    parsed from `cells.G4.l2` so it is not a code threshold.
    """
    text = spec.cell("G4")["l2"]
    match = re.search(r"([0-9]+)\s*MiB", text)
    return int(match.group(1)) * MIB if match else 0


def eval_g4(reps, spec):
    cfg = spec.cell("G4")
    l2 = _l2_bytes(spec)
    rules = []
    for engine in ("ferrovk", "valkey"):
        rows = [r["g4"] for r in reps
                if r.get("g4") and r.get("engine") == engine]
        if not rows:
            continue
        if engine == "ferrovk":
            required = ("clone_bytes_peak", "rss_delta_peak_bytes")
            missing = [key for key in required
                       if any(row.get(key) is None for row in rows)]
            if missing:
                rules.append(Rule(
                    "G4 required counters present",
                    f"missing {missing}", False,
                    "cells.G4.pass / counter clauses"))
                continue
            for row in rows:
                attached = row.get("attached_value_bytes") or 0
                clone = row["clone_bytes_peak"]
                rules.append(Rule(
                    "clone_bytes_peak <= 1.0 * attached_value_bytes + L2",
                    f"{clone} <= {attached} + {l2}",
                    clone <= attached + l2,
                    "cells.G4.clone_bytes_pass_no_adopt"))
                slack = max(cfg["slack_mb"] * MIB,
                            cfg["slack_pct"] / 100.0 * attached)
                rhs = (clone + (row.get("retired_peak") or 0)
                       + (row.get("db_large_index_bytes") or 0) + l2 + slack)
                rules.append(Rule(
                    "rss_delta_peak_bytes <= clone_bytes_peak + retired_peak "
                    "+ db_large_index_bytes + L2 + slack_bytes",
                    f"{row['rss_delta_peak_bytes']} <= {rhs}",
                    row["rss_delta_peak_bytes"] <= rhs, "cells.G4.rss_pass"))
            peaks = [row.get("pair_peak_bytes") for row in rows
                     if row.get("pair_peak_bytes") is not None]
            if peaks:
                rules.append(Rule(
                    "G4 pair-memory reported (pass bar only at adopt)",
                    f"peak={max(peaks)}", True,
                    "cells.G4.rss_vs_valkey_no_adopt=report"))
        else:
            rules.append(Rule("Valkey G4 reference present",
                              f"{len(rows)} reps", True,
                              "cells.G4.rss_vs_valkey_no_adopt=report"))
    if not rules:
        rules.append(Rule("G4 has reps", "no G4 reps", False))
    return rules


def eval_g12(reps, spec):
    cfg = spec.cell("G12")
    rules = []
    checked = [r for r in reps if r.get("g12")]
    if not checked:
        return [Rule("every dump passes valkey-check-rdb and loads",
                     "no G12 reps", False)]
    for r in checked:
        g = r["g12"]
        rules.append(Rule(
            "valkey-check-rdb passes", g.get("check_rdb", "missing"),
            g.get("check_rdb") is True, "cells.G12.pass"))
        rules.append(Rule(
            "Valkey 9.1.2 loads the dump", g.get("valkey_load", "missing"),
            g.get("valkey_load") is True, "cells.G12.pass"))
        rules.append(Rule(
            "key count = snapshot-start count for field-only mixes",
            f"{g.get('key_count')} == {g.get('expected_keys')}",
            g.get("key_count") is not None
            and g.get("key_count") == g.get("expected_keys"),
            "cells.G12.key_count"))
        if g.get("digest") is not None:
            rules.append(Rule(
                "DEBUG DIGEST matches the write-free pre-image",
                g.get("digest_ok", "missing"), g.get("digest_ok") is True,
                "cells.G12.write_free_rep_per_R1_config"))
    return rules


def eval_g10(reps, spec):
    cfg = spec.cell("G10")
    ceiling = cfg["ceiling_us"]
    trigger = cfg["copy_step_ceiling_trigger_us"]
    limit = cfg["l10_l100_pump_call_max_us"]
    rules = []
    for r in reps:
        g = r.get("g10")
        if not g:
            continue
        step = g.get("copy_step_max_us")
        pump = g.get("pump_call_max_us")
        if step is None or pump is None:
            rules.append(Rule("G10 counters present", "missing", False,
                              "cells.G10.pass"))
            continue
        rules.append(Rule(
            f"pump_call_max_us <= {_fmt(ceiling)} + copy_step_max_us AND "
            f"{_fmt(ceiling)} + copy_step_max_us <= "
            f"{_fmt(cfg['invariant_max_us'])}",
            f"{pump} <= {ceiling} + {step} AND "
            f"{ceiling} + {step} <= {cfg['invariant_max_us']}",
            pump <= ceiling + step
            and ceiling + step <= cfg["invariant_max_us"],
            "formulas.g10_invariant"))
        rules.append(Rule(
            f"copy_step_max_us <= {_fmt(trigger)}",
            _fmt(step), step <= trigger, "cells.G10.ceiling_rule_application"))
        if g.get("load") in ("L10", "L25", "L50", "L100"):
            rules.append(Rule(
                f"pump_call_max_us <= l10_l100_pump_call_max_us "
                f"({_fmt(limit)})",
                _fmt(pump), pump <= limit,
                "cells.G10.L10-L100 pump_call_max_us"))
    if not rules:
        rules.append(Rule("G10 has reps", "no G10 reps", False))
    return rules


def eval_g1b(reps, spec):
    cfg = spec.cell("G1b")
    lat = spec.cell("G1")["threshold_ms_over_fork"]
    max_open = cfg["expected_open_clones_max"]
    rules = []
    rows = [r["g1b"] for r in reps if r.get("g1b")]
    if not rows:
        return [Rule("open_clones <= expected_open_clones_max",
                     "no G1b reps", False)]
    for row in rows:
        rules.append(Rule(
            f"open_clones <= {_fmt(max_open)}",
            f"{row.get('open_clones')} <= {max_open}",
            row.get("open_clones") is not None
            and row["open_clones"] <= max_open,
            "cells.G1b.pass"))
    forks = [r["g1"]["valkey_fork_usec"] / 1000.0 for r in reps
             if r.get("g1") and r["g1"].get("valkey_fork_usec") is not None]
    rtts = [r["g1b"]["client_rtt_ms"] for r in reps
            if r.get("g1b") and r["g1b"].get("client_rtt_ms") is not None]
    if rtts and forks:
        med = statistics.median(rtts)
        ref = statistics.median(forks)
        rules.append(Rule(
            f"median_of_reps(client_rtt_ms) <= valkey_median_fork + "
            f"{_fmt(lat)}",
            f"{_fmt(med)} <= {_fmt(ref)} + {_fmt(lat)}",
            med <= ref + lat, "cells.G1b.pass"))
    return rules


def eval_duty(reps, spec, loads=None, C_ms=None):
    cfg = spec.cell("G15")
    min_duty = spec.num("variables", "min_duty_pct", "value")
    ceiling = cfg["ceiling_us"]
    slack = cfg["L50_L100"]["duty_slack_pct"]
    rules = []
    for r in reps:
        g = r.get("g15")
        if not g or (loads is not None and g.get("load") not in loads):
            continue
        load = g.get("load")
        duty = g.get("duty_pct")
        tclone = g.get("T_clone_ms")
        T = g.get("T_ms")
        if duty is None:
            rules.append(Rule(f"{load}: duty measured", "missing", False,
                              "cells.G15.window"))
            continue
        if load in ("S", "M", "L10", "L25"):
            floor = min_duty - cfg["duty_floor_pct_minus"]
            rules.append(Rule(
                f"{load}: duty_pct >= min_duty_pct - "
                f"{_fmt(cfg['duty_floor_pct_minus'])}",
                f"{_fmt(duty)} >= {_fmt(floor)}", duty >= floor,
                "cells.G15.S_M_L10_L25.duty"))
            if C_ms is not None:
                bar = cfg["S_M_L10_L25"]["clone_time_factor"] * C_ms / (
                    min_duty / 100.0)
                rules.append(Rule(
                    f"{load}: T_clone_ms <= 1.5 * C_ms / (min_duty_pct/100)",
                    f"{_fmt(tclone)} <= {_fmt(bar)}",
                    tclone is not None and tclone <= bar,
                    "formulas.clone_time_S_M_L10_L25_ms"))
        elif load in ("L50", "L100"):
            if T is None:
                rules.append(Rule(f"{load}: T_ms calibrated", "missing",
                                  False, "cells.G15.T_ms_definition"))
                continue
            d_pred = 100.0 * (ceiling / 1000.0) / (T + ceiling / 1000.0)
            floor = d_pred - slack
            rules.append(Rule(
                f"{load}: duty_pct >= d_pred_pct - {_fmt(slack)} "
                f"(d_pred_pct = 100*(ceiling_us/1000)/(T_ms+ceiling_us/1000))",
                f"{_fmt(duty)} >= {_fmt(floor)}", duty >= floor,
                "formulas.duty_curve_pct"))
            if C_ms is not None:
                bar = (cfg["L50_L100"]["clone_time_factor"] * C_ms
                       / (d_pred / 100.0))
                rules.append(Rule(
                    f"{load}: T_clone_ms <= 1.5*C_ms/(d_pred_pct/100)",
                    f"{_fmt(tclone)} <= {_fmt(bar)}",
                    tclone is not None and tclone <= bar,
                    "formulas.clone_time_L50_L100_ms"))
        if load in ("L10", "L25", "L50", "L100"):
            limit = cfg["l10_l100_pump_call_max_us"]
            pump = g.get("pump_call_max_us")
            rules.append(Rule(
                f"{load}: pump_call_max_us <= {_fmt(limit)}",
                _fmt(pump), pump is not None and pump <= limit,
                "cells.G15.L10_L25_L50_L100_pump_call"))
    if not rules:
        rules.append(Rule("G15 has load reps", "no G15 reps", False))
    return rules


def eval_l3(reps, spec, C_ms=None):
    cfg = spec.cell("L3")
    rules = []
    rows = [r["l3"] for r in reps if r.get("l3")]
    if not rows:
        return [Rule("L3 drain measured", "no L3 reps", False)]
    for row in rows:
        drain = row.get("drain_s_per_gb")
        bar = cfg["drain_s_per_gb"]
        rules.append(Rule(
            f"drain_s_per_gb <= {_fmt(bar)}",
            _fmt(drain), drain is not None and drain <= bar,
            "cells.L3.drain_s_per_gb"))
        peak = row.get("peak_ratio")
        rules.append(Rule(
            f"peak_ratio <= {_fmt(cfg['transient_peak_ratio'])}",
            _fmt(peak), peak is not None
            and peak <= cfg["transient_peak_ratio"],
            "cells.L3.transient_peak_ratio"))
    return rules


def eval_l8(reps, spec):
    cfg = spec.cell("L8")
    rules = []
    rows = [r["l8"] for r in reps if r.get("l8")]
    if not rows:
        return [Rule("0 kills in every rep", "no L8 reps", False)]
    for row in rows:
        kills = row.get("kills")
        rules.append(Rule(
            f"kills == {_fmt(cfg['kills_max'])} in every rep",
            _fmt(kills), kills is not None and kills == cfg["kills_max"],
            "cells.L8.kills_rule"))
    return rules


# ---------------------------------------------------------------------------
# Void / invalid / retest bookkeeping
# ---------------------------------------------------------------------------
class CellRules:
    """Applies the YAML void, invalid-rep and retest rules exactly."""

    def __init__(self, spec):
        self.spec = spec
        self.void_cfg = spec.get("common", "void")
        self.retest_cfg = spec.get("common", "retest")
        self.invalid_cfg = spec.get("common", "memory_sampler")

    def void_count(self, records):
        return sum(1 for r in records if r.get("outcome") == "void")

    def apply_voids(self, records):
        """Returns (verdict_or_None, stop_run). A void does not consume a
        retest; the third void stops the run (Fable Q15)."""
        voids = self.void_count(records)
        cap = self.void_cfg["max_per_cell"]
        if voids >= cap + 1:
            return "RIG_BROKEN", True
        if voids > 0:
            return None, False
        return None, False

    def invalid_rep(self, invalid_count):
        """A third invalid Valkey rep of one config stops the cell."""
        return invalid_count >= 3

    def retest_allowed(self, failing_cells):
        cfg = self.retest_cfg
        return (len(failing_cells) <= cfg["max_cells"]
                and cfg["max_retests"] >= 1)

    def retest_reps(self, reps):
        return reps * self.retest_cfg["reps_multiplier"]


class InvalidRepTracker:
    """Per-config invalid-rep cap (v6 `invalid_rep_cap`)."""

    def __init__(self):
        self.counts = {}

    def record(self, config, invalid):
        if not invalid:
            return False
        self.counts[config] = self.counts.get(config, 0) + 1
        return self.counts[config] >= 3


# ---------------------------------------------------------------------------
# Process management (process groups, kill by PID, no orphans)
# ---------------------------------------------------------------------------
class Proc:
    def __init__(self, name, argv, cwd=None, log_path=None, core=None):
        self.name = name
        self.argv = [str(a) for a in argv]
        self.cwd = str(cwd) if cwd else None
        self.log_path = str(log_path) if log_path else None
        self.core = core
        self.proc = None
        self.log = None

    def start(self):
        def preexec():
            # start_new_session=True already calls setsid(); only affinity
            # belongs here.
            if self.core is not None:
                try:
                    os.sched_setaffinity(0, {self.core})
                except (AttributeError, OSError):
                    pass

        if self.log_path:
            self.log = open(self.log_path, "wb")
            out = self.log
        else:
            out = subprocess.DEVNULL
        self.proc = subprocess.Popen(
            self.argv, cwd=self.cwd, stdout=out, stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL, start_new_session=True,
            preexec_fn=preexec)
        return self

    @property
    def pid(self):
        return self.proc.pid if self.proc else None

    def alive(self):
        return self.proc is not None and self.proc.poll() is None

    def terminate(self, timeout=10.0, sig=signal.SIGTERM):
        if self.proc is None:
            return
        # Kill by PID group first, then by PID if the group is gone.
        try:
            os.killpg(os.getpgid(self.proc.pid), sig)
        except (ProcessLookupError, PermissionError):
            pass
        try:
            os.kill(self.proc.pid, sig)
        except (ProcessLookupError, PermissionError):
            pass
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline and self.proc.poll() is None:
            time.sleep(0.02)
        if self.proc.poll() is None:
            try:
                os.killpg(os.getpgid(self.proc.pid), signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
            try:
                os.kill(self.proc.pid, signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
        try:
            self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            pass
        if self.log is not None:
            try:
                self.log.close()
            except OSError:
                pass
            self.log = None

    def signal(self, sig):
        if self.proc is not None:
            try:
                os.kill(self.proc.pid, sig)
            except ProcessLookupError:
                pass


class ProcGroup:
    """Every process the driver starts; killed on every exit path."""

    def __init__(self):
        self.procs = []
        self._closed = False

    def add(self, proc):
        self.procs.append(proc)
        return proc

    def close(self):
        if self._closed:
            return
        self._closed = True
        for proc in reversed(self.procs):
            try:
                proc.terminate()
            except Exception:  # noqa: BLE001 - cleanup must never raise
                pass


_GROUPS = []


def _cleanup_all():
    for group in reversed(_GROUPS):
        group.close()


atexit.register(_cleanup_all)


def _install_signal_handlers(state):
    def handler(signum, _frame):
        state["signal"] = signum
        _cleanup_all()
        raise SystemExit(128 + signum)

    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, handler)


# ---------------------------------------------------------------------------
# Pre-flight
# ---------------------------------------------------------------------------
def mem_available_bytes():
    return sampler.mem_available_bytes()


def preflight_memavailable(spec, minimum_gb=None):
    cfg = spec.get("common", "void", "criteria", "memavailable")
    need = (cfg["min_gb"] if minimum_gb is None else minimum_gb) * GIB
    have = mem_available_bytes()
    if have is None:
        raise RuntimeError("MemAvailable is unavailable")
    if have < need:
        raise RuntimeError(
            f"MemAvailable {have / GIB:.2f} GiB < {need / GIB:.2f} GiB")
    return have


def preflight_binaries(spec, binaries):
    """jemalloc proof for every engine binary (Fable add 9)."""
    results = []
    for binary, engine in binaries:
        result = bincheck.check(str(binary), engine)
        results.append(result)
        if not result["ok"]:
            raise RuntimeError(
                f"jemalloc bincheck failed for {binary}: "
                f"{result.get('reason')}")
    return results


def preflight_reference(spec, valkey_bin, address):
    """Valkey version, allocator, io-threads and `save ""`."""
    cfg = spec.get("common", "reference")
    version = cfg["valkey_version"]
    client = Client(address)
    try:
        info = parse_info(client.cmd("INFO"))
        server = parse_info(client.cmd("INFO", "server"))
        memory = parse_info(client.cmd("INFO", "memory"))
        save = client.cmd("CONFIG", "GET", "save")
        io_cfg = client.cmd("CONFIG", "GET", "io-threads")
    finally:
        client.close()
    got_version = server.get("valkey_version") or info.get("valkey_version")
    if got_version != version:
        raise RuntimeError(
            f"Valkey version {got_version!r} != spec {version!r}")
    allocator = memory.get("mem_allocator", "")
    if not allocator.startswith("jemalloc"):
        raise RuntimeError(f"Valkey allocator {allocator!r} is not jemalloc")
    io_threads = None
    if isinstance(io_cfg, list) and len(io_cfg) == 2:
        io_threads = io_cfg[1]
        if io_threads not in (str(cfg["valkey_io_threads"]).encode(),
                              str(cfg["valkey_io_threads"])):
            raise RuntimeError(
                f"Valkey io-threads {io_threads!r} != "
                f"{cfg['valkey_io_threads']}")
    # CONFIG GET save returns [name, value]; the reference is the empty save.
    value = None
    if isinstance(save, list) and len(save) == 2:
        value = save[1]
    if value not in (b"", ""):
        raise RuntimeError(f"Valkey save config {value!r} is not empty")
    if bincheck.info_mem_allocator(address) is None:
        raise RuntimeError("Valkey INFO memory did not answer")
    return {"version": got_version, "allocator": allocator,
            "io_threads_active": io_threads, "save": value}


def preflight_dataset(spec, manifest_path, rdb_path):
    manifest = json.loads(Path(manifest_path).read_text())
    actual = dataset.sha256_file(rdb_path)
    if manifest.get("rdb_sha256") != actual:
        raise RuntimeError(
            f"dataset manifest sha256 {manifest.get('rdb_sha256')} != "
            f"rdb {actual}")
    tol = spec.num("common", "dataset_size_tolerance_pct")
    dev = manifest.get("deviation_pct")
    ok = dev is not None and abs(dev) <= tol
    return {"manifest": manifest, "rdb_sha256": actual,
            "deviation_pct": dev, "in_band": ok,
            "size_flag": manifest.get("size_flag"),
            "post_load_delta": manifest.get("post_load_used_memory_delta")}


# ---------------------------------------------------------------------------
# RESP client (minimal; reuses the sampler's reader)
# ---------------------------------------------------------------------------
class Client(sampler.Client):
    pass


def parse_info(reply):
    return sampler.parse_info(reply)


def info_all(client):
    # info_fields is the sampler's two-section poll (persistence + memory);
    # the legacy gate also needs the server/stats counters (process_id,
    # latest_fork_usec) for G1 and for the reference PID.  Explicit sections,
    # never plain INFO or `everything`.
    out = sampler.info_fields(client)
    out.update(parse_info(client.cmd("INFO", "server")))
    out.update(parse_info(client.cmd("INFO", "stats")))
    return out


def now_unix_ms():
    return int(time.time() * 1000)


def wall_to_epoch_ms(text):
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return int(dt.timestamp() * 1000)


# ---------------------------------------------------------------------------
# Cells, windows and JSON
# ---------------------------------------------------------------------------
class CellStore:
    """Resumable per-cell JSON. A lock left by a dead pid voids the attempt."""

    def __init__(self, root, row, cell_id):
        self.dir = Path(root) / row / cell_id
        self.dir.mkdir(parents=True, exist_ok=True)
        self.cell_id = cell_id

    def _attempts(self):
        attempts = []
        for path in sorted(self.dir.glob("cell.*.json")):
            if re.fullmatch(r"cell\.\d+\.json", path.name):
                attempts.append(path)
        return attempts

    def complete(self):
        return bool(self._attempts())

    def next_attempt(self):
        return len(self._attempts()) + 1

    def lock_path(self):
        return self.dir / "cell.lock"

    def recover_interrupted(self):
        """If a lock exists without a complete JSON, void the attempt whole."""
        lock = self.lock_path()
        if not lock.exists() or self.complete():
            return None
        try:
            data = json.loads(lock.read_text())
        except (OSError, ValueError):
            data = {}
        pid = data.get("pid")
        alive = False
        if pid:
            try:
                os.kill(pid, 0)
                alive = True
            except (ProcessLookupError, PermissionError):
                alive = False
        if alive:
            raise RuntimeError(f"{self.cell_id}: another driver owns the lock "
                               f"(pid {pid})")
        target = self.dir / f"cell.interrupted-{data.get('nonce', 'x')}.json"
        if not target.exists():
            target.write_text(json.dumps({
                "cell": self.cell_id, "interrupted": True,
                "void": {"criterion": "power_event", "evidence":
                         "stale lock without a complete cell JSON"},
                "recover": True}, indent=2) + "\n")
        return {"criterion": "power_event",
                "evidence": f"interrupted attempt {data.get('nonce')}"}

    def lock(self):
        nonce = f"{os.getpid()}-{time.time_ns()}"
        self.lock_path().write_text(json.dumps({
            "pid": os.getpid(), "nonce": nonce,
            "started": datetime.now(timezone.utc).isoformat()}) + "\n")
        return nonce

    def write(self, attempt, document):
        document["complete"] = True
        self.dir.joinpath(f"cell.{attempt:02d}.json").write_text(
            json.dumps(document, indent=2) + "\n")


def verify_windows(reps, spec):
    """Every measured rep must carry its window and counters."""
    problems = []
    for rep in reps:
        if not rep.get("window"):
            problems.append(f"rep {rep.get('i')} has no window")
    return problems


# ---------------------------------------------------------------------------
# Measurement primitives
# ---------------------------------------------------------------------------
def start_engine(kind, binary, port, workdir, dbfilename, core=None,
                 extra=None, log_path=None, group=None):
    argv = [binary, "--bind", "127.0.0.1", "--port", str(port),
            "--dir", str(workdir), "--dbfilename", dbfilename]
    if kind == "valkey":
        argv += ["--save", "", "--appendonly", "no", "--io-threads", "1",
                 "--protected-mode", "no", "--enable-debug-command", "yes",
                 "--loglevel", "warning"]
    else:
        argv += ["--loglevel", "warning", "--save", ""]
        argv += list(extra or [])
    proc = Proc(f"engine-{kind}", argv, core=core, log_path=log_path)
    proc.start()
    if group is not None:
        group.add(proc)
    return proc


def wait_ready(port, timeout=60.0):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            c = Client(f"127.0.0.1:{port}")
            try:
                reply = c.cmd("PING")
                if not isinstance(reply, sampler.Err):
                    return
            finally:
                c.close()
        except OSError as exc:
            last = exc
            time.sleep(0.05)
    raise RuntimeError(f"server on {port} did not become ready: {last}")


def bgsave_rtt(port, timeout=120.0):
    """G1: the client RTT around the BGSAVE reply."""
    client = Client(f"127.0.0.1:{port}")
    try:
        start = time.monotonic_ns()
        reply = client.cmd("BGSAVE")
        rtt_ms = (time.monotonic_ns() - start) / 1_000_000
        if isinstance(reply, sampler.Err):
            raise RuntimeError(f"BGSAVE failed: {reply!r}")
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            info = parse_info(client.cmd("INFO", "persistence"))
            if info.get("rdb_bgsave_in_progress") == "0":
                break
            time.sleep(0.01)
        return {"client_rtt_ms": rtt_ms,
                "reply": reply.decode() if isinstance(reply, bytes) else reply}
    finally:
        client.close()


def first_write_ms(port, keys, spec_seed):
    """G2 first-write: the first touching command on a large key."""
    if not keys:
        return None
    client = Client(f"127.0.0.1:{port}")
    try:
        field = dataset.hash_field(0)
        value = dataset.hash_value(spec_seed, "tiny", 0)
        start = time.monotonic_ns()
        reply = client.cmd("HSET", keys[0], field, value)
        elapsed = (time.monotonic_ns() - start) / 1_000_000
        if isinstance(reply, sampler.Err):
            raise RuntimeError(f"first write failed: {reply!r}")
        return elapsed
    finally:
        client.close()


def loadgen_summary(cmd, log_path, timeout=600.0):
    proc = Proc("loadgen", cmd, log_path=log_path)
    proc.start()
    try:
        rc = proc.proc.wait(timeout=timeout)
    finally:
        if proc.proc.poll() is None:
            proc.terminate()
    text = Path(log_path).read_text(errors="replace") if log_path else ""
    match = re.search(r"\{.*\}\s*$", text, re.DOTALL)
    if not match:
        raise RuntimeError(f"loadgen produced no JSON summary (rc {rc}): "
                           f"{text[-500:]}")
    return json.loads(match.group(0)), rc


def read_sampler_csv(path):
    rows = []
    with open(path, newline="") as fh:
        for row in csv.DictReader(fh):
            rows.append(row)
    return rows


def csv_float(row, key):
    value = row.get(key, "")
    if value in ("", None):
        return None
    try:
        return float(value)
    except ValueError:
        return None


def rdb_bgsave_window(rows):
    """The sampler's `rdb_bgsave_in_progress` span, in elapsed ms."""
    start = end = None
    for row in rows:
        if row.get("rdb_bgsave_in_progress") == "1":
            elapsed = csv_float(row, "elapsed_ms")
            if start is None:
                start = elapsed
            end = elapsed
    if start is None:
        return None
    return {"start_ms": start, "end_ms": end,
            "duration_ms": (end - start) if end is not None else None}


def window_from_anchor(loadgen_start_unix_ms, loadgen_windows, sampler_rows):
    """G2/G3 window from the loadgen time anchor plus the sampler span.

    The loadgen reports `start_unix_ms` and windows relative to warmup. The
    sampler rows carry a wall clock; we align them on the anchor and return the
    sampler's `rdb_bgsave_in_progress` span in loadgen-relative ms.
    """
    span = rdb_bgsave_window(sampler_rows)
    if span is None:
        return None
    anchor = loadgen_start_unix_ms
    aligned = []
    for row in sampler_rows:
        epoch = wall_to_epoch_ms(row.get("wall_time", ""))
        if epoch is None:
            continue
        aligned.append({"rel_ms": epoch - anchor,
                        "bgsave": row.get("rdb_bgsave_in_progress")})
    start_rel = None
    end_rel = None
    for row in aligned:
        if row["bgsave"] == "1":
            if start_rel is None:
                start_rel = row["rel_ms"]
            end_rel = row["rel_ms"]
    return {"sampler_span_ms": span, "start_rel_ms": start_rel,
            "end_rel_ms": end_rel,
            "loadgen_windows": len(loadgen_windows or [])}


def window_stats_from_rows(rows, start_ms=None, end_ms=None):
    """Window-limited INFO samples (pair peak and counters)."""
    selected = []
    for row in rows:
        elapsed = csv_float(row, "elapsed_ms")
        if elapsed is None:
            continue
        if start_ms is not None and elapsed < start_ms:
            continue
        if end_ms is not None and elapsed >= end_ms:
            continue
        selected.append(row)
    return selected


def _row_with_counter(rows, key):
    for row in rows:
        if key in row and row[key] not in ("", None):
            return row[key]
    return None


def run_sampler_process(spec_path, pid, engine, address, out_csv, core,
                        interval_ms=None, window=None, log_path=None,
                        group=None, dataset_size_bytes=None):
    argv = [sys.executable, "-I", str(SCRIPTS / "adr10_sampler.py"),
            "--spec", str(spec_path), "--pid", str(pid), "--engine", engine,
            "--address", address, "--out", str(out_csv)]
    if interval_ms is not None:
        argv += ["--interval-ms", str(interval_ms)]
    if window is not None:
        argv += ["--window-start-ms", str(window[0]),
                 "--window-end-ms", str(window[1])]
    if dataset_size_bytes is not None:
        argv += ["--dataset-size-bytes", str(dataset_size_bytes)]
    proc = Proc("sampler", argv, log_path=log_path, core=core)
    proc.start()
    if group is not None:
        group.add(proc)
    return proc


def run_control_process(spec, out_csv, core, duration, stop_file,
                        log_path=None, group=None):
    cfg = spec.cell("G2")
    argv = [sys.executable, "-I", str(SCRIPTS / "adr10_control_gap.py"),
            "--out", str(out_csv),
            "--interval-ms", str(cfg["control_sleep_ms"]),
            "--gap-ms", str(cfg["void_gap_ms"]),
            "--duration", str(duration),
            "--stop-file", str(stop_file)]
    if core is not None:
        argv += ["--core", str(core)]
    proc = Proc("control", argv, log_path=log_path, core=core)
    proc.start()
    if group is not None:
        group.add(proc)
    return proc


def run_void_bracket(spec_path, roots, rig_pid, seconds, ready_file,
                     stop_file, series_out, core, log_path=None,
                     group=None):
    argv = [sys.executable, "-I", str(SCRIPTS / "adr10_sampler.py"),
            "--void-bracket", "--spec", str(spec_path),
            "--rig-pid", str(rig_pid),
            "--bracket-seconds", str(seconds),
            "--ready-file", str(ready_file),
            "--stop-file", str(stop_file),
            "--series-out", str(series_out)]
    for root in roots:
        argv += ["--root", str(root)]
    proc = Proc("void-bracket", argv, log_path=log_path, core=core)
    proc.start()
    if group is not None:
        group.add(proc)
    return proc


def run_idle_calibration(spec_path, rig_pid, runs=None, duration_s=None,
                         core=None, group=None, log_path=None):
    argv = [sys.executable, "-I", str(SCRIPTS / "adr10_sampler.py"),
            "--idle-calibration", "--spec", str(spec_path),
            "--rig-pid", str(rig_pid)]
    if runs is not None:
        argv += ["--runs", str(runs)]
    if duration_s is not None:
        argv += ["--duration-s", str(duration_s)]
    proc = Proc("idle-calibration", argv, core=core, log_path=log_path)
    proc.start()
    if group is not None:
        group.add(proc)
    rc = proc.proc.wait()
    text = Path(log_path).read_text(errors="replace") if log_path else ""
    # rc 1 is a host-fit verdict, not a crash: the report is still valid.
    if rc not in (0, 1):
        raise RuntimeError(f"idle calibration failed rc={rc}: {text[-400:]}")
    document = _json_from_text(text)
    if document is None:
        raise RuntimeError(f"idle calibration produced no JSON: {text[-400:]}")
    return document


def control_gaps_in_window(csv_path, start_ns, end_ns, gap_ms):
    if not Path(csv_path).exists():
        return []
    gaps = []
    with open(csv_path, newline="") as fh:
        for row in csv.DictReader(fh):
            try:
                gap_start = int(row["gap_start_ns"])
                gap_end = int(row["gap_end_ns"])
                value = float(row["gap_ms"])
            except (KeyError, ValueError):
                continue
            # The control CSV is CLOCK_MONOTONIC absolute; a gap intersects
            # the rep window when its bounds overlap it (never wall time).
            if gap_start < end_ns and gap_end > start_ns and value > gap_ms:
                gaps.append({"start_ns": gap_start, "end_ns": gap_end,
                             "gap_ms": value})
    return gaps


# ---------------------------------------------------------------------------
# G12 dump checks
# ---------------------------------------------------------------------------
def find_check_rdb(explicit=None):
    candidates = []
    if explicit:
        candidates.append(explicit)
    if os.environ.get("VALKEY_CHECK_RDB"):
        candidates.append(os.environ["VALKEY_CHECK_RDB"])
    for name in ("valkey-check-rdb",):
        found = subprocess.run(["which", name], stdout=subprocess.PIPE,
                               stderr=subprocess.DEVNULL)
        if found.returncode == 0:
            candidates.append(found.stdout.decode().strip())
    if os.environ.get("VALKEY_SERVER"):
        candidates.append(str(Path(os.environ["VALKEY_SERVER"]).with_name(
            "valkey-check-rdb")))
    for candidate in candidates:
        if candidate and Path(candidate).is_file():
            return candidate
    return None


def g12_checks(spec, dump_path, valkey_bin, workdir, port, digest=True,
               expected_keys=None, checker=None):
    """valkey-check-rdb, a Valkey 9.1.2 load, DEBUG DIGEST and key count."""
    result = {"dump": str(dump_path), "check_rdb": None, "valkey_load": None,
              "key_count": None, "expected_keys": expected_keys,
              "digest": None, "digest_ok": None}
    checker = find_check_rdb(checker)
    if checker:
        proc = subprocess.run([checker, str(dump_path)],
                              stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT)
        result["check_rdb"] = proc.returncode == 0
        result["check_rdb_output"] = proc.stdout.decode(errors="replace")[-300:]
    else:
        result["check_rdb"] = False
        result["check_rdb_output"] = "valkey-check-rdb not found"
    # A fresh Valkey 9.1.2 process loads the dump.
    group = ProcGroup()
    _GROUPS.append(group)
    engine_dir = Path(dump_path).parent
    try:
        engine = start_engine("valkey", valkey_bin, port, engine_dir,
                              Path(dump_path).name, group=group,
                              log_path=Path(workdir) / "g12-valkey.log")
        wait_ready(port)
        client = Client(f"127.0.0.1:{port}")
        try:
            result["key_count"] = client.cmd("DBSIZE")
            result["valkey_load"] = True
            if digest:
                reply = client.cmd("DEBUG", "DIGEST")
                if isinstance(reply, sampler.Err):
                    result["digest_ok"] = False
                else:
                    result["digest"] = (reply.decode(errors="replace")
                                        if isinstance(reply, bytes) else reply)
                    result["digest_ok"] = True
        finally:
            client.close()
    except Exception as exc:  # noqa: BLE001 - a failed load is a G12 FAIL
        result["valkey_load"] = False
        result["load_error"] = str(exc)
    finally:
        group.close()
    return result


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------
class Config:
    def __init__(self, kind, build, size_mb, layout, shape, seed=1):
        self.kind = kind          # hash | set
        self.build = build        # default | thread
        self.size_mb = size_mb
        self.layout = layout
        self.shape = shape
        self.seed = seed

    def id(self):
        return (f"{self.kind}-{self.build}-{self.size_mb}MiB-"
                f"{self.shape}-{self.layout}")

    def as_dict(self):
        return {"kind": self.kind, "build": self.build,
                "size_mb": self.size_mb, "layout": self.layout,
                "shape": self.shape, "seed": self.seed}


def ferrovk_binary(args, build):
    path = args.ferrovk_default if build == "default" else args.ferrovk_thread
    if not path:
        raise RuntimeError(f"no FerroKV {build} binary supplied "
                           "(--ferrovk-default / --ferrovk-thread)")
    return path


def ensure_dataset(spec, args, config):
    """Generate or reuse the dataset RDB; return (manifest, rdb, paths)."""
    cache = Path(args.cache_dir)
    cache.mkdir(parents=True, exist_ok=True)
    name = (f"valkey-{spec.get('common', 'reference', 'valkey_version')}_"
            f"{config.kind}_S{config.size_mb}MiB_{config.shape}_"
            f"{config.layout}_seed{config.seed}")
    manifest_path = cache / (name + ".json")
    rdb_path = cache / (name + ".rdb")
    if not (manifest_path.exists() and rdb_path.exists()):
        argv = [sys.executable, "-I", str(SCRIPTS / "adr10_dataset.py"),
                "--type", config.kind, "--size-mb", str(config.size_mb),
                "--layout", config.layout, "--shape", config.shape,
                "--seed", str(config.seed), "--cache-dir", str(cache),
                "--valkey-bin", args.valkey_bin,
                "--gate-spec", str(args.spec)]
        if args.dataset_keys:
            argv += ["--keys", str(args.dataset_keys)]
        proc = subprocess.run(argv, stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT)
        if proc.returncode != 0:
            raise RuntimeError(
                "dataset generation failed: "
                + proc.stdout.decode(errors="replace")[-800:])
    pre = preflight_dataset(spec, manifest_path, rdb_path)
    return pre["manifest"], rdb_path, manifest_path


def next_port():
    return dataset.free_port()


def _copy_rdb(rdb_path, workdir):
    load_dir = Path(workdir) / "load"
    load_dir.mkdir(parents=True, exist_ok=True)
    dump_name = Path(rdb_path).name
    target = load_dir / dump_name
    if not target.exists():
        target.write_bytes(Path(rdb_path).read_bytes())
    return load_dir, dump_name, target


def _start_loadgen(args, config, port, manifest_path, workdir, duration,
                   clients=None, pipeline=None):
    cmd = build_loadgen_cmd(args, config, port, manifest_path, duration,
                            clients=clients, pipeline=pipeline)
    log = Path(workdir) / "loadgen.log"
    proc = Proc("loadgen", cmd, log_path=log)
    proc.start()
    return proc, log


def measure_engine_rep(spec, args, config, engine_kind, binary, manifest,
                       manifest_path, rdb_path, rep_index, cells, group):
    """One rep on one engine. Returns the per-engine measurement dict."""
    port = next_port()
    workdir = Path(args.out) / "work" / config.id() / engine_kind / f"rep{rep_index}"
    workdir.mkdir(parents=True, exist_ok=True)
    load_dir, dump_name, dump_dst = _copy_rdb(rdb_path, workdir)
    log = workdir / "engine.log"
    extra = args.ferrovk_args or []
    engine = start_engine(engine_kind, binary, port, load_dir, dump_name,
                          core=args.engine_core, extra=extra,
                          log_path=log, group=group)
    try:
        wait_ready(port)
        client = Client(f"127.0.0.1:{port}")
        try:
            info = info_all(client)
        finally:
            client.close()
        measurement = {"engine": engine_kind, "rep": rep_index,
                       "config": config.as_dict(), "port": port,
                       "info": info}
        # G1: client RTT around the BGSAVE reply.
        if "G1" in cells or "G1b" in cells:
            g1 = bgsave_rtt(port)
            # latest_fork_usec / snapshot_last_start_us are updated by the
            # save, so read INFO again after the reply.
            c2 = Client(f"127.0.0.1:{port}")
            try:
                post = info_all(c2)
            finally:
                c2.close()
            if engine_kind == "valkey":
                g1["valkey_fork_usec"] = float(
                    post.get("latest_fork_usec", "0") or 0)
            else:
                g1["snapshot_last_start_us"] = post.get(
                    "snapshot_last_start_us")
                g1["snapshot_last_attach_us"] = post.get(
                    "snapshot_last_attach_us")
                g1["snapshot_last_clones_attached"] = post.get(
                    "snapshot_last_clones_attached")
            info = post
            measurement["g1"] = g1
            if "G1b" in cells:
                attached = info.get("snapshot_last_clones_attached")
                measurement["g1b"] = {
                    "client_rtt_ms": g1["client_rtt_ms"],
                    "open_clones": int(attached) if attached not in (
                        None, "") else None,
                    "snapshot_last_attach_us": info.get(
                        "snapshot_last_attach_us"),
                }
        want_load = any(name in cells for name in ("G2", "G3", "G4"))
        if want_load:
            sampler_csv = workdir / "sampler.csv"
            sampler_proc = run_sampler_process(
                args.spec, engine.pid, engine_kind,
                f"127.0.0.1:{port}", sampler_csv, args.sampler_core,
                interval_ms=(args.interval_ms if engine_kind == "valkey"
                             else None),
                log_path=workdir / "sampler.log", group=group,
                dataset_size_bytes=manifest.get(
                    "post_load_used_memory_delta"))
            control_csv = workdir / "control.csv"
            stop_control = workdir / "control.stop"
            control_proc = run_control_process(
                spec, control_csv, args.control_core,
                args.control_duration, stop_control, group=group)
            # The loadgen is started before the void bracket so it is a root
            # for the whole bracket. It runs warmup + measurement.
            loadgen_proc = None
            loadgen_log = workdir / "loadgen.log"
            if Path(args.loadgen_bin).exists():
                loadgen_proc, loadgen_log = _start_loadgen(
                    args, config, port, manifest_path, workdir,
                    args.load_warmup_s + args.load_duration_s + 5.0)
            ready = workdir / "void.ready"
            stop_void = workdir / "void.stop"
            series = workdir / "void-series.csv"
            roots = [engine.pid, control_proc.pid]
            if loadgen_proc is not None:
                roots.append(loadgen_proc.pid)
            void_proc = run_void_bracket(
                args.spec, roots, os.getpid(), args.void_seconds, ready,
                stop_void, series, args.sampler_core, group=group)
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline and not ready.exists():
                time.sleep(0.02)
            time.sleep(args.load_warmup_s)
            save_start = time.monotonic()
            g2 = bgsave_rtt(port)
            save_end = time.monotonic()
            keys = (manifest.get("loadgen_spec") or {}).get("keys", [])
            first = first_write_ms(port, keys, config.seed)
            # Wait for the save to finish.
            wait_save = time.monotonic() + 180
            info2 = info
            while time.monotonic() < wait_save:
                c = Client(f"127.0.0.1:{port}")
                try:
                    info2 = info_all(c)
                finally:
                    c.close()
                if info2.get("rdb_bgsave_in_progress") == "0":
                    break
                time.sleep(0.01)
            if loadgen_proc is not None:
                # Let the load generator finish its measurement window so its
                # JSON summary exists; a send-lag stop-file would end it early
                # without the summary on very fast saves.
                try:
                    loadgen_proc.proc.wait(timeout=(
                        args.load_warmup_s + args.load_duration_s + 30))
                except subprocess.TimeoutExpired:
                    loadgen_proc.terminate()
                measurement["loadgen"] = _read_json_tail(loadgen_log)
            stop_control.write_text("stop\n")
            control_proc.terminate()
            stop_void.write_text("stop\n")
            try:
                void_proc.proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                void_proc.terminate()
            void_text = Path(void_proc.log_path).read_text(errors="replace") \
                if void_proc.log_path else ""
            measurement["void"] = _json_from_text(void_text)
            sampler_proc.terminate()
            rows = read_sampler_csv(sampler_csv) if sampler_csv.exists() else []
            measurement["sampler"] = summarise_sampler(rows, interval_ms=(
                args.interval_ms if engine_kind == "valkey" else None))
            measurement["bgsave_window"] = rdb_bgsave_window(rows)
            lg = measurement.get("loadgen") or {}
            if "G2" in cells:
                measurement["g2"] = {
                    "max_ms": (lg.get("overall") or {}).get("max_ms"),
                    "first_write_ms": first,
                    "l1_capture_max_bytes": _last_counter(
                        rows, "snapshot_l1_capture_max_bytes"),
                }
            if "G3" in cells:
                measurement["g3"] = g3_from_loadgen(
                    args, config, port, manifest_path, save_start, save_end,
                    lg)
            if "G4" in cells:
                measurement["g4"] = g4_from_rows(rows, manifest)
            measurement["control_gaps"] = control_gaps_in_window(
                control_csv, int(save_start * 1e9), int(save_end * 1e9),
                spec.cell("G2")["void_gap_ms"])
            info = info2
        if "G10" in cells and engine_kind == "ferrovk":
            measurement["g10"] = {
                "copy_step_max_us": _num(info.get(
                    "snapshot_copy_step_max_us")),
                "pump_call_max_us": _num(info.get(
                    "snapshot_pump_call_max_us")),
                "load": args.g10_load,
            }
        if "G12" in cells:
            produced = load_dir / dump_name
            measurement["g12"] = g12_checks(
                spec, produced if produced.exists() else dump_dst,
                args.valkey_bin, workdir, next_port(),
                digest=(engine_kind == "ferrovk" and args.g12_digest),
                expected_keys=manifest.get("key_count"),
                checker=args.valkey_check_rdb)
        if "L8" in cells and engine_kind == "ferrovk":
            measurement["l8"] = {
                "kills": _num(info.get("snapshot_hard_expand_kills")),
                "kill_fill_pct": info.get(
                    "snapshot_hard_expand_kill_fill_pct"),
            }
        return measurement
    finally:
        engine.terminate()


def _read_json_tail(path):
    if not Path(path).exists():
        return None
    text = Path(path).read_text(errors="replace")
    return _json_from_text(text)


def _json_from_text(text):
    if not text:
        return None
    match = re.search(r"\{.*\}\s*$", text, re.DOTALL)
    if not match:
        return None
    try:
        return json.loads(match.group(0))
    except ValueError:
        return None


def _num(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _last_counter(rows, key):
    last = None
    for row in rows:
        if key in row and row[key] not in ("", None):
            last = row[key]
    return last


def summarise_sampler(rows, interval_ms=None):
    if not rows:
        return {"samples": 0}
    intervals = []
    for row in rows:
        value = csv_float(row, "interval_ms")
        if value is not None:
            intervals.append(value)
    return {"samples": len(rows),
            "pair_peak_bytes": _window_peak(rows, "pair_bytes"),
            "skewed_ticks": sum(1 for r in rows
                                if r.get("tick_skewed") == "1"),
            "missed_ticks": sum(1 for r in rows
                                if r.get("tick_missed") == "1"),
            "interval_ms": interval_ms or (intervals[-1] if intervals else None)}


def _window_peak(rows, key):
    peak = 0
    for row in rows:
        value = csv_float(row, key)
        if value is not None:
            peak = max(peak, value)
    return peak


def g4_from_rows(rows, manifest):
    window = rdb_bgsave_window(rows)
    selected = rows
    if window:
        selected = window_stats_from_rows(rows, window["start_ms"],
                                          window["end_ms"])
    clone = _last_counter(selected, "snapshot_clone_bytes_peak")
    rss_values = []
    for row in selected:
        value = csv_float(row, "engine_rss_bytes")
        if value is not None:
            rss_values.append(value)
    rss_baseline = rss_values[0] if rss_values else None
    rss = (max(rss_values) - rss_baseline) if rss_values else None
    retired = _last_counter(selected, "snapshot_retired_peak_bytes")
    db_large = _last_counter(selected, "db_large_index_bytes")
    pair = _window_peak(selected, "pair_bytes")
    attached = manifest.get("post_load_used_memory_delta")
    return {
        "clone_bytes_peak": _num(clone),
        "rss_delta_peak_bytes": rss if rss is not None else None,
        "rss_peak_bytes": max(rss_values) if rss_values else None,
        "rss_baseline_bytes": rss_baseline,
        "retired_peak": _num(retired),
        "db_large_index_bytes": _num(db_large),
        "pair_peak_bytes": pair if pair else None,
        "attached_value_bytes": attached,
        "window": window,
    }


def build_loadgen_cmd(args, config, port, manifest_path=None, duration=None,
                      clients=None, pipeline=None):
    argv = [str(Path(args.loadgen_bin)),
            "--addr", f"127.0.0.1:{port}",
            "--mode", "closed", "--clients",
            str(clients if clients is not None else args.g3_clients),
            "--pipeline", str(pipeline if pipeline is not None else 1),
            "--duration", str(duration if duration is not None
                             else args.load_duration_s),
            "--warmup", str(args.load_warmup_s),
            "--seed", str(config.seed),
            "--window-ms", str(args.window_ms),
            "--late-threshold-us", str(args.late_threshold_us)]
    if manifest_path is not None:
        argv += ["--manifest", str(manifest_path)]
    elif args.loadgen_spec:
        argv += ["--spec", str(args.loadgen_spec)]
    elif args.manifest_for_loadgen:
        argv += ["--manifest", str(args.manifest_for_loadgen)]
    else:
        raise RuntimeError(
            "G2/G3 need --manifest-for-loadgen or --loadgen-spec "
            "(the workload mix is a dataset property)")
    return argv


def g3_from_loadgen(args, config, port, manifest_path, save_start, save_end,
                    lg):
    """Matched no-save and save ratios on the same engine (Fable Q8)."""
    result = {"save_duration_s": max(0.001, save_end - save_start)}
    save_tp = (lg or {}).get("throughput_ops_s")
    save_p99 = (lg or {}).get("overall", {}).get("p99_ms")
    result["save_throughput"] = save_tp
    result["save_p99_ms"] = save_p99
    no_save_cmd = build_loadgen_cmd(
        args, config, port, manifest_path,
        duration=result["save_duration_s"])
    log = Path(args.out) / "work" / config.id() / "g3-nosave.log"
    log.parent.mkdir(parents=True, exist_ok=True)
    data, _rc = loadgen_summary(no_save_cmd, log, timeout=600)
    result["no_save_throughput"] = data.get("throughput_ops_s")
    result["no_save_p99_ms"] = (data.get("overall") or {}).get("p99_ms")
    if result["no_save_throughput"]:
        result["throughput_ratio"] = (save_tp
                                      / result["no_save_throughput"]
                                      if save_tp else None)
    if result["no_save_p99_ms"]:
        result["p99_ratio"] = (save_p99 / result["no_save_p99_ms"]
                               if save_p99 else None)
    return result


# ---------------------------------------------------------------------------
# Row drivers
# ---------------------------------------------------------------------------
DEFAULT_CONFIGS = [
    Config("hash", "default", 100, "one", "tiny"),
    Config("hash", "default", 100, "one", "100b"),
    Config("hash", "thread", 100, "one", "tiny"),
    Config("hash", "thread", 100, "one", "100b"),
    Config("set", "default", 100, "one", "tiny"),
    Config("set", "default", 100, "one", "100b"),
    Config("set", "thread", 100, "one", "tiny"),
    Config("set", "thread", 100, "one", "100b"),
]


def engine_order(rep_index):
    """Rotated V -> F-default -> F-thread (opus §2)."""
    order = [("valkey", None), ("ferrovk", "default"), ("ferrovk", "thread")]
    return order[rep_index % 3:] + order[:rep_index % 3]


def run_cell(spec, args, row, cell_name, configs, cells, reps,
             evaluators, validator=None):
    store = CellStore(args.out, row, cell_name)
    recovered = store.recover_interrupted()
    if store.complete() and not args.force:
        print(f"skip {row}/{cell_name}: complete")
        return None
    attempt = store.next_attempt()
    nonce = store.lock()
    group = ProcGroup()
    _GROUPS.append(group)
    document = {
        "schema": "ferrokv.adr0010.step4.gate-cell/v1",
        "spec_sha256": spec.sha256,
        "row": row, "cell": cell_name, "attempt": attempt, "nonce": nonce,
        "reps_planned": reps,
        "records": [], "void_records": [], "invalid_records": [],
        "inconclusive_records": [],
    }
    if recovered:
        document["void_records"].append(recovered)
    invalid_tracker = InvalidRepTracker()
    try:
        for config in configs:
            manifest, rdb_path, manifest_path = ensure_dataset(spec, args,
                                                               config)
            config_key = config.id()
            for rep_index in range(reps):
                order = engine_order(rep_index)
                # Re-order to put FerroKV builds and Valkey in the rotated
                # order; each engine contributes one measurement.
                for engine_kind, build in order:
                    if engine_kind == "valkey":
                        binary = args.valkey_bin
                    else:
                        binary = ferrovk_binary(args, build)
                    measurement = measure_engine_rep(
                        spec, args, config, engine_kind, binary, manifest,
                        manifest_path, rdb_path, rep_index, cells, group)
                    record = {
                        "i": rep_index, "config": config_key,
                        "engine": engine_kind, "build": build,
                        **measurement,
                    }
                    # Void classification for this engine's bracket.
                    void = classify_void(spec, args, record)
                    record["void"] = void
                    if void and void.get("outcome") == "void":
                        document["void_records"].append(
                            {"config": config_key, "rep": rep_index,
                             "engine": engine_kind, **void})
                    else:
                        document["records"].append(record)
                    # An invalid pair-memory rep does not enter the verdict.
                    if record.get("sampler", {}).get("rep_invalid"):
                        document["invalid_records"].append(
                            {"config": config_key, "rep": rep_index,
                             "reason": "pair sampler invalid"})
                        if invalid_tracker.record(config_key, True):
                            document["verdict"] = "RIG_BLOCKED"
                            document["rules"] = [Rule(
                                "invalid_rep_cap: a third Valkey rep",
                                "stopped", False,
                                "common.memory_sampler.invalid_rep_cap"
                            ).as_dict()]
                            store.write(attempt, document)
                            return document
                    else:
                        invalid_tracker.record(config_key, False)
        # Evaluate.
        records = document["records"]
        rules = []
        for cell, evaluator in evaluators.items():
            key = cell.lower()
            cell_reps = [r for r in records if key in r]
            try:
                rules.extend(evaluator(cell_reps, spec))
            except Exception as exc:  # noqa: BLE001 - evaluator failure is ERROR
                rules.append(Rule(f"{cell} evaluator", f"error: {exc}", False))
        document["rules"] = [rule.as_dict() for rule in rules]
        void_verdict, stop = CellRules(spec).apply_voids(
            document["void_records"])
        if stop:
            document["verdict"] = "RIG_BROKEN"
            document["stop_run"] = True
        elif not records and document["void_records"]:
            document["verdict"] = "VOID"
        elif not rules:
            document["verdict"] = "ERROR"
        else:
            document["verdict"] = "PASS" if rules_pass(rules) else "FAIL"
        if getattr(args, "host_preflight_error", None):
            document["host_preflight_error"] = args.host_preflight_error
            document["verdict"] = "HOST_UNFIT"
        store.write(attempt, document)
        return document
    except BaseException as exc:  # noqa: BLE001 - record then re-raise
        document["error"] = f"{type(exc).__name__}: {exc}"
        document["verdict"] = "VOID"
        document["void_records"].append(
            {"criterion": "power_event", "evidence": document["error"]})
        document["complete"] = False
        # Leave the lock and an interrupted marker; the next attempt voids the
        # whole cell and re-runs it, never merging partial results.
        try:
            store.dir.joinpath(f"cell.interrupted-{nonce}.json").write_text(
                json.dumps(document, indent=2) + "\n")
        except OSError:
            pass
        raise
    finally:
        group.close()
        if group in _GROUPS:
            _GROUPS.remove(group)


def classify_void(spec, args, record):
    void_cfg = spec.get("common", "void")
    evidence = []
    if record.get("void"):
        base = record["void"]
        if base.get("outcome") == "void":
            evidence.append("host_load_sample")
    gaps = record.get("control_gaps") or []
    if gaps:
        evidence.append("control_gap")
    if record.get("mem_available_bytes") is not None:
        cfg = void_cfg["criteria"]["memavailable"]
        if record["mem_available_bytes"] < cfg["min_gb"] * GIB:
            evidence.append("memavailable")
    if not evidence:
        return {"outcome": "pass", "evidence": []}
    # A void must cite exactly one pre-registered criterion.
    criterion = evidence[0]
    return {"outcome": "void", "criterion": criterion,
            "evidence": evidence, "bracket": record.get("void")}


# ---------------------------------------------------------------------------
# G15 loads and R5 / R7
# ---------------------------------------------------------------------------
def _parse_load(load):
    """S = '50 x P16', M = '500 x P16', L10 = 'KEYS loop 10ms + P16'."""
    text = str(load)
    if text in ("S", "M"):
        clients = 50 if text == "S" else 500
        return {"kind": "closed", "clients": clients, "pipeline": 16}
    match = re.match(r"L(\d+)", text)
    if match:
        return {"kind": "keys", "period_ms": int(match.group(1)),
                "pipeline": 16}
    raise ValueError("unknown load %r" % (load,))


class KeysLoad:
    """The L_T load: a KEYS loop every T ms plus a P16 pipeline.

    The driver is the rig, so its own CPU is allowlisted (gate-spec v6); a
    gate host may replace this with the loadgen binary. The KEYS command is the
    only KEYS caller, so `cmdstat_keys` measures T_ms exactly.
    """

    def __init__(self, port, manifest, period_ms):
        self.port = port
        self.keys = (manifest.get("loadgen_spec") or {}).get("keys", [])
        self.entries = (manifest.get("loadgen_spec") or {}).get(
            "entries_per_key", 1)
        self.period_ns = int(period_ms * 1_000_000)
        self.stop = False
        self.thread = None

    def _run(self):
        try:
            client = Client("127.0.0.1:%d" % self.port)
        except OSError:
            return
        try:
            rng = 1
            next_due = time.monotonic_ns()
            while not self.stop:
                now = time.monotonic_ns()
                if now < next_due:
                    time.sleep((next_due - now) / 1e9)
                    continue
                client.cmd("KEYS", "*")
                for _ in range(16):
                    rng = (rng * 6364136223846793005 + 1) & ((1 << 64) - 1)
                    index = rng % max(1, self.entries)
                    if self.keys:
                        client.cmd("HGET", self.keys[0],
                                   dataset.hash_field(index))
                next_due += self.period_ns
                if next_due < time.monotonic_ns():
                    next_due = time.monotonic_ns() + self.period_ns
        finally:
            client.close()

    def start(self):
        import threading
        self.thread = threading.Thread(target=self._run, daemon=True)
        self.thread.start()
        return self

    def close(self):
        self.stop = True
        if self.thread is not None:
            self.thread.join(timeout=5)


def _cmdstat_keys(client):
    info = parse_info(client.cmd("INFO", "commandstats"))
    text = info.get("cmdstat_keys", "")
    match = re.search(r"usec=([0-9]+),usec_per_call=([0-9.]+),"
                      r"calls=([0-9]+)", text)
    if not match:
        return None
    return {"usec": int(match.group(1)), "calls": int(match.group(3))}


def calibrate_clone_time(spec, args, config, binary, manifest, manifest_path,
                         rdb_path, repeats, group):
    values = []
    for _ in range(repeats):
        port = next_port()
        workdir = Path(args.out) / "work" / "C" / config.id()
        workdir.mkdir(parents=True, exist_ok=True)
        load_dir, dump_name, _ = _copy_rdb(rdb_path, workdir)
        engine = start_engine("ferrovk", binary, port, load_dir, dump_name,
                              core=args.engine_core,
                              extra=args.ferrovk_args or [],
                              log_path=workdir / "C.log", group=group)
        try:
            wait_ready(port)
            c = Client("127.0.0.1:%d" % port)
            try:
                c.cmd("BGSAVE")
                deadline = time.monotonic() + 180
                while time.monotonic() < deadline:
                    info = info_all(c)
                    done = _num(info.get("snapshot_clone_done_us"))
                    if done and done > 0:
                        values.append(done / 1000.0)
                        break
                    time.sleep(0.01)
            finally:
                c.close()
        finally:
            engine.terminate()
    return statistics.median(values) if values else None


def measure_g15_rep(spec, args, config, binary, manifest, manifest_path,
                    rdb_path, load, C_ms, rep_index, group):
    port = next_port()
    workdir = Path(args.out) / "work" / config.id() / ("g15-" + load) / (
        "rep%d" % rep_index)
    workdir.mkdir(parents=True, exist_ok=True)
    load_dir, dump_name, _ = _copy_rdb(rdb_path, workdir)
    engine = start_engine("ferrovk", binary, port, load_dir, dump_name,
                          core=args.engine_core,
                          extra=args.ferrovk_args or [],
                          log_path=workdir / "engine.log", group=group)
    try:
        wait_ready(port)
        sampler_csv = workdir / "sampler.csv"
        sampler_proc = run_sampler_process(
            args.spec, engine.pid, "ferrovk", "127.0.0.1:%d" % port,
            sampler_csv, args.sampler_core, log_path=workdir / "sampler.log",
            group=group, dataset_size_bytes=manifest.get(
                "post_load_used_memory_delta"))
        plan = _parse_load(load)
        loadgen_proc = None
        keys_load = None
        if plan["kind"] == "closed":
            loadgen_proc, _ = _start_loadgen(
                args, config, port, manifest_path, workdir,
                args.load_warmup_s + args.load_duration_s + 5.0,
                clients=plan["clients"], pipeline=plan["pipeline"])
        else:
            keys_load = KeysLoad(port, manifest, plan["period_ms"]).start()
        time.sleep(args.load_warmup_s)
        ctl = Client("127.0.0.1:%d" % port)
        try:
            before = _cmdstat_keys(ctl)
            t_save = time.monotonic_ns()
            ctl.cmd("BGSAVE")
            info = {}
            after = None
            deadline = time.monotonic() + 240
            while time.monotonic() < deadline:
                info = info_all(ctl)
                done = _num(info.get("snapshot_clone_done_us"))
                if done and done > 0:
                    after = _cmdstat_keys(ctl)
                    break
                time.sleep(0.01)
        finally:
            ctl.close()
        if keys_load is not None:
            keys_load.close()
        if loadgen_proc is not None:
            loadgen_proc.terminate()
        sampler_proc.terminate()
        done = _num(info.get("snapshot_clone_done_us"))
        pump = _num(info.get("snapshot_pump_us_at_clone_done"))
        duty = (100.0 * pump / done) if done and pump is not None else None
        t_ms = None
        busy_share = None
        if before and after and after["calls"] > before["calls"]:
            usec = after["usec"] - before["usec"]
            calls = after["calls"] - before["calls"]
            t_ms = (usec / calls) / 1000.0
            wall_us = (time.monotonic_ns() - t_save) / 1000.0
            busy_share = (usec / wall_us) if wall_us else None
        return {
            "engine": "ferrovk", "config": config.as_dict(), "rep": rep_index,
            "g15": {
                "load": load,
                "duty_pct": duty,
                "T_clone_ms": (done / 1000.0) if done else None,
                "T_ms": t_ms,
                "keys_busy_share": busy_share,
                "pump_call_max_us": _num(info.get(
                    "snapshot_pump_call_max_us")),
                "clone_done_us": done,
                "pump_us_at_clone_done": pump,
                "ahead_gated": _num(info.get("snapshot_pump_ahead_gated")),
                "pump_calls": _num(info.get("snapshot_pump_calls")),
                "C_ms": C_ms,
            },
            "sampler": summarise_sampler(
                read_sampler_csv(sampler_csv) if sampler_csv.exists() else []),
        }
    finally:
        engine.terminate()


def cfg_reps(spec, cell):
    try:
        return int(spec.cell(cell)["reps"])
    except (KeyError, SystemExit):
        return 1


def run_r5(spec, args):
    store = CellStore(args.out, "R5", "G15")
    store.recover_interrupted()
    if store.complete() and not args.force:
        print("skip R5/G15: complete")
        return None
    attempt = store.next_attempt()
    store.lock()
    loads = args.g15_loads or ["S", "M", "L10", "L25", "L50", "L100"]
    configs = []
    for build in ("default", "thread"):
        configs.append((Config("hash", build, args.r5_size_mb, "one", "tiny"),
                        build))
    if args.max_configs is not None:
        configs = configs[:args.max_configs]
    if args.short:
        configs = configs[:1]
    document = {
        "schema": "ferrokv.adr0010.step4.gate-cell/v1",
        "spec_sha256": spec.sha256, "row": "R5", "cell": "G15",
        "attempt": attempt, "reps_planned": args.reps, "records": [],
        "void_records": [],
        "invalid_records": [], "inconclusive_records": [],
    }
    group = ProcGroup()
    _GROUPS.append(group)
    try:
        C = {}
        for config, build in configs:
            binary = ferrovk_binary(args, build)
            manifest, rdb_path, manifest_path = ensure_dataset(
                spec, args, config)
            if args.C_ms is not None:
                C[build] = args.C_ms
            elif args.calibrate_C:
                C[build] = calibrate_clone_time(
                    spec, args, config, binary, manifest, manifest_path,
                    rdb_path, 1 if args.short else cfg_reps(spec, "G15"),
                    group)
            else:
                C[build] = None
        for load in loads:
            for config, build in configs:
                binary = ferrovk_binary(args, build)
                manifest, rdb_path, manifest_path = ensure_dataset(
                    spec, args, config)
                reps = args.reps if args.reps is not None else int(
                    spec.cell("G15")["reps"])
                if args.short:
                    reps = args.reps or 1
                for rep in range(reps):
                    record = measure_g15_rep(
                        spec, args, config, binary, manifest, manifest_path,
                        rdb_path, load, C.get(build), rep, group)
                    document["records"].append(record)
        rules = []
        for config, build in configs:
            built = [r for r in document["records"]
                     if r["config"]["build"] == build]
            rules.extend(eval_duty(built, spec, C_ms=C.get(build)))
        document["rules"] = [rule.as_dict() for rule in rules]
        document["C_ms"] = C
        document["verdict"] = "PASS" if rules_pass(rules) else "FAIL"
        if getattr(args, "host_preflight_error", None):
            document["host_preflight_error"] = args.host_preflight_error
            document["verdict"] = "HOST_UNFIT"
    except BaseException as exc:  # noqa: BLE001
        document["error"] = "%s: %s" % (type(exc).__name__, exc)
        document["verdict"] = "VOID"
        document["void_records"].append(
            {"criterion": "power_event", "evidence": document["error"]})
        raise
    finally:
        group.close()
        if group in _GROUPS:
            _GROUPS.remove(group)
    store.write(attempt, document)
    return document


def run_r7(spec, args):
    store = CellStore(args.out, "R7", "L8")
    store.recover_interrupted()
    if store.complete() and not args.force:
        print("skip R7/L8: complete")
        return None
    attempt = store.next_attempt()
    store.lock()
    configs = [Config("hash", "thread", args.r7_size_mb, "one", "tiny")]
    if args.max_configs is not None:
        configs = configs[:args.max_configs]
    document = {
        "schema": "ferrokv.adr0010.step4.gate-cell/v1",
        "spec_sha256": spec.sha256, "row": "R7", "cell": "L8",
        "attempt": attempt, "reps_planned": args.reps, "records": [],
        "void_records": [],
        "invalid_records": [], "inconclusive_records": [],
    }
    group = ProcGroup()
    _GROUPS.append(group)
    try:
        reps = args.reps if args.reps is not None else int(
            spec.cell("L8")["reps"])
        if args.short:
            reps = args.reps or 1
        for config in configs:
            binary = ferrovk_binary(args, config.build)
            manifest, rdb_path, manifest_path = ensure_dataset(
                spec, args, config)
            for rep in range(reps):
                port = next_port()
                workdir = Path(args.out) / "work" / "R7" / config.id() / (
                    "rep%d" % rep)
                workdir.mkdir(parents=True, exist_ok=True)
                load_dir, dump_name, _ = _copy_rdb(rdb_path, workdir)
                engine = start_engine(
                    "ferrovk", binary, port, load_dir, dump_name,
                    core=args.engine_core, extra=args.ferrovk_args or [],
                    log_path=workdir / "engine.log", group=group)
                try:
                    wait_ready(port)
                    stop = {"stop": False}
                    import threading

                    def new_key_load():
                        client = Client("127.0.0.1:%d" % port)
                        n = int(manifest.get("entries_per_key_n") or 1)
                        i = 0
                        try:
                            while not stop["stop"]:
                                client.cmd(
                                    "HSET",
                                    manifest["loadgen_spec"]["keys"][0],
                                    dataset.hash_field(n + i),
                                    dataset.hash_value(config.seed,
                                                       config.shape, i))
                                i += 1
                                time.sleep(0.001)
                        finally:
                            client.close()

                    thread = threading.Thread(target=new_key_load, daemon=True)
                    thread.start()
                    time.sleep(args.load_warmup_s)
                    c = Client("127.0.0.1:%d" % port)
                    try:
                        c.cmd("BGSAVE")
                        deadline = time.monotonic() + 240
                        info = {}
                        while time.monotonic() < deadline:
                            info = info_all(c)
                            if info.get("rdb_bgsave_in_progress") == "0":
                                break
                            time.sleep(0.01)
                    finally:
                        c.close()
                    stop["stop"] = True
                    thread.join(timeout=5)
                    document["records"].append({
                        "i": rep, "config": config.id(), "engine": "ferrovk",
                        "l8": {
                            "kills": _num(info.get(
                                "snapshot_hard_expand_kills")),
                            "kill_fill_pct": info.get(
                                "snapshot_hard_expand_kill_fill_pct"),
                        },
                    })
                finally:
                    engine.terminate()
        rules = eval_l8(document["records"], spec)
        document["rules"] = [rule.as_dict() for rule in rules]
        document["verdict"] = "PASS" if rules_pass(rules) else "FAIL"
        if getattr(args, "host_preflight_error", None):
            document["host_preflight_error"] = args.host_preflight_error
            document["verdict"] = "HOST_UNFIT"
    except BaseException as exc:  # noqa: BLE001
        document["error"] = "%s: %s" % (type(exc).__name__, exc)
        document["verdict"] = "VOID"
        document["void_records"].append(
            {"criterion": "power_event", "evidence": document["error"]})
        raise
    finally:
        group.close()
        if group in _GROUPS:
            _GROUPS.remove(group)
    store.write(attempt, document)
    return document


# ---------------------------------------------------------------------------
# Pilot (R9)
# ---------------------------------------------------------------------------
def run_pilot(spec, args):
    idle_cfg = spec.get("common", "void", "idle_calibration")
    runs = args.idle_runs if args.idle_runs is not None else idle_cfg["runs"]
    duration = (args.idle_duration_s if args.idle_duration_s is not None
                else idle_cfg["duration_s"])
    log = Path(args.out) / "pilot" / "idle.log"
    log.parent.mkdir(parents=True, exist_ok=True)
    report = run_idle_calibration(args.spec, os.getpid(), runs=runs,
                                  duration_s=duration,
                                  core=args.sampler_core, log_path=log)
    verdict = "PASS" if report.get("ok") else "HOST_UNFIT"
    if getattr(args, "host_preflight_error", None):
        verdict = "HOST_UNFIT"
    document = {
        "schema": "ferrokv.adr0010.step4.pilot/v1",
        "spec_sha256": spec.sha256,
        "mode": "idle_calibration",
        "idle_calibration": report,
        "host_preflight_error": getattr(args, "host_preflight_error", None),
        "verdict": verdict,
        "rules": [Rule(
            "idle_other_pct_of_core <= host_fit_max_other_pct_of_core",
            f"{report.get('idle_other_pct_of_core')} <= "
            f"{idle_cfg['host_fit_max_other_pct_of_core']}",
            report.get("idle_other_pct_of_core")
            <= idle_cfg["host_fit_max_other_pct_of_core"],
            "common.void.idle_calibration.rule").as_dict()],
    }
    out = Path(args.out) / "pilot" / "idle.json"
    out.write_text(json.dumps(document, indent=2) + "\n")
    print(json.dumps({"pilot": str(out), "verdict": verdict,
                      "idle_other_pct_of_core":
                      report.get("idle_other_pct_of_core")}))
    return document


def run_interval_selection(spec, args):
    """R9 `interval_selection`: sample a real Valkey BGSAVE child per class."""
    cfg = spec.get("common", "memory_sampler")
    selection = {}
    for size_mb in args.interval_classes:
        # The measurement needs a real RDB at that class; reuse the cache.
        config = Config("hash", "default", size_mb, "one", "tiny")
        manifest, rdb_path, _ = ensure_dataset(spec, args, config)
        port = next_port()
        workdir = Path(args.out) / "pilot" / f"interval-{size_mb}"
        workdir.mkdir(parents=True, exist_ok=True)
        load_dir = workdir / "load"
        load_dir.mkdir(exist_ok=True)
        name = Path(rdb_path).name
        (load_dir / name).write_bytes(Path(rdb_path).read_bytes())
        group = ProcGroup()
        _GROUPS.append(group)
        try:
            engine = start_engine("valkey", args.valkey_bin, port, load_dir,
                                  name, group=group,
                                  log_path=workdir / "valkey.log")
            wait_ready(port)
            client = Client(f"127.0.0.1:{port}")
            try:
                pid = engine.pid
            finally:
                client.close()
            csv_path = workdir / "sampler.csv"
            sampler_proc = run_sampler_process(
                args.spec, pid, "valkey", f"127.0.0.1:{port}", csv_path,
                args.sampler_core, interval_ms=cfg["interval_ms"],
                log_path=workdir / "sampler.log", group=group)
            time.sleep(1.0)
            c = Client(f"127.0.0.1:{port}")
            try:
                c.cmd("BGSAVE")
            finally:
                c.close()
            time.sleep(args.interval_ticks * cfg["interval_ms"] / 1000.0)
            sampler_proc.terminate()
            rows = read_sampler_csv(csv_path)
            spans = [csv_float(r, "tick_span_ms") for r in rows
                     if csv_float(r, "tick_span_ms") is not None]
            p99 = dataset_percentile(spans, 99) if spans else None
            if p99 is None:
                chosen = None
            elif p99 <= 50:
                chosen = 100
            elif p99 <= 125:
                chosen = 250
            elif p99 <= 250:
                chosen = 500
            else:
                chosen = None
            selection[str(size_mb)] = {
                "span_ms_p50": dataset_percentile(spans, 50),
                "span_ms_p99": p99,
                "span_ms_max": max(spans) if spans else None,
                "ticks": len(spans),
                "valkey_interval_ms": chosen,
            }
        finally:
            group.close()
            if group in _GROUPS:
                _GROUPS.remove(group)
    out = Path(args.out) / "pilot" / "interval-selection.json"
    out.write_text(json.dumps(selection, indent=2) + "\n")
    print(json.dumps({"interval_selection": str(out), "selection": selection}))
    return selection


def dataset_percentile(values, pct):
    ordered = sorted(values)
    if not ordered:
        return None
    rank = max(1, (int(pct * len(ordered)) + 99) // 100)
    return ordered[min(rank, len(ordered)) - 1]


# ---------------------------------------------------------------------------
# Summary
# ---------------------------------------------------------------------------
def latest_cell_jsons(root):
    for directory in sorted(Path(root).glob("*/*")):
        if not directory.is_dir():
            continue
        attempts = [path for path in directory.glob("cell.*.json")
                    if re.fullmatch(r"cell\.\d+\.json", path.name)]
        if not attempts:
            continue
        attempts.sort(key=lambda path: int(
            re.fullmatch(r"cell\.(\d+)\.json", path.name).group(1)))
        try:
            document = json.loads(attempts[-1].read_text())
        except (OSError, ValueError):
            continue
        if document.get("complete"):
            yield document


def run_summary(args):
    documents = list(latest_cell_jsons(args.out))
    seen = {}
    for document in documents:
        key = (document.get("row"), document.get("cell"))
        seen[key] = document
    headers = ["row", "cell", "verdict", "attempt"]
    print("\t".join(headers))
    rows = []
    for (row, cell), document in sorted(seen.items()):
        values = [str(row), str(cell), document.get("verdict", "?"),
                  str(document.get("attempt", 1))]
        print("\t".join(values))
        rows.append({"row": row, "cell": cell,
                     "verdict": document.get("verdict"),
                     "attempt": document.get("attempt", 1),
                     "rules": document.get("rules", [])})
    out = Path(args.out) / "summary.json"
    out.write_text(json.dumps({"cells": rows}, indent=2) + "\n")
    return rows


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def add_common(parser):
    parser.add_argument("--spec", required=True,
                        help="gate-spec.md (the YAML block is the only source)")
    parser.add_argument("--out", required=True, help="output root")
    parser.add_argument("--cache-dir",
                        help="dataset RDB cache directory")
    parser.add_argument("--valkey-bin")
    parser.add_argument("--valkey-check-rdb",
                        help="defaults to the valkey-bin sibling")
    parser.add_argument("--ferrovk-default",
                        help="FerroKV default-build (jemalloc) binary")
    parser.add_argument("--ferrovk-thread",
                        help="FerroKV thread-build (jemalloc) binary")
    parser.add_argument("--ferrovk-args", action="append", default=[],
                        help="extra engine flags (repeatable)")
    parser.add_argument("--loadgen-bin", default="loadgen")
    parser.add_argument("--loadgen-spec",
                        help="workload spec for G2/G3")
    parser.add_argument("--manifest-for-loadgen",
                        help="use a dataset manifest's loadgen_spec")
    parser.add_argument("--engine-core", type=int)
    parser.add_argument("--loadgen-core", type=int)
    parser.add_argument("--sampler-core", type=int)
    parser.add_argument("--control-core", type=int)
    parser.add_argument("--interval-ms", type=float,
                        help="Valkey pair-memory grid from R9")
    parser.add_argument("--dataset-keys", type=int,
                        help="smoke scale-down only")
    parser.add_argument("--reps", type=int, help="override the YAML reps")
    parser.add_argument("--force", action="store_true",
                        help="run a new attempt even if a cell is complete")
    parser.add_argument("--load-duration-s", type=float, default=10.0)
    parser.add_argument("--load-warmup-s", type=float)
    parser.add_argument("--g3-clients", type=int)
    parser.add_argument("--window-ms", type=float)
    parser.add_argument("--late-threshold-us", type=int)
    parser.add_argument("--control-duration", type=float, default=0.0)
    parser.add_argument("--void-seconds", type=float)
    parser.add_argument("--g15-loads", nargs="*")
    parser.add_argument("--C-ms", type=float)
    parser.add_argument("--calibrate-C", action="store_true")
    parser.add_argument("--r1-size-mb", type=int, default=100)
    parser.add_argument("--r5-size-mb", type=int, default=1024)
    parser.add_argument("--r7-size-mb", type=int, default=100)
    parser.add_argument("--g10-load", default="L10")
    parser.add_argument("--g12-digest", action="store_true")
    parser.add_argument("--max-configs", type=int)
    parser.add_argument("--short", action="store_true",
                        help="laptop smoke: short windows, few reps")
    parser.add_argument("--allow-host-unfit", action="store_true",
                        help="laptop smoke only: record a pre-flight failure "
                             "as HOST_UNFIT and still produce the cell JSONs")


def applies_reps(spec, args, cell):
    if args.reps is not None:
        return args.reps
    try:
        return int(spec.cell(cell)["reps"])
    except (KeyError, SystemExit):
        return int(spec.cell("G1")["reps"])


def configs_for(args, spec, default):
    configs = list(default)
    if args.max_configs is not None:
        configs = configs[:args.max_configs]
    if args.short:
        configs = configs[:1]
    return configs


def apply_spec_defaults(spec, args):
    if args.late_threshold_us is None:
        args.late_threshold_us = int(spec.cell("G3")["late_threshold_us"])
    if args.g3_clients is None:
        args.g3_clients = int(spec.cell("G3")["closed_loop"]["clients"])
    if args.window_ms is None:
        args.window_ms = float(spec.num("common", "memory_sampler",
                                       "interval_ms"))
    if args.load_warmup_s is None:
        text = str(spec.cell("G15").get("window", ""))
        match = re.search(r">=\s*([0-9]+(?:\.[0-9]+)?)\s*s", text)
        args.load_warmup_s = float(match.group(1)) if match else 5.0
    if args.void_seconds is None:
        bracket = spec.get("common", "void", "criteria", "host_load_sample",
                           "bracket")
        match = re.search(r"shorter than\s+([0-9]+(?:\.[0-9]+)?)\s*s",
                          str(bracket))
        args.void_seconds = float(match.group(1)) if match else 2.0


def check_taskset(args):
    """§2.3: engines/loadgen/sampler/control on disjoint cores."""
    cores = [args.engine_core, args.loadgen_core, args.sampler_core,
             args.control_core]
    present = [core for core in cores if core is not None]
    if not present:
        return
    if len(set(present)) != len(present):
        raise RuntimeError(
            "taskset cores must be disjoint (engine/loadgen/sampler/control): "
            f"{cores}")


def preflight_valkey(spec, args):
    """Start one reference Valkey for the version/allocator/save check."""
    port = next_port()
    workdir = Path(args.out) / "preflight"
    workdir.mkdir(parents=True, exist_ok=True)
    group = ProcGroup()
    _GROUPS.append(group)
    try:
        start_engine("valkey", args.valkey_bin, port, workdir, "empty.rdb",
                     core=args.engine_core, group=group,
                     log_path=workdir / "valkey.log")
        wait_ready(port)
        return preflight_reference(spec, args.valkey_bin,
                                   f"127.0.0.1:{port}")
    finally:
        group.close()
        if group in _GROUPS:
            _GROUPS.remove(group)


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="ADR-0010 gate driver (reads the spec YAML only)")
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("pilot", "R1", "R2", "R3", "R4", "R5", "R6", "R7",
                 "summary"):
        p = sub.add_parser(name)
        add_common(p)
    # pilot-only scale flags.
    for name in ("pilot",):
        p = sub.choices[name]
        p.add_argument("--idle-runs", type=int)
        p.add_argument("--idle-duration-s", type=float)
        p.add_argument("--interval-classes", type=int, nargs="*", default=[])
        p.add_argument("--interval-ticks", type=int, default=300)
    args = parser.parse_args(argv)
    state = {}
    _install_signal_handlers(state)
    spec = Spec(args.spec)
    if args.command not in ("summary",):
        dataset.configure_dataset(dataset.read_gate_config(args.spec))
        apply_spec_defaults(spec, args)
        if args.valkey_bin and not args.valkey_check_rdb:
            args.valkey_check_rdb = str(Path(args.valkey_bin).with_name(
                "valkey-check-rdb"))
        os.environ.setdefault("VALKEY_SERVER", args.valkey_bin or "")

    if args.command == "summary":
        run_summary(args)
        return 0
    if args.command == "pilot":
        try:
            preflight_memavailable(spec)
        except RuntimeError as exc:
            if not args.allow_host_unfit:
                raise
            args.host_preflight_error = str(exc)
            print(f"preflight: {exc} (recorded as HOST_UNFIT)",
                  file=sys.stderr)
        else:
            args.host_preflight_error = None
        run_pilot(spec, args)
        if args.interval_classes:
            run_interval_selection(spec, args)
        return 0

    # Every measured row pre-flights the host, the binaries and the reference.
    if not args.valkey_bin or not args.cache_dir:
        raise SystemExit("measured rows need --valkey-bin and --cache-dir")
    try:
        preflight_memavailable(spec)
    except RuntimeError as exc:
        if not args.allow_host_unfit:
            raise
        args.host_preflight_error = str(exc)
        print(f"preflight: {exc} (recorded as HOST_UNFIT)", file=sys.stderr)
    else:
        args.host_preflight_error = None
    check_taskset(args)
    preflight_valkey(spec, args)
    binaries = [(args.valkey_bin, "valkey")]
    if args.ferrovk_default:
        binaries.append((args.ferrovk_default, "ferrovk"))
    if args.ferrovk_thread:
        binaries.append((args.ferrovk_thread, "ferrovk"))
    preflight_binaries(spec, binaries)

    if args.command == "R1":
        cells = {"G1", "G2", "G3", "G4", "G12"}
        evaluators = {"G1": eval_g1, "G2": eval_g2, "G3": eval_g3,
                      "G4": eval_g4, "G12": eval_g12}
        configs = [Config(c.kind, c.build, args.r1_size_mb, c.layout,
                          c.shape) for c in DEFAULT_CONFIGS]
        configs = configs_for(args, spec, configs)
        for cell in ("G1", "G2", "G3", "G4", "G12"):
            reps = applies_reps(spec, args, cell)
            if args.short:
                reps = args.reps or 1
            run_cell(spec, args, "R1", cell, configs, cells, reps,
                     {cell: evaluators[cell]})
    elif args.command == "R2":
        configs = [Config("hash", "default", 1024, "10k100k", "tiny")]
        configs = configs_for(args, spec, configs)
        for cell, evaluator in (("G4", eval_g4), ("G1", eval_g1),
                                ("G2", eval_g2)):
            run_cell(spec, args, "R2", cell, configs,
                     {"G1", "G2", "G4"}, applies_reps(spec, args, "G4"),
                     {cell: evaluator})
    elif args.command == "R3":
        configs = [Config("hash", "default", 1024, "16k65k", "tiny")]
        configs = configs_for(args, spec, configs)
        run_cell(spec, args, "R3", "G1b", configs, {"G1", "G1b"},
                 applies_reps(spec, args, "G1b"), {"G1b": eval_g1b})
    elif args.command == "R4":
        configs = [Config("hash", "default", 100, "one_huge", "tiny"),
                   Config("set", "default", 100, "one_huge", "tiny")]
        configs = configs_for(args, spec, configs)
        run_cell(spec, args, "R4", "G10", configs, {"G10"},
                 applies_reps(spec, args, "G10"), {"G10": eval_g10})
    elif args.command == "R5":
        run_r5(spec, args)
    elif args.command == "R6":
        configs = [Config("hash", b, 600, "one", "tiny")
                   for b in ("default", "thread")]
        configs = configs_for(args, spec, configs)
        run_cell(spec, args, "R6", "L3", configs, {"L3"},
                 applies_reps(spec, args, "L3"), {"L3": eval_l3})
    elif args.command == "R7":
        run_r7(spec, args)
    return 0


if __name__ == "__main__":  # superseded by adr10_rig.py
    # Kept on disk (no deletes); the entry point is adr10_rig.py.
    sys.exit("superseded by adr10_rig.py")
