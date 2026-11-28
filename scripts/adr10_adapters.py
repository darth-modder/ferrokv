#!/usr/bin/env python3
"""ADR-0010 (c) step 4e-2a r7: A_file adapters.

Each adapter re-derives a group of `A_file` rows of `rig/r2b/field-table.md`
from the pinned evidence file, so the record's stored values are checkable:

  memory   sampler CSV -> per-phase memory windows (§1.2F; design §2.3)
  valkey   sampler CSV -> the Valkey window end, first rdb_bgsave_in_progress
           = 0 plus `common.reference.valkey_window_extra_ticks` ticks (§2.2a)
  g4       sampler CSV -> G4 baseline, RSS peak and no-save drift (phase A)
  control  control CSV -> the gaps intersecting `void.rep_window`
  bracket  bracket result JSON -> the `void.bracket` rows

`--rederive` compares the derivation with the record and exits 1 on the first
mismatch; without it the adapter prints its derivation.  Standard library only.
"""
import argparse
import csv
import json
import math
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import adr10_spec  # noqa: E402


class AdapterError(Exception):
    pass


# ---------------------------------------------------------------------------
# Strict helpers (no .get(k, default) on evidence)
# ---------------------------------------------------------------------------
def _need(obj, *keys):
    current = obj
    prefix = []
    for key in keys:
        prefix.append(str(key))
        if not isinstance(current, dict) or key not in current:
            raise AdapterError("missing " + ".".join(prefix))
        current = current[key]
    return current


def _text(row, key):
    if key not in row:
        raise AdapterError(f"column {key} is missing")
    value = row[key]
    return value


def _opt_float(row, key):
    value = _text(row, key)
    if value is None or value == "":
        return None
    try:
        return float(value)
    except ValueError:
        raise AdapterError(f"column {key}: not a number: {value!r}")


def _need_float(row, key):
    value = _opt_float(row, key)
    if value is None:
        raise AdapterError(f"column {key} is empty")
    return value


def _need_int(row, key):
    value = _text(row, key)
    if value is None or value == "":
        raise AdapterError(f"column {key} is empty")
    try:
        return int(value)
    except ValueError:
        raise AdapterError(f"column {key}: not an integer: {value!r}")


def read_csv(path):
    with open(path, newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        if reader.fieldnames is None:
            raise AdapterError(f"{path}: empty CSV")
        return list(reader)


def _origin_ns(rows):
    for row in rows:
        if _text(row, "tick_monotonic_ns"):
            return (int(_text(row, "tick_monotonic_ns"))
                    - int(round(_need_float(row, "elapsed_ms") * 1e6)))
    raise AdapterError("sampler CSV has no measured tick to anchor the grid")


def _timed_rows(rows):
    """(grid_ns, row, missed) for every row, sorted by grid time.

    Measured rows carry `tick_monotonic_ns`; a missed row carries only the
    grid's `elapsed_ms`, so its absolute time is reconstructed from the
    CSV's own origin.
    """
    origin = _origin_ns(rows)
    timed = []
    for row in rows:
        if _text(row, "tick_monotonic_ns"):
            tick = int(_text(row, "tick_monotonic_ns"))
        else:
            tick = origin + int(round(_need_float(row, "elapsed_ms") * 1e6))
        timed.append((tick, row, _text(row, "tick_missed") == "1"))
    timed.sort(key=lambda item: item[0])
    return timed


def _percentile(ordered, pct):
    if not ordered:
        return 0.0
    rank = max(1, (int(pct * len(ordered)) + 99) // 100)
    return ordered[min(rank, len(ordered)) - 1]


def _span_stats(spans):
    ordered = sorted(spans)
    return {"p50": _percentile(ordered, 50), "p99": _percentile(ordered, 99),
            "max": ordered[-1] if ordered else 0.0}


def _rss(row):
    value = _opt_float(row, "engine_rss_bytes")
    if value is None:
        raise AdapterError("engine_rss_bytes is empty on a measured tick")
    return int(value)


def _pair(row):
    value = _opt_float(row, "pair_bytes")
    if value is None:
        raise AdapterError("pair_bytes is empty on a measured tick")
    return int(value)


def _private_dirty(row):
    value = _opt_float(row, "fork_child_private_dirty_bytes")
    return 0 if value is None else int(value)


def _phase_by_name(record, name):
    for phase in _need(record, "phases"):
        if phase.get("name") == name:
            return phase
    raise AdapterError(f"no phase named {name!r}")


# ---------------------------------------------------------------------------
# Sampler CSV -> per-phase memory windows (§1.2F)
# ---------------------------------------------------------------------------
def memory_windows(record, rows):
    engine = _need(record, "id", "engine")
    grid_ms = _need_float(record["memory"], "grid_ms")
    interval_ns = int(round(grid_ms * 1e6))
    timed = _timed_rows(rows)
    measured_all = [item for item in timed if not item[2]]
    result = {}
    for name in _need(record, "memory", "phases"):
        phase = _phase_by_name(record, name)
        start = int(_need(phase, "bgsave", "send_ns"))
        end = int(_need(phase, "drain_end_ns"))
        in_window = [item for item in timed if start <= item[0] < end]
        measured = [item for item in in_window if not item[2]]
        if not in_window:
            raise AdapterError(f"{name}: no sampler tick in the window")
        ticks = len(in_window)
        skewed = sum(1 for item in measured
                     if _text(item[1], "tick_skewed") == "1")
        missed = sum(1 for item in in_window if item[2])
        spans = [_need_float(item[1], "tick_span_ms") for item in measured]
        stats = _span_stats(spans)
        bound = 0.0
        previous_pd = None
        for tick, row, was_missed in measured_all:
            pd = _private_dirty(row)
            if previous_pd is not None and start <= tick < end:
                growth = max(0, pd - previous_pd)
                bound = max(bound, _need_float(row, "tick_span_ms")
                            / grid_ms * growth)
            previous_pd = pd
        before = [item for item in measured_all if item[0] < start]
        if not before:
            raise AdapterError(f"{name}: no tick before the window start")
        rss_baseline = _rss(before[-1][1])
        window_measured = [item for item in measured]
        if not window_measured:
            raise AdapterError(f"{name}: no measured tick in the window")
        rss_peak = max(_rss(item[1]) for item in window_measured)
        pair_peak = max(_pair(item[1]) for item in window_measured)
        entry = {
            "window": {"start_ns": start, "end_ns": end},
            "ticks": ticks,
            "skewed": skewed,
            "missed": missed,
            "skewed_or_missed_pct": 100.0 * (skewed + missed) / ticks,
            "span_p50_ms": stats["p50"],
            "span_p99_ms": stats["p99"],
            "span_max_ms": stats["max"],
            "skew_error_bound_bytes": bound,
            "rss_baseline_bytes": rss_baseline,
            "rss_peak_bytes": rss_peak,
            "pair_peak_bytes": pair_peak,
            "pd_decrease_ticks": sum(
                1 for prev, cur in zip(window_measured, window_measured[1:])
                if _private_dirty(cur[1]) < _private_dirty(prev[1])),
            "children_seen": sum(
                1 for item in window_measured
                if _text(item[1], "fork_child_pids")),
        }
        if "loadgen" in phase:
            duration = int(_need(phase, "nosave_duration_ns"))
            nosave = [item for item in measured_all
                      if start - duration <= item[0] < start]
            if not nosave:
                raise AdapterError(f"{name}: no no-save tick before the send")
            first = _rss(nosave[0][1])
            last = _rss(nosave[-1][1])
            entry["nosave_first_rss_bytes"] = first
            entry["nosave_last_rss_bytes"] = last
            entry["nosave_drift_bytes"] = max(0, last - first)
        if engine == "valkey":
            miss_bound = 0
            for prev, cur in zip(window_measured, window_measured[1:]):
                miss_bound = max(miss_bound,
                                 max(0, _pair(cur[1]) - _pair(prev[1])))
            entry["valkey_sampling_miss_bound_bytes"] = miss_bound
        result[name] = entry
    return result


def rederive_memory(record, rows):
    computed = memory_windows(record, rows)
    stored = _need(record, "memory", "phases")
    problems = []
    for name, entry in computed.items():
        if name not in stored:
            problems.append(f"memory.phases.{name}: missing from record")
            continue
        _compare(f"memory.phases.{name}", entry, stored[name], problems)
    return problems


# ---------------------------------------------------------------------------
# Valkey pair window end: first in_progress=0 plus the extra ticks
# ---------------------------------------------------------------------------
def valkey_windows(record, rows, extra_ticks):
    if _need(record, "id", "engine") != "valkey":
        raise AdapterError("the Valkey adapter needs a valkey record")
    grid_ms = _need_float(record["memory"], "grid_ms")
    interval_ns = int(round(grid_ms * 1e6))
    timed = _timed_rows(rows)
    result = {}
    for phase in _need(record, "phases"):
        start = int(_need(phase, "bgsave", "send_ns"))
        first0 = None
        for tick, row, missed in timed:
            if missed or tick < start:
                continue
            if _text(row, "rdb_bgsave_in_progress") == "0":
                first0 = tick
                break
        if first0 is None:
            raise AdapterError(f"{phase.get('name')}: no in_progress=0 tick")
        result[phase["name"]] = {
            "drain_end_ns": first0 + int(extra_ticks) * interval_ns}
    return result


def rederive_valkey(record, rows, extra_ticks):
    computed = valkey_windows(record, rows, extra_ticks)
    memory = _need(record, "memory", "phases")
    problems = []
    for phase in _need(record, "phases"):
        name = phase["name"]
        want = int(_need(phase, "drain_end_ns"))
        got = computed[name]["drain_end_ns"]
        if got != want:
            problems.append(
                f"phases[{name}].drain_end_ns: record={want} rederived={got}")
        if name in memory:
            window_end = _need(memory[name], "window", "end_ns")
            if window_end != got:
                problems.append(
                    f"memory.phases.{name}.window.end_ns: "
                    f"record={window_end} rederived={got}")
    return problems


# ---------------------------------------------------------------------------
# G4 baseline (phase A) and the no-save drift window
# ---------------------------------------------------------------------------
def g4_baseline_drift(record, rows):
    phase = _phase_by_name(record, "A")
    start = int(_need(phase, "bgsave", "send_ns"))
    end = int(_need(phase, "drain_end_ns"))
    duration = int(_need(phase, "nosave_duration_ns"))
    measured = [item for item in _timed_rows(rows) if not item[2]]
    before = [item for item in measured if item[0] < start]
    if not before:
        raise AdapterError("G4: no tick before the phase-A send")
    inside = [item for item in measured if start <= item[0] < end]
    if not inside:
        raise AdapterError("G4: no tick in the phase-A window")
    nosave = [item for item in measured if start - duration <= item[0] < start]
    if not nosave:
        raise AdapterError("G4: no tick in the no-save drift window")
    first = _rss(nosave[0][1])
    last = _rss(nosave[-1][1])
    return {
        "rss_baseline_bytes": _rss(before[-1][1]),
        "rss_peak_bytes": max(_rss(item[1]) for item in inside),
        "nosave_first_rss_bytes": first,
        "nosave_last_rss_bytes": last,
        "nosave_drift_bytes": max(0, last - first),
    }


def rederive_g4(record, rows):
    computed = g4_baseline_drift(record, rows)
    stored = _need(record, "memory", "phases", "A")
    problems = []
    _compare("memory.phases.A", computed, stored, problems)
    return problems


# ---------------------------------------------------------------------------
# Control CSV -> gaps intersecting the rep window
# ---------------------------------------------------------------------------
def control_gaps(record, rows):
    window = _need(record, "void", "rep_window")
    start = int(_need(window, "start_ns"))
    end = int(_need(window, "end_ns"))
    gaps = []
    for row in rows:
        gap_start = _need_int(row, "gap_start_ns")
        gap_end = _need_int(row, "gap_end_ns")
        if gap_start < gap_end and gap_start < end and gap_end > start:
            gaps.append({"start_ns": gap_start, "end_ns": gap_end,
                         "gap_ms": (gap_end - gap_start) / 1e6})
    gaps.sort(key=lambda item: item["start_ns"])
    return {"gaps_in_rep_window": gaps,
            "max_gap_ms": max((gap["gap_ms"] for gap in gaps), default=0.0)}


def rederive_control(record, rows):
    computed = control_gaps(record, rows)
    stored = _need(record, "void", "control")
    problems = []
    _compare("void.control", computed, stored, problems)
    return problems


# ---------------------------------------------------------------------------
# Bracket result JSON -> the void.bracket rows
# ---------------------------------------------------------------------------
def _identity(row):
    if "gap_s" in row:
        gap_s = row["gap_s"]
    elif "head_gap_s" in row:
        gap_s = row["head_gap_s"]
    else:
        raise AdapterError("identity has no gap_s")
    return {
        "pid": row["pid"],
        "starttime": row["starttime"],
        "ppid": row["ppid"] if "ppid" in row else None,
        "num_threads": row["num_threads"],
        "gap_s": gap_s,
    }


def bracket_result(report):
    return {
        "start_ns": report["start_time_ns"],
        "end_ns": report["end_time_ns"],
        "outcome": report["outcome"],
        "other_pct_of_core": report["other_pct_of_core"],
        "unseen_bound_pct_of_core": report["unseen_bound_pct_of_core"],
        "inconclusive": report["inconclusive"],
        "U": [_identity(row) for row in report["uncovered_identities"]],
        "H": [_identity(row) for row in report["head_set"]],
        "kthread_pct_of_core": report["kthread_pct_of_core"],
        "irq_pct_of_core": report["irq_pct_of_core"],
        "softirq_pct_of_core": report["softirq_pct_of_core"],
        "steal_pct_of_core": report["steal_pct_of_core"],
    }


def rederive_bracket(record, report):
    computed = bracket_result(report)
    stored = _need(record, "void", "bracket")
    problems = []
    _compare("void.bracket", computed, stored, problems)
    return problems


def bracket_argv(sampler_path, roots, rig_pid, ready_file, stop_file,
                 spec, spec_sha256, bracket_seconds=None,
                 inconclusive_prior=0):
    argv = [sys.executable, "-I", str(sampler_path), "--void-bracket",
            "--spec", str(spec), "--spec-sha256", spec_sha256,
            "--rig-pid", str(rig_pid), "--ready-file", str(ready_file),
            "--stop-file", str(stop_file)]
    for root in roots:
        argv.extend(["--root", str(root)])
    if bracket_seconds is not None:
        argv.extend(["--bracket-seconds", str(bracket_seconds)])
    if inconclusive_prior:
        argv.extend(["--inconclusive-prior", str(inconclusive_prior)])
    return argv


def parse_bracket_stdout(text):
    index = text.find("{")
    if index < 0:
        raise AdapterError("bracket stdout carries no JSON result")
    try:
        return json.loads(text[index:])
    except json.JSONDecodeError as exc:
        raise AdapterError(f"bracket JSON is not parseable: {exc}")


# ---------------------------------------------------------------------------
# Comparison
# ---------------------------------------------------------------------------
def _equal(got, want):
    if isinstance(got, bool) or isinstance(want, bool):
        return type(got) is type(want) and got == want
    if isinstance(got, (int, float)) and isinstance(want, (int, float)):
        if type(got) is int and type(want) is int:
            return got == want
        return math.isclose(got, want, rel_tol=1e-9, abs_tol=1e-9)
    return got == want


def _compare(prefix, got, want, problems):
    if isinstance(got, dict):
        if not isinstance(want, dict):
            problems.append(f"{prefix}: record is not an object")
            return
        for key, value in got.items():
            if key not in want:
                problems.append(f"{prefix}.{key}: missing from record")
            else:
                _compare(f"{prefix}.{key}", value, want[key], problems)
        return
    if isinstance(got, list):
        if not isinstance(want, list) or len(got) != len(want):
            problems.append(f"{prefix}: list length differs from the record")
            return
        for index, (g_item, w_item) in enumerate(zip(got, want)):
            _compare(f"{prefix}[{index}]", g_item, w_item, problems)
        return
    if not _equal(got, want):
        problems.append(f"{prefix}: record={want!r} rederived={got!r}")


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------
def _load_spec(args):
    if not args.spec or not args.spec_sha256:
        raise AdapterError("--spec and --spec-sha256 are required here")
    try:
        return adr10_spec.load(args.spec, args.spec_sha256)
    except adr10_spec.SpecError as exc:
        raise AdapterError(str(exc))


def run(args):
    with open(args.record, encoding="utf-8") as fh:
        record = json.load(fh)
    if args.adapter == "bracket":
        if not args.json:
            raise AdapterError("--json is required for the bracket adapter")
        with open(args.json, encoding="utf-8") as fh:
            report = json.load(fh)
        computed = bracket_result(report)
        problems = rederive_bracket(record, report) if args.rederive else []
    else:
        if not args.csv:
            raise AdapterError("--csv is required for this adapter")
        rows = read_csv(args.csv)
        if args.adapter == "memory":
            computed = memory_windows(record, rows)
            problems = rederive_memory(record, rows) if args.rederive else []
        elif args.adapter == "g4":
            computed = g4_baseline_drift(record, rows)
            problems = rederive_g4(record, rows) if args.rederive else []
        elif args.adapter == "control":
            computed = control_gaps(record, rows)
            problems = rederive_control(record, rows) if args.rederive else []
        elif args.adapter == "valkey":
            extra = int(_load_spec(args).raw(
                "common.reference.valkey_window_extra_ticks"))
            computed = valkey_windows(record, rows, extra)
            problems = (rederive_valkey(record, rows, extra)
                        if args.rederive else [])
        else:  # pragma: no cover - argparse constrains the set
            raise AdapterError(f"unknown adapter {args.adapter!r}")
    if args.rederive:
        print(json.dumps({"adapter": args.adapter, "ok": not problems,
                          "mismatches": problems}, indent=2))
        return 0 if not problems else 1
    print(json.dumps({"adapter": args.adapter, "rederived": computed},
                     indent=2))
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="ADR-0010 A_file adapters and --rederive")
    parser.add_argument("--adapter", required=True,
                        choices=["memory", "valkey", "g4", "control",
                                 "bracket"])
    parser.add_argument("--record", required=True,
                        help="the adr10.rep/v1 JSON record")
    parser.add_argument("--csv", help="the pinned sampler or control CSV")
    parser.add_argument("--json", help="the pinned bracket result JSON")
    parser.add_argument("--spec")
    parser.add_argument("--spec-sha256")
    parser.add_argument("--rederive", action="store_true",
                        help="compare the derivation with the record")
    args = parser.parse_args(argv)
    try:
        return run(args)
    except AdapterError as exc:
        print(json.dumps({"ok": False, "error": str(exc)}, indent=2))
        return 2


if __name__ == "__main__":
    sys.exit(main())
