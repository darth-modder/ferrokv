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

`--rederive` verifies the pinned evidence file's sha256 against the record's
`*_sha256` first, then compares the derivation with the record and exits 1 on
the first mismatch; without it the adapter prints its derivation.  A missing,
truncated or sha-mismatched evidence file is an `AdapterError` (rc 2).
Standard library only.
"""
import argparse
import csv
import hashlib
import json
import math
import os
import statistics
import sys
import time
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
    try:
        with open(path, newline="", encoding="utf-8") as fh:
            reader = csv.DictReader(fh)
            if reader.fieldnames is None:
                raise AdapterError(f"{path}: empty CSV")
            return list(reader)
    except OSError as exc:
        raise AdapterError(f"{path}: cannot read evidence: {exc}")


def sha256_file(path):
    digest = hashlib.sha256()
    try:
        with open(path, "rb") as fh:
            for chunk in iter(lambda: fh.read(1 << 20), b""):
                digest.update(chunk)
    except OSError as exc:
        raise AdapterError(f"{path}: cannot hash evidence: {exc}")
    return digest.hexdigest()


def verify_evidence_sha(path, expected):
    actual = sha256_file(path)
    if actual != expected:
        raise AdapterError(
            f"{path}: evidence sha256 {actual} does not match the record's "
            f"{expected}")


def _is_probe(row):
    """A marked pre-grid probe row (v8.5 `info_rtt_probe`)."""
    return row.get("probe") == "1"


def _timed_rows(rows):
    """(grid_ns, row, missed) for every grid row, sorted by grid time.

    Marked pre-grid probe rows are skipped: they are idle RTT samples, not
    grid ticks.  Measured rows carry `tick_monotonic_ns`, the point the
    sampler takes immediately before the parent read.  A missed row carries
    only the grid's own `grid_monotonic_ns` (`start + grid * interval` on
    CLOCK_MONOTONIC, the same clock as `tick_ns`), so no `elapsed_ms`
    reconstruction is used.
    """
    timed = []
    for row in rows:
        if _is_probe(row):
            continue
        missed = _text(row, "tick_missed") == "1"
        if missed:
            grid = _text(row, "grid_monotonic_ns")
            if grid is None or grid == "":
                raise AdapterError(
                    "missed row has no grid_monotonic_ns to anchor the grid")
            text = grid
        else:
            text = _text(row, "tick_monotonic_ns")
        try:
            tick = int(text)
        except (TypeError, ValueError):
            raise AdapterError(
                f"row has a non-integer grid instant: {text!r}")
        timed.append((tick, row, missed))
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
        in_window = [item for item in timed if start <= item[0] <= end]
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
            if previous_pd is not None and start <= tick <= end:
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


def info_rtt_stats(record, rows):
    """The v8.5 RTT rows: idle median plus the in-window p99/max.

    Probe rows are the marked pre-grid samples; the idle value is their
    median.  The in-window per-tick RTT (report-only) is summarised over the
    measured grid rows inside the rep window.  There is deliberately no
    `info_rtt_p50_ms` key (A1-N1): p50 stays in the CSV and sampler summary.
    """
    probe = [_need_float(row, "info_rtt_ms") for row in rows
             if _is_probe(row)]
    if not probe:
        raise AdapterError("no marked probe rows in the memory CSV")
    window = _need(record, "void", "rep_window")
    start = int(_need(window, "start_ns"))
    end = int(_need(window, "end_ns"))
    rtts = []
    for tick, row, missed in _timed_rows(rows):
        if not missed and start <= tick <= end:
            rtts.append(_need_float(row, "info_rtt_ms"))
    stats = _span_stats(rtts)
    return {"info_rtt_idle_ms": statistics.median(probe),
            "info_rtt_p99_ms": stats["p99"],
            "info_rtt_max_ms": stats["max"]}


def rederive_memory(record, rows):
    computed = memory_windows(record, rows)
    stored = _need(record, "memory", "phases")
    problems = []
    for name, entry in computed.items():
        if name not in stored:
            problems.append(f"memory.phases.{name}: missing from record")
            continue
        _compare(f"memory.phases.{name}", entry, stored[name], problems)
    _compare("memory", info_rtt_stats(record, rows),
             _need(record, "memory"), problems)
    return problems


# ---------------------------------------------------------------------------
# Valkey pair window end: first in_progress=0 plus the extra ticks
# ---------------------------------------------------------------------------
def valkey_windows(record, rows, extra_ticks):
    """The Valkey drain end from the save poller's `first0_ns`.

    The frozen table derives `phases[*].drain_end_ns =
    save.first0_ns + valkey_window_extra_ticks * grid` (the 10 ms save
    poller), not from a sampler tick.  `rows` is the pinned memory CSV; its
    sha is verified by the CLI, but the window itself comes from the record's
    save phase exactly as the table does it.
    """
    if _need(record, "id", "engine") != "valkey":
        raise AdapterError("the Valkey adapter needs a valkey record")
    grid_ms = _need_float(record["memory"], "grid_ms")
    interval_ns = int(round(grid_ms * 1e6))
    result = {}
    for phase in _need(record, "phases"):
        first0 = int(_need(phase, "save", "first0_ns"))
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
    inside = [item for item in measured if start <= item[0] <= end]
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
        "pid": _need(row, "pid"),
        "starttime": _need(row, "starttime"),
        "ppid": row["ppid"] if "ppid" in row else None,
        "num_threads": _need(row, "num_threads"),
        "gap_s": gap_s,
    }


def bracket_result(report):
    if not isinstance(report, dict):
        raise AdapterError("bracket result is not a JSON object")
    return {
        "start_ns": _need(report, "start_time_ns"),
        "end_ns": _need(report, "end_time_ns"),
        "outcome": _need(report, "outcome"),
        "other_pct_of_core": _need(report, "other_pct_of_core"),
        "unseen_bound_pct_of_core": _need(report,
                                          "unseen_bound_pct_of_core"),
        "inconclusive": _need(report, "inconclusive"),
        "U": [_identity(row) for row in _need(report,
                                              "uncovered_identities")],
        "H": [_identity(row) for row in _need(report, "head_set")],
        "kthread_pct_of_core": _need(report, "kthread_pct_of_core"),
        "irq_pct_of_core": _need(report, "irq_pct_of_core"),
        "softirq_pct_of_core": _need(report, "softirq_pct_of_core"),
        "steal_pct_of_core": _need(report, "steal_pct_of_core"),
    }


def rederive_bracket(record, report):
    computed = bracket_result(report)
    stored = _need(record, "void", "bracket")
    problems = []
    _compare("void.bracket", computed, stored, problems)
    return problems


def bracket_argv(sampler_path, roots, rig_pid, ready_file, stop_file,
                 spec, spec_sha256, bracket_seconds=None,
                 inconclusive_prior=0, series_out=None):
    argv = [sys.executable, "-I", str(sampler_path), "--void-bracket",
            "--spec", str(spec), "--spec-sha256", spec_sha256,
            "--rig-pid", str(rig_pid), "--ready-file", str(ready_file),
            "--stop-file", str(stop_file)]
    if series_out is not None:
        argv.extend(["--series-out", str(series_out)])
    for root in roots:
        argv.extend(["--root", str(root)])
    if bracket_seconds is not None:
        argv.extend(["--bracket-seconds", str(bracket_seconds)])
    if inconclusive_prior:
        argv.extend(["--inconclusive-prior", str(inconclusive_prior)])
    return argv


class BracketRunError(AdapterError):
    """The supervised bracket failed before producing a usable result."""


class BracketRunner:
    """Spawn and drain the void bracket through `adr10_proc.ProcSupervisor`.

    The bracket runs on the sampler core (C8: `requested[bracket] ==
    requested[sampler]`), so its affinity is checked by read-back after the
    shim registers the process, and `--series-out` is always passed (the
    per-PID series is `host_load_sample` evidence).
    """

    def __init__(self, supervisor, *, sampler_path, roots, rig_pid,
                 ready_file, stop_file, spec, spec_sha256, series_out,
                 affinity, bracket_seconds=None, inconclusive_prior=0,
                 log_path=None):
        self.supervisor = supervisor
        self.sampler_path = sampler_path
        self.roots = list(roots)
        self.rig_pid = rig_pid
        self.ready_file = Path(ready_file)
        self.stop_file = Path(stop_file)
        self.spec = spec
        self.spec_sha256 = spec_sha256
        self.series_out = Path(series_out)
        self.affinity = set(affinity)
        if not self.affinity:
            raise AdapterError("the bracket affinity is empty")
        self.bracket_seconds = bracket_seconds
        self.inconclusive_prior = inconclusive_prior
        self.log_path = Path(log_path) if log_path is not None else \
            self.series_out.with_suffix(".log")
        self.child = None
        self.observed_affinity = None

    def argv(self):
        return bracket_argv(
            self.sampler_path, self.roots, self.rig_pid, self.ready_file,
            self.stop_file, self.spec, self.spec_sha256,
            bracket_seconds=self.bracket_seconds,
            inconclusive_prior=self.inconclusive_prior,
            series_out=self.series_out)

    def start(self, timeout=30.0):
        self.child = self.supervisor.spawn(
            "bracket", self.argv(), affinity=self.affinity,
            log_path=self.log_path)
        deadline = time.monotonic() + timeout
        try:
            while not self.ready_file.exists():
                if not self.child.alive():
                    raise BracketRunError(
                        "the bracket exited before writing its ready file")
                if time.monotonic() >= deadline:
                    raise BracketRunError(
                        "timed out waiting for the bracket ready file")
                time.sleep(0.01)
            try:
                self.observed_affinity = set(
                    os.sched_getaffinity(self.child.pid))
            except OSError as exc:
                raise BracketRunError(
                    f"cannot read back the bracket affinity: {exc}")
            if self.observed_affinity != self.affinity:
                raise BracketRunError(
                    f"bracket affinity {sorted(self.observed_affinity)} != "
                    f"requested {sorted(self.affinity)}")
        except BaseException:
            self.child.kill()
            raise
        return self.child

    def stop(self, timeout=None):
        if self.child is None:
            raise BracketRunError("the bracket was not started")
        self.stop_file.write_text("stop\n")
        return self.wait(timeout=timeout)

    def wait(self, timeout=None):
        if self.child is None:
            raise BracketRunError("the bracket was not started")
        try:
            rc = self.child.wait(timeout=timeout)
        except Exception as exc:  # subprocess.TimeoutExpired and OSError
            raise BracketRunError(f"waiting for the bracket failed: {exc}")
        if rc != 0:
            raise BracketRunError(f"the bracket exited rc={rc}")
        try:
            text = self.log_path.read_text(errors="replace")
        except OSError as exc:
            raise AdapterError(f"{self.log_path}: cannot read bracket log: "
                               f"{exc}")
        return parse_bracket_stdout(text)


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
def _load_spec(args, record=None):
    if not args.spec or not args.spec_sha256:
        raise AdapterError("--spec and --spec-sha256 are required here")
    if record is not None:
        try:
            pinned = _need(record, "prov", "spec_sha256")
        except AdapterError:
            pinned = None
        if pinned is not None and pinned != args.spec_sha256:
            raise AdapterError(
                f"--spec-sha256 {args.spec_sha256} is not the record's "
                f"prov.spec_sha256 {pinned}")
    try:
        return adr10_spec.load(args.spec, args.spec_sha256)
    except adr10_spec.SpecError as exc:
        raise AdapterError(str(exc))


def _load_json(path, label):
    try:
        with open(path, encoding="utf-8") as fh:
            return json.load(fh)
    except OSError as exc:
        raise AdapterError(f"{label} {path}: cannot read evidence: {exc}")
    except json.JSONDecodeError as exc:
        raise AdapterError(f"{label} {path}: invalid JSON: {exc}")


def run(args):
    record = _load_json(args.record, "record")
    if args.adapter == "bracket":
        if not args.json:
            raise AdapterError("--json is required for the bracket adapter")
        verify_evidence_sha(args.json, _need(record, "void", "bracket",
                                             "sha256"))
        report = _load_json(args.json, "bracket result")
        computed = bracket_result(report)
        problems = rederive_bracket(record, report) if args.rederive else []
    else:
        if not args.csv:
            raise AdapterError("--csv is required for this adapter")
        if args.adapter == "control":
            expected = _need(record, "void", "control", "sha256")
        else:
            expected = _need(record, "memory", "csv_sha256")
        verify_evidence_sha(args.csv, expected)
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
            extra = int(_load_spec(args, record).raw(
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
