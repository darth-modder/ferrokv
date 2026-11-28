#!/usr/bin/env python3
"""ADR-0010 (c) step 4e: sampler, pair memory and void CPU evidence.

Three modes share the same process/proc readers:

  * **sample** (default): a fixed 100 ms CLOCK_MONOTONIC grid of every INFO key
    whose name starts with `snapshot_`, `eventloop_` or `db_` (plus an explicit
    required list), `/proc/<pid>/status` VmRSS, and `Private_Dirty` +
    `Private_Clean` for every live child found through
    `/proc/<pid>/task/*/children`. Within a tick the live children are read
    first (one `smaps_rollup` read each), the parent's VmRSS last, and `t_tick`
    is taken immediately before the parent read; `span_ms` runs from before the
    first child read. A tick whose reads are not finished at the next grid is
    `missed` (no reads) and counted with the skewed ticks. Each row carries the
    tick timestamp, span, `skewed`/`missed` flags, `pair_bytes` and the running
    peak of the sum (gate-spec §2.2a, `common.memory_sampler`). The summary
    reports span p50/p99/max, missed/skewed counts, `pd_decrease_ticks` and
    `skew_error_bound_bytes` against max(16 MiB, 1% S).
  * **--void-bracket**: two cumulative snapshots (`/proc/stat` plus
    `/proc/<pid>/stat` for every PID) with a 250 ms per-PID series between
    them; identities are `(pid, starttime)`, the allowlist is the transitive
    ppid tree of the pre-registered roots (plus the rig's own CPU), and the
    share is the exact `own(x) + max(0, reap(x))` sum over foreign identities.
    A bracket whose root is missing or a zombie at the end snapshot is refused
    (a distinct error, never a void): the rig must snapshot before it reaps a
    root. Negative reap or an uncovered exited foreign identity makes the
    bracket inconclusive (void above 5%, else invalid and re-run; a third
    inconclusive rep marks the host unfit). The rig may end the bracket early
    with `--stop-file` or `SIGUSR1`.
  * **--idle-calibration**: the `void.idle_calibration` mode (runs, duration,
    median, records and host-fit check).

All thresholds and cadences are read from the pre-registered gate-spec YAML
block; a missing required key is an error. Standard library only; run with
`python3 -I` (PyYAML is used when present, with a strict fallback parser).
"""
import argparse
import csv
import json
import os
import re
import signal
import socket
import statistics
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import adr10_spec  # noqa: E402

_STOP = False
INFO_NAME = re.compile(
    r"(?<![A-Za-z0-9_])((?:snapshot|eventloop|db)_[A-Za-z0-9_]+)"
)
PREFIXES = ("snapshot_", "eventloop_", "db_")
KTHREAD_FLAG = 0x00200000
ZOMBIE_STATES = ("Z", "X", "x")

COMMON_REQUIRED = [
    "rdb_bgsave_in_progress",
    "rdb_last_bgsave_status",
    "used_memory",
    "current_cow_size",
]
L_CELL_REQUIRED = [
    "cmdstat_keys",
]
FERROVK_REQUIRED = [
    "snapshot_clone_bytes",
    "snapshot_clone_pin_bytes",
    "snapshot_retired_peak_bytes",
    "snapshot_clones_open",
    "snapshot_l1_stalls",
    "snapshot_l1_stall_max_us",
    "snapshot_last_attach_us",
    "snapshot_last_clones_attached",
    "snapshot_hard_expand_kills",
    "snapshot_hard_expand_kill_fill_pct",
    "snapshot_eventloop_iter_max_us",
    "snapshot_eventloop_iters_over_10ms",
    "snapshot_iter_median_us",
    "snapshot_pump_call_max_us",
    "snapshot_copy_step_max_us",
    "snapshot_clone_done_us",
    "snapshot_pump_us_at_clone_done",
    "snapshot_traversal_done_us",
    "snapshot_traversal_us",
    "snapshot_pump_calls",
    "snapshot_pump_ahead_gated",
    "snapshot_pump_wait_calls",
]


def _stop(_signum, _frame):
    global _STOP
    _STOP = True


_SPEC_SHA256 = None
_SPEC_DOCS = {}
_SPEC_MODELS = {}


def gate_spec(path, sha256=None):
    """The pinned `adr10_spec.Spec` (canonical `num()` accessors)."""
    pin = sha256 if sha256 is not None else _SPEC_SHA256
    if not pin:
        sys.exit("--spec-sha256 is required")
    key = (str(Path(path).resolve()), pin)
    if key in _SPEC_MODELS:
        return _SPEC_MODELS[key]
    try:
        loaded = adr10_spec.load(path, pin)
    except adr10_spec.SpecError as exc:
        sys.exit(str(exc))
    _SPEC_MODELS[key] = loaded
    return loaded


def gate_document(path, sha256=None):
    """The pinned gate document.  `--spec-sha256` must have been set first."""
    pin = sha256 if sha256 is not None else _SPEC_SHA256
    if not pin:
        sys.exit("--spec-sha256 is required")
    key = (str(Path(path).resolve()), pin)
    if key in _SPEC_DOCS:
        return _SPEC_DOCS[key]
    loaded = gate_spec(path, pin)
    _SPEC_DOCS[key] = loaded.doc
    return loaded.doc


def _mapping(node, keys, path):
    current = node
    for key in keys:
        if not isinstance(current, dict) or key not in current:
            sys.exit(f"{path}: required YAML key {'.'.join(keys)} is missing")
        current = current[key]
    if not isinstance(current, dict):
        sys.exit(f"{path}: YAML key {'.'.join(keys)} must be a mapping")
    return current


def _number(node, key, path):
    value = node.get(key)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        sys.exit(f"{path}: required numeric YAML key {key} is missing")
    return value


def _choice(node, key, choices, path):
    value = node.get(key)
    if not isinstance(value, str):
        sys.exit(f"{path}: required YAML key {key}: {'|'.join(choices)} "
                 "is missing")
    value = value.lower()
    if value not in choices:
        sys.exit(f"{path}: {key} must be one of {choices}, got {value!r}")
    return value


def _list(node, key, path):
    value = node.get(key)
    if not isinstance(value, list):
        sys.exit(f"{path}: required YAML key {key} list is missing")
    return value


def _walk_strings(node):
    if isinstance(node, str):
        yield node
    elif isinstance(node, list):
        for item in node:
            yield from _walk_strings(item)
    elif isinstance(node, dict):
        for value in node.values():
            yield from _walk_strings(value)


def spec_info_fields(path):
    doc = gate_document(path)
    names = set()
    for text in _walk_strings(doc):
        names.update(INFO_NAME.findall(text))
    if not names:
        sys.exit(f"no snapshot_*/eventloop_*/db_* names found in the YAML block of {path}")
    return sorted(names)


def _bracket_min_s(bracket, path):
    match = re.search(r"shorter than\s+([0-9]+(?:\.[0-9]+)?)\s*s", bracket)
    if not match:
        sys.exit(f"{path}: void.criteria.host_load_sample.bracket is missing "
                 "its minimum bracket")
    return float(match.group(1))


def memory_config(path):
    node = _mapping(gate_document(path), ("common", "memory_sampler"), path)
    interval_ms = _number(node, "interval_ms", path)
    skew_max_ms = _number(node, "skew_max_ms", path)
    # Canonical fraction (5 -> 0.05) from the one spec accessor.
    skew_fail_fraction = gate_spec(path).num(
        "common.memory_sampler.skew_fail_pct")
    warmup_spin_ms = _number(node, "tick_warmup_spin_ms", path)
    info_rtt_probe_samples = _number(node, "info_rtt_probe_samples", path)
    bound = node.get("skew_error_bound")
    if not isinstance(bound, str):
        sys.exit(f"{path}: common.memory_sampler.skew_error_bound is missing")
    minimum = re.search(r"([0-9][0-9,]*)\s*MiB", bound)
    percent = re.search(r"([0-9]+(?:\.[0-9]+)?)\s*%\s*of\s*S", bound)
    if not minimum or not percent:
        sys.exit(f"{path}: common.memory_sampler.skew_error_bound must name "
                 "the MiB floor and the percentage of S")
    return {
        "interval_ms": interval_ms,
        "skew_max_ms": skew_max_ms,
        "skew_fail_fraction": skew_fail_fraction,
        "tick_warmup_spin_ms": warmup_spin_ms,
        "info_rtt_probe_samples": int(info_rtt_probe_samples),
        "skew_bound_min_bytes":
            int(minimum.group(1).replace(",", "")) * 1024 * 1024,
        "skew_bound_pct_of_S": float(percent.group(1)),
    }


def void_config(path):
    node = _mapping(gate_document(path),
                    ("common", "void", "criteria", "host_load_sample"), path)
    bracket = node.get("bracket")
    if not isinstance(bracket, str):
        sys.exit(f"{path}: void.criteria.host_load_sample.bracket is missing")
    return {
        # Canonical fraction (5 -> 0.05) from the one spec accessor.
        "threshold_fraction": gate_spec(path).num(
            "common.void.criteria.host_load_sample."
            "other_process_cpu_max_pct_of_core"),
        "min_bracket_s": _bracket_min_s(bracket, path),
        "series_interval_ms": _number(node, "series_interval_ms", path),
    }


def idle_config(path):
    node = _mapping(gate_document(path),
                    ("common", "void", "idle_calibration"), path)
    return {
        "runs": _number(node, "runs", path),
        "duration_s": _number(node, "duration_s", path),
        "statistic": _choice(node, "statistic", ("median",), path),
        "records": _list(node, "records", path),
        # Canonical fraction (2 -> 0.02) from the one spec accessor.
        "host_fit_max_fraction": gate_spec(path).num(
            "common.void.idle_calibration.host_fit_max_other_pct_of_core"),
    }


def enc(*args):
    out = [b"*%d\r\n" % len(args)]
    for arg in args:
        arg = arg if isinstance(arg, bytes) else str(arg).encode()
        out.append(b"$%d\r\n%s\r\n" % (len(arg), arg))
    return b"".join(out)


class Err(bytes):
    pass


class Client:
    def __init__(self, address):
        host, port = address.rsplit(":", 1)
        self.sock = socket.create_connection((host, int(port)), timeout=5)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.reader = self.sock.makefile("rb")

    def read(self):
        line = self.reader.readline()
        if not line:
            raise RuntimeError("connection closed by server")
        line = line.rstrip(b"\r\n")
        kind, rest = line[:1], line[1:]
        if kind == b"$":
            n = int(rest)
            if n < 0:
                return None
            data = self.reader.read(n + 2)
            return data[:-2]
        if kind == b"*":
            n = int(rest)
            if n < 0:
                return None
            return [self.read() for _ in range(n)]
        if kind == b":":
            return int(rest)
        if kind == b"-":
            return Err(rest)
        return rest

    def cmd(self, *args):
        self.sock.sendall(enc(*args))
        return self.read()

    def close(self):
        try:
            self.reader.close()
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass


def parse_info(reply):
    out = {}
    if reply is None or isinstance(reply, Err):
        return out
    for line in reply.decode(errors="replace").splitlines():
        if ":" in line and not line.startswith("#"):
            key, value = line.split(":", 1)
            out[key] = value
    return out


def info_sample(client):
    """One INFO sample: `INFO persistence` then `INFO memory`, never plain.

    FerroKV's default INFO walks the whole keyspace (`info_keyspace` is O(N)),
    so a default or `everything` poll perturbs the executor it is measuring
    (Fable m2probe ruling §3, 2026-11-27).  Returns `(fields, rtt_ms)`.
    """
    started = time.monotonic_ns()
    out = parse_info(client.cmd("INFO", "persistence"))
    out.update(parse_info(client.cmd("INFO", "memory")))
    return out, (time.monotonic_ns() - started) / 1_000_000


def info_fields(client):
    return info_sample(client)[0]


def info_rtt_probe(client, samples):
    """The idle pre-grid probe: `samples` two-section samples, one RTT each."""
    return [info_sample(client) for _ in range(int(samples))]


def read_int(path, key, scale=1):
    try:
        with open(path, encoding="ascii", errors="replace") as fh:
            for line in fh:
                if line.startswith(key + ":"):
                    return int(line.split()[1]) * scale
    except (OSError, ValueError):
        return None
    return None


def proc_rss(pid):
    return read_int(f"/proc/{pid}/status", "VmRSS", 1024)


def proc_smaps(pid):
    """(Private_Dirty, Private_Clean) in bytes from one smaps_rollup read."""
    dirty = None
    clean = None
    try:
        with open(f"/proc/{pid}/smaps_rollup", encoding="ascii",
                  errors="replace") as fh:
            for line in fh:
                if line.startswith("Private_Dirty:"):
                    dirty = int(line.split()[1]) * 1024
                elif line.startswith("Private_Clean:"):
                    clean = int(line.split()[1]) * 1024
                if dirty is not None and clean is not None:
                    break
    except (OSError, ValueError):
        pass
    return dirty, clean


def proc_private_dirty(pid):
    return proc_smaps(pid)[0]


def proc_private_clean(pid):
    return proc_smaps(pid)[1]


def proc_children(pid):
    """Every direct child of any thread of `pid` (task/*/children)."""
    base = f"/proc/{pid}/task"
    children = set()
    try:
        tasks = os.listdir(base)
    except OSError:
        return []
    for task in tasks:
        try:
            with open(f"{base}/{task}/children",
                      encoding="ascii", errors="replace") as fh:
                for part in fh.read().split():
                    children.add(int(part))
        except (OSError, ValueError):
            continue
    return sorted(children)


def proc_stat_full(pid):
    """Fields from /proc/<pid>/stat: ppid, flags, CPU, starttime (field 22).

    `num_threads` is field 20 (index 17 after the leading pid/comm); the v6
    `unseen_bound` uses it per identity.
    """
    try:
        with open(f"/proc/{pid}/stat", encoding="ascii", errors="replace") as fh:
            text = fh.read()
    except OSError:
        return None
    close = text.rfind(")")
    if close < 0:
        return None
    fields = text[close + 2:].split()
    if len(fields) < 20:
        return None
    try:
        return {
            "state": fields[0],
            "ppid": int(fields[1]),
            "flags": int(fields[6]),
            "utime": int(fields[11]),
            "stime": int(fields[12]),
            "cutime": int(fields[13]),
            "cstime": int(fields[14]),
            "num_threads": int(fields[17]),
            "starttime": int(fields[19]),
        }
    except ValueError:
        return None


def boottime_ns():
    """CLOCK_BOOTTIME in ns (the v6 born-in-bracket base rule)."""
    try:
        return time.clock_gettime_ns(time.CLOCK_BOOTTIME)
    except (AttributeError, OSError):
        return None


def proc_stat_jiffies(pid):
    """utime, stime, cutime, cstime (jiffies) from /proc/<pid>/stat."""
    stat = proc_stat_full(pid)
    if stat is None:
        return None
    return (stat["utime"], stat["stime"], stat["cutime"], stat["cstime"])


def is_kernel_thread(stat):
    return bool(stat and stat.get("flags", 0) & KTHREAD_FLAG)


def system_jiffies():
    """Cumulative jiffies from the aggregate /proc/stat cpu line."""
    try:
        with open("/proc/stat", encoding="ascii", errors="replace") as fh:
            line = fh.readline()
    except OSError:
        return None
    parts = line.split()
    if not parts or parts[0] != "cpu" or len(parts) < 9:
        return None
    values = [int(x) for x in parts[1:9]]
    return {
        "user": values[0],
        "nice": values[1],
        "system": values[2],
        "idle": values[3],
        "iowait": values[4],
        "irq": values[5],
        "softirq": values[6],
        "steal": values[7],
    }


def mem_available_bytes():
    return read_int("/proc/meminfo", "MemAvailable", 1024)


def validate_required(fields, required):
    return [name for name in required if name not in fields]


def validate_pid(fields, pid):
    text = fields.get("process_id")
    if text is None:
        return f"INFO has no process_id; cannot validate --pid {pid}"
    try:
        actual = int(text)
    except ValueError:
        return f"INFO process_id is not an integer: {text!r}"
    if actual != pid:
        return f"--pid {pid} does not match INFO process_id {actual}"
    return None


def pair_sample(pid, spin_ms=0.0):
    """One pair-memory read in the pre-registered order.

    Live children first (one `smaps_rollup` read each), then the parent's
    `VmRSS` last. `tick_ns` is taken immediately before the parent read and
    `span_ms` runs from before the first child read (or the parent read when
    there are no children) to after the parent read. A live fork child's
    Private_Dirty never decreases, so skew can only under-estimate the pair.

    The per-child `VmRSS` is report-only and is read *after* the parent read,
    outside `span_ms`; only the child `smaps_rollup` and the parent `VmRSS`
    cost enters the span (gate-spec v6 `read_order`). `spin_ms` busy-spins
    immediately before the first read so the core is at speed for the
    page-table walk (`tick_warmup_spin_ms`, outside the span).
    """
    if spin_ms and spin_ms > 0:
        end = time.monotonic_ns() + int(spin_ms * 1_000_000)
        while time.monotonic_ns() < end:
            pass
    child_pids = proc_children(pid)
    child_start_ns = time.monotonic_ns()
    dirty_total = 0
    clean_total = 0
    for child in child_pids:
        dirty, clean = proc_smaps(child)
        dirty_total += dirty or 0
        clean_total += clean or 0
    tick_ns = time.monotonic_ns()
    rss = proc_rss(pid)
    span_ms = (time.monotonic_ns() - child_start_ns) / 1_000_000
    # Report-only children RSS, outside the span.
    child_rss_total = 0
    for child in child_pids:
        child_rss_total += proc_rss(child) or 0
    pair = None if rss is None else rss + dirty_total
    return {
        "tick_ns": tick_ns,
        "span_ms": span_ms,
        "rss": rss,
        "children": child_pids,
        "child_rss": child_rss_total,
        "private_dirty": dirty_total,
        "private_clean": clean_total,
        "pair_bytes": pair,
    }


def proc_pair_bytes(pid):
    return pair_sample(pid)["pair_bytes"]


def snapshot_cpu(children=None, collect_children=False):
    """One cumulative CPU snapshot; the timestamp precedes every read.

    With `collect_children` the snapshot also carries the
    `/proc/<pid>/task/*/children` map for every PID, so the allowlist is
    resolved against the tree as it stood at that snapshot, not later.
    """
    ts = time.monotonic_ns()
    boot = boottime_ns()
    system = system_jiffies()
    procs = {}
    try:
        entries = os.listdir("/proc")
    except OSError:
        entries = []
    for entry in entries:
        if not entry.isdigit():
            continue
        pid = int(entry)
        stat = proc_stat_full(pid)
        if stat is not None:
            procs[pid] = stat
    snap = {"time_ns": ts, "boottime_ns": boot, "system": system,
            "procs": procs}
    if children is not None:
        snap["children"] = children
    elif collect_children:
        snap["children"] = {pid: proc_children(pid) for pid in procs}
    return snap


def _snapshot_children(snapshot, pid):
    children = snapshot.get("children")
    if children is not None:
        return list(children.get(pid, []))
    return proc_children(pid)


def identity_of(pid, stat):
    """A process identity is (pid, starttime); a reused pid is new."""
    return (pid, stat.get("starttime", 0))


def identity_samples(samples):
    """identity -> [(sample_index, stat)] in sample order."""
    out = {}
    for index, sample in enumerate(samples):
        for pid, stat in sample.get("procs", {}).items():
            out.setdefault(identity_of(pid, stat), []).append((index, stat))
    return out


def sample_identity_maps(samples):
    """Per-sample pid -> identity, resolved in that sample (no pid reuse)."""
    maps = []
    for sample in samples:
        maps.append({
            pid: identity_of(pid, stat)
            for pid, stat in sample.get("procs", {}).items()
        })
    return maps


def allowlisted_identities(samples, roots):
    """Allowlist keyed by identity `(pid, starttime)`, never by bare pid.

    A tree is its root identity plus every identity whose ppid *at that
    sample* resolves to an identity already in the tree, transitively over the
    start snapshot, the 250 ms series and the end snapshot. Because the parent
    is resolved in the same sample, a reused root pid cannot allowlist a
    foreign identity (4e-1 review item 1; gate-spec v6 `allowlist`).
    """
    identities = identity_samples(samples)
    per_sample = sample_identity_maps(samples)
    allowed = set()
    for root in roots:
        ident = per_sample[0].get(root) if per_sample else None
        if ident is not None:
            allowed.add(ident)
    changed = True
    while changed:
        changed = False
        for ident, sightings in identities.items():
            if ident in allowed:
                continue
            for index, stat in sightings:
                parent = per_sample[index].get(stat.get("ppid"))
                if parent in allowed:
                    allowed.add(ident)
                    changed = True
                    break
    return identities, allowed, per_sample


def allowlisted_pids(snapshots, roots):
    """Compatibility wrapper: the set of allowlisted pids."""
    _, allowed, _ = allowlisted_identities(snapshots, roots)
    return {ident[0] for ident in allowed}


def pid_cpu(stat):
    if stat is None:
        return 0
    return stat["utime"] + stat["stime"] + stat["cutime"] + stat["cstime"]


def _own(first, last):
    return (last["utime"] + last["stime"]) - (first["utime"] + first["stime"])


def _reap_base(first, last):
    return (last["cutime"] + last["cstime"]) - (first["cutime"] + first["cstime"])


def _total(stat):
    return stat["utime"] + stat["stime"] + stat["cutime"] + stat["cstime"]


def _delta(start, end, key):
    return (end.get(key, 0) if end else 0) - (start.get(key, 0) if start else 0)


def preflight_roots(start, roots, rig_pid):
    """The rig (or an allowlisted root) must be the parent of every root."""
    valid_parents = set(roots)
    if rig_pid is not None:
        valid_parents.add(rig_pid)
    errors = []
    for root in roots:
        stat = start.get("procs", {}).get(root)
        if stat is None:
            errors.append(f"root {root} is not present at the bracket start")
        elif stat["ppid"] not in valid_parents:
            errors.append(
                f"root {root} ppid {stat['ppid']} is outside the allowlist")
    return errors


def postflight_roots(end, roots):
    """Snapshot-before-reap: a root gone or a zombie at the end is refused.

    The rig must take the end snapshot before it reaps a root. If a root has
    already been reaped its CPU has moved into the rig's `cutime`, where this
    share would count it as foreign; a distinct error is returned instead of a
    bogus void (never a void).
    """
    errors = []
    for root in roots:
        stat = end.get("procs", {}).get(root)
        if stat is None:
            errors.append(
                f"root {root} is missing at the bracket end (snapshot before "
                "reaping the root)")
        elif stat.get("state") in ZOMBIE_STATES:
            errors.append(
                f"root {root} is a zombie at the bracket end (snapshot before "
                "reaping the root)")
    return errors


def void_share(start, end, roots, rig_pid=None, threshold_fraction=None,
               min_bracket_s=None, series=None, prior_inconclusive=0):
    """`other_pct_of_core` per `host_load_sample` (gate-spec v6).

    Identities are `(pid, starttime)`; the start snapshot, every 250 ms series
    sample and the end snapshot are the samples. Each foreign identity gets a
    cumulative base:

      * present in the start snapshot -> its start counters (own/reap from the
        bracket only);
      * absent at start but `starttime >= T_start` from CLOCK_BOOTTIME -> base
        0 (its whole life is in-bracket CPU, S1);
      * absent at start with `starttime < T_start` (a scan anomaly) -> its
        counters at first sighting, and it joins the head set H.

    Then `own(x)` and `dcu(x)` are last-minus-base, and

        X(x)   = vanished foreign children whose ppid at *that* sample resolves
                 to x (identity-resolved, S2)
        reap(x)= dcu(x) - sum_{q in X(x)} T(q) + sum_{q in X(x)} min(0, reap(q))

    evaluated children before parents, so a vanished child's negative reap is
    carried to its parent instead of clamped. `other` is
    `sum own(x) + max(0, reap(x))` over foreign identities, plus steal.

    The bracket is inconclusive when a parent present at the end has reap < 0,
    a vanished identity's parent is unseen, or H is non-empty. The v6
    `unseen_bound` (one series gap x num_threads per identity) decides: a void
    if the measured share alone exceeds the threshold, valid when measured +
    bound is within it, otherwise invalid/re-run (the third of one cell marks
    the host unfit).
    """
    samples = [start] + list(series or []) + [end]
    bracket_s = (end["time_ns"] - start["time_ns"]) / 1e9
    try:
        hz = os.sysconf("SC_CLK_TCK")
    except (ValueError, OSError):
        hz = 100
    errors = preflight_roots(start, roots, rig_pid)
    errors += postflight_roots(end, roots)
    if min_bracket_s is not None and bracket_s < min_bracket_s:
        errors.append(
            f"bracket {bracket_s:.3f} s is shorter than {min_bracket_s} s")
    identities, allowed, per_sample = allowlisted_identities(samples, roots)
    end_index = len(samples) - 1
    end_idents = set(per_sample[end_index].values()) if per_sample else set()
    start_map = per_sample[0] if per_sample else {}
    boot = start.get("boottime_ns")
    t_start = int(boot / 1e9 * hz) if boot is not None else None

    # "the rig itself" is allowlisted for its own CPU; its reaped foreign
    # children still arrive through its cutime+cstime (exited_pid_rule).
    rig_identity = None
    if rig_pid is not None:
        candidates = [ident for ident in identities if ident[0] == rig_pid]
        if candidates:
            rig_identity = min(
                candidates,
                key=lambda ident: identities[ident][0][0])

    def _zero():
        return {"utime": 0, "stime": 0, "cutime": 0, "cstime": 0}

    kthread = 0
    foreign = {}
    head_set = {}
    for ident, sightings in identities.items():
        first = sightings[0][1]
        last = sightings[-1][1]
        if any(is_kernel_thread(stat) for _, stat in sightings):
            kthread += _own(first, last)
            continue
        if ident in allowed:
            continue
        first_index = sightings[0][0]
        present_at_start = start_map.get(ident[0]) == ident
        if present_at_start:
            base = first
        elif t_start is not None and first.get("starttime", 0) >= t_start:
            base = _zero()
        else:
            base = first
            head_gap_s = (samples[first_index]["time_ns"]
                          - start["time_ns"]) / 1e9
            head_set[ident] = {
                "pid": ident[0],
                "starttime": ident[1],
                "ppid": first.get("ppid"),
                "num_threads": first.get("num_threads", 1),
                "head_gap_s": head_gap_s,
            }
        foreign[ident] = {
            "sightings": sightings,
            "base": base,
            "own": ((last["utime"] + last["stime"])
                    - (base["utime"] + base["stime"])),
            "dcu": ((last["cutime"] + last["cstime"])
                    - (base["cutime"] + base["cstime"])),
            "absent_end": ident not in end_idents,
            "rig": ident == rig_identity,
        }

    # X(x): vanished foreign identities whose ppid at last(q), resolved in that
    # sample, is x. A parent unseen in that sample leaves q uncovered.
    children_of = {}
    unseen = []
    for ident, term in foreign.items():
        if not term["absent_end"]:
            continue
        last_index, last_stat = term["sightings"][-1]
        ppid = last_stat.get("ppid")
        parent = per_sample[last_index].get(ppid)
        if parent is None:
            unseen.append({
                "pid": ident[0], "starttime": ident[1], "ppid": ppid,
                "last_sample": last_index,
                "num_threads": last_stat.get("num_threads", 1),
            })
            continue
        if parent in foreign:
            children_of.setdefault(parent, []).append(ident)

    # reap(x) = dcu(x) - sum T(q) + sum min(0, reap(q)), children first.
    total_of = {ident: _total(term["sightings"][-1][1])
                for ident, term in foreign.items()}
    reap_memo = {}

    def reap_of(ident, stack=()):
        if ident in reap_memo:
            return reap_memo[ident]
        if ident in stack:
            # A cycle is impossible in a process tree; refuse to recurse.
            return foreign[ident]["dcu"]
        term = foreign[ident]
        value = term["dcu"]
        for child in children_of.get(ident, []):
            if child not in foreign:
                continue
            value -= total_of[child]
            value += min(0, reap_of(child, stack + (ident,)))
        reap_memo[ident] = value
        return value

    other = 0
    negative_reap = []
    per_identity = []
    exited_foreign = []
    for ident, term in foreign.items():
        reap = reap_of(ident)
        own_term = 0 if term["rig"] else term["own"]
        other += own_term + max(0, reap)
        last_stat = term["sightings"][-1][1]
        record = {
            "pid": ident[0],
            "starttime": ident[1],
            "ppid": last_stat.get("ppid"),
            "first_sample": term["sightings"][0][0],
            "last_sample": term["sightings"][-1][0],
            "own_jiffies": term["own"],
            "dcu_jiffies": term["dcu"],
            "reap_jiffies": reap,
            "absent_end": term["absent_end"],
            "rig": term["rig"],
        }
        per_identity.append(record)
        if term["absent_end"]:
            exited_foreign.append(record)
        if reap < 0 and not term["absent_end"]:
            negative_reap.append({
                "pid": ident[0], "starttime": ident[1],
                "reap_jiffies": reap,
            })

    excluded = 0
    for ident in allowed:
        sightings = identities[ident]
        first, last = sightings[0][1], sightings[-1][1]
        excluded += _own(first, last) + max(0, _reap_base(first, last))

    system_delta = {}
    for key in ("irq", "softirq", "iowait", "steal"):
        system_delta[key] = _delta(start.get("system"), end.get("system"), key)
    other_with_steal = other + system_delta["steal"]
    denominator = bracket_s * hz
    pct = (lambda j: 100.0 * j / denominator) if denominator > 0 else (lambda j: 0.0)

    # U: vanished identities whose carried deficit reaches a negative-reap
    # parent, or whose parent is unseen.
    parent_of = {}
    for parent, kids in children_of.items():
        for kid in kids:
            parent_of[kid] = parent
    negative_parents = {
        ident for ident, term in foreign.items()
        if not term["absent_end"] and reap_of(ident) < 0
    }
    uncovered = [dict(row) for row in unseen]
    for ident, term in foreign.items():
        if not term["absent_end"]:
            continue
        node = ident
        seen = set()
        while node in parent_of and node not in seen:
            seen.add(node)
            node = parent_of[node]
            if node in negative_parents:
                last_stat = term["sightings"][-1][1]
                uncovered.append({
                    "pid": ident[0], "starttime": ident[1],
                    "ppid": last_stat.get("ppid"),
                    "last_sample": term["sightings"][-1][0],
                    "num_threads": last_stat.get("num_threads", 1),
                })
                break

    def _ceil_gap_jiffies(gap_s):
        ticks = gap_s * hz
        return int(ticks) + (1 if ticks > int(ticks) else 0)

    unseen_bound_jiffies = 0.0
    for row in uncovered:
        index = row.get("last_sample", end_index)
        next_index = min(index + 1, end_index)
        gap_s = (samples[next_index]["time_ns"]
                 - samples[index]["time_ns"]) / 1e9
        row["gap_s"] = gap_s
        unseen_bound_jiffies += (_ceil_gap_jiffies(gap_s)
                                 * max(1, row.get("num_threads", 1)))
    for row in head_set.values():
        unseen_bound_jiffies += (_ceil_gap_jiffies(row["head_gap_s"])
                                 * max(1, row.get("num_threads", 1)))
    unseen_bound_pct = pct(unseen_bound_jiffies)

    inconclusive = bool(negative_reap) or bool(unseen) or bool(head_set)
    other_pct = pct(other_with_steal)
    # One canonical contract: the measured shares are percentages and the
    # limit is a fraction, so compare fractions.
    other_fraction = other_pct / 100.0
    unseen_bound_fraction = unseen_bound_pct / 100.0

    if errors:
        outcome = "refused"
    elif threshold_fraction is not None \
            and other_fraction > threshold_fraction:
        outcome = "void"
    elif inconclusive and threshold_fraction is not None \
            and other_fraction + unseen_bound_fraction <= threshold_fraction:
        outcome = "conclusive_by_bound"
    elif inconclusive:
        outcome = "invalid_rerun"
    else:
        outcome = "pass"

    invalid_rerun = outcome == "invalid_rerun"
    inconclusive_count = int(prior_inconclusive) + 1 if invalid_rerun else 0
    host_unfit = invalid_rerun and inconclusive_count >= 3
    if host_unfit:
        outcome = "host_unfit"
    result = {
        "mode": "void_bracket",
        "roots": sorted(roots),
        "rig_pid": rig_pid,
        "bracket_s": bracket_s,
        "bracket_min_s": min_bracket_s,
        "clk_tck": hz,
        "boottime_ns": boot,
        "t_start_jiffies": t_start,
        "start_time_ns": start["time_ns"],
        "end_time_ns": end["time_ns"],
        "samples": len(samples),
        "series_samples": len(series or []),
        "other_cpu_jiffies": other_with_steal,
        "foreign_cpu_jiffies": other,
        "excluded_cpu_jiffies": excluded,
        "kthread_cpu_jiffies": kthread,
        "other_pct_of_core": other_pct,
        "kthread_pct_of_core": pct(kthread),
        "irq_pct_of_core": pct(system_delta["irq"]),
        "softirq_pct_of_core": pct(system_delta["softirq"]),
        "iowait_pct_of_core": pct(system_delta["iowait"]),
        "steal_pct_of_core": pct(system_delta["steal"]),
        "steal_jiffies": system_delta["steal"],
        "irq_jiffies": system_delta["irq"],
        "softirq_jiffies": system_delta["softirq"],
        "iowait_jiffies": system_delta["iowait"],
        "per_identity": sorted(per_identity,
                               key=lambda item: (item["pid"], item["starttime"])),
        "exited_foreign_identities": sorted(
            exited_foreign, key=lambda item: (item["pid"], item["starttime"])),
        "negative_reap_identities": negative_reap,
        "uncovered_identities": uncovered,
        "unseen_identities": uncovered,
        "head_set": sorted(head_set.values(),
                           key=lambda item: (item["pid"], item["starttime"])),
        "unseen_bound_jiffies": unseen_bound_jiffies,
        "unseen_bound_pct_of_core": unseen_bound_pct,
        "inconclusive": inconclusive,
        "inconclusive_identities": negative_reap + uncovered,
        "inconclusive_count": inconclusive_count,
        "host_unfit": host_unfit,
        "outcome": outcome,
        "threshold_fraction": threshold_fraction,
        "errors": errors,
        "refused": bool(errors),
        "void": outcome == "void",
    }
    return result

IDLE_FIELDS = {
    "idle_other_pct_of_core": "other_pct_of_core",
    "idle_irq_pct_of_core": "irq_pct_of_core",
    "idle_softirq_pct_of_core": "softirq_pct_of_core",
    "idle_kthread_pct_of_core": "kthread_pct_of_core",
    "idle_steal_pct_of_core": "steal_pct_of_core",
}


def idle_calibration(config, roots, rig_pid, snapshot_fn=None,
                     sleep_fn=time.sleep):
    """`void.idle_calibration`: runs x duration, median, host-fit check."""
    if snapshot_fn is None:
        snapshot_fn = lambda: snapshot_cpu(collect_children=True)  # noqa: E731
    runs = []
    for _ in range(int(config["runs"])):
        start = snapshot_fn()
        sleep_fn(config["duration_s"])
        end = snapshot_fn()
        runs.append(void_share(start, end, roots, rig_pid,
                               threshold_fraction=config.get(
                                   "threshold_fraction")))
    medians = {}
    for record in config["records"]:
        key = IDLE_FIELDS.get(record)
        if key is None:
            raise SystemExit(f"unknown idle record {record!r}")
        medians[record] = statistics.median(run[key] for run in runs)
    fit_max = config["host_fit_max_fraction"]
    host_fit = medians["idle_other_pct_of_core"] / 100.0 <= fit_max
    return {
        "mode": "idle_calibration",
        "runs": int(config["runs"]),
        "duration_s": config["duration_s"],
        "statistic": config["statistic"],
        "roots": sorted(roots),
        "rig_pid": rig_pid,
        "records": runs,
        **medians,
        "host_fit_max_fraction": fit_max,
        "host_fit": host_fit,
        "ok": host_fit and all(not run["errors"] for run in runs),
    }


def snapshot_after_min(start, min_bracket_s, snapshot_fn=None,
                       sleep_fn=time.sleep):
    """Extend a short bracket at the end to the YAML minimum."""
    if snapshot_fn is None:
        snapshot_fn = snapshot_cpu
    elapsed = (time.monotonic_ns() - start["time_ns"]) / 1e9
    if min_bracket_s is not None and elapsed < min_bracket_s:
        sleep_fn(min_bracket_s - elapsed)
    return snapshot_fn()


def run_idle_calibration(args):
    config = idle_config(args.spec)
    if args.runs is not None:
        config["runs"] = args.runs
    if args.duration_s is not None:
        config["duration_s"] = args.duration_s
    config["threshold_fraction"] = void_config(
        args.spec)["threshold_fraction"]
    if args.rig_pid is None:
        sys.exit("--rig-pid is required (4e-1 item 4: no getppid() default)")
    # The sampler itself is part of the allowlist (gate-spec void allowlist).
    roots = list(dict.fromkeys((args.root or []) + [os.getpid()]))
    report = idle_calibration(config, roots, args.rig_pid)
    print(json.dumps(report, indent=2))
    return 0 if report["ok"] else 1


def _series_row(snap):
    rows = []
    for pid, stat in snap["procs"].items():
        rows.append({
            "t_ns": snap["time_ns"], "pid": pid,
            "ppid": stat["ppid"], "flags": stat["flags"],
            "utime": stat["utime"], "stime": stat["stime"],
            "cutime": stat["cutime"], "cstime": stat["cstime"],
            "num_threads": stat.get("num_threads", 1),
            "starttime": stat["starttime"],
        })
    return rows


def run_void_bracket(args):
    config = void_config(args.spec)
    if not args.root:
        sys.exit("--void-bracket needs at least one --root PID")
    if args.rig_pid is None:
        sys.exit("--rig-pid is required (4e-1 item 4: no getppid() default)")
    if args.bracket_seconds is None and not args.stop_file:
        sys.exit("--void-bracket needs --bracket-seconds or --stop-file")
    # The sampler itself is allowlisted, so its own CPU never reaches the
    # foreign share (the rig may also pass its PID).
    roots = list(dict.fromkeys(list(args.root) + [os.getpid()]))
    rig_pid = args.rig_pid
    # With an explicit duration, end there; otherwise the driver's stop file
    # (or a signal) ends the bracket, and the YAML minimum only pads a short
    # one.  Never self-terminate at the minimum: a rep longer than 2 s would
    # otherwise get a truncated bracket.
    deadline = None
    if args.bracket_seconds is not None:
        deadline = time.monotonic_ns() + int(
            args.bracket_seconds * 1_000_000_000)
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGUSR1, _stop)
    record_start = snapshot_cpu(collect_children=True)
    errors = preflight_roots(record_start, roots, rig_pid)
    if errors:
        print(json.dumps({"mode": "void_bracket", "errors": errors,
                          "ok": False}, indent=2))
        return 1
    # Readiness: the handlers are installed, the start snapshot is taken and
    # the roots are validated. The rig may now start the rep and may later
    # signal the end (4e-1 item 3).
    if args.ready_file:
        Path(args.ready_file).write_text("ready\n")
    print("READY", flush=True)
    series = []
    series_rows = []
    series_interval_ns = int(float(config["series_interval_ms"]) * 1_000_000)
    min_deadline = record_start["time_ns"] + int(
        config["min_bracket_s"] * 1_000_000_000)
    next_series = record_start["time_ns"] + series_interval_ns
    while True:
        if _STOP or (args.stop_file and os.path.exists(args.stop_file)):
            break
        now = time.monotonic_ns()
        if deadline is not None and now >= deadline:
            break
        wait_until = next_series if deadline is None else min(
            deadline, next_series)
        if now < wait_until:
            time.sleep((wait_until - now) / 1_000_000_000)
        if _STOP or (args.stop_file and os.path.exists(args.stop_file)):
            break
        if deadline is not None and time.monotonic_ns() >= deadline:
            break
        snap = snapshot_cpu()
        series.append(snap)
        next_series += series_interval_ns
        if args.series_out:
            series_rows.extend(_series_row(snap))
    # A short bracket is padded at the end; keep the 250 ms series running
    # through the padding so the allowlist and the unseen bound see it
    # (4e-1 note: series samples while a short bracket is padded).
    while time.monotonic_ns() < min_deadline:
        now = time.monotonic_ns()
        wait_until = min(min_deadline, next_series)
        if now < wait_until:
            time.sleep((wait_until - now) / 1_000_000_000)
        if time.monotonic_ns() >= min_deadline:
            break
        snap = snapshot_cpu()
        series.append(snap)
        next_series += series_interval_ns
        if args.series_out:
            series_rows.extend(_series_row(snap))
    # Snapshot before the rig reaps: the rig creates the stop file or sends
    # SIGUSR1, waits for this process to exit, and only then reaps the roots.
    end = snapshot_cpu(collect_children=True)
    result = void_share(record_start, end, roots, rig_pid,
                        threshold_fraction=config["threshold_fraction"],
                        min_bracket_s=config["min_bracket_s"],
                        series=series,
                        prior_inconclusive=args.inconclusive_prior or 0)
    result["ok"] = (not result["errors"]
                    and result["outcome"] not in (
                        "invalid_rerun", "host_unfit"))
    if args.series_out:
        with open(args.series_out, "w", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=list(series_rows[0]) if series_rows
                                    else ["t_ns", "pid"])
            writer.writeheader()
            writer.writerows(series_rows)
        result["series_out"] = args.series_out
    print(json.dumps(result, indent=2))
    return 0 if result["ok"] else 1


def required_fields(engine, l_cell):
    """INFO counters required for this run; `cmdstat_keys` is L-cell only."""
    required = list(COMMON_REQUIRED)
    if engine == "ferrovk":
        required += FERROVK_REQUIRED
    if l_cell:
        required += L_CELL_REQUIRED
    return required


def tick_span_stats(spans):
    ordered = sorted(spans)
    if not ordered:
        return {"p50": 0.0, "p99": 0.0, "max": 0.0}
    def nearest_rank(pct):
        rank = max(1, (int(pct * len(ordered)) + 99) // 100)
        return ordered[min(rank, len(ordered)) - 1]
    return {"p50": nearest_rank(50), "p99": nearest_rank(99),
            "max": ordered[-1]}


def tick_missed(previous_read_end_ns, grid_ns):
    """A tick is missed when the previous reads finished after its grid point."""
    return previous_read_end_ns is not None and previous_read_end_ns > grid_ns


def skew_error_bound_bytes(ticks, interval_ms):
    """max over ticks of span/interval * max(0, sumPD(t) - sumPD(t_prev))."""
    bound = 0.0
    previous = None
    for span_ms, private_dirty in ticks:
        if previous is not None:
            growth = max(0, private_dirty - previous)
            bound = max(bound, span_ms / interval_ms * growth)
        previous = private_dirty
    return bound


def skew_bound_limit(bound_config, dataset_size_bytes):
    """max(16 MiB, 1% of S) from the YAML text; None without S."""
    if dataset_size_bytes is None:
        return None
    percent_bytes = int(bound_config["skew_bound_pct_of_S"] / 100.0
                        * dataset_size_bytes)
    return max(bound_config["skew_bound_min_bytes"], percent_bytes)



def run_sampler(args):
    if args.pid is None:
        sys.exit("--pid is required for a sampling run")
    mcfg = memory_config(args.spec)
    interval_ms = args.interval_ms if args.interval_ms is not None \
        else float(mcfg["interval_ms"])
    if interval_ms <= 0:
        sys.exit("--interval-ms must be > 0")
    if args.engine == "valkey" and args.dataset_size_bytes is None:
        sys.exit("--dataset-size-bytes is required for --engine valkey "
                 "(4e-1 item 6: the skew bound needs S)")
    spec_fields = spec_info_fields(args.spec)
    required = required_fields(args.engine, args.l_cell)
    window_start_ms = args.window_start_ms
    window_end_ms = args.window_end_ms
    if window_start_ms is not None and window_end_ms is not None \
            and window_end_ms < window_start_ms:
        sys.exit("--window-end-ms must be >= --window-start-ms")

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    client = Client(args.address)
    # Idle pre-grid probe (v8.5 `common.memory_sampler.info_rtt_probe`): after
    # the RDB is loaded and before the save poller, the loadgen and the grid
    # origin, the sampler times `info_rtt_probe_samples` two-section samples.
    # The last probe's fields also validate the required counters, so the probe
    # is the whole pre-grid INFO traffic (m2probe ruling §3).
    probe = info_rtt_probe(client, mcfg["info_rtt_probe_samples"])
    if not probe:
        sys.exit("common.memory_sampler.info_rtt_probe_samples must be >= 1")
    fields_map = probe[-1][0]
    missing = validate_required(fields_map, required)
    if missing:
        sys.exit(f"missing required INFO counters for {args.engine}: "
                 + ", ".join(missing))
    # `INFO server` is not polled: the two-section samples above are the whole
    # INFO traffic.  Verify the pid through /proc.
    if proc_stat_full(args.pid) is None:
        sys.exit(f"--pid {args.pid} is not a live process")
    discovered = sorted(key for key in fields_map if key.startswith(PREFIXES))
    fields = sorted(set(required) | set(spec_fields) | set(discovered))

    interval_ns = int(interval_ms * 1_000_000)
    # v6: skew_max_ms = half the engine's grid (50 at 100 ms, 125 at 250 ms,
    # 250 at 500 ms). The YAML constant is the 100 ms point; derive the rest.
    skew_max_ms = float(mcfg["skew_max_ms"]) if interval_ms == float(
        mcfg["interval_ms"]) else interval_ms / 2.0
    skew_fail_fraction = float(mcfg["skew_fail_fraction"])
    warmup_spin_ms = float(mcfg["tick_warmup_spin_ms"])
    bound_limit = skew_bound_limit(mcfg, args.dataset_size_bytes)
    grid = 0
    previous_read_end = None
    rows = 0
    skewed_ticks = 0
    missed_ticks = 0
    peak = 0
    samples_with_error = 0
    spans = []
    info_rtts = []
    window_info_rtts = []
    ticks = []
    window_spans = []
    pair_series = []
    window_pair_series = []
    window_ticks_list = []
    window_ticks = 0
    window_measured = 0
    window_skewed = 0
    window_missed = 0
    window_invalid = 0
    window_peak = 0
    invalid_ticks = 0

    def in_window(elapsed_ms):
        if window_start_ms is not None and elapsed_ms < window_start_ms:
            return False
        if window_end_ms is not None and elapsed_ms >= window_end_ms:
            return False
        return True

    with open(args.out, "w", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(
            ["wall_time", "elapsed_ms", "tick_monotonic_ns",
             "grid_monotonic_ns", "tick_span_ms",
             "tick_skewed", "tick_missed", "info_rtt_ms"]
            + fields
            + [
                "engine_pid",
                "engine_rss_bytes",
                "fork_child_pids",
                "fork_child_rss_bytes",
                "fork_child_private_dirty_bytes",
                "fork_child_private_clean_bytes",
                "pair_bytes",
                "pair_peak_bytes",
                "mem_available_bytes",
                "sample_error",
                "probe",
            ]
        )
        # Marked pre-grid probe rows (`probe` = 1): the idle RTT samples the
        # adapter selects; they are not grid ticks and carry no pair memory.
        for values, info_rtt_ms in probe:
            probe_row = [
                datetime.now(timezone.utc).isoformat(timespec="microseconds"),
                "", "", "", "", "0", "0", f"{info_rtt_ms:.6f}",
            ]
            probe_row.extend(values.get(name, "") for name in fields)
            probe_row.extend([str(args.pid), "", "", "", "", "", "", "", "",
                              ""])
            probe_row.append("1")
            writer.writerow(probe_row)
        fh.flush()
        # READY only after the probe (v8.5): r9 may now start the save poller
        # and the loadgen.
        print("READY", flush=True)
        start = time.monotonic_ns()  # CLOCK_MONOTONIC absolute grid origin
        while not _STOP:
            grid += 1
            grid_ns = start + grid * interval_ns
            now = time.monotonic_ns()
            if now < grid_ns:
                time.sleep((grid_ns - now) / 1_000_000_000)
                now = time.monotonic_ns()
            elapsed = now - start
            if args.duration > 0 and elapsed >= args.duration * 1_000_000_000:
                break
            if args.stop_file and os.path.exists(args.stop_file):
                break
            elapsed_grid_ms = (grid_ns - start) / 1_000_000
            if tick_missed(previous_read_end, grid_ns):
                # The previous reads were not finished at this grid: record it
                # as missed, take no reads, and write the row so the CSV has a
                # row per grid point (4e-1 item 5; v6 `tick_schedule`).
                missed_ticks += 1
                invalid_ticks += 1
                if in_window(elapsed_grid_ms):
                    window_ticks += 1
                    window_missed += 1
                    window_invalid += 1
                missed_row = [
                    datetime.now(timezone.utc).isoformat(
                        timespec="microseconds"),
                    f"{elapsed_grid_ms:.3f}", "", str(grid_ns), "", "0", "1",
                    "",
                ]
                missed_row.extend("" for _ in fields)
                missed_row.extend([str(args.pid), "", "", "", "", "", "",
                                   "", "", "missed", ""])
                writer.writerow(missed_row)
                fh.flush()
                continue

            error = ""
            values = {}
            info_rtt_ms = 0.0
            try:
                values, info_rtt_ms = info_sample(client)
            except (OSError, RuntimeError) as exc:
                error = f"info: {exc}"
                client.close()
                try:
                    client = Client(args.address)
                except OSError:
                    pass
            info_rtts.append(info_rtt_ms)

            memory = pair_sample(args.pid, spin_ms=warmup_spin_ms)
            previous_read_end = time.monotonic_ns()
            available = mem_available_bytes()
            tick_ns = memory["tick_ns"]
            span_ms = memory["span_ms"]
            spans.append(span_ms)
            skewed = span_ms > skew_max_ms
            if skewed:
                skewed_ticks += 1
                invalid_ticks += 1
            dirty = memory["private_dirty"]
            ticks.append((span_ms, dirty))
            if memory["pair_bytes"] is not None:
                peak = max(peak, memory["pair_bytes"])
                pair_series.append(memory["pair_bytes"])
            elapsed_ms = elapsed / 1_000_000
            if in_window(elapsed_ms):
                window_ticks += 1
                window_measured += 1
                window_spans.append(span_ms)
                window_info_rtts.append(info_rtt_ms)
                if skewed:
                    window_skewed += 1
                    window_invalid += 1
                window_ticks_list.append((span_ms, dirty))
                if memory["pair_bytes"] is not None:
                    window_peak = max(window_peak, memory["pair_bytes"])
                    window_pair_series.append(memory["pair_bytes"])

            row = [
                datetime.now(timezone.utc).isoformat(timespec="microseconds"),
                f"{elapsed / 1_000_000:.3f}",
                str(tick_ns),
                str(grid_ns),
                f"{span_ms:.3f}",
                "1" if skewed else "0",
                "0",
                f"{info_rtt_ms:.6f}",
            ]
            for name in fields:
                row.append(values.get(name, ""))
            row.extend([
                str(args.pid),
                "" if memory["rss"] is None else str(memory["rss"]),
                ";".join(str(p) for p in memory["children"]),
                str(memory["child_rss"]) if memory["children"] else "",
                str(memory["private_dirty"]) if memory["children"] else "",
                str(memory["private_clean"]) if memory["children"] else "",
                "" if memory["pair_bytes"] is None else str(memory["pair_bytes"]),
                str(peak),
                "" if available is None else str(available),
                error,
                "",
            ])
            writer.writerow(row)
            fh.flush()
            rows += 1
            if error:
                samples_with_error += 1

    client.close()
    windowed = window_start_ms is not None or window_end_ms is not None
    counted_ticks = window_ticks if windowed else rows + missed_ticks
    counted_measured = window_measured if windowed else rows
    counted_skewed = window_skewed if windowed else skewed_ticks
    counted_missed = window_missed if windowed else missed_ticks
    counted_invalid = window_invalid if windowed else invalid_ticks
    counted_peak = window_peak if windowed else peak
    pd_ticks = window_ticks_list if windowed else ticks
    counted_pd_decrease = sum(
        1 for before, after in zip(pd_ticks, pd_ticks[1:])
        if after[1] < before[1])
    counted_bound = skew_error_bound_bytes(
        window_ticks_list if windowed else ticks, interval_ms)
    skewed_pct = (100.0 * counted_skewed / counted_ticks
                  if counted_ticks else 0.0)
    invalid_pct = (100.0 * counted_invalid / counted_ticks
                   if counted_ticks else 0.0)
    skew_bound_invalid = (bound_limit is not None and counted_bound > bound_limit)
    # The bound's re-run rule is pre-registered for the Valkey reference; it is
    # reported for FerroKV too but does not invalidate a FerroKV rep.
    rep_invalid = (invalid_pct / adr10_spec.PERCENT > skew_fail_fraction
                   or (args.engine == "valkey" and skew_bound_invalid))
    # v6 `sampling_miss_report`: the most the true peak can exceed the sampled
    # peak through the Valkey grid alone (report-only, never gated).
    miss_series = window_pair_series if windowed else pair_series
    miss_bound = 0
    for before, after in zip(miss_series, miss_series[1:]):
        miss_bound = max(miss_bound, max(0, after - before))
    # Span statistics cover the measurement window, not the whole run.
    span_stats = tick_span_stats(window_spans if windowed else spans)
    # v8.5: the idle pre-grid probe gives the rule input (`info_rtt_idle_ms`);
    # the per-tick in-window RTT is report-only (p50/p99/max).
    idle_rtt_ms = statistics.median(rtt for _values, rtt in probe)
    rtt_stats = tick_span_stats(window_info_rtts if windowed else info_rtts)
    print(json.dumps({
        "mode": "sample",
        "samples": rows,
        "samples_in_window": counted_measured,
        "samples_with_error": samples_with_error,
        "info_fields": len(fields),
        "interval_ms": interval_ms,
        "skew_max_ms": skew_max_ms,
        "skew_fail_pct": skew_fail_fraction * adr10_spec.PERCENT,
        "tick_warmup_spin_ms": warmup_spin_ms,
        "window_start_ms": window_start_ms,
        "window_end_ms": window_end_ms,
        "grid_ticks": counted_ticks,
        "skewed_ticks": counted_skewed,
        "missed_ticks": counted_missed,
        "invalid_ticks": counted_invalid,
        "skewed_pct": skewed_pct,
        "invalid_pct": invalid_pct,
        "pd_decrease_ticks": counted_pd_decrease,
        "skew_error_bound_bytes": counted_bound,
        "skew_bound_limit_bytes": bound_limit,
        "skew_bound_invalid": skew_bound_invalid,
        "valkey_sampling_miss_bound_bytes": miss_bound,
        "rep_invalid": rep_invalid,
        "pair_peak_bytes": counted_peak,
        "pair_peak_all_bytes": peak,
        "tick_span_ms_p50": span_stats["p50"],
        "tick_span_ms_p99": span_stats["p99"],
        "tick_span_ms_max": span_stats["max"],
        "info_rtt_probe_samples": len(probe),
        "info_rtt_idle_ms": idle_rtt_ms,
        "info_rtt_p50_ms": rtt_stats["p50"],
        "info_rtt_p99_ms": rtt_stats["p99"],
        "info_rtt_max_ms": rtt_stats["max"],
        "out": args.out,
    }))
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="ADR-0010 sampler / pair memory / void CPU evidence")
    parser.add_argument("--address", default="127.0.0.1:6379")
    parser.add_argument("--pid", type=int, help="engine PID (sample mode)")
    parser.add_argument("--engine", choices=["ferrovk", "valkey"],
                        default="ferrovk")
    parser.add_argument("--l-cell", action="store_true",
                        help="require cmdstat_keys (L cells only)")
    parser.add_argument("--spec", default=os.environ.get("ADR10_GATE_SPEC"))
    parser.add_argument("--spec-sha256",
                        help="required sha256 pin for --spec")
    parser.add_argument("--out", help="CSV output (sample mode)")
    parser.add_argument("--interval-ms", type=float,
                        help="override common.memory_sampler.interval_ms")
    parser.add_argument("--duration", type=float, default=0.0)
    parser.add_argument("--stop-file",
                        help="stop when this file appears (sampling or bracket)")
    parser.add_argument("--window-start-ms", type=float,
                        help="measurement window start, elapsed ms")
    parser.add_argument("--window-end-ms", type=float,
                        help="measurement window end, elapsed ms")
    parser.add_argument("--void-bracket", action="store_true",
                        help="compute host_load_sample over a bracket and exit")
    parser.add_argument("--bracket-seconds", type=float,
                        help="bracket length (never below the YAML minimum)")
    parser.add_argument("--idle-calibration", action="store_true",
                        help="run void.idle_calibration and exit")
    parser.add_argument("--root", type=int, action="append", default=[],
                        help="allowlisted root PID (repeatable)")
    parser.add_argument("--rig-pid", type=int,
                        help="the rig process that is the parent of every root")
    parser.add_argument("--inconclusive-prior", type=int, default=0,
                        help="inconclusive reps already seen for this cell "
                             "(the third marks the host unfit)")
    parser.add_argument("--dataset-size-bytes", type=int,
                        help="measured S, for the pair skew error bound "
                             "(max(16 MiB, 1%% of S))")
    parser.add_argument("--series-out",
                        help="per-PID CPU series CSV (series_interval_ms)")
    parser.add_argument("--ready-file",
                        help="void-bracket readiness: written after the start "
                             "snapshot, preflight and signal handlers are up")
    parser.add_argument("--runs", type=int,
                        help="idle-calibration override (tests only)")
    parser.add_argument("--duration-s", type=float,
                        help="idle-calibration duration override (tests only)")
    args = parser.parse_args(argv)
    if not args.spec:
        parser.error("--spec is required (or set ADR10_GATE_SPEC)")
    if not args.spec_sha256:
        parser.error("--spec-sha256 is required")
    global _SPEC_SHA256
    _SPEC_SHA256 = args.spec_sha256
    try:
        adr10_spec.load(args.spec, args.spec_sha256)
    except adr10_spec.SpecError as exc:
        parser.error(str(exc))

    if args.idle_calibration:
        return run_idle_calibration(args)
    if args.void_bracket:
        return run_void_bracket(args)
    if not args.out:
        parser.error("--out is required for a sampling run")
    return run_sampler(args)


if __name__ == "__main__":
    sys.exit(main())
