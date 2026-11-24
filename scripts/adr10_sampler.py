#!/usr/bin/env python3
"""ADR-0010 (c) step 4e: sampler, pair memory and void CPU evidence.

Three modes share the same process/proc readers:

  * **sample** (default): a fixed-interval CSV of every INFO key whose name
    starts with `snapshot_`, `eventloop_` or `db_` (plus an explicit required
    list), `/proc/<pid>/status` VmRSS, and `Private_Dirty` + `Private_Clean`
    for every live child found through `/proc/<pid>/task/*/children`. Each row
    carries one CLOCK_MONOTONIC timestamp taken before the first read, the
    read span, a `skewed` flag, `pair_bytes` and the running peak of the sum
    (gate-spec §2.2a, `common.memory_sampler`).
  * **--void-bracket**: two cumulative snapshots
    (`/proc/stat` plus `/proc/<pid>/stat`) over a bracket of at least the YAML
    minimum, the allowlisted process trees, and the exact
    `common.void.criteria.host_load_sample.other_pct_of_core` share.
  * **--idle-calibration**: the `void.idle_calibration` mode (runs, duration,
    median, records and host-fit check).

All thresholds and cadences are read from the pre-registered gate-spec YAML
block; a missing required key is an error. Standard library only; run with
`python3 -I`.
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

_STOP = False
YAML_BLOCK = re.compile(r"```yaml[ \t]*\r?\n(.*?)```", re.DOTALL | re.IGNORECASE)
INFO_NAME = re.compile(
    r"(?<![A-Za-z0-9_])((?:snapshot|eventloop|db)_[A-Za-z0-9_]+)"
)
PREFIXES = ("snapshot_", "eventloop_", "db_")
KTHREAD_FLAG = 0x00200000

COMMON_REQUIRED = [
    "latest_fork_usec",
    "rdb_bgsave_in_progress",
    "rdb_last_bgsave_status",
    "used_memory",
    "current_cow_size",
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


def yaml_text(path):
    text = open(path, encoding="utf-8", errors="replace").read()
    blocks = YAML_BLOCK.findall(text)
    if not blocks:
        sys.exit(f"no ```yaml block found in {path}")
    return "\n".join(blocks)


def spec_info_fields(path):
    text = yaml_text(path)
    names = set(INFO_NAME.findall(text))
    if not names:
        sys.exit(f"no snapshot_*/eventloop_*/db_* names found in the YAML block of {path}")
    return sorted(names)


def spec_number(text, key, path, required=True):
    match = re.search(
        rf"^\s*{re.escape(key)}:\s*(-?[0-9]+(?:\.[0-9]+)?)\b",
        text, re.MULTILINE)
    if not match:
        if required:
            sys.exit(f"{path}: required YAML key {key} is missing")
        return None
    value = float(match.group(1))
    return int(value) if value.is_integer() else value


def spec_choice(text, key, choices, path):
    match = re.search(
        rf"^\s*{re.escape(key)}:\s*([A-Za-z0-9_-]+)\b", text, re.MULTILINE)
    if not match:
        sys.exit(f"{path}: required YAML key {key}: "
                 f"{'|'.join(choices)} is missing")
    value = match.group(1).lower()
    if value not in choices:
        sys.exit(f"{path}: {key} must be one of {choices}, got {value!r}")
    return value


def spec_list(text, key, path):
    match = re.search(rf"^\s*{re.escape(key)}:\s*\[([^\]]*)\]",
                      text, re.MULTILINE)
    if not match:
        sys.exit(f"{path}: required YAML key {key} list is missing")
    return [item.strip().strip("'\"") for item in match.group(1).split(",")
            if item.strip()]


def spec_bracket_min_s(text, path):
    match = re.search(r"bracket:\s*\"[^\"]*?shorter than\s+([0-9]+)\s*s",
                      text, re.MULTILINE)
    if not match:
        sys.exit(f"{path}: void.criteria.host_load_sample.bracket is missing "
                 "its minimum bracket")
    return float(match.group(1))


def memory_config(path):
    yaml = yaml_text(path)
    return {
        "interval_ms": spec_number(yaml, "interval_ms", path),
        "skew_max_ms": spec_number(yaml, "skew_max_ms", path),
        "skew_fail_pct": spec_number(yaml, "skew_fail_pct", path),
    }


def void_config(path):
    yaml = yaml_text(path)
    return {
        "threshold_pct": spec_number(
            yaml, "other_process_cpu_max_pct_of_core", path),
        "min_bracket_s": spec_bracket_min_s(yaml, path),
    }


def idle_config(path):
    yaml = yaml_text(path)
    return {
        "runs": spec_number(yaml, "runs", path),
        "duration_s": spec_number(yaml, "duration_s", path),
        "statistic": spec_choice(yaml, "statistic", ("median",), path),
        "records": spec_list(yaml, "records", path),
        "host_fit_max": spec_number(
            yaml, "host_fit_max_other_pct_of_core", path),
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


def info_fields(client):
    out = parse_info(client.cmd("INFO"))
    out.update(parse_info(client.cmd("INFO", "commandstats")))
    return out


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
    """(Private_Dirty, Private_Clean) in bytes; smaps_rollup is children only."""
    dirty = read_int(f"/proc/{pid}/smaps_rollup", "Private_Dirty", 1024)
    clean = read_int(f"/proc/{pid}/smaps_rollup", "Private_Clean", 1024)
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
    """Fields from /proc/<pid>/stat: ppid, flags, utime/stime/cutime/cstime."""
    try:
        with open(f"/proc/{pid}/stat", encoding="ascii", errors="replace") as fh:
            text = fh.read()
    except OSError:
        return None
    close = text.rfind(")")
    if close < 0:
        return None
    fields = text[close + 2:].split()
    if len(fields) < 15:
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
        }
    except ValueError:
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


def pair_sample(pid):
    """One pair-memory read: parent VmRSS plus live children Private_Dirty."""
    rss = proc_rss(pid)
    child_pids = proc_children(pid)
    dirty_total = 0
    clean_total = 0
    child_rss_total = 0
    for child in child_pids:
        child_rss_total += proc_rss(child) or 0
        dirty, clean = proc_smaps(child)
        dirty_total += dirty or 0
        clean_total += clean or 0
    pair = None if rss is None else rss + dirty_total
    return {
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
    snap = {"time_ns": ts, "system": system, "procs": procs}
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


def allowlisted_pids(snapshots, roots):
    """Roots plus every live descendant found at either snapshot."""
    allowed = set(roots)
    for snapshot in snapshots:
        stack = list(roots)
        seen = set()
        while stack:
            pid = stack.pop()
            if pid in seen:
                continue
            seen.add(pid)
            for child in _snapshot_children(snapshot, pid):
                allowed.add(child)
                if child not in seen:
                    stack.append(child)
    return allowed


def pid_cpu(stat):
    if stat is None:
        return 0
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


def void_share(start, end, roots, rig_pid=None, threshold_pct=None,
               min_bracket_s=None):
    """`other_pct_of_core` from two cumulative snapshots, exactly as v4."""
    bracket_s = (end["time_ns"] - start["time_ns"]) / 1e9
    try:
        hz = os.sysconf("SC_CLK_TCK")
    except (ValueError, OSError):
        hz = 100
    errors = preflight_roots(start, roots, rig_pid)
    allowed = allowlisted_pids([start, end], roots)
    pids = set(start["procs"]) | set(end["procs"]) | allowed
    total = 0
    excluded = 0
    kthread = 0
    for pid in pids:
        s = start["procs"].get(pid)
        e = end["procs"].get(pid)
        if is_kernel_thread(s) or is_kernel_thread(e):
            kthread += pid_cpu(e) - pid_cpu(s)
            continue
        delta = pid_cpu(e) - pid_cpu(s)
        total += delta
        if pid in allowed:
            excluded += delta
    system_delta = {}
    for key in ("irq", "softirq", "iowait", "steal"):
        system_delta[key] = _delta(start.get("system"), end.get("system"), key)
    other = total - excluded + system_delta["steal"]
    denominator = bracket_s * hz
    pct = (lambda j: 100.0 * j / denominator) if denominator > 0 else (lambda j: 0.0)
    result = {
        "mode": "void_bracket",
        "roots": sorted(roots),
        "rig_pid": rig_pid,
        "bracket_s": bracket_s,
        "bracket_min_s": min_bracket_s,
        "clk_tck": hz,
        "start_time_ns": start["time_ns"],
        "end_time_ns": end["time_ns"],
        "other_cpu_jiffies": other,
        "excluded_cpu_jiffies": excluded,
        "kthread_cpu_jiffies": kthread,
        "other_pct_of_core": pct(other),
        "kthread_pct_of_core": pct(kthread),
        "irq_pct_of_core": pct(system_delta["irq"]),
        "softirq_pct_of_core": pct(system_delta["softirq"]),
        "iowait_pct_of_core": pct(system_delta["iowait"]),
        "steal_pct_of_core": pct(system_delta["steal"]),
        "steal_jiffies": system_delta["steal"],
        "irq_jiffies": system_delta["irq"],
        "softirq_jiffies": system_delta["softirq"],
        "iowait_jiffies": system_delta["iowait"],
        "threshold_pct": threshold_pct,
        "errors": errors,
        "void": (threshold_pct is not None and not errors
                 and pct(other) > threshold_pct),
    }
    if min_bracket_s is not None and bracket_s < min_bracket_s:
        result["errors"].append(
            f"bracket {bracket_s:.3f} s is shorter than {min_bracket_s} s")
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
                               threshold_pct=config.get("threshold_pct")))
    medians = {}
    for record in config["records"]:
        key = IDLE_FIELDS.get(record)
        if key is None:
            raise SystemExit(f"unknown idle record {record!r}")
        medians[record] = statistics.median(run[key] for run in runs)
    fit_max = config["host_fit_max"]
    host_fit = medians["idle_other_pct_of_core"] <= fit_max
    return {
        "mode": "idle_calibration",
        "runs": int(config["runs"]),
        "duration_s": config["duration_s"],
        "statistic": config["statistic"],
        "roots": sorted(roots),
        "rig_pid": rig_pid,
        "records": runs,
        **medians,
        "host_fit_max_other_pct_of_core": fit_max,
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
    config["threshold_pct"] = void_config(args.spec)["threshold_pct"]
    roots = args.root or [os.getpid()]
    rig_pid = args.rig_pid if args.rig_pid is not None else os.getppid()
    report = idle_calibration(config, roots, rig_pid)
    print(json.dumps(report, indent=2))
    return 0 if report["ok"] else 1


def run_void_bracket(args):
    config = void_config(args.spec)
    if not args.root:
        sys.exit("--void-bracket needs at least one --root PID")
    roots = args.root
    rig_pid = args.rig_pid if args.rig_pid is not None else os.getppid()
    bracket_s = args.bracket_seconds if args.bracket_seconds is not None \
        else config["min_bracket_s"]
    record_start = snapshot_cpu(collect_children=True)
    errors = preflight_roots(record_start, roots, rig_pid)
    if errors:
        print(json.dumps({"mode": "void_bracket", "errors": errors,
                          "ok": False}, indent=2))
        return 1
    series = []
    deadline = time.monotonic() + bracket_s
    while time.monotonic() < deadline:
        time.sleep(min(1.0, max(0.0, deadline - time.monotonic())))
        if args.series_out:
            snap = snapshot_cpu()
            for pid, stat in snap["procs"].items():
                series.append({
                    "t_ns": snap["time_ns"], "pid": pid,
                    "ppid": stat["ppid"], "flags": stat["flags"],
                    "utime": stat["utime"], "stime": stat["stime"],
                    "cutime": stat["cutime"], "cstime": stat["cstime"],
                })
    end = snapshot_after_min(
        record_start, config["min_bracket_s"],
        snapshot_fn=lambda: snapshot_cpu(collect_children=True))
    result = void_share(record_start, end, roots, rig_pid,
                        threshold_pct=config["threshold_pct"],
                        min_bracket_s=config["min_bracket_s"])
    result["ok"] = not result["errors"]
    if args.series_out:
        with open(args.series_out, "w", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=list(series[0]) if series
                                    else ["t_ns", "pid"])
            writer.writeheader()
            writer.writerows(series)
        result["series_out"] = args.series_out
    print(json.dumps(result, indent=2))
    return 0 if result["ok"] else 1


def run_sampler(args):
    if args.pid is None:
        sys.exit("--pid is required for a sampling run")
    mcfg = memory_config(args.spec)
    interval_ms = args.interval_ms if args.interval_ms is not None \
        else float(mcfg["interval_ms"])
    if interval_ms <= 0:
        sys.exit("--interval-ms must be > 0")
    spec_fields = spec_info_fields(args.spec)
    required = list(COMMON_REQUIRED)
    if args.engine == "ferrovk":
        required += FERROVK_REQUIRED

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    client = Client(args.address)
    fields_map = info_fields(client)
    missing = validate_required(fields_map, required)
    if missing:
        sys.exit(f"missing required INFO counters for {args.engine}: "
                 + ", ".join(missing))
    pid_error = validate_pid(fields_map, args.pid)
    if pid_error:
        sys.exit(pid_error)
    discovered = sorted(key for key in fields_map if key.startswith(PREFIXES))
    fields = sorted(set(required) | set(spec_fields) | set(discovered))

    interval_ns = int(interval_ms * 1_000_000)
    skew_max_ms = float(mcfg["skew_max_ms"])
    skew_fail_pct = float(mcfg["skew_fail_pct"])
    start = time.perf_counter_ns()
    next_at = start
    rows = 0
    skewed_ticks = 0
    peak = 0
    samples_with_error = 0

    with open(args.out, "w", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(
            ["wall_time", "elapsed_ms", "tick_monotonic_ns", "tick_span_ms",
             "tick_skewed"]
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
            ]
        )
        while not _STOP:
            now = time.perf_counter_ns()
            if now < next_at:
                time.sleep((next_at - now) / 1_000_000_000)
            next_at += interval_ns
            now = time.perf_counter_ns()
            elapsed = now - start
            if args.duration > 0 and elapsed >= args.duration * 1_000_000_000:
                break
            if args.stop_file and os.path.exists(args.stop_file):
                break

            error = ""
            values = {}
            try:
                values = info_fields(client)
            except (OSError, RuntimeError) as exc:
                error = f"info: {exc}"
                client.close()
                try:
                    client = Client(args.address)
                except OSError:
                    pass

            tick_ns = time.monotonic_ns()
            memory = pair_sample(args.pid)
            span_ms = (time.monotonic_ns() - tick_ns) / 1_000_000
            skewed = span_ms > skew_max_ms
            if skewed:
                skewed_ticks += 1
            if memory["pair_bytes"] is not None:
                peak = max(peak, memory["pair_bytes"])
            available = mem_available_bytes()

            row = [
                datetime.now(timezone.utc).isoformat(timespec="microseconds"),
                f"{elapsed / 1_000_000:.3f}",
                str(tick_ns),
                f"{span_ms:.3f}",
                "1" if skewed else "0",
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
            ])
            writer.writerow(row)
            fh.flush()
            rows += 1
            if error:
                samples_with_error += 1

    client.close()
    skewed_pct = 100.0 * skewed_ticks / rows if rows else 0.0
    print(json.dumps({
        "mode": "sample",
        "samples": rows,
        "samples_with_error": samples_with_error,
        "info_fields": len(fields),
        "interval_ms": interval_ms,
        "skew_max_ms": skew_max_ms,
        "skew_fail_pct": skew_fail_pct,
        "skewed_ticks": skewed_ticks,
        "skewed_pct": skewed_pct,
        "rep_invalid": skewed_pct > skew_fail_pct,
        "pair_peak_bytes": peak,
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
    parser.add_argument("--spec", default=os.environ.get("ADR10_GATE_SPEC"))
    parser.add_argument("--out", help="CSV output (sample mode)")
    parser.add_argument("--interval-ms", type=float,
                        help="override common.memory_sampler.interval_ms")
    parser.add_argument("--duration", type=float, default=0.0)
    parser.add_argument("--stop-file")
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
    parser.add_argument("--series-out", help="1 s per-PID CPU series CSV")
    parser.add_argument("--runs", type=int,
                        help="idle-calibration override (tests only)")
    parser.add_argument("--duration-s", type=float,
                        help="idle-calibration duration override (tests only)")
    args = parser.parse_args(argv)
    if not args.spec:
        parser.error("--spec is required (or set ADR10_GATE_SPEC)")

    if args.idle_calibration:
        return run_idle_calibration(args)
    if args.void_bracket:
        return run_void_bracket(args)
    if not args.out:
        parser.error("--out is required for a sampling run")
    return run_sampler(args)


if __name__ == "__main__":
    sys.exit(main())
