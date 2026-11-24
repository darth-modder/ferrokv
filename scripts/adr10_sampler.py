#!/usr/bin/env python3
"""ADR-0010 (c) step 4e: fixed-interval sampler to CSV.

Samples every `--interval-ms`:

  * every INFO key whose name starts with `snapshot_`, `eventloop_` or `db_`,
    plus an explicit required list (a missing required counter is an error);
  * `/proc/<pid>/status` VmRSS and `/proc/<pid>/smaps_rollup` Private_Dirty for
    the engine and, on Linux, for Valkey's live fork children;
  * cumulative jiffies per PID/tree and for the whole system: user, nice,
    system, irq, softirq, steal, idle (the rig computes the void-rule share
    over its rep window from these columns; no per-sample clamp);
  * MemAvailable from `/proc/meminfo`.

Until Fable rules, two parameters come from the gate-spec YAML block (a
missing key is an error):

  * `include_softirq: true|false` (host-load void rule);
  * `valkey_child_memory: rss|private_dirty` (which child memory the reference
    uses; both are always emitted).

Usage:
  adr10_sampler.py --address 127.0.0.1:6379 --pid 1234 --engine ferrovk \
      --spec gate-spec.md --out samples.csv \
      [--interval-ms 100] [--duration SEC] [--exclude-pid PID ...]
      [--stop-file FILE] [--no-fork]

`--duration 0` samples until the stop file appears or SIGINT. The spec path
defaults to $ADR10_GATE_SPEC. The frozen gate-spec must add
`include_softirq: true|false` and `valkey_child_memory: rss|private_dirty`
under its YAML block before this sampler runs; a missing key is an error. Standard library only; run with python3 -I.
"""
import argparse
import csv
import json
import os
import re
import signal
import socket
import sys
import time
from datetime import datetime, timezone

_STOP = False
YAML_BLOCK = re.compile(r"```yaml[ \t]*\r?\n(.*?)```", re.DOTALL | re.IGNORECASE)
INFO_NAME = re.compile(
    r"(?<![A-Za-z0-9_])((?:snapshot|eventloop|db)_[A-Za-z0-9_]+)"
)
PREFIXES = ("snapshot_", "eventloop_", "db_")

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


def spec_bool(text, key, path):
    match = re.search(
        rf"^\s*{re.escape(key)}:\s*(true|false)\b", text,
        re.MULTILINE | re.IGNORECASE)
    if not match:
        sys.exit(f"{path}: required YAML key {key}: true|false is missing")
    return match.group(1).lower() == "true"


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


def proc_private_dirty(pid):
    return read_int(f"/proc/{pid}/smaps_rollup", "Private_Dirty", 1024)


def proc_children(pid):
    path = f"/proc/{pid}/task/{pid}/children"
    try:
        with open(path, encoding="ascii", errors="replace") as fh:
            return [int(part) for part in fh.read().split()]
    except (OSError, ValueError):
        return []


def proc_stat_jiffies(pid):
    """utime, stime, cutime, cstime (jiffies) from /proc/<pid>/stat."""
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
    return tuple(int(fields[i]) for i in (11, 12, 13, 14))


def proc_tree_jiffies(pid):
    """Cumulative user/system jiffies for pid + live children + reaped children.

    Parent cutime/cstime cover reaped children; the live child's own utime/
    stime are added until it is reaped, at which point it moves into cutime.
    """
    own = proc_stat_jiffies(pid)
    if own is None:
        return None
    utime, stime, cutime, cstime = own
    user = utime + cutime
    system = stime + cstime
    for child in proc_children(pid):
        child_stat = proc_stat_jiffies(child)
        if child_stat is None:
            continue
        user += child_stat[0]
        system += child_stat[1]
    return {"user": user, "nice": 0, "system": system,
            "irq": 0, "softirq": 0, "steal": 0, "idle": 0}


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
    # user nice system idle iowait irq softirq steal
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


def system_busy_jiffies(stats, include_softirq):
    if stats is None:
        return None
    busy = (stats["user"] + stats["nice"] + stats["system"]
            + stats["irq"] + stats["steal"])
    if include_softirq:
        busy += stats["softirq"]
    return busy


def tree_total_jiffies(tree):
    return sum(tree.get(k, 0) for k in ("user", "nice", "system",
                                        "irq", "softirq", "steal"))


def mem_available_bytes():
    return read_int("/proc/meminfo", "MemAvailable", 1024)


def validate_required(fields, engine, required):
    missing = [name for name in required if name not in fields]
    if missing:
        return missing
    return []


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


def main(argv=None):
    parser = argparse.ArgumentParser(description="ADR-0010 fixed-interval sampler")
    parser.add_argument("--address", default="127.0.0.1:6379")
    parser.add_argument("--pid", type=int, required=True, help="engine PID")
    parser.add_argument("--engine", choices=["ferrovk", "valkey"], default="ferrovk")
    parser.add_argument("--spec", default=os.environ.get("ADR10_GATE_SPEC"))
    parser.add_argument("--out", required=True)
    parser.add_argument("--interval-ms", type=float, default=100.0)
    parser.add_argument("--duration", type=float, default=0.0)
    parser.add_argument("--exclude-pid", type=int, action="append", default=[])
    parser.add_argument("--stop-file")
    parser.add_argument("--no-fork", action="store_true",
                        help="do not look for a Valkey fork child")
    args = parser.parse_args(argv)
    if not args.spec:
        parser.error("--spec is required (or set ADR10_GATE_SPEC)")
    if args.interval_ms <= 0:
        parser.error("--interval-ms must be > 0")

    yaml = yaml_text(args.spec)
    include_softirq = spec_bool(yaml, "include_softirq", args.spec)
    child_memory = spec_choice(
        yaml, "valkey_child_memory", ("rss", "private_dirty"), args.spec)
    spec_fields = spec_info_fields(args.spec)
    required = list(COMMON_REQUIRED)
    if args.engine == "ferrovk":
        required += FERROVK_REQUIRED

    want_fork = (args.engine == "valkey" and os.name == "posix"
                 and sys.platform.startswith("linux") and not args.no_fork)
    excluded = list(dict.fromkeys(args.exclude_pid + [args.pid, os.getpid()]))

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    # First sample: derive the INFO columns from the live server, validate the
    # required counters and the PID before writing any CSV.
    client = Client(args.address)
    fields_map = info_fields(client)
    missing = validate_required(fields_map, args.engine, required)
    if missing:
        sys.exit(f"missing required INFO counters for {args.engine}: "
                 + ", ".join(missing))
    pid_error = validate_pid(fields_map, args.pid)
    if pid_error:
        sys.exit(pid_error)
    discovered = sorted(
        key for key in fields_map
        if key.startswith(PREFIXES)
    )
    fields = sorted(set(required) | set(spec_fields) | set(discovered))

    interval_ns = int(args.interval_ms * 1_000_000)
    start = time.perf_counter_ns()
    next_at = start
    prev_wall = time.monotonic_ns()
    prev_system = system_jiffies()
    prev_excluded = {}
    for pid in excluded:
        tree = proc_tree_jiffies(pid)
        prev_excluded[pid] = tree_total_jiffies(tree) if tree else 0
    rows = 0
    samples_with_error = 0
    try:
        hz = os.sysconf("SC_CLK_TCK") if os.name == "posix" else 100
    except (ValueError, OSError):
        hz = 100

    with open(args.out, "w", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(
            ["wall_time", "elapsed_ms"]
            + fields
            + [
                "engine_pid",
                "engine_rss_bytes",
                "fork_child_pids",
                "fork_child_rss_bytes",
                "fork_child_private_dirty_bytes",
                "reference_child_memory_source",
                "reference_child_memory_bytes",
                "mem_available_bytes",
                "engine_user_jiffies",
                "engine_system_jiffies",
                "engine_children_user_jiffies",
                "engine_children_system_jiffies",
                "system_user_jiffies",
                "system_nice_jiffies",
                "system_system_jiffies",
                "system_irq_jiffies",
                "system_softirq_jiffies",
                "system_steal_jiffies",
                "system_idle_jiffies",
                "system_busy_jiffies",
                "excluded_cpu_jiffies",
                "other_cpu_jiffies",
                "other_cpu_pct_of_core",
                "busy_cpu_pct_of_all_cores",
                "irq_cpu_pct_of_core",
                "softirq_cpu_pct_of_core",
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

            rss = proc_rss(args.pid)
            child_pids = proc_children(args.pid) if want_fork else []
            child_rss = 0
            child_private = 0
            for child in child_pids:
                child_rss += proc_rss(child) or 0
                child_private += proc_private_dirty(child) or 0
            reference = child_private if child_memory == "private_dirty" else child_rss

            wall = time.monotonic_ns()
            wall_s = (wall - prev_wall) / 1e9 if wall > prev_wall else 0.0
            system_now = system_jiffies()
            engine_tree = proc_tree_jiffies(args.pid)
            own_stat = proc_stat_jiffies(args.pid)
            child_user = child_system = None
            if engine_tree is not None and own_stat is not None:
                child_user = engine_tree["user"] - own_stat[0]
                child_system = engine_tree["system"] - own_stat[1]
            excluded_total = 0
            for pid in excluded:
                tree = proc_tree_jiffies(pid)
                total = tree_total_jiffies(tree) if tree else 0
                excluded_total += max(0, total - prev_excluded.get(pid, total))
                prev_excluded[pid] = total
            other_pct = ""
            busy_pct = ""
            irq_pct = ""
            softirq_pct = ""
            system_busy = None
            other_jiffies = None
            excluded_delta = None
            if system_now is not None and prev_system is not None and wall_s > 0:
                system_busy = system_busy_jiffies(system_now, include_softirq)
                prev_busy = system_busy_jiffies(prev_system, include_softirq)
                busy_delta = system_busy - prev_busy
                excluded_delta = excluded_total
                # No per-sample clamp: a negative share is evidence the
                # exclude set is over-counted and must be visible.
                other_jiffies = busy_delta - excluded_delta
                other_pct = f"{100.0 * other_jiffies / hz / wall_s:.3f}"
                busy_pct = f"{100.0 * busy_delta / hz / wall_s:.3f}"
                irq_delta = system_now["irq"] - prev_system["irq"]
                soft_delta = system_now["softirq"] - prev_system["softirq"]
                irq_pct = f"{100.0 * irq_delta / hz / wall_s:.3f}"
                softirq_pct = f"{100.0 * soft_delta / hz / wall_s:.3f}"
            prev_system = system_now
            prev_wall = wall
            available = mem_available_bytes()

            row = [
                datetime.now(timezone.utc).isoformat(timespec="microseconds"),
                f"{elapsed / 1_000_000:.3f}",
            ]
            for name in fields:
                row.append(values.get(name, ""))
            row.extend([
                str(args.pid),
                "" if rss is None else str(rss),
                ";".join(str(p) for p in child_pids),
                str(child_rss) if child_pids else "",
                str(child_private) if child_pids else "",
                child_memory,
                str(reference) if child_pids else "",
                "" if available is None else str(available),
                "" if engine_tree is None else str(engine_tree["user"]),
                "" if engine_tree is None else str(engine_tree["system"]),
                "" if child_user is None else str(child_user),
                "" if child_system is None else str(child_system),
                "" if system_now is None else str(system_now["user"]),
                "" if system_now is None else str(system_now["nice"]),
                "" if system_now is None else str(system_now["system"]),
                "" if system_now is None else str(system_now["irq"]),
                "" if system_now is None else str(system_now["softirq"]),
                "" if system_now is None else str(system_now["steal"]),
                "" if system_now is None else str(system_now["idle"]),
                "" if system_busy is None else str(system_busy),
                "" if excluded_delta is None else str(excluded_delta),
                "" if other_jiffies is None else str(other_jiffies),
                other_pct,
                busy_pct,
                irq_pct,
                softirq_pct,
                error,
            ])
            writer.writerow(row)
            fh.flush()
            rows += 1
            if error:
                samples_with_error += 1

    client.close()
    print(json.dumps({
        "samples": rows,
        "samples_with_error": samples_with_error,
        "info_fields": len(fields),
        "fork_sampled": want_fork,
        "include_softirq": include_softirq,
        "valkey_child_memory": child_memory,
        "out": args.out,
    }))
    return 0


if __name__ == "__main__":
    sys.exit(main())
