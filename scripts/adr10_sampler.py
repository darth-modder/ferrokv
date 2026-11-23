#!/usr/bin/env python3
"""ADR-0010 (c) step 4e: fixed-interval sampler to CSV.

Samples every `--interval-ms`:

  * the engine INFO fields the gate spec names (every `snapshot_*` /
    `eventloop_*` name in its YAML block) plus `rdb_bgsave_in_progress`,
    `used_memory`, `current_cow_size` and the `cmdstat_keys` commandstat;
  * `/proc/<pid>/status` VmRSS for the engine, and on Linux the Valkey fork
    child found through `/proc/<pid>/task/<pid>/children`;
  * `/proc/stat` deltas for the void rule: busy CPU time of processes outside
    the pre-registered set (engine + `--exclude-pid`), as % of one core
    (gate-spec §2.7 `host_load_sample`);
  * `MemAvailable` from `/proc/meminfo` (gate-spec §2.7).

Usage:
  adr10_sampler.py --address 127.0.0.1:6379 --pid 1234 --engine ferrovk \
      --spec gate-spec.md --out samples.csv \
      [--interval-ms 100] [--duration SEC] [--exclude-pid PID ...]
      [--stop-file FILE] [--no-fork]

`--duration 0` samples until the stop file appears or SIGINT. The spec path
defaults to $ADR10_GATE_SPEC. Standard library only; run with python3 -I.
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
INFO_NAME = re.compile(r"(?<![A-Za-z0-9_])((?:snapshot|eventloop)_[A-Za-z0-9_]+)")
BASE_INFO_FIELDS = [
    "rdb_bgsave_in_progress",
    "used_memory",
    "current_cow_size",
    "cmdstat_keys",
]


def _stop(_signum, _frame):
    global _STOP
    _STOP = True


def spec_info_fields(path):
    text = open(path, encoding="utf-8", errors="replace").read()
    blocks = YAML_BLOCK.findall(text)
    if not blocks:
        sys.exit(f"no ```yaml block found in {path}")
    names = set()
    for block in blocks:
        names.update(INFO_NAME.findall(block))
    if not names:
        sys.exit(f"no snapshot_*/eventloop_* names found in the YAML block of {path}")
    return sorted(names)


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
    # `INFO` alone does not always include the commandstats section; ask for
    # it explicitly and merge, so `cmdstat_keys` is present on both engines.
    base = client.cmd("INFO")
    if isinstance(base, Err):
        raise RuntimeError(f"INFO failed: {base!r}")
    out = parse_info(base)
    stats = client.cmd("INFO", "commandstats")
    out.update(parse_info(stats))
    return out


def read_int(path, key, scale=1):
    try:
        with open(path, encoding="ascii", errors="replace") as fh:
            for line in fh:
                if line.startswith(key + ":"):
                    return int(line.split()[1]) * scale
    except OSError:
        return None
    return None


def proc_rss(pid):
    return read_int(f"/proc/{pid}/status", "VmRSS", 1024)


def proc_children(pid):
    path = f"/proc/{pid}/task/{pid}/children"
    try:
        with open(path, encoding="ascii", errors="replace") as fh:
            return [int(part) for part in fh.read().split()]
    except (OSError, ValueError):
        return []


def proc_cpu_seconds(pid):
    """utime + stime from /proc/<pid>/stat, in seconds; None if gone."""
    try:
        with open(f"/proc/{pid}/stat", encoding="ascii", errors="replace") as fh:
            text = fh.read()
    except OSError:
        return None
    close = text.rfind(")")
    if close < 0:
        return None
    fields = text[close + 2:].split()
    if len(fields) < 13:
        return None
    ticks = int(fields[11]) + int(fields[12])
    try:
        hz = os.sysconf("SC_CLK_TCK")
    except (ValueError, OSError):
        hz = 100
    return ticks / hz


def proc_stat_busy_jiffies():
    """Busy jiffies from the aggregate `cpu` line (idle/iowait excluded)."""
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
    return sum(values[:3]) + sum(values[5:8])


def mem_available_bytes():
    return read_int("/proc/meminfo", "MemAvailable", 1024)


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

    fields = sorted(set(BASE_INFO_FIELDS) | set(spec_info_fields(args.spec)))
    want_fork = (args.engine == "valkey" and os.name == "posix"
                 and sys.platform.startswith("linux") and not args.no_fork)
    excluded = set(args.exclude_pid) | {args.pid, os.getpid()}

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    interval_ns = int(args.interval_ms * 1_000_000)
    start = time.perf_counter_ns()
    next_at = start
    client = None
    prev_busy = proc_stat_busy_jiffies()
    prev_wall = time.monotonic_ns()
    prev_cpu = {pid: (proc_cpu_seconds(pid) or 0.0) for pid in excluded}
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
                "mem_available_bytes",
                "other_cpu_pct_of_core",
                "busy_cpu_pct_of_all_cores",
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
                if client is None:
                    client = Client(args.address)
                values = info_fields(client)
            except (OSError, RuntimeError) as exc:
                error = f"info: {exc}"
                if client is not None:
                    client.close()
                    client = None

            rss = proc_rss(args.pid)
            child_pids = proc_children(args.pid) if want_fork else []
            child_rss = 0
            for child in child_pids:
                child_rss += proc_rss(child) or 0

            wall = time.monotonic_ns()
            wall_s = (wall - prev_wall) / 1e9 if wall > prev_wall else 0.0
            busy = proc_stat_busy_jiffies()
            other_pct = ""
            busy_pct = ""
            if busy is not None and prev_busy is not None and wall_s > 0:
                busy_delta_s = (busy - prev_busy) / hz
                busy_pct = f"{100.0 * busy_delta_s / wall_s:.3f}"
                excluded_s = 0.0
                for pid in excluded:
                    cpu = proc_cpu_seconds(pid)
                    if cpu is None:
                        continue
                    previous = prev_cpu.get(pid)
                    if previous is not None and cpu >= previous:
                        excluded_s += cpu - previous
                    prev_cpu[pid] = cpu
                other_s = max(0.0, busy_delta_s - excluded_s)
                other_pct = f"{100.0 * other_s / wall_s:.3f}"
            prev_busy = busy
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
                "" if available is None else str(available),
                other_pct,
                busy_pct,
                error,
            ])
            writer.writerow(row)
            fh.flush()
            rows += 1
            if error:
                samples_with_error += 1

    if client is not None:
        client.close()
    print(json.dumps({
        "samples": rows,
        "samples_with_error": samples_with_error,
        "info_fields": len(fields),
        "fork_sampled": want_fork,
        "out": args.out,
    }))
    return 0


if __name__ == "__main__":
    sys.exit(main())
