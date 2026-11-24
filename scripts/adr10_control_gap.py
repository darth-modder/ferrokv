#!/usr/bin/env python3
"""ADR-0010 (c) step 4e: G2 host-noise control process.

Sleeps `--interval-ms` in a loop and records every gap greater than `--gap-ms`
with its timestamp (gate-spec §2.7 `control_gap`; YAML
`common.void.criteria.control_gap`). Both are required arguments: the gate's
1 ms / 2 ms values must not live as code defaults.

`--core N` pins the probe to one CPU (Linux sched_setaffinity). The JSON
summary carries a self-check: sample count, mean/min/max gap, and whether the
mean gap stayed within [0.5, 3] x the requested interval (a self-check, never
a void criterion).

Usage:
  adr10_control_gap.py --out gaps.csv --interval-ms 1 --gap-ms 2 \
      [--duration SEC] [--core N] [--stop-file FILE]

Writes `wall_time,elapsed_ms,gap_ms` rows for gaps only, and prints a JSON
summary on stdout. Standard library only; run with python3 -I.
"""
import argparse
import csv
import json
import os
import signal
import sys
import time
from datetime import datetime, timezone

_STOP = False


def _stop(_signum, _frame):
    global _STOP
    _STOP = True


def pin_core(core):
    try:
        cpus = os.sched_getaffinity(0)
    except AttributeError:
        sys.exit("--core requires Linux sched_setaffinity")
    if core not in cpus:
        sys.exit(f"--core {core} is not in the allowed CPU set {sorted(cpus)}")
    os.sched_setaffinity(0, {core})


def main(argv=None):
    parser = argparse.ArgumentParser(description="ADR-0010 control-gap probe")
    parser.add_argument("--out", required=True, help="CSV output path")
    parser.add_argument("--interval-ms", type=float, required=True,
                        help="control sleep (gate-spec control_sleep_ms)")
    parser.add_argument("--gap-ms", type=float, required=True,
                        help="gap threshold (gate-spec void_gap_ms)")
    parser.add_argument("--duration", type=float, default=0.0,
                        help="seconds; 0 runs until --stop-file or SIGINT")
    parser.add_argument("--core", type=int, help="pin the probe to one CPU")
    parser.add_argument("--stop-file")
    args = parser.parse_args(argv)
    if args.interval_ms <= 0:
        parser.error("--interval-ms must be > 0")
    if args.gap_ms <= 0:
        parser.error("--gap-ms must be > 0")
    if args.core is not None:
        pin_core(args.core)

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    interval_ns = int(args.interval_ms * 1_000_000)
    threshold_ns = args.gap_ms * 1_000_000
    start = time.perf_counter_ns()
    previous = start
    target = start
    samples = 0
    gaps = 0
    max_gap_ms = 0.0
    min_gap_ms = float("inf")
    total_gap_ms = 0.0

    with open(args.out, "w", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(["wall_time", "elapsed_ms", "gap_ms"])
        while not _STOP:
            target += interval_ns
            now = time.perf_counter_ns()
            if now < target:
                time.sleep((target - now) / 1_000_000_000)
            now = time.perf_counter_ns()
            elapsed = now - start
            if args.duration > 0 and elapsed >= args.duration * 1_000_000_000:
                break
            if args.stop_file and os.path.exists(args.stop_file):
                break
            gap = now - previous
            previous = now
            samples += 1
            gap_ms = gap / 1_000_000
            min_gap_ms = min(min_gap_ms, gap_ms)
            total_gap_ms += gap_ms
            if gap > threshold_ns:
                gaps += 1
                max_gap_ms = max(max_gap_ms, gap_ms)
                writer.writerow([
                    datetime.now(timezone.utc).isoformat(timespec="microseconds"),
                    f"{elapsed / 1_000_000:.3f}",
                    f"{gap_ms:.6f}",
                ])
                fh.flush()

    mean_gap_ms = total_gap_ms / samples if samples else 0.0
    if samples == 0:
        min_gap_ms = 0.0
    self_check_ok = (
        samples > 0
        and 0.5 * args.interval_ms <= mean_gap_ms <= 3.0 * args.interval_ms
        and min_gap_ms >= 0.0
    )
    print(json.dumps({
        "samples": samples,
        "gaps_over_threshold": gaps,
        "threshold_ms": args.gap_ms,
        "interval_ms": args.interval_ms,
        "mean_gap_ms": mean_gap_ms,
        "min_gap_ms": min_gap_ms,
        "max_gap_ms": max_gap_ms,
        "self_check_ok": self_check_ok,
        "core": args.core,
        "duration_ms": (time.perf_counter_ns() - start) / 1_000_000,
        "out": args.out,
    }))
    return 0


if __name__ == "__main__":
    sys.exit(main())
