#!/usr/bin/env python3
"""ADR-0010 (c) step 4e: G2 host-noise control process.

Sleeps 1 ms in a loop and records every gap greater than 2 ms with its
timestamp (gate-spec §2.7 `control_gap`; YAML `common.void.criteria`). The rig
runs this beside a G2 rep; a gap inside the rep window voids the rep.

Usage:
  adr10_control_gap.py --out gaps.csv [--duration SEC] [--interval-ms 1]
                       [--gap-ms 2] [--stop-file FILE]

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


def main(argv=None):
    parser = argparse.ArgumentParser(description="ADR-0010 control-gap probe")
    parser.add_argument("--out", required=True, help="CSV output path")
    parser.add_argument("--duration", type=float, default=0.0,
                        help="seconds; 0 runs until --stop-file or SIGINT")
    parser.add_argument("--interval-ms", type=float, default=1.0)
    parser.add_argument("--gap-ms", type=float, default=2.0)
    parser.add_argument("--stop-file")
    args = parser.parse_args(argv)
    if args.interval_ms <= 0:
        parser.error("--interval-ms must be > 0")
    if args.gap_ms <= 0:
        parser.error("--gap-ms must be > 0")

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
            if gap > threshold_ns:
                gap_ms = gap / 1_000_000
                gaps += 1
                max_gap_ms = max(max_gap_ms, gap_ms)
                writer.writerow([
                    datetime.now(timezone.utc).isoformat(timespec="microseconds"),
                    f"{elapsed / 1_000_000:.3f}",
                    f"{gap_ms:.6f}",
                ])
                fh.flush()

    print(json.dumps({
        "samples": samples,
        "gaps_over_threshold": gaps,
        "threshold_ms": args.gap_ms,
        "max_gap_ms": max_gap_ms,
        "duration_ms": (time.perf_counter_ns() - start) / 1_000_000,
        "out": args.out,
    }))
    return 0


if __name__ == "__main__":
    sys.exit(main())
