#!/usr/bin/env python3
"""ADR-0010 (c) step 4e: jemalloc-symbol check for reference/engine binaries.

Fails if a FerroKV or Valkey binary lacks jemalloc symbols. This is the guard
for the 0.881 G13 false alarm, where the reference build was not jemalloc
(Fable add 9; gate-spec §3.15 negative proof).

Usage:
  adr10_bincheck.py BIN [BIN ...] [--marker NAME ...] [--json]

Symbol sources, in order: `nm -a`, `nm -D`, `readelf -sW`, `dumpbin /symbols`
on Windows, then a raw byte scan of the file. Exit 0 only if every binary
matches at least one marker. Standard library only; run with python3 -I.
"""
import argparse
import json
import os
import shutil
import subprocess
import sys

DEFAULT_MARKERS = [
    "je_malloc",
    "je_free",
    "je_mallctl",
    "je_malloc_stats_print",
    "malloc_stats_print",
    "mallctl",
    "_rjem_malloc",
    "rjem_malloc",
    "jemalloc_version",
    "jemalloc",
]


def run(cmd):
    try:
        proc = subprocess.run(cmd, stdout=subprocess.PIPE,
                              stderr=subprocess.DEVNULL, timeout=120)
    except (OSError, subprocess.TimeoutExpired):
        return None
    if proc.returncode != 0:
        return None
    return proc.stdout


def symbol_text(path):
    """Return a text blob of the binary's symbol names, or None."""
    attempts = []
    if os.name == "nt":
        dumpbin = shutil.which("dumpbin")
        if dumpbin:
            attempts.append([dumpbin, "/symbols", path])
    nm = shutil.which("nm")
    if nm:
        attempts.append([nm, "-a", path])
        attempts.append([nm, "-D", path])
    readelf = shutil.which("readelf")
    if readelf:
        attempts.append([readelf, "-sW", path])
    for cmd in attempts:
        out = run(cmd)
        if out:
            return out.decode("utf-8", errors="replace")
    return None


def raw_scan(path, markers):
    try:
        size = os.path.getsize(path)
    except OSError:
        return None
    if size > 512 * 1024 * 1024:
        return None
    with open(path, "rb") as fh:
        data = fh.read()
    found = []
    for marker in markers:
        if marker.encode() in data:
            found.append(marker)
    return found


def check(path, markers):
    if not os.path.isfile(path):
        return {"binary": path, "ok": False, "reason": "not a file", "matched": []}
    text = symbol_text(path)
    matched = []
    if text is not None:
        matched = [m for m in markers if m in text]
    source = "symbols"
    if not matched:
        found = raw_scan(path, markers)
        if found is not None:
            matched = found
            source = "raw-scan"
    ok = bool(matched)
    result = {
        "binary": os.path.abspath(path),
        "ok": ok,
        "source": source if matched else (source if text is not None else "none"),
        "matched": matched,
    }
    if not ok:
        result["reason"] = "no jemalloc symbol marker found"
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description="ADR-0010 jemalloc symbol check")
    parser.add_argument("binaries", nargs="+")
    parser.add_argument("--marker", action="append", default=[],
                        help="extra marker substring (repeatable)")
    parser.add_argument("--json", action="store_true",
                        help="print machine-readable results")
    args = parser.parse_args(argv)
    markers = list(DEFAULT_MARKERS) + args.marker
    results = [check(path, markers) for path in args.binaries]
    if args.json:
        print(json.dumps(results, indent=2))
    else:
        for result in results:
            status = "PASS" if result["ok"] else "FAIL"
            detail = ", ".join(result["matched"][:4]) or result.get("reason", "")
            print(f"{status} {result['binary']} [{result.get('source', '')}] {detail}")
    return 0 if all(r["ok"] for r in results) else 1


if __name__ == "__main__":
    sys.exit(main())
