#!/usr/bin/env python3
"""ADR-0010 (c) step 4e: exact jemalloc proof for reference/engine binaries.

The 0.881 G13 false alarm came from a libc reference build whose `zmalloc.c`
still contains the string `set_jemalloc_bg_thread`. Substring checks and raw
byte scans therefore cannot prove jemalloc. This check requires:

  * Valkey: `--version` contains `malloc=jemalloc-`, and (with `--address`)
    `INFO memory` reports `mem_allocator:jemalloc...`;
  * exact *defined* symbols from `nm --defined-only`:
      Valkey   `je_malloc` and `je_mallctl`
      FerroKV  `_rjem_malloc` and `_rjem_mallocx`
  * no raw-scan PASS.

Usage:
  adr10_bincheck.py BIN [BIN ...] [--engine valkey|ferrovk|auto] [--json]
                    [--address HOST:PORT]

Standard library only; run with python3 -I.
"""
import argparse
import json
import os
import re
import shutil
import socket
import subprocess
import sys

SYMBOL_SETS = {
    "valkey": ["je_malloc", "je_mallctl"],
    "ferrovk": ["_rjem_malloc", "_rjem_mallocx"],
}


def run(cmd, timeout=120):
    try:
        proc = subprocess.run(cmd, stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, timeout=timeout)
    except (OSError, subprocess.TimeoutExpired):
        return None, None
    return proc.returncode, proc.stdout


def defined_symbols(path):
    """Names of defined symbols (no raw scan, no substring search)."""
    nm = shutil.which("nm")
    if not nm:
        return set()
    names = set()
    for extra in ([], ["-D"]):
        code, out = run([nm, "--defined-only", *extra, path])
        if code != 0 or not out:
            continue
        for line in out.decode("utf-8", errors="replace").splitlines():
            parts = line.split()
            if len(parts) < 3:
                continue
            # Default nm output: "<value> <type> <name>".
            name = parts[-1]
            # Strip a possible version suffix (name@@VER / name@VER).
            name = name.split("@", 1)[0]
            if re.fullmatch(r"[A-Za-z_.$][A-Za-z0-9_.$]*", name):
                names.add(name)
    return names


def version_has_jemalloc(path):
    code, out = run([path, "--version"], timeout=30)
    if out is None:
        return False, ""
    text = out.decode("utf-8", errors="replace")
    return ("malloc=jemalloc-" in text), text.strip()


def info_mem_allocator(address):
    """Query INFO memory for mem_allocator. Returns None on any failure."""
    try:
        host, port = address.rsplit(":", 1)
        sock = socket.create_connection((host, int(port)), timeout=5)
    except OSError:
        return None
    try:
        sock.sendall(b"*2\r\n$4\r\nINFO\r\n$6\r\nmemory\r\n")
        data = sock.recv(65536)
    except OSError:
        return None
    finally:
        sock.close()
    text = data.decode("utf-8", errors="replace")
    match = re.search(r"^mem_allocator:(.*)$", text, re.MULTILINE)
    return match.group(1).strip() if match else None


def check(path, engine="auto", address=None):
    result = {
        "binary": os.path.abspath(path),
        "engine": engine,
        "ok": False,
        "defined_symbols": [],
        "matched_set": None,
        "version": None,
        "mem_allocator": None,
    }
    if not os.path.isfile(path):
        result["reason"] = "not a file"
        return result
    symbols = defined_symbols(path)
    result["defined_symbols"] = sorted(symbols)
    candidates = list(SYMBOL_SETS) if engine == "auto" else [engine]
    for name in candidates:
        required = SYMBOL_SETS[name]
        if not all(sym in symbols for sym in required):
            continue
        version_ok = True
        version_text = None
        if name == "valkey":
            version_ok, version_text = version_has_jemalloc(path)
            result["version"] = version_text
        if not version_ok:
            result["reason"] = "--version lacks malloc=jemalloc-"
            continue
        if address is not None:
            allocator = info_mem_allocator(address)
            result["mem_allocator"] = allocator
            if not (allocator or "").startswith("jemalloc"):
                result["reason"] = f"INFO mem_allocator is {allocator!r}, not jemalloc"
                continue
        result["ok"] = True
        result["matched_set"] = name
        result["required_symbols"] = required
        return result
    if "reason" not in result:
        result["reason"] = (
            "no complete set of defined jemalloc symbols: "
            + ", ".join(
                f"{n} needs {SYMBOL_SETS[n]}" for n in candidates
            )
        )
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description="ADR-0010 exact jemalloc proof")
    parser.add_argument("binaries", nargs="+")
    parser.add_argument("--engine", choices=["valkey", "ferrovk", "auto"],
                        default="auto")
    parser.add_argument("--address", help="also require INFO mem_allocator")
    parser.add_argument("--json", action="store_true",
                        help="print machine-readable results")
    args = parser.parse_args(argv)
    results = [check(path, args.engine, args.address) for path in args.binaries]
    if args.json:
        print(json.dumps(results, indent=2))
    else:
        for result in results:
            status = "PASS" if result["ok"] else "FAIL"
            detail = result.get("matched_set") or result.get("reason", "")
            print(f"{status} {result['binary']} [{detail}]")
    return 0 if all(r["ok"] for r in results) else 1


if __name__ == "__main__":
    sys.exit(main())
