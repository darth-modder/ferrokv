#!/usr/bin/env python3
"""Known-bug recall control for the pinned phase-2b server."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent))
from differential import Conn, GENERATOR_HASH, encoded, same_special
from replay import Capture, canonical_stream, stream_form_diff


def direct(a, b, commands):
    a.call([b"FLUSHALL"])
    b.call([b"FLUSHALL"])
    a.call([b"SELECT", b"0"])
    b.call([b"SELECT", b"0"])
    outcome = []
    for command in commands:
        left, right = a.call(command), b.call(command)
        outcome.append((left, right))
    return outcome


def capture_pair(a, b, commands, preselect=None):
    direct(a, b, [])
    if preselect is not None:
        a.call([b"SELECT", str(preselect).encode()])
        b.call([b"SELECT", str(preselect).encode()])
    va, old = Capture(a.sock.getpeername()[1], empty_rdb=True), Capture(b.sock.getpeername()[1])
    try:
        for command in commands:
            a.call(command)
            b.call(command)
        return va.finish(), old.finish()
    finally:
        for capture in (va, old):
            if capture.thread.is_alive():
                capture.finish()


def run(args):
    va, old = Conn(args.valkey_port), Conn(args.old_port)
    cases = {}
    try:
        commands = [[b"SET", b"memory", b"hello"]]
        direct(va, old, commands)
        query = [b"MEMORY", b"USAGE", b"memory"]
        v, f = va.call(query), old.call(query)
        cases["M1_memory_exact"] = {"recalled": not same_special(query, v, f, va, old)[0],
                                    "reproduction": encoded(commands + [query]), "valkey": encoded(v), "old": encoded(f)}
        query = [b"SCAN", b"0", b"COUNT", b"0"]
        v, f = va.call(query), old.call(query)
        cases["M1_scan_error"] = {"recalled": not same_special(query, v, f, va, old)[0],
                                  "reproduction": encoded([query]), "valkey": encoded(v), "old": encoded(f)}
        commands = [[b"SET", b"abc", b"abc"], [b"GETRANGE", b"abc", b"0", b"-100"]]
        replies = direct(va, old, commands)
        cases["H5_getrange"] = {"recalled": replies[-1][0] != replies[-1][1],
                                 "reproduction": encoded(commands), "valkey": encoded(replies[-1][0]),
                                 "old": encoded(replies[-1][1])}
        streams = capture_pair(va, old, [[b"SET", b"counter", b"1", b"EX", b"3600"],
                                          [b"INCR", b"counter"], [b"APPEND", b"counter", b"x"]])
        cases["H1_incr_append_ttl"] = {"recalled": stream_form_diff(*streams) is not None,
                                       "reproduction": encoded([[b"SET", b"counter", b"1", b"EX", b"3600"],
                                                                 [b"INCR", b"counter"], [b"APPEND", b"counter", b"x"]]),
                                       "valkey_stream": encoded(canonical_stream(streams[0])),
                                       "old_stream": encoded(canonical_stream(streams[1]))}
        streams = capture_pair(va, old, [[b"SET", b"source", b"x"],
                                          [b"COPY", b"source", b"target", b"DB", b"5"]])
        cases["H1_copy_db"] = {"recalled": stream_form_diff(*streams) is not None,
                                "reproduction": encoded([[b"SET", b"source", b"x"],
                                                          [b"COPY", b"source", b"target", b"DB", b"5"]]),
                                "valkey_stream": encoded(canonical_stream(streams[0])),
                                "old_stream": encoded(canonical_stream(streams[1]))}
        direct(va, old, [])
        capture_v = Capture(args.valkey_port, empty_rdb=True, replica_db=3)
        capture_old = Capture(args.old_port, replica_db=3)
        db0_v, db0_old = Conn(args.valkey_port), Conn(args.old_port)
        try:
            db0_v.call([b"SET", b"after", b"1"])
            db0_old.call([b"SET", b"after", b"1"])
            streams = capture_v.finish(), capture_old.finish()
        finally:
            db0_v.close()
            db0_old.close()
        cases["H1_missing_select"] = {"recalled": stream_form_diff(*streams) is not None,
                                       "reproduction": encoded([[b"SELECT", b"3"], [b"SYNC"],
                                                                 [b"SELECT", b"0"], [b"SET", b"after", b"1"]]),
                                       "valkey_stream": encoded(canonical_stream(streams[0])),
                                       "old_stream": encoded(canonical_stream(streams[1]))}
        streams = capture_pair(va, old, [[b"DEL", b"never-existed"]])
        cases["L2_missing_del"] = {"recalled": stream_form_diff(*streams) is not None,
                                   "reproduction": encoded([[b"DEL", b"never-existed"]]),
                                   "valkey_stream": encoded(canonical_stream(streams[0])),
                                   "old_stream": encoded(canonical_stream(streams[1]))}
        result = {"generator_hash": GENERATOR_HASH, "old_commit": "aeb4dc8", "cases": cases,
                  "all_recalled": all(row["recalled"] for row in cases.values())}
        Path(args.output).write_text(json.dumps(result, indent=2) + "\n")
        print(json.dumps({"generator_hash": GENERATOR_HASH, "recalled":
                          {key: row["recalled"] for key, row in cases.items()},
                          "all_recalled": result["all_recalled"]}))
        return 0 if result["all_recalled"] else 1
    finally:
        va.close()
        old.close()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--valkey-port", type=int, default=16500)
    p.add_argument("--old-port", type=int, default=16505)
    p.add_argument("--output", required=True)
    return run(p.parse_args())


if __name__ == "__main__":
    raise SystemExit(main())
