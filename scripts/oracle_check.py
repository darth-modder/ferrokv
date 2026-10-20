#!/usr/bin/env python3
"""Check differential/replay summaries against testkit/oracle/registers.json.
Usage: oracle_check.py REGISTERS DIFFERENTIAL_SUMMARY REPLAY_SUMMARY   (exit 1 on any unregistered diff)
       oracle_check.py --self-test
"""
import json, sys


def check(reg, kind, summary):
    errs = []
    if summary.get("generator_hash") != reg["gate_config"]["generator_hash"]:
        errs.append(f"{kind}: generator hash {summary.get('generator_hash')} != registered")
    if summary.get("skipped_active_expiry_commands", 0) > 0:
        errs.append(f"{kind}: {summary['skipped_active_expiry_commands']} active-expiry commands were skipped "
                    "(the server must run with --enable-debug-command yes)")
    known = reg["known_open"].get(kind, {})
    flaky = reg.get("timing_flaky", {})
    flaky_total = 0
    for name, n in summary.get("buckets", {}).items():
        if name in flaky.get("names", []) and name not in known:
            flaky_total += n
            if n > flaky["per_bucket_max"]:
                errs.append(f"{kind}: timing-flaky bucket {name} {n} exceeds {flaky['per_bucket_max']}")
        elif name not in known:
            errs.append(f"{kind}: unregistered bucket {name} ({n})")
        elif n > known[name]:
            errs.append(f"{kind}: bucket {name} {n} exceeds ceiling {known[name]}")
    if flaky_total > flaky.get("total_max", 0):
        errs.append(f"{kind}: timing-flaky buckets total {flaky_total} exceeds {flaky['total_max']}")
    for cls in ("exemptions", "identity", "expected_stubs"):
        for name in summary.get(cls, {}):
            if name not in reg[cls]:
                errs.append(f"{kind}: {cls} entry {name} not in the register")
    p1 = summary.get("p1_deferred", {})
    if isinstance(p1, dict):
        for name in p1:
            if name not in reg["p1_deferred"]:
                errs.append(f"{kind}: p1_deferred label {name} not in the register")
    return errs


def self_test():
    reg = {"gate_config": {"generator_hash": "h"}, "known_open": {"differential": {"INFO": 5}},
           "timing_flaky": {"names": ["TTL"], "per_bucket_max": 2, "total_max": 3}, "exemptions": ["A"],
           "identity": [], "expected_stubs": [], "p1_deferred": ["DUMP:list"]}
    ok = {"generator_hash": "h", "buckets": {"INFO": 5}, "exemptions": {"A": 9}, "p1_deferred": {"DUMP:list": 2}}
    assert check(reg, "differential", ok) == []
    assert check(reg, "differential", dict(ok, buckets={"INFO": 6}))
    assert check(reg, "differential", dict(ok, buckets={"GET": 1}))
    assert check(reg, "differential", dict(ok, buckets={"TTL": 2})) == []
    assert check(reg, "differential", dict(ok, buckets={"TTL": 3}))
    assert check(reg, "differential", dict(ok, exemptions={"B": 1}))
    assert check(reg, "differential", dict(ok, p1_deferred={"DUMP:string": 1}))
    assert check(reg, "differential", dict(ok, generator_hash="x"))
    assert check(reg, "replay", dict(ok, buckets={}, skipped_active_expiry_commands=1))
    assert check(reg, "replay", dict(ok, buckets={}, skipped_active_expiry_commands=0)) == []
    print("self-test ok")


def main():
    if sys.argv[1:] == ["--self-test"]:
        return self_test()
    reg = json.load(open(sys.argv[1]))
    errs = check(reg, "differential", json.load(open(sys.argv[2]))) + check(reg, "replay", json.load(open(sys.argv[3])))
    for e in errs:
        print("ORACLE GATE FAIL:", e)
    print("oracle gate:", "FAIL" if errs else "PASS")
    return 1 if errs else 0


if __name__ == "__main__":
    sys.exit(main())
