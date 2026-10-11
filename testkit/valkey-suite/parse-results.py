#!/usr/bin/env python3
"""Extract individual Valkey Tcl test outcomes from a runtest text log."""
import argparse
import json
import re
from collections import defaultdict
from pathlib import Path

ANSI = re.compile(r"\x1b\[[0-9;]*m")
RESULT = re.compile(r"\[(ok|err|exception|skip|ignore)\]:\s*(.*)$")
START = re.compile(r"^starting test\s+(.*)$")
DONE = re.compile(r"^\[[^]]*done\]:\s*(unit/[^ ]+)")
TESTING = re.compile(r"^Testing\s+(unit/[^\s]+)")
SOURCE = re.compile(r"\bin (tests/unit/[^\s:]+\.tcl)")
ELAPSED = re.compile(r"\s+\(\d+ ms\)$")


def parse(path, default_unit="", exit_code=None):
    raw = path.read_text(errors="replace")
    lines = ANSI.sub("", raw).splitlines()
    current_unit = default_unit
    pending = ""
    block_counts = {}
    records = []
    for line in lines:
        match = TESTING.match(line)
        if match:
            current_unit = match.group(1)
            pending = ""
            continue
        match = DONE.match(line)
        if match:
            current_unit = match.group(1)
            pending = ""
            continue
        match = START.match(line)
        if match:
            pending = match.group(1).strip()
            continue
        # Output from a test command can share a line with a status result
        # (for example, while the runner prints AOF rewrite progress).
        match = RESULT.search(line)
        if not match:
            continue
        result, detail = match.groups()
        if result == "ignore":
            result = "skip"
        detail = detail.strip()
        if result == "err" and ("timeout" in detail.lower() or "[TIMEOUT]" in detail):
            result = "timeout"
        source = SOURCE.search(detail)
        unit = ("unit/" + source.group(1).removeprefix("tests/unit/").removesuffix(".tcl")) if source else current_unit
        reason = ""
        tag = ""
        scope = "test"
        name = detail
        if result == "ok":
            name = ELAPSED.sub("", detail)
        elif result == "skip":
            # Tag-gated and unsupported tests include the reason after a colon.
            separators = (": Tag:", ": Not supported", ": Other server path", ": large memory")
            for separator in separators:
                if separator in detail:
                    name, reason = detail.split(separator, 1)
                    reason = separator[2:] + reason
                    tag_match = re.search(r"Tag:\s*([^ ]+)", reason)
                    tag = tag_match.group(1) if tag_match else ""
                    break
            if (detail == "Not supported on external server"
                    or detail.startswith("Tag:")
                    or detail == "large memory flag not provided"
                    or detail == "Other server path not provided"):
                block_counts[unit] = block_counts.get(unit, 0) + 1
                name = f"(harness skip block {block_counts[unit]})"
                reason = detail
                if detail == "Not supported on external server":
                    tag = "external:skip"
                elif detail.startswith("Tag:"):
                    tag_match = re.search(r"Tag:\s*([^ ]+)", detail)
                    tag = tag_match.group(1) if tag_match else ""
                elif detail == "large memory flag not provided":
                    tag = "large-memory"
                elif detail == "Other server path not provided":
                    tag = "needs:other-server"
                scope = "block"
        elif result in ("err", "exception"):
            if " in tests/" in detail:
                name = detail.split(" in tests/", 1)[0]
            elif pending:
                name = pending
        if not name or name.startswith("Not supported"):
            name = pending or name
        records.append({"unit": unit, "test": name.strip(), "result": result,
                        "scope": scope, "detail": detail, "reason": reason.strip(), "tag": tag})
        pending = ""

    if exit_code is not None and exit_code.exists():
        code = exit_code.read_text().strip()
        if code == "124":
            records.append({"unit": current_unit, "test": pending or "(active test at outer timeout)",
                            "result": "timeout", "scope": "test", "detail": "outer timeout", "reason": "", "tag": ""})
    occurrences = defaultdict(int)
    for rec in records:
        key = (rec["unit"], rec["test"])
        occurrences[key] += 1
        rec["occurrence"] = occurrences[key]
    return records


def read_applicable(path):
    entries = []
    for line_number, line in enumerate(path.read_text().splitlines(), 1):
        if not line.strip():
            continue
        fields = line.split("\t")
        if len(fields) != 3:
            raise ValueError(f"{path}:{line_number}: expected unit<TAB>occurrence<TAB>name")
        unit, occurrence, name = fields
        entries.append((unit, int(occurrence), name))
    return entries


def score(records, applicable):
    outcomes = {(r["unit"], r["occurrence"], r["test"]): r["result"] for r in records}
    passed = failed = missing = 0
    issues = []
    for entry in applicable:
        result = outcomes.get(entry)
        if result is None:
            missing += 1
            issues.append((entry, "missing"))
        elif result == "ok":
            passed += 1
        else:
            failed += 1
            issues.append((entry, result))
    print(f"passed: {passed}\nfailed: {failed}\nmissing: {missing}")
    for (unit, occurrence, name), status in issues:
        print(f"{status}\t{unit}\t{occurrence}\t{name}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("raw_log", type=Path)
    ap.add_argument("--unit", help="unit name, e.g. unit/type/string")
    ap.add_argument("--exit-code", type=Path)
    ap.add_argument("--json", action="store_true", help="emit JSON records")
    ap.add_argument("--score", type=Path, metavar="APPLICABLE_LIST",
                    help="score parsed outcomes against a unit/occurrence/name list")
    args = ap.parse_args()
    records = parse(args.raw_log, args.unit or "", args.exit_code)
    if args.score:
        score(records, read_applicable(args.score))
        return
    if args.json:
        print(json.dumps(records, indent=2))
    else:
        for rec in records:
            print("\t".join((rec["unit"], str(rec["occurrence"]), rec["test"], rec["result"], rec["reason"] or rec["detail"])))


if __name__ == "__main__":
    main()
