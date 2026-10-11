#!/usr/bin/env python3
"""Offline analysis of a P0-3 Windows-alternative run directory.

Stdlib only. Run with::

    python3 -I analyze-p0-3.py <run-dir> [--lists DIR] [--json OUT] [--md OUT]

For every target/profile directory it reports, against the applicable Valkey
9.1.2 test list:

* pass / fail / missing counts;
* missing broken down by reason (Tcl exception, server death, timeout,
  never started, unclassified);
* fail broken down by cause (missing command, DEBUG, persistence, crash,
  timeout, other wrong result);
* a crash table (unit, test, class, server log file).

Everything is classified only from evidence in the downloaded logs; anything
that cannot be classified is labelled ``unclassified``.
"""

import argparse
import json
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

ANSI = re.compile(r"\x1b\[[0-9;]*m")
RESULT = re.compile(r"\[(ok|err|exception|skip|ignore)\]:\s*(.*)$")
START = re.compile(r"^starting test\s+(.*)$")
DONE = re.compile(r"^\[[^]]*done\]:\s*(unit/[^ ]+)")
TESTING = re.compile(r"^Testing\s+(unit/[^\s]+)")
SOURCE = re.compile(r"\bin (tests/unit/[^\s:]+\.tcl)")
ELAPSED = re.compile(r"\s+\(\d+ ms\)$")
EXCEPTION = re.compile(r"\[exception\]:\s*(.*)$")
SERVER_TEST = re.compile(r"### Starting test (.*?) in tests/unit/([^\s.]+)\.tcl")

# Most specific first. Used both here and in run-suite-wsl.sh crash_signature().
CRASH_PATTERNS = [
    ("signal", re.compile(r"crashed by signal")),
    ("assertion", re.compile(r"ASSERTION FAILED")),
    ("fork-child-report", re.compile(r"Child failed reporting")),
    ("guru-meditation", re.compile(r"Guru Meditation")),
]

PERSISTENCE = re.compile(
    r"\b(BGSAVE|BGREWRITEAOF|SAVE|DUMP|RESTORE|checkpoint|rdb|aof)\b", re.I
)
MISSING_COMMAND = re.compile(r"unknown command", re.I)
DEBUG_COMMAND = re.compile(r"unknown command .*debug|debug.*not supported", re.I)
CRASH_HINT = re.compile(
    r"connection refused|I/O error reading reply|connection reset|broken pipe|"
    r"crashed by signal|Guru Meditation|Bad file descriptor|server.*(?:died|closed)",
    re.I,
)
TIMEOUT_HINT = re.compile(r"timeout|timed out|\[TIMEOUT\]", re.I)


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


def parse_unit(raw_path, default_unit, exit_code):
    """Parse one unit's raw.log into outcome records (mirrors parse-results.py)."""
    if not raw_path.exists():
        return None
    text = ANSI.sub("", raw_path.read_text(errors="replace"))
    current_unit = default_unit
    pending = ""
    block_counts = {}
    records = []
    lines = text.splitlines()
    for index, line in enumerate(lines):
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
        unit = (
            "unit/" + source.group(1).removeprefix("tests/unit/").removesuffix(".tcl")
            if source
            else current_unit
        )
        reason = ""
        tag = ""
        scope = "test"
        name = detail
        if result == "ok":
            name = ELAPSED.sub("", detail)
        elif result == "skip":
            separators = (": Tag:", ": Not supported", ": Other server path", ": large memory")
            for separator in separators:
                if separator in detail:
                    name, reason = detail.split(separator, 1)
                    reason = separator[2:] + reason
                    tag_match = re.search(r"Tag:\s*([^ ]+)", reason)
                    tag = tag_match.group(1) if tag_match else ""
                    break
            if (
                detail == "Not supported on external server"
                or detail.startswith("Tag:")
                or detail == "large memory flag not provided"
                or detail == "Other server path not provided"
            ):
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
        evidence = ""
        if result in ("err", "exception"):
            for following in lines[index + 1 : index + 6]:
                candidate = following.strip()
                if not candidate or RESULT.search(candidate) or START.match(candidate):
                    continue
                evidence = candidate
                break
        records.append(
            {
                "unit": unit,
                "test": name.strip(),
                "result": result,
                "scope": scope,
                "detail": detail,
                "evidence": evidence,
                "reason": reason.strip(),
                "tag": tag,
            }
        )
        pending = ""
    if exit_code == 124:
        records.append(
            {
                "unit": current_unit,
                "test": pending or "(active test at outer timeout)",
                "result": "timeout",
                "scope": "test",
                "detail": "outer timeout",
                "evidence": "",
                "reason": "",
                "tag": "",
            }
        )
    occurrences = defaultdict(int)
    for record in records:
        key = (record["unit"], record["test"])
        occurrences[key] += 1
        record["occurrence"] = occurrences[key]
    return records


def read_unit_status(path):
    status = {}
    if not path.exists():
        return status
    lines = path.read_text(errors="replace").splitlines()
    if not lines:
        return status
    header = lines[0].split("\t")
    for line in lines[1:]:
        fields = line.split("\t")
        row = dict(zip(header, fields))
        status[row.get("unit", "")] = row
    return status


def read_exit_code(path):
    if not path.exists():
        return None
    try:
        return int(path.read_text().strip())
    except ValueError:
        return None


def extract_exception(profile_dir, unit):
    raw = profile_dir / "units" / unit.replace("/", "_") / "raw.log"
    if not raw.exists():
        return None
    for line in ANSI.sub("", raw.read_text(errors="replace")).splitlines():
        match = EXCEPTION.search(line)
        if match:
            text = match.group(1).strip()
            if text.startswith("Executing test client:"):
                text = text[len("Executing test client:") :].strip()
            return text
    return None


def scan_crashes(profile_dir):
    events = []
    paths = sorted(profile_dir.glob("server.stdout*.log")) + sorted(
        profile_dir.glob("server.stderr*.log")
    )
    for path in paths:
        try:
            text = ANSI.sub("", path.read_text(errors="replace"))
        except OSError:
            continue
        last_unit = None
        last_test = None
        for line_number, line in enumerate(text.splitlines(), 1):
            match = SERVER_TEST.search(line)
            if match:
                last_test = match.group(1).strip()
                last_unit = "unit/" + match.group(2)
                continue
            for crash_class, pattern in CRASH_PATTERNS:
                if pattern.search(line):
                    if crash_class == "signal" and re.search(r"\b\d+:C\b", line):
                        crash_class = "signal-fork-child"
                    events.append(
                        {
                            "unit": last_unit or "",
                            "test": last_test or "",
                            "class": crash_class,
                            "message": line.strip(),
                            "log": path.name,
                            "line": line_number,
                        }
                    )
                    break
    return events


SERVER_CRASH_CLASSES = {"signal", "guru-meditation", "assertion"}


def unit_ran(profile_dir, unit):
    raw = profile_dir / "units" / unit.replace("/", "_") / "raw.log"
    if not raw.exists() or raw.stat().st_size == 0:
        return False
    for line in ANSI.sub("", raw.read_text(errors="replace")).splitlines():
        if TESTING.match(line) or START.match(line) or RESULT.search(line):
            return True
    return False


def classify_failure(record):
    text = " ".join(
        part for part in (record.get("detail", ""), record.get("evidence", "")) if part
    )
    name = record.get("test", "") or ""
    if record["result"] == "timeout" or TIMEOUT_HINT.search(text):
        return "timeout"
    if CRASH_HINT.search(text):
        return "crash"
    if DEBUG_COMMAND.search(text):
        return "DEBUG not supported"
    if MISSING_COMMAND.search(text):
        return "missing command"
    if PERSISTENCE.search(name) or PERSISTENCE.search(text):
        return "persistence"
    return "other wrong result"


def classify_missing(unit, row, ran, exception, crash_classes):
    if not ran:
        return ("unit never started", None)
    exit_code = None
    try:
        exit_code = int(row.get("exit_code", ""))
    except (TypeError, ValueError):
        pass
    if exit_code == 124:
        return ("unit timeout", None)
    if row.get("server_alive_after") == "no" or crash_classes:
        klass = ",".join(sorted(crash_classes)) if crash_classes else "unknown"
        return ("server died during unit", klass)
    if exception:
        return ("aborted by Tcl exception", exception)
    return ("unclassified", None)


def analyze_profile(name, profile_dir, lists_dir):
    match = re.match(r"^p0-3-(?P<target>.+)-(?P<profile>E-debug|E-nodebug)$", name)
    target = match.group("target") if match else name
    profile = match.group("profile") if match else "unknown"
    applicable_path = lists_dir / (
        "applicable-debug.txt" if profile == "E-debug" else "applicable-nodebug.txt"
    )
    applicable = read_applicable(applicable_path)
    status = read_unit_status(profile_dir / "unit-status.tsv")
    crashes = scan_crashes(profile_dir)

    records = []
    units_dir = profile_dir / "units"
    if units_dir.is_dir():
        for unit_dir in sorted(units_dir.iterdir()):
            if not unit_dir.is_dir():
                continue
            unit = unit_dir.name.replace("_", "/", 1)
            exit_code = read_exit_code(unit_dir / "exit-code.txt")
            parsed = parse_unit(unit_dir / "raw.log", unit, exit_code)
            if parsed:
                records.extend(parsed)

    outcomes = {(r["unit"], r["occurrence"], r["test"]): r for r in records}
    passed = failed = missing = 0
    missing_entries = []
    failed_entries = []
    for entry in applicable:
        record = outcomes.get(entry)
        if record is None:
            missing += 1
            missing_entries.append(entry)
        elif record["result"] == "ok":
            passed += 1
        else:
            failed += 1
            failed_entries.append(record)

    crash_by_unit = defaultdict(set)
    server_death_units = set()
    for event in crashes:
        if event["unit"] and event["class"] in SERVER_CRASH_CLASSES:
            crash_by_unit[event["unit"]].add(event["class"])
            server_death_units.add(event["unit"])

    exception_cache = {}
    ran_cache = {}
    for unit in status:
        exception_cache[unit] = extract_exception(profile_dir, unit)
        ran_cache[unit] = unit_ran(profile_dir, unit)

    missing_by_reason = Counter()
    missing_units = defaultdict(lambda: {"count": 0, "reason": "", "exception": None, "crash": None})
    for unit, occurrence, test_name in missing_entries:
        exception = exception_cache.get(unit) if unit in exception_cache else extract_exception(profile_dir, unit)
        row = status.get(unit, {})
        ran = ran_cache.get(unit) if unit in ran_cache else unit_ran(profile_dir, unit)
        reason, detail = classify_missing(unit, row, ran, exception, crash_by_unit.get(unit, set()))
        missing_by_reason[reason] += 1
        info = missing_units[unit]
        info["count"] += 1
        info["reason"] = reason
        if detail and reason == "server died during unit":
            info["crash"] = detail
        if reason == "aborted by Tcl exception":
            info["exception"] = detail

    fail_by_cause = Counter()
    failures = []
    for record in failed_entries:
        cause = classify_failure(record)
        fail_by_cause[cause] += 1
        failures.append(
            {
                "unit": record["unit"],
                "test": record["test"],
                "result": record["result"],
                "cause": cause,
                "detail": (record.get("detail") or "").strip()[:400],
                "evidence": (record.get("evidence") or "").strip()[:400],
            }
        )

    fail_by_unit = Counter(record["unit"] for record in failed_entries)
    missing_by_unit = Counter(entry[0] for entry in missing_entries)

    timeouts = sorted(
        unit for unit, row in status.items() if row.get("exit_code") == "124"
    )
    server_deaths = sorted(
        unit for unit, row in status.items() if row.get("server_alive_after") == "no"
    )
    restarts = sorted(
        unit for unit, row in status.items() if row.get("server_restarted_before") == "yes"
    )
    exceptions = {}
    for unit in status:
        exception = extract_exception(profile_dir, unit)
        if exception:
            exceptions[unit] = exception

    total = len(applicable)
    result = {
        "target": target,
        "profile": profile,
        "applicable_total": total,
        "passed": passed,
        "failed": failed,
        "missing": missing,
        "pass_pct": round(100 * passed / total, 1) if total else 0.0,
        "fail_pct": round(100 * failed / total, 1) if total else 0.0,
        "missing_pct": round(100 * missing / total, 1) if total else 0.0,
        "missing_by_reason": dict(missing_by_reason),
        "missing_units": {
            unit: info for unit, info in sorted(missing_units.items(), key=lambda kv: -kv[1]["count"])
        },
        "fail_by_cause": dict(fail_by_cause),
        "fail_by_unit": dict(fail_by_unit.most_common()),
        "missing_by_unit": dict(missing_by_unit.most_common()),
        "failures": failures,
        "crashes": crashes,
        "timeouts": timeouts,
        "server_deaths": server_deaths,
        "restarts": restarts,
        "exceptions": exceptions,
        "source": (profile_dir / "server-source.txt").read_text(errors="replace").strip()
        if (profile_dir / "server-source.txt").exists()
        else "",
    }
    return result


def render_markdown(run_name, results):
    out = []
    out.append(f"# P0-3 run `{run_name}`: automated analysis\n")
    out.append("## Summary\n")
    out.append("| Target | Profile | Applicable | Pass | Fail | Missing | Pass % |")
    out.append("|---|---|---:|---:|---:|---:|---:|")
    for key, res in sorted(results.items()):
        out.append(
            f"| {res['target']} | {res['profile']} | {res['applicable_total']} | "
            f"{res['passed']} | {res['failed']} | {res['missing']} | {res['pass_pct']}% |"
        )
    out.append("")
    for key, res in sorted(results.items()):
        out.append(f"## {res['target']} / {res['profile']}\n")
        out.append(f"Source: `{res['source']}`\n")
        out.append("### Missing by reason\n")
        out.append("| Reason | Count |")
        out.append("|---|---:|")
        for reason, count in sorted(res["missing_by_reason"].items(), key=lambda kv: -kv[1]):
            out.append(f"| {reason} | {count} |")
        out.append("")
        out.append("### Fail by cause\n")
        out.append("| Cause | Count |")
        out.append("|---|---:|")
        for cause, count in sorted(res["fail_by_cause"].items(), key=lambda kv: -kv[1]):
            out.append(f"| {cause} | {count} |")
        out.append("")
        out.append("### Top missing units\n")
        out.append("| Unit | Missing | Reason | Detail |")
        out.append("|---|---:|---|---|")
        for unit, info in list(res["missing_units"].items())[:10]:
            detail = (info.get("exception") or info.get("crash") or "").replace("|", "\\|")[:120]
            out.append(f"| {unit} | {info['count']} | {info['reason']} | {detail} |")
        out.append("")
        out.append("### Top failing units\n")
        out.append("| Unit | Fails |")
        out.append("|---|---:|")
        for unit, count in list(res["fail_by_unit"].items())[:10]:
            out.append(f"| {unit} | {count} |")
        out.append("")
        out.append("### Timeouts\n")
        out.append(", ".join(res["timeouts"]) if res["timeouts"] else "(none)")
        out.append("")
        out.append("### Crashes\n")
        if res["crashes"]:
            out.append("| Unit | Test | Class | Log | Message |")
            out.append("|---|---|---|---|---|")
            for event in res["crashes"]:
                message = event["message"].replace("|", "\\|")[:120]
                out.append(
                    f"| {event['unit']} | {event['test']} | {event['class']} | "
                    f"{event['log']} | {message} |"
                )
        else:
            out.append("(none)")
        out.append("")
    return "\n".join(out) + "\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run_dir", type=Path)
    parser.add_argument(
        "--lists",
        type=Path,
        default=Path(__file__).resolve().parent.parent / "valkey-suite" / "valkey-9.1.2",
        help="directory holding applicable-nodebug.txt / applicable-debug.txt",
    )
    parser.add_argument("--json", type=Path, help="write JSON here")
    parser.add_argument("--md", type=Path, help="write Markdown here")
    args = parser.parse_args()

    run_dir = args.run_dir.resolve()
    if not run_dir.is_dir():
        parser.error(f"{run_dir} is not a directory")

    results = {}
    for child in sorted(run_dir.iterdir()):
        if not child.is_dir():
            continue
        if not (child / "score.txt").exists() and not (child / "units").is_dir():
            continue
        results[child.name] = analyze_profile(child.name, child, args.lists)

    payload = {"run": run_dir.name, "targets": results}
    json_text = json.dumps(payload, indent=2, sort_keys=False)
    markdown = render_markdown(run_dir.name, results)

    if args.json:
        args.json.write_text(json_text + "\n")
    if args.md:
        args.md.write_text(markdown)
    if not args.json and not args.md:
        print(markdown)
    return 0


if __name__ == "__main__":
    sys.exit(main())
