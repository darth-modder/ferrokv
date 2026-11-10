#!/usr/bin/env bash
# ADR-0010 (c) step 2b M7: the `kill_snapshot_for` inventory.
#
# Every server flush, swap or load path must classify the kill BEFORE the Db
# changes, so a running save is marked `killed` instead of turning the writer's
# clone abort into `lastbgsave_status=err` (G8/A2). There are three functions
# and four call arms in server/src:
#   - commands.rs `flush`      (FLUSHALL/FLUSHDB, sync arm and async arm)
#   - commands.rs `swapdb`     (SWAPDB)
#   - rdb_load.rs `load_rdb`   (a flushing load; DEBUG RELOAD goes through it)
#
# The guard is path-sensitive, not a textual "any earlier kill wins":
#   * comments, string/char literals and block comments are stripped first, so
#     a `kill_snapshot_for` in a comment or a string does not count;
#   * a kill dominates a destructive call only when it appears earlier in the
#     same function and every block that encloses the kill also encloses the
#     call (its block-id stack is a prefix of the call's). This rejects the
#     review's `if rare { kill } ... flush()` bypass and sibling `if` blocks,
#     while accepting a kill before an `if` that contains the flush.
# This is a deliberately conservative approximation: it can reject a safe
# control-flow shape, never silently accept the review's bypass.
#
# Keyspace-internal `Db::flush`/`flush_async`/`swap_dbs` call sites are exempt:
# the *kill classification* is a server concern (`kill_snapshot_for` sets
# `run.killed`), and keyspace cannot call it. The keyspace methods already abort
# every clone (`view::abort_all`) before the table change, and every keyspace
# call site is a `#[cfg(test)]` test or the RDB writer's file `.flush()` (not a
# Db). The scan below still checks non-test keyspace code for a new Db flush so
# a server-reachable keyspace path cannot appear unnoticed.
#
# Usage: scripts/ci-1a-kill-snapshot.sh
set -u
export LC_ALL=C
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/.." && pwd)
exec python3 - "$root" <<'PY'
import pathlib
import re
import sys

DESTRUCTIVE = re.compile(
    # Db::flush/flush_async take no arguments; .flush(true, now) is the AOF
    # writer and Server::flush(...) is a command entry, neither is a Db swap.
    r"\.flush\s*\(\s*\)"
    r"|\.flush_async\s*\(\s*\)"
    r"|\.swap_dbs\s*\("
    r"|\b(?:Db|KvStore)::(?:flush|flush_async|swap_dbs)\b"
    r"|\b(?:flush_async|swap_dbs)\s*\("
)
KILL = re.compile(r"\bkill_snapshot_for\s*\(")
FN = re.compile(r"\bfn\s+([A-Za-z0-9_]+)")


def strip(src: str) -> str:
    """Remove comments and string/char literals, preserving newlines."""
    out = []
    i = 0
    n = len(src)
    state = "code"
    while i < n:
        c = src[i]
        two = src[i : i + 2]
        if state == "code":
            if two == "//":
                state = "line"
                i += 2
                continue
            if two == "/*":
                state = "block"
                i += 2
                continue
            if c == '"':
                state = "str"
                i += 1
                continue
            if c == "'":
                # A char literal ('x' or '\n') is replaced; a lifetime ('a) is
                # left alone. Braces in char literals must not count.
                if i + 2 < n and src[i + 1] != "\\" and src[i + 2] == "'":
                    out.append("' '")
                    i += 3
                    continue
                if i + 3 < n and src[i + 1] == "\\" and src[i + 3] == "'":
                    out.append("' '")
                    i += 4
                    continue
                out.append(c)
                i += 1
                continue
            out.append(c)
            i += 1
        elif state == "line":
            if c == "\n":
                state = "code"
                out.append("\n")
            i += 1
        elif state == "block":
            if two == "*/":
                state = "code"
                i += 2
                continue
            if c == "\n":
                out.append("\n")
            i += 1
        elif state == "str":
            if c == "\\":
                i += 2
                continue
            if c == '"':
                state = "code"
            if c == "\n":
                out.append("\n")
            i += 1
    return "".join(out)


def analyze(src: str):
    """Return [(line, fn, text)] for destructive calls with no dominating kill."""
    lines = strip(src).split("\n")
    stack = []
    next_id = 0
    fn = "<module>"
    kills = []  # (seq, block-stack, fn)
    errors = []
    seq = 0
    for ln, line in enumerate(lines, 1):
        m = FN.search(line)
        if m:
            fn = m.group(1)
        i = 0
        while i < len(line):
            c = line[i]
            if c == "{":
                next_id += 1
                stack.append(next_id)
                seq += 1
                i += 1
                continue
            if c == "}":
                if stack:
                    stack.pop()
                seq += 1
                i += 1
                continue
            mk = KILL.match(line, i)
            if mk:
                seq += 1
                kills.append((seq, tuple(stack), fn))
                i = mk.end()
                continue
            md = DESTRUCTIVE.match(line, i)
            if md:
                seq += 1
                ok = any(
                    kseq < seq and kfn == fn and tuple(stack[: len(kstack)]) == kstack
                    for (kseq, kstack, kfn) in kills
                )
                if not ok:
                    errors.append((ln, fn, line.strip()))
                i = md.end()
                continue
            i += 1
    return errors


def scan_tree(root: pathlib.Path):
    errors = []
    for path in sorted((root / "crates" / "server" / "src").rglob("*.rs")):
        text = path.read_text(errors="replace")
        for ln, fn, line in analyze(text):
            errors.append((str(path.relative_to(root)), ln, fn, line))
    return errors


def scan_keyspace(root: pathlib.Path):
    """Flag a non-test keyspace Db flush/swap a server path could reach."""
    errors = []
    for path in sorted((root / "crates" / "keyspace" / "src").rglob("*.rs")):
        if "_tests" in path.name:
            continue
        lines = strip(path.read_text(errors="replace")).split("\n")
        stack = []
        next_id = 0
        test_blocks = set()
        pending_test_attr = False
        for idx, line in enumerate(lines, 1):
            if re.search(r"#\[cfg\((?:all\()?test", line):
                pending_test_attr = True
            opens_mod = re.search(r"\bmod\s+[A-Za-z0-9_]+\s*\{", line)
            file_mod = re.search(r"\bmod\s+[A-Za-z0-9_]+\s*;", line)
            inside_test = any(block in test_blocks for block in stack)
            for ch in line:
                if ch == "{":
                    next_id += 1
                    stack.append(next_id)
                    if pending_test_attr and opens_mod:
                        test_blocks.add(next_id)
                        pending_test_attr = False
                elif ch == "}" and stack:
                    stack.pop()
            if file_mod:
                pending_test_attr = False
            if inside_test or any(block in test_blocks for block in stack):
                continue
            if re.search(r"\boutput\b", line):
                continue  # RDB writer's file .flush(), not a Db
            if re.search(r"\.(?:flush_async|swap_dbs)\s*\(", line) or (
                re.search(r"\.flush\s*\(\s*\)", line)
                and re.search(r"\b(?:db|Db|dst|store\.db)\b", line)
            ):
                errors.append(
                    (str(path.relative_to(root)), idx, "<keyspace>", line.strip())
                )
    return errors


def selftest():
    cases = [
        # (source, must_be_flagged)
        (
            "fn f() { if rare { self.kill_snapshot_for(\"x\", None); } "
            "self.store.db(0).unwrap().flush(); }",
            True,
        ),
        (
            "fn f() { // self.kill_snapshot_for(\"x\", None);\n"
            "self.store.db(0).unwrap().flush(); }",
            True,
        ),
        (
            "fn f() { let _ = \"self.kill_snapshot_for(\\\"x\\\", None)\";\n"
            "self.store.db(0).unwrap().flush(); }",
            True,
        ),
        (
            "fn f() { if a { self.kill_snapshot_for(\"x\", None); } "
            "if b { self.store.db(0).unwrap().flush(); } }",
            True,
        ),
        (
            "fn f() { self.kill_snapshot_for(\"x\", None); "
            "self.store.db(0).unwrap().flush(); }",
            False,
        ),
        (
            "fn f() { self.kill_snapshot_for(\"x\", None); "
            "if rare { self.store.db(0).unwrap().flush(); } }",
            False,
        ),
    ]
    bad = 0
    for idx, (src, want) in enumerate(cases):
        got = bool(analyze(src))
        if got != want:
            print(f"kill-snapshot selftest case {idx}: got flagged={got}, want {want}")
            bad += 1
    return bad


def main() -> int:
    root = pathlib.Path(sys.argv[1])
    if selftest() != 0:
        print("ci-1a-kill-snapshot: SELFTEST failed (the guard is dead)")
        return 1
    errors = scan_tree(root) + scan_keyspace(root)
    if errors:
        for file, ln, fn, line in errors:
            print(f"{file}:{ln}: {fn}: destructive Db op without a dominating kill_snapshot_for: {line}")
        return 1
    print("ci-1a-kill-snapshot: every flush/swap/load site has a dominating kill_snapshot_for")
    return 0


sys.exit(main())
PY
