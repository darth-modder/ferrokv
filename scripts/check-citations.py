#!/usr/bin/env python3
"""check-citations.py - verify ADR-0005 port citations.

For every command handler in crates/server this checks that a citation of the
form

    // port of valkey-9.1.2 <file>.c:<function>

appears within a few lines above the handler, and that the cited C file exists
under reference/valkey-9.1.2/src and defines <function>.

Stdlib only; intended to run as `python3 -I scripts/check-citations.py`.
Exits non-zero if any handler is missing or has an invalid citation.
"""

import re
import sys
from pathlib import Path

WINDOW = 8  # "a few lines above"

CITATION_RE = re.compile(
    r"//\s*port of valkey-9\.1\.2\s+([A-Za-z0-9_./-]+\.(?:c|h))\s*:\s*([A-Za-z_][A-Za-z0-9_]*)",
    re.IGNORECASE,
)
QUOTED_RE = re.compile(r'"([^"]+)"')


def find_reference(start):
    """Locate reference/valkey-9.1.2, walking up from the worktree."""
    for base in [start] + list(start.parents):
        cand = base / "reference" / "valkey-9.1.2"
        if (cand / "src").is_dir():
            return cand
    return None


def resolve_cfile(reference, cfile):
    """Resolve a cited path: full relative path first (src/..., deps/...),
    then the basename under src/ (bare `t_zset.c` style)."""
    if reference is None:
        return None
    full = reference / cfile
    if full.is_file():
        return full
    base = reference / "src" / Path(cfile).name
    if base.is_file():
        return base
    return None


def load_command_names(path):
    text = path.read_text(encoding="utf-8")
    m = re.search(r"COMMAND_NAMES\s*:\s*&\[&str\]\s*=\s*&\[(.*?)\];", text, re.S)
    body = m.group(1) if m else text
    return QUOTED_RE.findall(body)


def parse_execute_arms(lines):
    """Return {command: (arm_line_index, body)} for the execute() match."""
    start = None
    for i, line in enumerate(lines):
        if re.search(r"\bmatch\s+name\.as_str\(\)\s*\{", line):
            start = i
            break
    if start is None:
        return {}

    arms = {}
    depth = 0
    for i in range(start, len(lines)):
        line = lines[i]
        if i == start:
            depth += line.count("{") - line.count("}")
            continue
        if depth == 1 and re.match(r'\s*"', line) and "=>" in line:
            pattern, body = line.split("=>", 1)
            for name in QUOTED_RE.findall(pattern):
                arms[name] = (i, body.strip())
        depth += line.count("{") - line.count("}")
        if depth <= 0:
            break
    return arms


def find_functions(rs_files):
    """Map fn name -> (path, line_index) for every `fn <name>(` in the crates."""
    found = {}
    for path in rs_files:
        for i, line in enumerate(path.read_text(encoding="utf-8").splitlines()):
            m = re.search(r"\bfn\s+([A-Za-z_][A-Za-z0-9_]*)\s*\(", line)
            if m:
                found.setdefault(m.group(1), (path, i))
    return found


def citation_above(lines, upto):
    """Find a citation in the contiguous comment block just above `upto`."""
    collected = []
    lo = upto - 1
    while lo >= 0 and len(collected) < WINDOW:
        stripped = lines[lo].strip()
        if stripped.startswith(("//", "/*", "*")) or stripped == "":
            collected.append(lines[lo])
            lo -= 1
            continue
        break
    for line in collected:
        m = CITATION_RE.search(line)
        if m:
            return m.group(1), m.group(2)
    return None


def defines_symbol(path, symbol):
    """Heuristic: a C definition is a column-0 line naming the symbol and '('.

    The return type may sit on the previous line (e.g. `size_t\\nlzf_compress(`),
    so only the column-0 rule is required; declarations (`;`) are skipped.
    Macros (`#define SYMBOL`), structs/unions (`struct SYMBOL`, `} SYMBOL;`) and
    typedefs also count (covers ZSKIPLIST_MAXLEVEL, zskiplistNode, zrangespec).
    """
    pat = re.compile(r"\b" + re.escape(symbol) + r"\s*\(")
    decl = re.compile(
        r"(#[ \t]*define[ \t]+" + re.escape(symbol) + r"\b"
        r"|struct[ \t]+" + re.escape(symbol) + r"\b"
        r"|union[ \t]+" + re.escape(symbol) + r"\b"
        r"|\}[ \t]*" + re.escape(symbol) + r"[ \t]*;"
        r"|\b" + re.escape(symbol) + r"[ \t]*\[)"
    )
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        if decl.search(line):
            return True
        if not line or line[0] in " \t#":
            continue
        if line.rstrip().endswith(";"):
            continue
        if pat.search(line):
            return True
    return False


def main():
    script_dir = Path(__file__).resolve().parent
    worktree = script_dir.parent
    server_src = worktree / "crates" / "server" / "src"
    reference = find_reference(worktree)

    table_path = server_src / "command_table.rs"
    if not table_path.is_file():
        print(f"error: command table not found at {table_path}", file=sys.stderr)
        return 2
    commands = load_command_names(table_path)

    commands_rs = server_src / "commands.rs"
    cmd_lines = commands_rs.read_text(encoding="utf-8").splitlines()
    arms = parse_execute_arms(cmd_lines)
    rs_files = sorted(server_src.rglob("*.rs"))
    functions = find_functions(rs_files)

    rows = []
    for command in commands:
        if command not in arms:
            rows.append((command, "-", "-", "-", "-", "NO-HANDLER"))
            continue
        arm_line, body = arms[command]
        # Gather the arm's text (a single line, or a `{ ... }` block) and look
        # for the handler method it dispatches to.
        arm_text = [body]
        for j in range(arm_line + 1, min(arm_line + 40, len(cmd_lines))):
            if re.match(r'\s*"', cmd_lines[j]) and "=>" in cmd_lines[j]:
                break
            arm_text.append(cmd_lines[j])
        m = re.search(r"self\.([A-Za-z_][A-Za-z0-9_]*)\s*\(", "\n".join(arm_text))
        if m:
            handler = m.group(1)
            if handler not in functions:
                rows.append((command, handler, "-", "-", "-", "NO-HANDLER"))
                continue
            fpath, fline = functions[handler]
            cited = citation_above(fpath.read_text(encoding="utf-8").splitlines(), fline)
        else:
            handler = "<inline>"
            cited = citation_above(cmd_lines, arm_line)

        if cited is None:
            rows.append((command, handler, "-", "-", "-", "NO-CITATION"))
            continue

        cfile, symbol = cited
        src = resolve_cfile(reference, cfile)
        if src is None or not src.is_file():
            rows.append((command, handler, "yes", cfile, symbol, "BAD-FILE"))
            continue
        if not defines_symbol(src, symbol):
            rows.append((command, handler, "yes", cfile, symbol, "NO-SYMBOL"))
            continue
        rows.append((command, handler, "yes", cfile, symbol, "OK"))

    width = max((len(r[0]) for r in rows), default=7)
    header = f"{'COMMAND':<{width}}  {'HANDLER':<12}  {'CITED':<5}  {'FILE':<14}  {'SYMBOL':<20}  STATUS"
    print(header)
    print("-" * len(header))
    for command, handler, cited, cfile, symbol, status in rows:
        print(
            f"{command:<{width}}  {handler:<12}  {cited:<5}  {cfile:<14}  {symbol:<20}  {status}"
        )

    ok = sum(1 for r in rows if r[5] == "OK")
    print()
    print(f"reference dir: {reference if reference else 'NOT FOUND'}")
    print(f"commands: {len(rows)}  cited+valid: {ok}  failures: {len(rows) - ok}")

    # Library ports (crates/encodings): every citation must name a real C file and symbol.
    enc_bad = 0
    enc_total = 0
    for path in sorted((worktree / "crates" / "encodings" / "src").rglob("*.rs")):
        for i, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
            m = CITATION_RE.search(line)
            if not m:
                continue
            enc_total += 1
            src = resolve_cfile(reference, m.group(1))
            if src is None or not src.is_file() or not defines_symbol(src, m.group(2)):
                enc_bad += 1
                print(f"BAD CITATION {path.relative_to(worktree)}:{i}: {m.group(1)}:{m.group(2)}")
    print(f"encodings citations: {enc_total}  failures: {enc_bad}")
    return 0 if ok == len(rows) and rows and enc_bad == 0 and enc_total > 0 else 1


if __name__ == "__main__":
    sys.exit(main())
