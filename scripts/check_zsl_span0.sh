#!/usr/bin/env bash
# ADR-0012 CI grep (Q2(b)): the span0 discipline for crates/encodings/src/skiplist.rs.
# Exactly two readers may touch a node's level[0].span (node_height, node_mark);
# set_height runs only in create_node; set_mark only in create_node/touch/clone_step
# (step 4b adds reclaim); the header word has its own allowlisted pair
# (Zsl::height, zsl_set_height). Every other raw access is banned, as is any
# direct `.span` field read. The script also verifies the oracle SHA256 manifest.
# Usage: scripts/check_zsl_span0.sh [--selftest]
set -euo pipefail
cd "$(dirname "$0")/.."
# Windows runners (Git Bash) may only have `python`: prefer python3, fall back.
if command -v python3 >/dev/null 2>&1; then
  PYBIN=python3
else
  PYBIN=python
fi
exec "$PYBIN" -I - "$@" <<'PY'
import re, sys, pathlib, hashlib

FILE = "crates/encodings/src/skiplist.rs"
OTHER = "crates/encodings/src/fpconv.rs"
MANIFEST = "crates/encodings-oracle/oracle/SHA256SUMS"

# Functions allowed to mention read_span0/write_span0 (defs + the six accessors).
RAW_OK = {"read_span0", "write_span0", "node_height", "node_mark",
          "set_height", "set_mark", "zsl_set_height", "height"}
# Allowed callers of the writers.
SET_HEIGHT_OK = {"create_node"}
SET_MARK_OK = {"create_node", "touch", "clone_step",
               "test_set_mark", "set_mark_for_test"}
# Functions that must skip level 0 (the height word).
LVL0_SKIP = {"set_span", "incr_span", "decr_span", "span_at"}
# Functions that must carry the 1..=32 height assert.
HEIGHT_ASSERT = {"node_height", "set_height", "zsl_set_height", "height"}
# Raw word/pointer readers: only these may take a span_off() offset, and only
# with a guarded level (their lvl == 0 early return is checked via LVL0_SKIP).
SPAN_OK = {"span_at", "set_span", "incr_span", "decr_span"}
# Exact offset allowlist for raw readers. Only these bare helpers may appear as
# the offset argument; anything else (literals, locals, arithmetic such as
# HDR_LEVEL_OFF + 8 == 24) is rejected. HDR_LEVEL_OFF/NODE_LEVEL_OFF are
# deliberately absent: 16 + 8 is span0 (the level-0 span word).
OFF_ALLOW = re.compile(
    r"HDR_LEN_OFF|HDR_TAIL_OFF|HDR_DICT_OFF|HDR_NODES_OFF|HDR_VIEW_OFF"
    r"|NODE_SCORE_OFF|NODE_BACKWARD_OFF|fwd_off\s*\((?:[^()]|\([^()]*\))*\)"
)
# span_off() is only legal as the whole offset argument inside SPAN_OK.
SPAN_OFF_ARG = re.compile(r"span_off\s*\((?:[^()]|\([^()]*\))*\)")
# Offset-helper tokens: arithmetic on these outside the span_off/fwd_off defs
# is banned (covers .add(HDR_LEVEL_OFF + 8) and const/local laundering; uses as
# a raw offset are already gated by the exact allowlist above).
OFF_TOKEN = re.compile(
    r"HDR_[A-Z0-9_]*_OFF|NODE_[A-Z0-9_]*_OFF|LEVEL_STRIDE|span_off|fwd_off"
)

RAW = re.compile(r"\b(read_span0|write_span0)\s*\(")
# Bare tokens without a call paren: aliasing (`let f = read_span0;`,
# `use ...::read_span0 as r;`) outside the accessors.
RAWTOK = re.compile(r"\b(read_span0|write_span0)\b(?!\s*\()")
U64 = re.compile(r"\b(read_u64|write_u64|read_ptr|write_ptr|read_f64|write_f64)\s*\(")
ADD = re.compile(r"\.add\s*\(")
SPAN0LIT = re.compile(r"\bspan_off\s*\(\s*0\s*\)")
SETTER = re.compile(r"\b(set_height|set_mark)\s*\(")
DOTSPAN = re.compile(r"\.span\b")
FN = re.compile(r"^\s*(?:pub(?:\([^)]*\))?\s+)?(?:unsafe\s+)?fn\s+(\w+)")
FNBLOCK = re.compile(r"^\s*(?:pub(?:\([^)]*\))?\s+)?(?:unsafe\s+)?fn\s+(\w+)")


def clean(line):
    line = re.sub(r'"(?:\\.|[^"\\])*"', '""', line)
    line = re.sub(r"'(?:\\.|[^'\\])'", "''", line)
    return re.sub(r"//.*", "", line)


def fn_of(lines, idx):
    """Innermost enclosing `fn` for lines[idx] (top-level fns only)."""
    for j in range(idx, -1, -1):
        m = FNBLOCK.match(lines[j])
        if m:
            return m.group(1)
    return "<top>"


def fn_body(lines, name):
    """Text of the top-level fn `name` (def line through the next top-level fn)."""
    start = None
    for i, raw in enumerate(lines):
        m = FNBLOCK.match(clean(raw))
        if m and m.group(1) == name and start is None:
            start = i
        elif m and start is not None:
            return "\n".join(lines[start:i])
    return "\n".join(lines[start:]) if start is not None else ""


def call_args(text, open_paren):
    """Argument text of the call whose `(` is at `open_paren` (paren-balanced)."""
    depth = 0
    for i in range(open_paren, len(text)):
        if text[i] == "(":
            depth += 1
        elif text[i] == ")":
            depth -= 1
            if depth == 0:
                return text[open_paren + 1:i]
    return ""


def split_top(args):
    """Split a call's argument text at top-level commas (paren/bracket aware)."""
    parts, depth, cur = [], 0, []
    for ch in args:
        if ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth = max(0, depth - 1)
        if ch == "," and depth == 0:
            parts.append("".join(cur))
            cur = []
        else:
            cur.append(ch)
    parts.append("".join(cur))
    return parts


def check_offsets(text, name, strict_other):
    """Every raw read_u64/write_u64/read_ptr/... offset argument must exactly be
    an allowlisted non-zero helper (HDR_*_OFF, NODE_SCORE_OFF, NODE_BACKWARD_OFF,
    fwd_off(...)); a span_off() offset is only legal, whole and unmodified,
    inside SPAN_OK (guarded by their lvl == 0 return). This bans literals,
    locals, and named-offset arithmetic (HDR_LEVEL_OFF + 8, fwd_off(0) + 8).
    Pointer arithmetic (.add) must not smuggle span0 either: a literal 24/0x18
    or arithmetic on an offset helper is banned outside the span_off/fwd_off
    defs. In strict mode (other new source files) any such token is banned
    outright.
    """
    bad = []
    if strict_other:
        for no, line in enumerate(text.splitlines(), 1):
            code = clean(line)
            if re.search(
                r"\bread_span0\b|\bwrite_span0\b|\bread_u64\b|\bwrite_u64\b"
                r"|\bspan_off\b|\.span\b", code):
                bad.append(f"{name}:{no}: span0/raw token in non-skiplist file: {line.strip()}")
        return bad
    for m in U64.finditer(text):
        line_start = text.rfind("\n", 0, m.start()) + 1
        line = text[line_start:text.find("\n", m.start())]
        code = clean(line)
        # Definition lines (`unsafe fn read_u64(...`) are fine.
        if re.match(r"\s*(?:pub(?:\([^)]*\))?\s*)?(?:unsafe\s+)?fn\s+", code):
            continue
        args = call_args(text, m.end() - 1)
        top = split_top(args)
        off = clean(top[1].strip()) if len(top) >= 2 else ""
        fn = fn_of(clean(text).splitlines(),
                   clean(text[:m.start()]).count("\n"))
        if "span_off" in off:
            if fn not in SPAN_OK or not SPAN_OFF_ARG.fullmatch(off):
                bad.append(f"{name}: {fn} span_off offset outside SPAN_OK/exact in {m.group(1)}: {line.strip()}")
        elif not OFF_ALLOW.fullmatch(off):
            bad.append(f"{name}: {fn} raw offset in {m.group(1)} (not an allowlisted helper): {line.strip()}")
    for m in ADD.finditer(text):
        line_start = text.rfind("\n", 0, m.start()) + 1
        line = text[line_start:text.find("\n", m.start())]
        fn = fn_of(clean(text).splitlines(),
                   clean(text[:m.start()]).count("\n"))
        if fn in ("span_off", "fwd_off"):
            continue
        args = call_args(text, m.end() - 1)
        arg_code = clean(" ".join(args.split()))
        if re.search(r"\b(24|0x18)\b", arg_code):
            bad.append(f"{name}: {fn} literal span0 offset in .add: {line.strip()}")
        elif OFF_TOKEN.search(arg_code) and re.search(r"[-+*/%]", arg_code):
            bad.append(f"{name}: {fn} arithmetic on an offset helper in .add: {line.strip()}")
    return bad


def check_source(text, name):
    bad = []
    lines = text.splitlines()
    cleaned = [clean(l) for l in lines]
    for no, (raw, line) in enumerate(zip(lines, cleaned), 1):
        fn = fn_of(cleaned, no - 1)
        for t in RAW.finditer(line):
            # The def line `fn read_span0(` / `fn write_span0(` is fine.
            if re.match(r"\s*(?:pub(?:\([^)]*\))?\s*)?(?:unsafe\s+)?fn\s+", line):
                continue
            if fn not in RAW_OK:
                bad.append(f"{name}:{no}: {t.group(1)} outside the accessors ({fn}): {raw.strip()}")
        for t in RAWTOK.finditer(line):
            # Bare tokens are aliasing (`let f = read_span0;`, `use x as r`);
            # def lines are calls (`fn read_span0(`), hence excluded by RAWTOK.
            if re.match(r"\s*(?:pub(?:\([^)]*\))?\s*)?(?:unsafe\s+)?fn\s+", line):
                continue
            if fn not in RAW_OK:
                bad.append(f"{name}:{no}: {t.group(1)} token outside the accessors ({fn}): {raw.strip()}")
        if SPAN0LIT.search(line) and fn not in ("read_span0", "write_span0"):
            bad.append(f"{name}:{no}: span_off(0) outside read/write_span0 ({fn}): {raw.strip()}")
        m = SETTER.search(line)
        if m and not re.match(r"\s*(?:pub(?:\([^)]*\))?\s*)?(?:unsafe\s+)?fn\s+", line):
            allow = SET_HEIGHT_OK if m.group(1) == "set_height" else SET_MARK_OK
            if fn not in allow:
                bad.append(f"{name}:{no}: {m.group(1)} called outside {sorted(allow)} ({fn}): {raw.strip()}")
        if DOTSPAN.search(line):
            bad.append(f"{name}:{no}: direct .span access ({fn}): {raw.strip()}")
    present = {m.group(1) for l in lines for m in [FNBLOCK.match(l)] if m}
    for fn in LVL0_SKIP:
        if fn not in present:
            continue
        body = fn_body(cleaned, fn)
        if "lvl == 0" not in body:
            bad.append(f"{name}: {fn} has no level-0 skip")
    for fn in HEIGHT_ASSERT:
        if fn not in present:
            continue
        body = fn_body(cleaned, fn)
        if "1..=32" not in body:
            bad.append(f"{name}: {fn} has no 1..=32 height assert")
    # Each raw primitive is defined exactly once.
    for prim in ("read_span0", "write_span0"):
        if prim not in present:
            continue
        defs = sum(1 for l in cleaned
                   if re.match(r"\s*(?:pub(?:\([^)]*\))?\s*)?unsafe\s+fn\s+" + prim + r"\b", l))
        if defs != 1:
            bad.append(f"{name}: {prim} defined {defs} times, want 1")
    return bad


def check_manifest():
    bad = []
    man = pathlib.Path(MANIFEST)
    if not man.is_file():
        return [f"{MANIFEST}: missing"]
    listed = set()
    for no, line in enumerate(man.read_text().splitlines(), 1):
        if not line.strip() or line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) != 2:
            bad.append(f"{MANIFEST}:{no}: malformed line")
            continue
        want, rel = parts
        listed.add(rel)
        p = pathlib.Path("crates/encodings-oracle/oracle") / rel
        if not p.is_file():
            bad.append(f"{MANIFEST}:{no}: {rel} missing")
            continue
        got = hashlib.sha256(p.read_bytes()).hexdigest()
        if got != want:
            bad.append(f"{MANIFEST}:{no}: {rel} hash mismatch")
    # Completeness (M2): every .c/.h in the oracle dir is either manifested
    # verbatim or a documented test-only harness file (see NOTICE).
    harness = {"ht_shim.c", "oracle_shim.c", "zsl_shim.c", "zsl_oracle.c",
               "server.h", "serverassert.h", "zmalloc.h", "endianconv.h"}
    have = {p.name for p in pathlib.Path("crates/encodings-oracle/oracle").glob("*.[ch]")}
    for f in sorted(have - listed - harness):
        bad.append(f"{MANIFEST}: {f} present but unhashed (add it or document it)")
    for f in sorted(listed - have):
        bad.append(f"{MANIFEST}: {f} listed but absent")
    return bad


if "--selftest" in sys.argv:
    W = "fn %s() {\n%s\n}\n"
    bad_samples = [
        ("evil", "let h = read_span0(n) & 0xFF;"),          # raw read outside accessor
        ("evil", "write_span0(n, v);"),                     # raw write outside accessor
        ("evil", "let f = read_span0;"),                    # aliasing (call through f)
        ("evil", "let g = write_span0;"),                   # aliasing (call through g)
        ("evil", "let o = span_off(0);"),                   # literal level-0 offset
        ("evil", "set_height(x, 3);"),                      # writer outside create_node
        ("evil", "set_mark(x, 3);"),                       # writer outside the allowlist
        ("evil", "let s = n.span;"),                       # direct field read
    ]
    for fn, body in bad_samples:
        n = len(check_source(W % (fn, body), "sample"))
        assert n >= 1, f"bad sample not flagged: {fn}: {body!r}"
    # Level-0 skip removal: a set_span without the guard.
    noskip = "fn set_span(base: *mut u8, lvl: usize, v: u64) {\n    unsafe { write_u64(base, span_off(lvl), v) };\n}\n"
    assert any("level-0" in b for b in check_source(noskip, "sample")), "skip removal not flagged"
    noassert = "fn node_height(x: NodePtr) -> u32 {\n    (unsafe { read_span0(x.0) } & 0xFF) as u32\n}\n"
    assert any("1..=32" in b for b in check_source(noassert, "sample")), "assert removal not flagged"
    # M3 evasion samples: every old-bypass must trip the offset rule.
    evade = [
        ("evil", "let h = read_u64(x, 24);"),
        ("evil", "let h = read_u64(x, NODE_LEVEL_OFF + 8);"),
        ("evil", "let h = read_u64(x, HDR_LEVEL_OFF + 8);"),
        ("evil", "let h = read_u64(x, NODE_BACKWARD_OFF + 16);"),
        ("evil", "let h = read_u64(x, fwd_off(0) + 8);"),
        ("evil", "let h = read_u64(x, lvl_off);"),
        ("evil", "write_u64(x, 24, h);"),
        ("evil", "let p = read_ptr(x, 24);"),
        ("evil", "let v = ptr::read(base.add(24) as *const u64);"),
        ("evil", "let v = ptr::read(base.add(HDR_LEVEL_OFF + 8) as *const u64);"),
        ("raw_span0", "fn raw_span0(p: *mut u8) -> u64 {\n    unsafe { read_u64(p, 24) }\n}"),
    ]
    for fn, body in evade:
        hits = check_offsets(W % (fn, body), "sample", False)
        assert hits, f"evasion not flagged: {fn}: {body!r}"
    # Legitimate shapes stay clean.
    for fn, body in [
        ("len", "let n = unsafe { read_u64(self.hdr, HDR_LEN_OFF) };"),
        ("span_at", "unsafe { read_u64(base, span_off(lvl)) }"),
        ("cmp", "let f = unsafe { read_ptr(x, fwd_off(0)) };"),
        ("create_node", "ptr::write_bytes(node.add(NODE_LEVEL_OFF), 0, n);"),
    ]:
        assert check_offsets(W % (fn, body), "sample", False) == [], f"good sample flagged: {body!r}"
    assert check_offsets("let h = read_u64(x, 24);", "other.rs", True) != [], "strict file not flagged"
    ok = ("fn node_height(x: NodePtr) -> u32 {\n"
          "    let h = unsafe { read_span0(x.0) } & 0xFF;\n"
          "    debug_assert!((1..=32).contains(&h));\n    h as u32\n}\n")
    assert check_source(ok, "sample") == [], "good sample flagged"
    print("check_zsl_span0: selftest ok")
    sys.exit(0)

bad = check_source(pathlib.Path(FILE).read_text(), FILE)
bad += check_offsets(pathlib.Path(FILE).read_text(), FILE, False)
bad += check_offsets(pathlib.Path(OTHER).read_text(), OTHER, True)
bad += check_manifest()
if bad:
    print("\n".join(bad))
    sys.exit(1)
print("check_zsl_span0: ok")
PY
