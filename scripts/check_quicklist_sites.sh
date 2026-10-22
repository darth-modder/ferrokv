#!/usr/bin/env bash
# ADR-0008 CI grep: outside the primitives, no listpack write, realloc, dealloc or free is
# applied to a quicklist node entry, and no `.entry =` store exists. A shared leaf may only be
# written after `unshare` and only released through `release_entry`; this script is the proof
# that no site bypasses them.
#   * lp_insert*, lp_delete*, lp_append, lp_prepend, lp_replace, lp_merge, lp_free*:
#     allowed only inside an lp_update(..)/lp_update_soft(..) call (its closure runs after
#     unshare), on a fresh listpack (the line has lp_new), or in the functions in ALLOW_LP.
#   * alloc::realloc / alloc::dealloc: only in the functions in ALLOW_ALLOC.
#   * `.entry = ...`: only in set_entry.
# Since ADR-0008 step 2a this is the SECOND check: `Node.entry` is a private newtype
# (quicklist/entry.rs) whose raw pointer a write can only get from the token `unshare` returns,
# so the type system already refuses a write to a shared entry. This script still rejects
# the forms that would route around it (a new store site, a cast of a read pointer to *mut,
# a listpack write or a realloc/dealloc outside the primitives), by whatever path or import.
# Usage: scripts/check_quicklist_sites.sh [--selftest]
set -euo pipefail
cd "$(dirname "$0")/.."
exec python3 -I - "$@" <<'PY'
import re, sys, pathlib
FILES = ["crates/encodings/src/quicklist.rs", "crates/encodings/src/quicklist/view.rs",
         "crates/encodings/src/quicklist/entry.rs"]
ALLOW_LP = {"release_entry", "free_entry_raw", "listpack_merge", "decompress_node_inner"}
ALLOW_ALLOC = {"free_entry_raw", "compress_node_inner", "decompress_node_inner",
               "free_node_struct"}
# a listpack write, however it is reached: lp::lp_x, listpack::lp_x, crate::listpack::lp_x or an
# unprefixed imported lp_x
LP = re.compile(r"(?<![\w])(?:(?:crate::)?(?:listpack|lp)::)?lp_(insert\w*|delete\w*|append|prepend|replace|merge|free\w*)\s*\(")
AL = re.compile(r"\b(?:alloc::)?(realloc|dealloc)\s*\(")
EN = re.compile(r"\.entry\s*=(?!=)|addr_of_mut!\s*\(\s*\([^)]*\)\.entry|&mut\s*\([^)]*\)\.entry|ptr::(?:write|replace|swap)\s*\([^)]*entry")
CAST = re.compile(r"\.cast_mut\s*\(|\.entry\b[^;]*\bas\s+\*mut")
FN = re.compile(r"^\s*(?:pub(?:\([a-z]+\))?\s+)?(?:unsafe\s+)?fn\s+(\w+)")
# fns that may turn a read pointer into *mut u8 (iterators that read through `zi`/`base`)
ALLOW_CAST = {"next", "alloc_bytes_raw", "from_raw", "into_raw", "set_entry"}
UPD = re.compile(r"\blp_update(?:_soft)?\s*\(")

def clean(line):
    """Drops comments, string and char literal contents (so a paren in a string counts for nothing)."""
    line = re.sub(r'"(?:\\.|[^"\\])*"', '""', line)
    line = re.sub(r"'(?:\\.|[^'\\])'", "''", line)
    return re.sub(r"//.*", "", line)

def scan(text, name):
    bad, fn = [], None
    depth = 0          # paren depth over the whole file
    upd = []           # paren depths at which an lp_update(..) call is open
    skip_mod = None    # brace depth while skipping an inline `#[cfg(test)] mod x { .. }`
    brace = 0
    pending_cfg_test = False
    lines = text.splitlines()
    for no, raw in enumerate(lines, 1):
        line = clean(raw)
        st = line.strip()
        if skip_mod is not None:
            brace += line.count("{") - line.count("}")
            if brace <= skip_mod:
                skip_mod = None
            continue
        if st == "#[cfg(test)]":
            pending_cfg_test = True
            continue
        if pending_cfg_test and st and not st.startswith("#["):
            pending_cfg_test = False
            if re.match(r"(?:pub(?:\([a-z]+\))?\s+)?mod\s+\w+\s*\{", st):
                skip_mod = brace
                brace += line.count("{") - line.count("}")
                continue
            # `mod tests;` and a cfg(test) item are scanned like any other code
        brace += line.count("{") - line.count("}")
        m = FN.match(line)
        if m:
            fn = m.group(1)
        # walk the characters: track parens and where lp_update( calls are open
        spans = []   # (start, end) char ranges inside an lp_update( .. ) on this line
        open_starts = []
        i = 0
        upd_starts = {mm.end() - 1 for mm in UPD.finditer(line) if not FN.match(line)}
        for pos, ch in enumerate(line):
            if ch == "(":
                depth += 1
                if pos in upd_starts:
                    upd.append(depth)
                    open_starts.append(pos)
            elif ch == ")":
                if upd and upd[-1] == depth:
                    upd.pop()
                    spans.append((open_starts.pop() if open_starts else 0, pos))
                depth = max(0, depth - 1)
        def inside(pos):
            if any(a < pos < b for a, b in spans):
                return True
            # still open at the end of the line (multi-line call)
            return bool(open_starts) and pos > open_starts[-1]
        was_open = bool(upd) and not open_starts  # an lp_update( opened on an earlier line
        for t in LP.finditer(line):
            ok = was_open or inside(t.start()) or fn in ALLOW_LP
            # a write on a listpack that was just made with lp_new(..) is not a node entry
            if not ok and re.match(r"\s*(?:lpnn\s*\(\s*)?(?:(?:crate::)?(?:listpack|lp)::)?lp_new\s*\(", line[t.end():]):
                ok = True
            if not ok:
                bad.append(f"{name}:{no}: lp_{t.group(1)} outside a primitive ({fn}): {raw.strip()}")
        for t in AL.finditer(line):
            ok = fn in ALLOW_ALLOC or (fn == "drop" and "Header" in line)
            if not ok:
                bad.append(f"{name}:{no}: {t.group(1)} outside a primitive ({fn}): {raw.strip()}")
        if EN.search(line) and fn != "set_entry":
            bad.append(f"{name}:{no}: entry store outside set_entry ({fn}): {raw.strip()}")
        if CAST.search(line) and fn not in ALLOW_CAST:
            bad.append(f"{name}:{no}: pointer cast to *mut u8 ({fn}): {raw.strip()}")
    return bad

if "--selftest" in sys.argv:
    W = "unsafe fn evil(n: *mut Node) {\n%s\n}\n"
    bad_samples = [
        "lp::lp_append(e, v);",                                   # plain write
        "(*n).entry = x;",                                        # store
        "alloc::dealloc(p, l);",                                  # dealloc
        "crate::listpack::lp_delete(e, p, q);",                   # full path
        "lp_insert(e, p, v);",                                    # unprefixed import
        "ptr::write(addr_of_mut!((*n).entry), x);",               # raw store
        "*addr_of_mut!((*n).entry) = x;",                         # raw store
        "let old = ptr::replace(&mut (*n).entry, x);",            # replace
        "lp_update(h, n, &mut [], |e| e); lp::lp_append(e, v);",  # after the call, same line
        'lp_update(h, n, &mut [], |e| e); let _ = ")"; lp::lp_append(e, v);',  # paren in a string
        "lp_update(h, n, &mut [], |e| e);\n    lp::lp_merge(a, b);",  # next line
        "let p = (*n).entry.as_ptr().cast_mut();",                # read pointer to *mut
        "let p = (*n).entry.as_ptr() as *mut u8;",
        "lp_update(h, n, &mut [], |e| e); lp::lp_free(x);",       # lp_free after the call
        "let _ = lp_new(8); lp::lp_append(e, v);",                # lp_new does not whitewash a later call
    ]
    ok_samples = [
        "lp_update(h, n, &mut [], |e| {\n        lp::lp_append(e, v)\n    });",
        "let e = lp_new(8);\n    lp::lp_append(e, v);" if False else "lp_update(h, n, &mut [p], |e| lp::lp_delete(e, *p, p));",
        "let s = \"lp::lp_append(\";",                            # in a string
        "// lp::lp_append(e, v);",                                # in a comment
    ]
    for i, b in enumerate(bad_samples):
        n = len(scan(W % b, "sample"))
        assert n >= 1, f"bad sample {i} not flagged: {b!r}"
    for i, b in enumerate(ok_samples):
        n = len(scan(W % b, "sample"))
        assert n == 0, f"ok sample {i} flagged: {b!r}: {scan(W % b, 'sample')}"
    # a `#[cfg(test)]` line must not stop the scan; an inline test module is skipped
    after_cfg = "#[cfg(test)]\nfn helper() {}\nunsafe fn evil(n: *mut Node) {\n    lp::lp_append(e, v);\n}\n"
    assert len(scan(after_cfg, "sample")) == 1, "a #[cfg(test)] line hid the code after it"
    in_mod = "#[cfg(test)]\nmod tests {\n    fn t() { lp::lp_append(e, v); }\n}\nunsafe fn evil() {\n    lp::lp_append(e, v);\n}\n"
    assert len(scan(in_mod, "sample")) == 1, "inline test module not skipped, or code after it hidden"
    print("check_quicklist_sites: selftest ok")
    sys.exit(0)

bad = []
for f in FILES:
    bad += scan(pathlib.Path(f).read_text(), f)
if bad:
    print("\n".join(bad))
    print(f"check_quicklist_sites: {len(bad)} site(s) bypass unshare/release_entry")
    sys.exit(1)
print("check_quicklist_sites: ok")
PY
