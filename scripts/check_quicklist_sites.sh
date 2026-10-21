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
# Usage: scripts/check_quicklist_sites.sh [--selftest]
set -euo pipefail
cd "$(dirname "$0")/.."
exec python3 -I - "$@" <<'PY'
import re, sys, pathlib
FILES = ["crates/encodings/src/quicklist.rs", "crates/encodings/src/quicklist/view.rs"]
ALLOW_LP = {"release_entry", "free_entry_raw", "listpack_merge", "decompress_node_inner"}
ALLOW_ALLOC = {"free_entry_raw", "compress_node_inner", "decompress_node_inner",
               "free_node_struct", "drop"}
LP = re.compile(r"\blp::lp_(insert\w*|delete\w*|append|prepend|replace|merge|free\w*)\b")
AL = re.compile(r"\balloc::(realloc|dealloc)\b")
EN = re.compile(r"\.entry\s*=(?!=)")
FN = re.compile(r"^\s*(?:pub(?:\([a-z]+\))?\s+)?(?:unsafe\s+)?fn\s+(\w+)")

def scan(text, name):
    bad, fn, depth = [], None, 0
    for no, raw in enumerate(text.splitlines(), 1):
        if raw.strip() == "#[cfg(test)]":
            break  # the unit tests are not production sites
        line = re.sub(r"//.*", "", raw)
        m = FN.match(line)
        if m:
            fn = m.group(1)
        in_update = depth > 0
        if re.search(r"\blp_update(_soft)?\(", line) and not FN.match(line):
            in_update = True
        if in_update or depth > 0:
            depth += line.count("(") - line.count(")")
            if depth < 0:
                depth = 0
        elif re.search(r"\blp_update(_soft)?\(", line) and not FN.match(line):
            depth += line.count("(") - line.count(")")
        for t in LP.finditer(line):
            if not (in_update or "lp_new(" in line or fn in ALLOW_LP):
                bad.append(f"{name}:{no}: lp_{t.group(1)} outside a primitive ({fn}): {raw.strip()}")
        for t in AL.finditer(line):
            if fn not in ALLOW_ALLOC:
                bad.append(f"{name}:{no}: alloc::{t.group(1)} outside a primitive ({fn}): {raw.strip()}")
        if EN.search(line) and fn != "set_entry":
            bad.append(f"{name}:{no}: `.entry =` store outside set_entry ({fn}): {raw.strip()}")
    return bad

if "--selftest" in sys.argv:
    samples = [
        "unsafe fn evil(n: *mut Node) {\n    lp::lp_append(e, v);\n}\n",
        "unsafe fn evil(n: *mut Node) {\n    (*n).entry = x;\n}\n",
        "unsafe fn evil(n: *mut Node) {\n    alloc::dealloc(p, l);\n}\n",
        "unsafe fn ok(n: *mut Node) {\n    lp_update(h, n, &mut [], |e| {\n        lp::lp_append(e, v)\n    });\n}\n",
    ]
    got = [len(scan(s, "sample")) for s in samples]
    assert got == [1, 1, 1, 0], got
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
