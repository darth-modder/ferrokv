#!/usr/bin/env python3
"""Mutation check of the LZF and quicklist ports: each mutant breaks one rule of lzf_c.c,
lzf_d.c or quicklist.c in crates/encodings/src/{lzf,quicklist}.rs, then the encodings + C-oracle
tests must fail (and the build must succeed: a mutant that does not compile proves nothing).

Usage: scripts/mutants-ql.py [log-file [name-substring ...]]   (only mutants whose name contains one)
Case counts come from QL_PROPTEST_CASES / LZF_PROPTEST_CASES / QL_FUZZ_OPS (defaults below).

Every mutated file is restored afterwards (also on Ctrl-C). A mutant that the tests do not kill
is reported; the ones marked equivalent are expected to survive because they do not change
behaviour. Exit status 1 when a non-equivalent mutant survives, a mutant fails to build, or the
unmutated baseline fails.
"""
import os, subprocess, sys, shutil, time, pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
LZF = "crates/encodings/src/lzf.rs"
QL = "crates/encodings/src/quicklist.rs"
CMD = ["cargo", "nextest", "run", "-p", "encodings", "-p", "encodings-oracle", "--release",
       "-E",
       "binary(quicklist_oracle) | binary(lzf_oracle) | test(lzf) | test(quicklist) | test(limits) | test(boundaries) | test(random_operations) | test(byte_counter)"]

# (file, name, old text, new text, expected-equivalent)
MUTANTS = [
    # ---- lzf.rs
    (LZF, "compress: window MAX_OFF 8192 -> 4096", "const MAX_OFF: usize = 1 << 13;", "const MAX_OFF: usize = 1 << 12;", False),
    (LZF, "compress: MAX_REF 264 -> 263", "const MAX_REF: usize = (1 << 8) + (1 << 3);", "const MAX_REF: usize = (1 << 8) + (1 << 3) - 1;", False),
    (LZF, "compress: literal run limit 32 -> 31", "const MAX_LIT: usize = 1 << 5;", "const MAX_LIT: usize = (1 << 5) - 1;", False),
    (LZF, "compress: hash multiplier 5 -> 3", "h.wrapping_mul(5)", "h.wrapping_mul(3)", False),
    (LZF, "compress: do not re-hash the second-to-last match position",
     "            ip -= 2;\n            hval = frst(input, ip);", "            ip -= 1;\n            hval = frst(input, ip);", False),
    (LZF, "compress: conservative output test off by one", "if op + 3 + 1 >= out_len && op", "if op + 3 + 1 > out_len && op", False),
    (LZF, "compress: final output check allows 3 bytes too few", "if op + 3 > out_len {", "if op + 2 > out_len {", False),
    (LZF, "decompress: back reference before the start accepted", "if back > op {", "if back > op + 1 {", False),
    (LZF, "decompress: 7+ length extension off by one", "len += input[ip] as usize;", "len += input[ip] as usize + 1;", False),
    (LZF, "decompress: literal run output check dropped", "            if op + n > out_len {\n                return Err(LzfError::OutputTooSmall);\n            }\n            if ip + n > in_len {", "            if ip + n > in_len {", False),
    # ---- quicklist.rs
    (QL, "size safety limit 8192 -> 8191", "const SIZE_SAFETY_LIMIT: usize = 8192;", "const SIZE_SAFETY_LIMIT: usize = 8191;", False),
    (QL, "size estimate overhead 8 -> 7", "const SIZE_ESTIMATE_OVERHEAD: usize = 8;", "const SIZE_ESTIMATE_OVERHEAD: usize = 7;", False),
    (QL, "minimum compress size 48 -> 47", "const MIN_COMPRESS_BYTES: usize = 48;", "const MIN_COMPRESS_BYTES: usize = 47;", False),
    (QL, "minimum compress improvement 8 -> 7", "const MIN_COMPRESS_IMPROVE: usize = 8;", "const MIN_COMPRESS_IMPROVE: usize = 7;", False),
    (QL, "optimization level -1: 4096 -> 4095", "[4096, 8192, 16384, 32768, 65536]", "[4095, 8192, 16384, 32768, 65536]", False),
    (QL, "merge size estimate: minus 7 -> minus 6", ".wrapping_sub(7);\n        !node_exceeds_limit", ".wrapping_sub(6);\n        !node_exceeds_limit", False),
    (QL, "packed threshold: >= -> >", "return sz >= th;", "return sz > th;", False),
    (QL, "compress depth: len < 2*depth -> <=", "(*h).len < ((compress * 2) as u32) as usize", "(*h).len <= ((compress * 2) as u32) as usize", False),
    (QL, "del_range: whole-node delete needs extent > count (same result through the listpack path)", "if offset == 0 && extent >= ncount {", "if offset == 0 && extent > ncount {", True),
    (QL, "insert: head test uses -count+1", "entry.offset == -ncount) {", "entry.offset == -ncount + 1) {", False),
    (QL, "split: node keeps one element too many", "let orig_start = if after { offset + 1 } else { 0 };", "let orig_start = if after { offset + 2 } else { 0 };", False),
    (QL, "compress: head/tail not decompressed when leaving the loop early",
     "            decompress_node(h, forward);\n            decompress_node(h, reverse);\n\n            if forward == node", "            decompress_node(h, forward);\n\n            if forward == node", False),
    (QL, "compress_to_depth: nodes beyond the depth are not compressed",
     "        compress_node(h, forward);\n        compress_node(h, reverse);\n    }\n}", "        compress_node(h, forward);\n    }\n}", False),
    (QL, "del_index: entry count not decremented", "        (*h).count -= 1;\n        // If we deleted the node, the original node is no longer valid.", "        // If we deleted the node, the original node is no longer valid.", False),
    (QL, "insert_node: old node not re-compressed",
     "        if !old_node.is_null() {\n            quicklist_compress(h, old_node);\n        }\n        quicklist_compress(h, new_node);", "        quicklist_compress(h, new_node);", False),
    (QL, "decompress for use: recompress flag not set", "            n_set_flag(n, B_RECOMPRESS, true);\n        }\n    }\n}", "        }\n    }\n}", False),
    (QL, "merge: keep node may be recompressed", "            n_set_flag(keep, B_RECOMPRESS, false);", "", False),
    (QL, "del_current: tail-direction offset after deleting the node", "                        self.current = prev;\n                        self.offset = -1;\n                    }\n                }\n            }\n            // else (!deleted_node)", "                        self.current = prev;\n                        self.offset = 0;\n                    }\n                }\n            }\n            // else (!deleted_node)", False),
    (QL, "replace: node not re-compressed after an in-place replace", "                // quicklistNext() and quicklistGetIteratorEntryAtIdx() provide an\n                // uncompressed node.\n                quicklist_compress(h, node);", "                // quicklistNext() and quicklistGetIteratorEntryAtIdx() provide an\n                // uncompressed node.", False),
    (QL, "pop: plain node deleted without its count", "                let r = f(Value::Str(v));\n                del_index(h, node, ptr::null_mut());", "                let r = f(Value::Str(v));\n                del_node(h, node);", True),
    (QL, "frozen flag: push_head no longer checks it", "    pub fn push_head(&mut self, value: &[u8]) -> Result<bool, ElementTooLarge> {\n        // port of valkey-9.1.2 quicklist.c:quicklistPushHead\n        self.assert_mutable();", "    pub fn push_head(&mut self, value: &[u8]) -> Result<bool, ElementTooLarge> {\n        // port of valkey-9.1.2 quicklist.c:quicklistPushHead", False),
    (QL, "byte counter: new entries are not counted", "        (*n).entry = entry;\n        acct_add(h, lp::lp_alloc_bytes(entry));", "        (*n).entry = entry;", False),
    (QL, "rotate: the plain-tail fix is dropped", "        decompress_node(h, new_tail);\n    }\n}", "    }\n}", False),
    (QL, "seek: pick the shorter side from index >= half", "if index > (total - 1) / 2 {", "if index >= (total - 1) / 2 {", True),
]

def run():
    env = dict(os.environ)
    env.setdefault("QL_PROPTEST_CASES", "1500")
    env.setdefault("LZF_PROPTEST_CASES", "3000")
    env.setdefault("QL_FUZZ_OPS", "60000")
    r = subprocess.run(CMD, cwd=ROOT, env=env, capture_output=True, text=True)
    out = r.stdout + r.stderr
    failed = sorted({l.split()[-1] for l in out.splitlines() if l.strip().startswith("FAIL [")})
    built = "could not compile" not in out and "error[E" not in out
    return r.returncode, failed, out, built

def main():
    log = open(sys.argv[1], "w") if len(sys.argv) > 1 else sys.stdout
    def say(m):
        print(m, file=log, flush=True)
        if log is not sys.stdout:
            print(m, flush=True)
    originals = {}
    bad = False
    try:
        for f in (LZF, QL):
            p = ROOT / f
            originals[f] = p.read_text()
        say(f"# lzf + quicklist mutation check, {time.strftime('%Y-%m-%d %H:%M:%S')}")
        rc, failed, out, built = run()
        say(f"baseline (unmutated): rc={rc} failed={failed}")
        if rc != 0:
            say("BASELINE FAILS: stop")
            return 1
        only = sys.argv[2:]
        for f, name, old, new, equiv in MUTANTS:
            if only and not any(o in name for o in only):
                continue
            text = originals[f]
            if text.count(old) != 1:
                say(f"SKIPPED (pattern occurs {text.count(old)} times): {name}")
                bad = True
                continue
            (ROOT / f).write_text(text.replace(old, new))
            t = time.time()
            rc, failed, out, built = run()
            dt = time.time() - t
            (ROOT / f).write_text(text)
            if not built:
                say(f"BUILD ERROR  {name}")
                bad = True
                continue
            killed = rc != 0
            if killed and not equiv:
                say(f"KILLED    {name}  [{dt:.0f}s] by {', '.join(failed[:3]) or '(no test name)'}")
            elif not killed and equiv:
                say(f"SURVIVED  {name}  [{dt:.0f}s] (equivalent mutant, expected)")
            else:
                bad = True
                say(f"UNEXPECTED {'killed' if killed else 'SURVIVED'}  {name}  [{dt:.0f}s]")
    finally:
        for f, text in originals.items():
            (ROOT / f).write_text(text)
    say("RESULT: " + ("PROBLEM" if bad else "every non-equivalent mutant killed"))
    return 1 if bad else 0

if __name__ == "__main__":
    sys.exit(main())
