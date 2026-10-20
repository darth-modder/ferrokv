#!/usr/bin/env python3
"""Mutation check of the listpack port: each mutant breaks one rule of listpack.c in
crates/encodings/src/listpack.rs, then the encodings + C-oracle tests must fail.

Usage: scripts/mutants.py [log-file]      (LP_PROPTEST_CASES defaults to 3000)

Every mutant is applied to a copy that is restored afterwards (also on Ctrl-C). A mutant that
the tests do not kill is reported; the ones marked equivalent are expected to survive because
they do not change behaviour. Exit status 1 when a non-equivalent mutant survives or the
unmutated baseline fails.
"""
import os, subprocess, sys, shutil, time, pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
SRC = ROOT / "crates/encodings/src/listpack.rs"
CASES = os.environ.get("LP_PROPTEST_CASES", "3000")
CMD = ["cargo", "nextest", "run", "-p", "encodings", "-p", "encodings-oracle", "--release",
       "--no-fail-fast", "-E", "not test(fuzz_one_million_ops) & not test(huge_entry)"]

# (name, old text, new text, expected-equivalent)
MUTANTS = [
    ("validate_next: drop the backlen consistency check",
     "if prevlen.wrapping_add(encoded_backlen) != entrylen {", "if false {", False),
    ("validate_integrity: drop the 65535 numele sentinel guard",
     "if numele != LP_HDR_NUMELE_UNKNOWN && numele != count {", "if numele != count {", False),
    ("lp_find: drop the vencoding (not an integer) guard",
     "if vencoding != u8::MAX && ll == vll {", "if ll == vll {", False),
    ("lp_insert: element count stops one below the sentinel",
     "            let num_elements = get_num_elements(lp);\n            if num_elements != LP_HDR_NUMELE_UNKNOWN {\n                if !del_ele {",
     "            let num_elements = get_num_elements(lp);\n            if num_elements != LP_HDR_NUMELE_UNKNOWN - 1 {\n                if !del_ele {", False),
    ("backlen: 1-byte limit 127 -> 126", "if l <= 127 {", "if l <= 126 {", False),
    ("encode_string: 6-bit string limit 64 -> 63",
     "if len < 64 {\n            *buf = (len as u8) | 0x80;", "if len < 63 {\n            *buf = (len as u8) | 0x80;", False),
    ("lp_length: recount cached below the sentinel only up to 65533",
     "if count < LP_HDR_NUMELE_UNKNOWN {\n            set_num_elements(lp, count);",
     "if count < LP_HDR_NUMELE_UNKNOWN - 1 {\n            set_num_elements(lp, count);", False),
    ("delete_range: header count off by one",
     "set_num_elements(lp, numele.wrapping_sub(count as u32));",
     "set_num_elements(lp, numele.wrapping_sub(count as u32 + 1));", False),
    ("merge: count saturates at 65534 instead of 65535",
     "lplength = lplength.min(u16::MAX as usize);", "lplength = lplength.min(u16::MAX as usize - 1);", False),
    ("seek: choose backward from index >= half instead of > half",
     "if index > numele as i64 / 2 {", "if index >= numele as i64 / 2 {", True),
]

def run():
    env = dict(os.environ, LP_PROPTEST_CASES=CASES)
    r = subprocess.run(CMD, cwd=ROOT, env=env, capture_output=True, text=True)
    out = r.stdout + r.stderr
    failed = sorted({l.split()[-1] for l in out.splitlines() if l.strip().startswith("FAIL [")} )
    return r.returncode, failed, out

def main():
    log = open(sys.argv[1], "w") if len(sys.argv) > 1 else sys.stdout
    def say(m):
        print(m, file=log, flush=True)
        if log is not sys.stdout:
            print(m, flush=True)
    original = SRC.read_text()
    backup = SRC.with_suffix(".rs.mutants-orig")
    shutil.copy(SRC, backup)
    bad = False
    try:
        say(f"# listpack mutation check, LP_PROPTEST_CASES={CASES}, {time.strftime('%Y-%m-%d %H:%M:%S')}")
        rc, failed, out = run()
        say(f"baseline (unmutated): rc={rc} failed={failed}")
        if rc != 0:
            bad = True
            say("BASELINE FAILS: stop"); return 1
        for name, old, new, equiv in MUTANTS:
            if original.count(old) != 1:
                say(f"SKIPPED (pattern occurs {original.count(old)} times): {name}")
                bad = True
                continue
            SRC.write_text(original.replace(old, new))
            t = time.time()
            rc, failed, out = run()
            dt = time.time() - t
            killed = rc != 0
            if killed and not equiv:
                say(f"KILLED    {name}  [{dt:.0f}s] by {', '.join(f.split(' ')[-1] for f in failed) or '(build error?)'}")
            elif not killed and equiv:
                say(f"SURVIVED  {name}  [{dt:.0f}s] (equivalent mutant, expected)")
            else:
                bad = True
                say(f"UNEXPECTED {'killed' if killed else 'SURVIVED'}  {name}  [{dt:.0f}s]")
    finally:
        SRC.write_text(original)
        backup.unlink(missing_ok=True)
    say("RESULT: " + ("PROBLEM" if bad else "every non-equivalent mutant killed"))
    return 1 if bad else 0

if __name__ == "__main__":
    sys.exit(main())
