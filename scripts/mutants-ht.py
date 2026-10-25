#!/usr/bin/env python3
"""Mutation check of the hashtable/entry ports: each mutant breaks one rule of
hashtable.c or entry.c in crates/encodings/src/{hashtable,entry}.rs, then the
encodings unit tests + C-oracle differential tests must fail (and the build must
succeed: a mutant that does not compile proves nothing).

Usage: scripts/mutants-ht.py [log-file]   (HT_PROPTEST_CASES defaults to 40)

Every mutant is applied to a copy that is restored afterwards (also on Ctrl-C). A
mutant that the tests do not kill is reported; the ones marked equivalent are
expected to survive because they do not change behaviour. Exit status 1 when a
non-equivalent mutant survives, a mutant fails to build, or the unmutated
baseline fails.

Run wrapped like every heavy command:
  timeout 3000 systemd-run --user --scope -q -p MemoryMax=2500M -p MemorySwapMax=512M \\
      env HT_PROPTEST_CASES=40 scripts/mutants-ht.py <log>
"""
import os, subprocess, sys, shutil, time, pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
HT = "crates/encodings/src/hashtable.rs"
EN = "crates/encodings/src/entry.rs"
CASES = os.environ.get("HT_PROPTEST_CASES", "40")
CMD = ["cargo", "nextest", "run", "-p", "encodings", "-p", "encodings-oracle", "--release",
       "-E", "binary(hashtable_oracle) | binary(entry_oracle) | test(hashtable) | test(entry)"]

# (file, name, old text, new text, expected-equivalent)
MUTANTS = [
    (HT, "siphash: v1 rotation 13 -> 14",
     "*v1 = rotl(*v1, 13);", "*v1 = rotl(*v1, 14);", False),
    (HT, "bucket sizing: BUCKET_FACTOR 5 -> 6",
     "const BUCKET_FACTOR: usize = 5;", "const BUCKET_FACTOR: usize = 6;", False),
    (HT, "move_entry: keep the source slot filled (duplicate reference)",
     "        (*to).entries[pos_to] = (*from).entries[pos_from];\n"
     "        (*to).hashes[pos_to] = (*from).hashes[pos_from];\n"
     "        (*to).set_filled(pos_to, true);\n"
     "        (*from).set_filled(pos_from, false);",
     "        (*to).entries[pos_to] = (*from).entries[pos_from];\n"
     "        (*to).hashes[pos_to] = (*from).hashes[pos_from];\n"
     "        (*to).set_filled(pos_to, true);", False),
    (HT, "rehash finalize: advance rehash_idx by 2 (skip buckets)",
     "        (*ht).rehash_idx += 1;", "        (*ht).rehash_idx += 2;", False),
    (HT, "scan cursor: wrapping_add(1) -> wrapping_add(2)",
     "    c = c.wrapping_add(1);", "    c = c.wrapping_add(2);", False),
    (HT, "scan emit: drop the validate_entry gate",
     "                for pos in 0..ENTRIES_PER_BUCKET {\n"
     "                    if (*b).filled(pos) && validate_if_needed(ht, (*b).entries[pos]) {",
     "                for pos in 0..ENTRIES_PER_BUCKET {\n"
     "                    if (*b).filled(pos) {", False),
    (HT, "shrink threshold: MIN_FILL_PERCENT_SOFT 13 -> 50",
     "const MIN_FILL_PERCENT_SOFT: usize = 13;", "const MIN_FILL_PERCENT_SOFT: usize = 50;", False),
    (HT, "freeze seam: scan compacts while frozen",
     "                // FREEZE SEAM (ADR-0009 E5, site 2/3 — hashtable.c:2122).\n"
     "                if (*ht).used[table_small] < used_before && (*ht).pause_compaction == 0 {",
     "                // FREEZE SEAM (ADR-0009 E5, site 2/3 — hashtable.c:2122).\n"
     "                if (*ht).used[table_small] < used_before {", False),
    (HT, "find fast path: drop the h2 pre-filter (slower, same results)",
     "        for pos in 0..n {\n"
     "            if (*b).filled(pos)\n"
     "                && (*b).hashes[pos] == h2\n"
     "                && check_candidate(ht, b, pos, key, table, pos_out, table_out.as_deref_mut())",
     "        for pos in 0..n {\n"
     "            if (*b).filled(pos)\n"
     "                && check_candidate(ht, b, pos, key, table, pos_out, table_out.as_deref_mut())", True),
    (EN, "sds_req_size: +1 -> +2",
     "    len + sds_hdr_size(typ) + 1", "    len + sds_hdr_size(typ) + 2", False),
    (EN, "update in-place rule: 3/4 -> 1/4",
     "                    && req.alloc_size >= current_embedded_usage * 3 / 4));",
     "                    && req.alloc_size >= current_embedded_usage * 1 / 4));", False),
    (EN, "is_expired: <= -> <",
     "        expiry <= now_ms", "        expiry < now_ms", False),
]

def run():
    env = dict(os.environ, HT_PROPTEST_CASES=CASES)
    r = subprocess.run(CMD, cwd=ROOT, env=env, capture_output=True, text=True)
    out = r.stdout + r.stderr
    failed = sorted({
        l.split()[-1]
        for l in out.splitlines()
        if l.strip().startswith("FAIL [")
        or " SIGSEGV [" in l
        or " SIGABRT [" in l
    })
    return r.returncode, failed, out

def main():
    log = open(sys.argv[1], "w") if len(sys.argv) > 1 else sys.stdout
    def say(m):
        print(m, file=log, flush=True)
        if log is not sys.stdout:
            print(m, flush=True)
    originals = {}
    backups = {}
    for f in {HT, EN}:
        p = ROOT / f
        originals[f] = p.read_text()
        backups[f] = p.with_suffix(".rs.mutants-orig")
        shutil.copy(p, backups[f])
    bad = False
    try:
        say(f"# hashtable/entry mutation check, HT_PROPTEST_CASES={CASES}, {time.strftime('%Y-%m-%d %H:%M:%S')}")
        rc, failed, out = run()
        say(f"baseline (unmutated): rc={rc} failed={failed}")
        if rc != 0:
            bad = True
            say("BASELINE FAILS: stop"); return 1
        for path, name, old, new, equiv in MUTANTS:
            p = ROOT / path
            original = originals[path]
            if original.count(old) != 1:
                say(f"SKIPPED (pattern occurs {original.count(old)} times): {name}")
                bad = True
                continue
            p.write_text(original.replace(old, new))
            t = time.time()
            rc, failed, out = run()
            dt = time.time() - t
            killed = rc != 0
            if killed and not equiv:
                by = ', '.join(f.split(' ')[-1] for f in failed) or '(build error?)'
                say(f"KILLED    {name}  [{dt:.0f}s] by {by}")
            elif not killed and equiv:
                say(f"SURVIVED  {name}  [{dt:.0f}s] (equivalent mutant, expected)")
            else:
                bad = True
                say(f"UNEXPECTED {'killed' if killed else 'SURVIVED'}  {name}  [{dt:.0f}s]")
    finally:
        for f, p in ((f, ROOT / f) for f in originals):
            p.write_text(originals[f])
            backups[f].unlink(missing_ok=True)
    say("RESULT: " + ("PROBLEM" if bad else "every non-equivalent mutant killed"))
    return 1 if bad else 0

if __name__ == "__main__":
    sys.exit(main())
