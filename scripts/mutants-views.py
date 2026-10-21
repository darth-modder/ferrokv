#!/usr/bin/env python3
"""RED mutants of the ADR-0008 spine-view protocol: each one removes a guard (an unshare, a rebase,
the shared test in release_entry, ...) in crates/encodings/src/quicklist.rs, then the view unit tests
and the C-oracle view differential must fail (and the build must succeed).

Usage: scripts/mutants-views.py [log-file [name-substring ...]]   (only mutants whose name contains one)
Case counts come from QL_PROPTEST_CASES (default below).

Every mutated file is restored afterwards (also on Ctrl-C). A mutant that the tests do not kill
is reported; the ones marked equivalent are expected to survive because they do not change
behaviour. Exit status 1 when a non-equivalent mutant survives, a mutant fails to build, or the
unmutated baseline fails.
"""
import os, subprocess, sys, shutil, time, pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
QL = "crates/encodings/src/quicklist.rs"
VIEW = "crates/encodings/src/quicklist/view.rs"
CAP = ["systemd-run", "--user", "--scope", "-q", "-p", "MemoryMax=2500M", "-p", "MemorySwapMax=512M", "timeout", "900"]
CMD = CAP + ["cargo", "nextest", "run", "-p", "encodings", "-p", "encodings-oracle", "--release",
       "-E", "test(view)"]

# (file, name, old text, new text, expected-equivalent)
MUTANTS = [
    (QL, "mutate_shared: lp_update_soft writes without unshare",
     "        unshare(h, n, rebase);\n        let old = entry_mut(n);", "        let old = (*n).entry;", False),
    (QL, "free_shared: release_entry frees a shared entry",
     "        if !n_flag(n, B_SHARED) {\n            free_entry_raw(e, kind);", "        if true {\n            free_entry_raw(e, kind);", False),
    (QL, "pop_no_unshare: del_index deletes through the raw entry",
     "        lp_update(h, node, &mut [p, tp], move |e| lp::lp_delete(e, *tp, p));",
     "        {\n            let old = (*node).entry;\n            let before = lp::lp_alloc_bytes(old);\n            let ne = lp::lp_delete(old, *tp, p);\n            set_entry(node, ne);\n            (*h).alloc = (*h).alloc - before + lp::lp_alloc_bytes(ne);\n        }", False),
    (QL, "zi_not_rebased: del_index passes no rebase list",
     "lp_update(h, node, &mut [p, tp], move |e| lp::lp_delete(e, *tp, p));", "lp_update(h, node, &mut [], move |e| lp::lp_delete(e, *tp, p));", False),
    (QL, "merge_frees_shared: listpack_merge does not unshare",
     "        unshare(h, a, &mut []);\n        unshare(h, b, &mut []);\n", "", False),
    (QL, "plain_copied: releasing a shared plain entry copies it and frees the original",
     "        orphan_or_free(h, Orphan::new(e, kind, bytes));\n    }\n}\n\n/// Hands",
     "        let (e, kind) = match kind {\n            OrphanKind::Plain(sz) => {\n                let c = alloc_bytes_raw(byte_layout(sz));\n                ptr::copy_nonoverlapping(e, c, sz);\n                free_entry_raw(e, kind);\n                (c, kind)\n            }\n            k => (e, k),\n        };\n        orphan_or_free(h, Orphan::new(e, kind, bytes));\n    }\n}\n\n/// Hands", False),
    (VIEW, "mark_skipped: ensure_marked never sets B_SHARED",
     "                n_set_flag(n, B_SHARED, true);", "                let _ = n;", False),
    (QL, "into_single_no_unshare: the caller receives the shared leaf",
     "            unshare(h, n, &mut []);\n            let zl = entry_mut(n);", "            let zl = (*n).entry;", False),
    (QL, "split_no_unshare: split_node does not unshare first (lp_update still does)",
     "        unshare(h, node, &mut []);\n        let new_node = create_node(h);", "        let new_node = create_node(h);", True),
]

def run():
    env = dict(os.environ)
    env.setdefault("QL_PROPTEST_CASES", "1500")
    # Stream to a file and keep only the tail: a failing proptest can print a lot.
    import tempfile
    with tempfile.TemporaryFile() as f:
        r = subprocess.run(CMD, cwd=ROOT, env=env, stdout=f, stderr=subprocess.STDOUT)
        size = f.seek(0, 2)
        f.seek(max(0, size - 400_000))
        out = f.read().decode("utf-8", "replace")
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
        for f in (QL, VIEW):
            p = ROOT / f
            originals[f] = p.read_text()
        say(f"# spine-view RED mutants, {time.strftime('%Y-%m-%d %H:%M:%S')}")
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
