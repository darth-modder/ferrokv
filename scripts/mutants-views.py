#!/usr/bin/env python3
"""RED mutants of the ADR-0008 spine-view protocol. Each one removes a guard (an unshare, a rebase,
the shared test in release_entry, a mark, a registry check, ...) in crates/encodings/src, then the
view unit tests must fail, and the build must succeed.

The kill must be DETERMINISTIC: a plain test failure (an assertion, a should_panic that did not
panic, a debug assertion), never a signal (SIGSEGV, SIGABRT, ...), a timeout or luck with the
allocator. The tests run in the debug profile (debug assertions on, entries poisoned with 0xDD when
freed in test builds) and check the view's addresses before they read a byte of it. A mutant whose
run shows a signal is reported as NONDETERMINISTIC and counts as a problem.

Usage: scripts/mutants-views.py [log-file [name-substring ...]]   (only mutants whose name contains one)
Case counts come from QL_PROPTEST_CASES (default below).

Every mutated file is restored afterwards (also on Ctrl-C). A mutant that the tests do not kill
is reported; the ones marked equivalent are expected to survive because they do not change
behaviour. Exit status 1 when a non-equivalent mutant survives or is killed non-deterministically,
a mutant fails to build, or the unmutated baseline fails.
"""
import os, re, subprocess, sys, time, pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
QL = "crates/encodings/src/quicklist.rs"
VIEW = "crates/encodings/src/quicklist/view.rs"
ENTRY = "crates/encodings/src/quicklist/entry.rs"
CAP = ["systemd-run", "--user", "--scope", "-q", "-p", "MemoryMax=2500M", "-p", "MemorySwapMax=512M", "timeout", "900"]
CMD = CAP + ["cargo", "nextest", "run", "-p", "encodings", "-E", "test(view)", "--no-fail-fast"]

# A mutant needs a raw pointer to a node's entry, which the types refuse to give; this adds the
# accessor to the mutated copy of entry.rs.
RAWFN = (ENTRY, "    pub(super) const NULL: Entry = Entry(ptr::null_mut());",
         "    pub(super) const NULL: Entry = Entry(ptr::null_mut());\n    pub(super) fn mutant_raw(self) -> *mut u8 {\n        self.0\n    }")

PRIVFN = (ENTRY, "pub(super) struct Private(*mut u8);", "pub(super) struct Private(*mut u8);\n\npub(super) fn mutant_private(p: *mut u8) -> Private {\n    Private(p)\n}")

def q(old, new):
    return (QL, old, new)

# (name, [(file, old text, new text)], expected-equivalent)
MUTANTS = [
    ("mutate_shared: lp_update_soft writes without unshare",
     [RAWFN, q("        let old = unshare(h, n, rebase).ptr();", "        let old = (*n).entry.mutant_raw();")], False),
    ("free_shared: release_entry frees a shared entry",
     [(ENTRY, "        if !n_flag(n, B_SHARED) {\n            free_entry_raw(e.0, kind);", "        if true {\n            free_entry_raw(e.0, kind);")], False),
    ("pop_no_unshare: del_index deletes through the raw entry",
     [RAWFN, q("        lp_update(h, node, &mut [p, tp], move |e| {\n            debug_assert_within(e, *tp);\n            debug_assert_within(e, *p);\n            lp::lp_delete(e, *tp, p)\n        });",
               "        {\n            let old = (*node).entry.mutant_raw();\n            let before = lp::lp_alloc_bytes(old);\n            let ne = lp::lp_delete(old, *tp, p);\n            set_entry(node, Entry::from_raw(ne));\n            (*h).alloc = (*h).alloc - before + lp::lp_alloc_bytes(ne);\n        }")], False),
    ("zi_not_rebased_del_index: del_index (pop, rotate, del_current) passes no rebase list",
     [q("lp_update(h, node, &mut [p, tp], move |e| {", "lp_update(h, node, &mut [], move |e| {")], False),
    ("zi_not_rebased_insert_after: insert after the current entry passes no rebase list",
     [q("            lp_update(h, node, &mut [zp], move |e| {\n                debug_assert_within(e, *zp);\n                lp::lp_insert_string(e, value, *zp, lp::Where::After",
        "            lp_update(h, node, &mut [], move |e| {\n                debug_assert_within(e, *zp);\n                lp::lp_insert_string(e, value, *zp, lp::Where::After")], False),
    ("zi_not_rebased_insert_before: insert before the current entry passes no rebase list",
     [q("            lp_update(h, node, &mut [zp], move |e| {\n                debug_assert_within(e, *zp);\n                lp::lp_insert_string(e, value, *zp, lp::Where::Before",
        "            lp_update(h, node, &mut [], move |e| {\n                debug_assert_within(e, *zp);\n                lp::lp_insert_string(e, value, *zp, lp::Where::Before")], False),
    ("zi_not_rebased_replace: replace the current entry passes no rebase list",
     [q("let ok = lp_update_soft(h, node, &mut [zp], move |e| {", "let ok = lp_update_soft(h, node, &mut [], move |e| {")], False),
    ("merge_frees_shared: listpack_merge does not unshare the leaf it keeps",
     [RAWFN, PRIVFN, q("        let target = unshare(h, keep, &mut []);", "        let target = entry::mutant_private((*keep).entry.mutant_raw());")], False),
    ("merge_copies_both: listpack_merge also copies the leaf it only reads (L2)",
     [q("        let target = unshare(h, keep, &mut []);", "        let _ = unshare(h, nokeep, &mut []);\n        let target = unshare(h, keep, &mut []);")], False),
    ("del_index_copies_dying_leaf: del_index copies a one-entry shared leaf before freeing it (L2)",
     [q("        if n_count(node) == 1 {", "        if false {")], False),
    ("stale_tag_kept: a stale tag is never cleared (L1)",
     [(VIEW, "        let _ = (*h)\n            .view\n            .compare_exchange(tag, 0, Ordering::AcqRel, Ordering::Relaxed);", "        let _ = (h, tag);")], False),
    ("duplicate_rebase_allowed: no assertion against a duplicate rebase location (L3)",
     [(ENTRY, "                assert!(a != b, \"unshare: duplicate location in the rebase list\");", "                let _ = (a, b);")], False),
    ("compress_frees_shared: compress frees the raw entry instead of releasing it",
     [RAWFN, q("        release_entry(h, node);\n        (*node).sz = sz as u32;",
               "        {\n            let e = (*node).entry;\n            let (bytes, kind) = (entry_bytes(node), entry_kind(node));\n            acct_sub(h, bytes);\n            set_entry(node, Entry::NULL);\n            n_set_flag(node, B_SHARED, false);\n            free_entry_raw(e.mutant_raw(), kind);\n        }\n        (*node).sz = sz as u32;")], False),
    ("decompress_frees_shared: decompress frees the LZF blob instead of releasing it",
     [RAWFN, q("        release_entry(h, node);\n        set_entry(node, Entry::from_raw(decompressed));",
               "        {\n            let e = (*node).entry;\n            let (bytes, kind) = (entry_bytes(node), entry_kind(node));\n            acct_sub(h, bytes);\n            set_entry(node, Entry::NULL);\n            n_set_flag(node, B_SHARED, false);\n            free_entry_raw(e.mutant_raw(), kind);\n        }\n        set_entry(node, Entry::from_raw(decompressed));")], False),
    ("plain_copied: releasing a shared plain entry copies it and frees the original",
     [RAWFN, (ENTRY, "        orphan_or_free(h, Orphan::new(e.0, kind, bytes));",
              "        let (e, kind) = match kind {\n            OrphanKind::Plain(sz) => {\n                let c = alloc_bytes_raw(byte_layout(sz));\n                ptr::copy_nonoverlapping(e.as_ptr(), c, sz);\n                free_entry_raw(e.mutant_raw(), kind);\n                (c, kind)\n            }\n            k => (e.mutant_raw(), k),\n        };\n        orphan_or_free(h, Orphan::new(e, kind, bytes));")], False),
    ("mark_skipped: ensure_marked never sets B_SHARED",
     [(VIEW, "                n_set_flag(n, B_SHARED, true);", "                let _ = n;")], False),
    ("mutators_dont_mark: assert_mutable does not mark the list (H2)",
     [q("        // SAFETY: `&mut self` is the executor's exclusive access to the list's nodes.\n        unsafe {\n            view::mark_if_needed(self.hp());\n        }\n", "")], False),
    ("into_single_no_mark: into_single_listpack does not mark the list (H2)",
     [q("            view::mark_if_needed(h);\n            let n = (*h).head;", "            let n = (*h).head;")], False),
    ("into_single_no_unshare: the caller receives the shared leaf",
     [RAWFN, q("            let zl = unshare(h, n, &mut []).ptr();", "            let zl = (*n).entry.mutant_raw();")], False),
    ("stale_tag_shared: a stale tag is treated as live, so the leaf is copied and orphaned",
     [(ENTRY, "        let live = tag_is_live(tag);", "        let live = true;")], False),
    ("epoch_recorded_for_stale: mark_if_needed records the epoch before the slot is checked (H2 ordering)",
     [(VIEW, "        if !tag_is_live(tag) {\n            clear_stale_tag(h, tag);\n            return false;\n        }",
       "        (*h).marked_epoch = epoch;\n        if !tag_is_live(tag) {\n            return false;\n        }")], False),
    ("registry_ignores_epoch: a slot is matched by index and generation only (H1)",
     [(VIEW, "(s.epoch != 0 && s.epoch == tag_epoch(tag) && s.generation == tag_generation(tag))", "(s.epoch != 0 && s.generation == tag_generation(tag) && tag_epoch(tag) != 0)")], False),
    ("registry_ignores_generation_and_epoch: a slot is matched by index only (H1)",
     [(VIEW, "(s.epoch != 0 && s.epoch == tag_epoch(tag) && s.generation == tag_generation(tag))", "(s.epoch != 0)")], False),
    ("set_tag_overwrites: set_view_tag replaces a live tag (M3)",
     [(VIEW, "                old == 0 || old == tag || !tag_is_live(old),", "                true,")], False),
    ("set_tag_dead_slot: set_view_tag accepts a tag whose slot is not open (M3/M4)",
     [(VIEW, "            tag_is_live(tag),\n            \"set_view_tag", "            true,\n            \"set_view_tag")], False),
    ("split_no_unshare: split_node does not unshare first (lp_update still does)",
     [q("        unshare(h, node, &mut []);\n        let new_node = create_node(h);", "        let new_node = create_node(h);")], True),
]

SIGNALS = ("SIGSEGV", "SIGABRT", "SIGBUS", "SIGILL", "SIGKILL", "SIGTERM", "TIMEOUT", "SIGFPE", "SIGTRAP")

def run():
    env = dict(os.environ)
    env.setdefault("QL_PROPTEST_CASES", "1500")
    import tempfile
    with tempfile.TemporaryFile() as f:
        r = subprocess.run(CMD, cwd=ROOT, env=env, stdout=f, stderr=subprocess.STDOUT)
        size = f.seek(0, 2)
        f.seek(max(0, size - 400_000))
        out = f.read().decode("utf-8", "replace")
    lines = [l.strip() for l in out.splitlines()]
    failed = sorted({l.split()[-1] for l in lines if l.startswith("FAIL [")})
    signalled = sorted({l.split()[-1] + " (" + l.split()[0] + ")" for l in lines
                        if l.split() and l.split()[0] in SIGNALS and "[" in l})
    built = "could not compile" not in out and "error[E" not in out
    return r.returncode, failed, signalled, out, built

def main():
    log = open(sys.argv[1], "w") if len(sys.argv) > 1 else sys.stdout
    def say(m):
        print(m, file=log, flush=True)
        if log is not sys.stdout:
            print(m, flush=True)
    files = {QL, VIEW, ENTRY}
    originals = {}
    bad = False
    try:
        for f in files:
            originals[f] = (ROOT / f).read_text()
        say(f"# spine-view RED mutants, {time.strftime('%Y-%m-%d %H:%M:%S')}")
        rc, failed, sig, out, built = run()
        say(f"baseline (unmutated): rc={rc} failed={failed} signals={sig}")
        if rc != 0:
            say("BASELINE FAILS: stop")
            return 1
        only = sys.argv[2:]
        for name, edits, equiv in MUTANTS:
            if only and not any(o in name for o in only):
                continue
            texts = dict(originals)
            ok = True
            for f, old, new in edits:
                if texts[f].count(old) != 1:
                    say(f"SKIPPED (pattern occurs {texts[f].count(old)} times in {f}): {name}")
                    ok = False
                    break
                texts[f] = texts[f].replace(old, new)
            if not ok:
                bad = True
                continue
            for f in files:
                (ROOT / f).write_text(texts[f])
            t = time.time()
            rc, failed, sig, out, built = run()
            dt = time.time() - t
            for f in files:
                (ROOT / f).write_text(originals[f])
            if not built:
                say(f"BUILD ERROR  {name}")
                bad = True
                continue
            killed = rc != 0
            if killed and not equiv and failed and not sig:
                say(f"KILLED    {name}  [{dt:.0f}s] by {', '.join(failed[:3])}{' ...' if len(failed) > 3 else ''}")
            elif killed and not equiv:
                bad = True
                say(f"NONDETERMINISTIC  {name}  [{dt:.0f}s] failed={failed[:3]} signals={sig[:3]}")
            elif not killed and equiv:
                say(f"SURVIVED  {name}  [{dt:.0f}s] (equivalent mutant, expected)")
            else:
                bad = True
                say(f"UNEXPECTED {'killed' if killed else 'SURVIVED'}  {name}  [{dt:.0f}s]")
    finally:
        for f, text in originals.items():
            (ROOT / f).write_text(text)
    say("RESULT: " + ("PROBLEM" if bad else "every non-equivalent mutant killed deterministically (assertion, no signal)"))
    return 1 if bad else 0

if __name__ == "__main__":
    sys.exit(main())
