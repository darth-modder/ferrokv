#!/usr/bin/env python3
"""RED mutants of the ADR-0008 view lifecycle in the REAL keyspace code (review 2b M2).

mutants-views.py mutates the quicklist primitives in crates/encodings. This script mutates the
keyspace sites that own a view's life: remove_entry / drop_viewed_quicklist (H1), push_view's closed
check, record_view's refused-push drop, ReaderExit, ThreadControl::drop, abort_and_wait's open_views
loop, ListView's counter order (L1), and the orphan charge and discharge. Each mutant removes one
guard from the real code; the real-code tests (view_lifecycle_tests, snapshot_thread/view_abort_tests,
list_snapshot_tests) must then fail by ASSERTION. A signal, a timeout or a hang is NONDETERMINISTIC and
counts as a problem, exactly as in mutants-views.py.

WHAT STAYS MODEL-ONLY (loom, scripts/loom.sh): the interleavings. The loom cases reimplement the
protocol in a two-node world and their REDs inject faults into the model, not into this code. The real
code is protected only for the single schedule a test drives (plus the native stress and the 64-seed
Miri runs). Not covered by a mutant here, on purpose:
  * drain's "free `done` before serialising views": the effect is a CPU-bound wait inside one drain, a
    timing property; the release stall tests show it and loom models the order.
  * the claim/finish_claim/tag ordering and the registry's lock order: only a data race (loom, Miri
    many-seeds) shows these.
  * mark_list in record_view: redundant with the marking every mutator does (an equivalent mutant).

Usage: scripts/mutants-views-real.py [log-file [name-substring ...]]
Exit status 1 when a mutant survives, is killed non-deterministically or fails to build, or the
unmutated baseline fails.
"""
import os, subprocess, sys, tempfile, time, pathlib

ROOT = pathlib.Path(__file__).resolve().parent.parent
ST = "crates/keyspace/src/snapshot_thread.rs"
LIST = "crates/keyspace/src/list.rs"
LIB = "crates/keyspace/src/lib.rs"
VIEW = "crates/encodings/src/quicklist/view.rs"
STREAM = "crates/keyspace/src/snapshot_stream.rs"
CAP = ["systemd-run", "--user", "--scope", "-q", "-p", "MemoryMax=2500M", "-p", "MemorySwapMax=512M", "timeout", "1200"]
CMD = CAP + ["cargo", "nextest", "run", "-p", "keyspace", "--release", "--features", "snapshot-thread", "--no-fail-fast",
             "-E", "test(view_lifecycle_tests) | test(view_abort_tests) | test(list_snapshot_tests) | test(writer_view_tests)"]

# (name, [(file, old, new)], expected-equivalent)
MUTANTS = [
    ("h1_value_not_dropped: a visited list is retired with its whole value (the stall)",
     [(LIST, "    if entry.is_string() || !is_quicklist(entry.obj_type(), entry.encoding()) {\n        return false;\n    }\n    // A shell",
             "    if true || entry.is_string() || !is_quicklist(entry.obj_type(), entry.encoding()) {\n        return false;\n    }\n    // A shell")], False),
    ("h1_dropped_only_with_live_view: a visited list whose view finished is retired whole again (review 2c residual stall)",
     [(LIST, "    if entry.value_ptr_opt().is_none() {\n        return false;\n    }\n", "    let Some(live_value) = entry.value_ptr_opt() else {\n        return false;\n    };\n    // SAFETY: test mutant.\n    if !unsafe { Quicklist::borrow_raw(live_value.as_ptr()) }.has_live_view() {\n        return false;\n    }\n")], False),
    ("push_view_ignores_closed: a view is queued after the reader's final drain",
     [(ST, "        if queue.closed {\n            return Err(view);\n        }", "        if false {\n            return Err(view);\n        }")], False),
    ("refused_view_leaked: the pusher forgets a refused view instead of freeing it",
     [(ST, "        if let Err(view) = self.push_view(view) {\n            drop(view);\n        }", "        if let Err(view) = self.push_view(view) {\n            std::mem::forget(view);\n        }")], False),
    ("reader_exit_leaks_views: ReaderExit takes the queued views but forgets them",
     [(ST, "            std::mem::take(&mut queue.views)\n        };\n        drop(views);", "            std::mem::take(&mut queue.views)\n        };\n        std::mem::forget(views);")], False),
    ("reader_exit_does_not_close: ReaderExit leaves the queue open",
     [(ST, "            queue.closed = true;\n            std::mem::take(&mut queue.views)", "            std::mem::take(&mut queue.views)")], False),
    ("control_drop_leaks_views: ThreadControl::drop forgets the views it holds",
     [(ST, "        queue.views.clear();", "        std::mem::forget(std::mem::take(&mut queue.views));")], False),
    ("abort_loop_does_not_free: abort_and_wait never frees the views of an exited reader",
     [(ST, "                let views = std::mem::take(&mut queue.views);\n                drop(queue);\n                drop(views);\n                break;", "                drop(queue);\n                std::thread::sleep(std::time::Duration::from_millis(1));\n                queue = self.retired.lock().unwrap_or_else(|e| e.into_inner());\n                continue;")], False),
    ("counter_before_slot: ListView counts itself closed before its slot is released (L1)",
     [(LIST, "    slot: encodings::quicklist::ViewSlot,\n", "    _first: OpenGuard,\n    slot: encodings::quicklist::ViewSlot,\n"),
      (LIST, "        _open: OpenGuard(std::sync::Arc::clone(open)),\n    }", "        _first: OpenGuard(std::sync::Arc::clone(open)),\n        _open: OpenGuard(std::sync::Arc::new(Default::default())),\n    }")], False),
    ("writer_forgets_view: the writer never drops a view it streamed (step 5b)",
     [(STREAM, "                    drop(record);\n                    result", "                    std::mem::forget(record);\n                    result")], False),
    ("abort_does_not_finish_sink: abort_and_wait waits for views without finishing the sink (step 5b); killed by the test's own 20 s guard",
     [(ST, "        drop(queue);\n        self.finish_sink();\n", "        drop(queue);\n")], False),
    ("orphan_not_discharged: a freed orphan keeps its bytes in the counter",
     [(VIEW, "            ORPHAN_BYTES.fetch_sub(self.bytes, Ordering::Relaxed);", "            let _ = self.bytes;")], False),
    ("orphan_not_charged: an orphan is stored without its bytes in the counter",
     [(VIEW, "            let now = ORPHAN_BYTES.fetch_add(orphan.bytes, Ordering::Relaxed) + orphan.bytes;", "            let now = ORPHAN_BYTES.load(Ordering::Relaxed);")], False),
    ("orphan_counted_twice: the free of an orphan is counted twice",
     [(VIEW, "        ORPHANS_FREED.fetch_add(1, Ordering::Relaxed);", "        ORPHANS_FREED.fetch_add(2, Ordering::Relaxed);")], False),
]

SIGNALS = ("SIGSEGV", "SIGABRT", "SIGBUS", "SIGILL", "SIGKILL", "SIGTERM", "TIMEOUT", "SIGFPE", "SIGTRAP")

def run():
    env = dict(os.environ)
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
    files = {f for _, edits, _ in MUTANTS for f, _, _ in edits}
    originals = {}
    bad = False
    try:
        for f in files:
            originals[f] = (ROOT / f).read_text()
        say(f"# view-lifecycle RED mutants (real code), {time.strftime('%Y-%m-%d %H:%M:%S')}")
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
