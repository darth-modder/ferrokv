#!/usr/bin/env python3
"""Tcl regression gate: every test in must-pass.txt (the set that passed at p0-7-complete) must still pass.
Usage: tcl_gate.py FERRO_BIN VALKEY_TREE OUT_DIR [PORT]
Runs the scoped units from p0-6-scope.txt through testkit/valkey-suite/run-external.sh against a fresh FerroKV.
Exit 1 if any must-pass test is not ok. Tests that newly pass are listed (promote them into must-pass.txt).
Skipfiles are generated per invocation from the exclusion files
(testkit/valkey-suite/valkey-9.1.2/exclusions/*.txt) via gen_skipfile.py, so
the runtime skips from exclusions are exactly what the gate evaluates as
excluded. Any other skip of an applicable test is not an exclusion: a
gate-chosen tag denial FAILs the suite, a pure harness skip leaves it
INCOMPLETE (gate (a) C1: every wanted occurrence of a non-excluded
applicable test must be ok).
Each unit runs in its own invocation (M-D), so one file aborting cannot
hide the suites that never ran.
A client exception (e.g. an unknown command or a refused CONFIG SET)
kills the runtest runner, so the aborting file's tail never runs. runtest
cannot resume mid-file, so an aborting test is skipped via its exclusion
line instead: after every invocation the gate extracts the aborting test
from the Tcl stack frame in raw.log, prints TCL GATE ABORT (+ whether the
test is covered by an exclusion: ABORT-EXCLUDED, else ABORT-NO-EXCLUSION
which fails the gate loudly), and restarts FerroKV into a fresh rundir so
the next suite starts from clean state. A missing must-pass tail is still a
REGRESSION: an aborting test can never silently drop the rest of a suite
from the must-pass count.
TCL_ONLY="dest..." (space-separated tcl-* destination names) runs a subset
of the external-server suites (e.g. TCL_ONLY="tcl-expire tcl-multi"); empty
runs everything. Integration suites always run (they are unaffected).
"""
import importlib.util, json, os, pathlib, re, socket, subprocess, sys, time

REPO = pathlib.Path(__file__).resolve().parent.parent
SUITE = REPO / "testkit/valkey-suite"
VER = SUITE / "valkey-9.1.2"
# unit/dump and integration/corrupt-dump run in their own invocations (see main).
# unit/scan runs in its own invocation too (N6); integration/rdb and
# integration/aof run through the runner directly like corrupt-dump (N6).
# The list files run in their own invocation: DEBUG tests are included (the server is started
# with --enable-debug-command yes) and RESP3 tests are denied (HELLO 3 is not implemented).
LIST_UNITS = ["unit/type/list", "unit/type/list-2", "unit/type/list-3"]
# The hash file runs in its own invocation (like the list files): DEBUG tests are
# included and RESP3 tests are denied.
HASH_UNITS = ["unit/type/hash"]
# The set file runs in its own invocation too (P1-3a): DEBUG tests are
# included and RESP3 tests are denied; its skipfile holds the tests FerroKV
# does not cover yet.
SET_UNITS = ["unit/type/set"]
# The field-expiry file runs in its own invocation too (E5 step 4): DEBUG tests
# are included and RESP3 tests are denied; its skipfile holds the
# keyspace-notification tests FerroKV does not emit yet.
HEXPIRE_UNITS = ["unit/hashexpire"]
# unit/scan runs in its own invocation (N6): DEBUG tests are included and
# RESP3 tests are denied, like the other type-adjacent files.
SCAN_UNITS = ["unit/scan"]
# The RDB/AOF integration suites start their own servers (like corrupt-dump),
# so they run through the runner directly (N6).
RDB_AOF_UNITS = ["integration/rdb", "integration/aof"]


def load_parser():
    spec = importlib.util.spec_from_file_location("parse_results", SUITE / "parse-results.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def exclusion_skipfile(out, stem, *names):
    """A runtest --skipfile generated from exclusion files into OUT_DIR (never
    the repo), so runtime skips == evaluated exclusions. The old
    *-skipfile.txt files stay on disk for history but are no longer read."""
    spec = importlib.util.spec_from_file_location(
        "gen_skipfile", REPO / "scripts" / "gen_skipfile.py")
    gen = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gen)
    p = out / f"skip-{stem}.txt"
    gen.write_skipfile(p, [VER / "exclusions" / (n + ".txt") for n in names])
    return p


def evaluate(records, must, scope):
    outcomes = {(r["unit"], r["occurrence"], r["test"]): r["result"] for r in records}
    regress = [(e, outcomes.get(e, "missing")) for e in must if outcomes.get(e) != "ok"]
    mset = set(must)
    gained = [e for e in scope if e not in mset and outcomes.get(e) == "ok"]
    return regress, gained


ANSI = re.compile(r"\x1b\[[0-9;]*m")
RESULT_RE = re.compile(r"\[(ok|err|exception|skip|ignore)\]:\s*(.*)$")
FRAME_RE = re.compile(r'^"test \{(.*)\} \{$')
QFRAME_RE = re.compile(r'^"test "(.*)" \{$')
START_RE = re.compile(r"^starting test\s+(.*)$")
TVAR_RE = re.compile(r"\$[A-Za-z_][A-Za-z0-9_]*|\$\{[A-Za-z_][A-Za-z0-9_]*\}")


def _resolve_quoted_frame(quoted, starts):
    """Runtime name for a double-quoted stack-frame test name.

    The frame quotes the test's source text, so `$variables` are
    uninterpolated ('Key ... timeunit: $time_unit'). The runner's
    preceding 'starting test' lines carry the interpolated names; the
    last one matching the frame as a template is the aborting test."""
    if not TVAR_RE.search(quoted):
        return quoted
    pat = re.compile("^" + ".+".join(re.escape(p) for p in TVAR_RE.split(quoted)) + "$")
    name = ""
    for s in starts:
        if pat.match(s):
            name = s
    return name or "(unknown test)"


def find_aborts(raw):
    """(test, detail) per suite-aborting client exception in a raw.log.

    The aborting test is read from the Tcl stack frame ('"test {NAME} {'),
    not from parse-results' pending slot: the runner prints the next test's
    'starting test' line before the previous test's ok arrives, so pending
    names the wrong test (or nothing) at exception time."""
    lines = ANSI.sub("", raw.read_text(errors="replace")).splitlines()
    out = []
    for i, line in enumerate(lines):
        m = RESULT_RE.search(line)
        if m and m.group(1) == "exception":
            detail = m.group(2).strip()
            starts = [sm.group(1) for l in lines[:i] for sm in [START_RE.match(l)] if sm]
            name = ""
            for nxt in lines[i + 1:i + 40]:
                fm = FRAME_RE.match(nxt)
                if fm:
                    name = fm.group(1)
                    break
                qm = QFRAME_RE.match(nxt)
                if qm:
                    name = _resolve_quoted_frame(qm.group(1), starts)
                    break
            out.append((name or "(unknown test)", detail))
    return out


def load_all_exclusions():
    """{test name: (feature, ticket, file)} over every exclusions/*.txt."""
    spec = importlib.util.spec_from_file_location(
        "gen_skipfile", REPO / "scripts" / "gen_skipfile.py")
    gen = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gen)
    out = {}
    for path in sorted((VER / "exclusions").glob("*.txt")):
        for t, f, k in gen.read_exclusions(path):
            out[t] = (f, k, path.name)
    return out


def note_aborts(dest_name, units, aborts, excl):
    """Reports one abort block; True when the suite aborted.

    An aborting test covered by an exclusion line is an honest exclusion
    (ABORT-EXCLUDED); without one the gate must fail loudly
    (ABORT-NO-EXCLUSION) — the missing tail is also a REGRESSION, so an
    abort can never silently drop must-pass tests from the count."""
    saw = False
    unexcluded = False
    for test, detail in aborts:
        saw = True
        print(f"TCL GATE ABORT: {dest_name} {units} aborted at {test!r} ({detail[:160]})")
        if test in excl:
            feat, ticket, fn = excl[test]
            print(f"TCL GATE ABORT-EXCLUDED: {test!r} covered by {fn} | {feat} | {ticket}")
        else:
            print(f"TCL GATE ABORT-NO-EXCLUSION: {test!r} has no exclusion line (add one; failing loudly)")
            unexcluded = True
    return saw, unexcluded


def start_ferro(ferro, port, rundir, log):
    """Starts FerroKV (its own working dir: SAVE/DEBUG RELOAD write
    dump.rdb there, so a restart uses a fresh dir) and waits for it."""
    rundir.mkdir(exist_ok=True)
    proc = subprocess.Popen(["timeout", "--signal=TERM", "--kill-after=5s", "3700s", str(ferro), "--port", str(port), "--enable-debug-command", "yes", "--dir", str(rundir.resolve())],
                            stdout=log, stderr=subprocess.STDOUT)
    for _ in range(200):
        if proc.poll() is not None:
            sys.exit(f"server exited {proc.returncode}")
        try:
            socket.create_connection(("127.0.0.1", port), .2).close(); break
        except OSError:
            time.sleep(.05)
    else:
        sys.exit("server did not start")
    return proc


def stop_ferro(proc, tree, port):
    subprocess.run(["timeout", "10s", str(tree / "src/valkey-cli"), "-p", str(port), "SHUTDOWN", "NOSAVE"],
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        proc.wait(15)
    except subprocess.TimeoutExpired:
        proc.kill()


def wanted(name):
    """TCL_ONLY subset filter (space-separated tcl-* dest names); empty runs all."""
    only = os.environ.get("TCL_ONLY", "").split()
    return not only or name in only


def _ferro_bindir(tree, out, stem):
    """A bin dir with the real Valkey CLIs and a valkey-server wrapper that
    starts FerroKV (for suites that start their own servers)."""
    bindir = out / stem
    bindir.mkdir(exist_ok=True)
    for name in ("valkey-cli", "valkey-benchmark", "valkey-check-rdb", "valkey-check-aof"):
        link = bindir / name
        link.unlink(missing_ok=True)
        link.symlink_to(tree / "src" / name)
    wrapper = bindir / "valkey-server"
    wrapper.write_text(f'#!/bin/sh\nexec python3 -I "{SUITE / "ferro-server-wrapper.py"}" "$@"\n')
    wrapper.chmod(0o755)
    return bindir


def run_integration(ferro, tree, out, baseport, pr, unit, *skip_names):
    """Runs one integration/<suite> with FerroKV as the server under test.
    One invocation per suite so each raw log parses under its own unit name
    (parse-results only auto-attributes unit/ paths; integration suites need
    the explicit default)."""
    bindir = _ferro_bindir(tree, out, "ferro-bin-" + unit.split("/")[-1])
    dest = out / ("tcl-" + unit.split("/")[-1])
    dest.mkdir(exist_ok=True)
    env = dict(os.environ, FERRO_BIN=str(ferro), VALKEY_BIN_DIR=str(bindir))
    cmd = ["timeout", "1500s", "./runtest", "--single", unit,
           "--clients", "1", "--baseport", str(baseport), "--portcount", "40",
           "--verbose", "--dump-logs"]
    if skip_names:
        cmd += ["--skipfile", str(exclusion_skipfile(out, unit.split("/")[-1], *skip_names))]
    with (dest / "raw.log").open("wb") as o:
        subprocess.run(cmd, cwd=tree, env=env, stdout=o, stderr=subprocess.STDOUT)
    return pr.parse(dest / "raw.log", default_unit=unit)


def run_corrupt_dump(ferro, tree, out, baseport, pr):
    """Runs integration/corrupt-dump.tcl with FerroKV as the server under test."""
    return run_integration(ferro, tree, out, baseport, pr,
                           "integration/corrupt-dump", "corrupt-dump")


def run_convert_hash(ferro, tree, out, baseport, pr):
    """Runs the zipmap/ziplist hash conversion suites. Like corrupt-dump they start
    their own servers (tag external:skip), so they run through the runner directly
    with src/valkey-server replaced by a wrapper that starts FerroKV (which takes
    --hash-max-listpack-entries/value, under either spelling, for the overrides)."""
    records = []
    for unit in ("integration/convert-ziplist-hash-on-load",
                 "integration/convert-zipmap-hash-on-load"):
        records += run_integration(ferro, tree, out, baseport, pr,
                                   unit, unit.split("/")[-1])
    return records


def self_test():
    import contextlib, io, tempfile
    d = pathlib.Path(tempfile.mkdtemp())
    # An aborting exception with the runner's next-test announcement
    # interleaved (the announcement for test B arrives before test A's ok):
    # find_aborts must name A from the Tcl stack frame, not B.
    (d / "raw.log").write_text(
        "Testing unit/expire\n"
        "starting test A aborts here\n"
        "starting test B runs next\n"
        "[\x1b[0;32;49mok\x1b[0m]: A aborts here in tests/unit/expire.tcl\n"
        "[\x1b[0;31;49mexception\x1b[0m]: Executing test client: ERR boom.\n"
        'ERR boom\n'
        '"[srv $level "client"] {*}$args"\n'
        '"test {A aborts here} {\n')
    aborts = find_aborts(d / "raw.log")
    assert aborts == [("A aborts here", "Executing test client: ERR boom.")], aborts
    # No exception means no abort.
    (d / "raw.log").write_text("Testing unit/expire\n[starting test X\n[ok]: X (1 ms)\n")
    assert find_aborts(d / "raw.log") == []
    # A double-quoted frame (test name with $variables, uninterpolated in
    # the Tcl stack) resolves to the last matching 'starting test' line.
    (d / "raw2.log").write_text(
        "Testing unit/hashexpire\n"
        "starting test Field TTL expires before key TTL: only the specific field should expire: s,\n"
        "[\x1b[0;31;49mexception\x1b[0m]: Executing test client: ERR unknown command 'psubscribe'.\n"
        'ERR unknown command\n'
        '"test "Field TTL expires before key TTL: only the specific field should expire: $time_unit" {\n')
    assert find_aborts(d / "raw2.log") == [
        ("Field TTL expires before key TTL: only the specific field should expire: s,",
         "Executing test client: ERR unknown command 'psubscribe'.")], find_aborts(d / "raw2.log")
    # A double-quoted frame matching no 'starting test' line stays
    # unknown rather than misattributing the abort to another test.
    (d / "raw3.log").write_text(
        "Testing unit/scan\n"
        "[\x1b[0;31;49mexception\x1b[0m]: Executing test client: ERR boom.\n"
        '"test "nothing matches $thisvar" {\n')
    assert find_aborts(d / "raw3.log") == [("(unknown test)", "Executing test client: ERR boom.")], \
        find_aborts(d / "raw3.log")
    # An aborting test covered by an exclusion is an honest exclusion;
    # without one the gate fails loudly (never silently dropped).
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        saw, bare = note_aborts("tcl-expire", ["unit/expire"],
                                [("A aborts here", "ERR boom")],
                                {"A aborts here": ("missing widget", "TODO:x", "expire.txt")})
    assert (saw, bare) == (True, False), (saw, bare)
    assert "TCL GATE ABORT-EXCLUDED" in buf.getvalue(), buf.getvalue()
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        saw, bare = note_aborts("tcl-expire", ["unit/expire"],
                                [("A aborts here", "ERR boom")], {})
    assert (saw, bare) == (True, True), (saw, bare)
    assert "TCL GATE ABORT-NO-EXCLUSION" in buf.getvalue(), buf.getvalue()
    # A must-pass test with no record is a REGRESSION (missing), not a pass.
    recs = [{"unit": "unit/expire", "occurrence": 1, "test": "kept", "result": "ok"}]
    regress, _ = evaluate(recs, [("unit/expire", 1, "kept"), ("unit/expire", 1, "dropped")], [])
    assert regress == [(("unit/expire", 1, "dropped"), "missing")], regress
    # TCL_ONLY subset filter.
    assert wanted("tcl-expire")
    os.environ["TCL_ONLY"] = "tcl-expire tcl-multi"
    try:
        assert wanted("tcl-expire") and wanted("tcl-multi")
        assert not wanted("tcl-dump")
    finally:
        del os.environ["TCL_ONLY"]
    assert wanted("tcl-dump")
    # The committed abort exclusions generate anchored skip patterns, so
    # runtime skips stay exactly the evaluated exclusions.
    excl = load_all_exclusions()
    for t in ("SET - use KEEPTTL option, TTL should not be removed after loadaof",
              "GETEX use of PERSIST option should remove TTL after loadaof",
              "Import mode should forbid lazy expiration",
              "Active expiration triggers hashtable shrink",
              "MULTI propagation of PUBLISH",
              "MULTI propagation of SCRIPT LOAD",
              "MULTI propagation of EVAL",
              "MULTI propagation of SCRIPT FLUSH",
              "MULTI propagation of XREADGROUP"):
        assert t in excl, t
        assert excl[t][2] in ("expire.txt", "multi.txt"), excl[t]
    print("self-test ok")


# ---------------------------------------------------------------------------
# Q5 parity mode (ADR-0010 (c) 3-iv H1): run the four Tcl suites that gate the
# thread-build attach flip against TWO binaries built from the same tree
# (default and `--features snapshot-thread`), with this gate's per-unit
# abort-restart and per-suite skipfiles, then compare per-test outcomes.
#
# An aborting test is a client exception: runtest cannot resume mid-file, so
# the gate restarts the server and re-runs the suite with the aborting test
# added to a generated skipfile (never an exclusion-file entry). That attempts
# every test in the suite; the aborted test itself stays recorded as `abort`.
# ---------------------------------------------------------------------------

PARITY_SUITES = [
    # (unit, dest stem, exclusion basename or None, starts its own servers?)
    ("unit/keyspace", "keyspace", "keyspace", False),
    ("unit/multi", "multi", "multi", False),
    ("unit/other", "other", None, False),
    ("integration/rdb", "rdb", "rdb", True),
]
PARITY_MAX_ABORTS = 64


def _parity_skipfile(out, stem, excl_names, aborts):
    """Base exclusions plus the dynamically skipped aborting tests, in OUT_DIR."""
    if not excl_names and not aborts:
        return None
    spec = importlib.util.spec_from_file_location(
        "gen_skipfile", REPO / "scripts" / "gen_skipfile.py")
    gen = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gen)
    p = out / f"parity-skip-{stem}.txt"
    files = [VER / "exclusions" / (n + ".txt") for n in excl_names if n]
    lines = gen.write_skipfile(p, files)
    extra = [gen.skip_line(t) for t in sorted(aborts)]
    if extra:
        with p.open("a") as f:
            f.write("\n".join(extra) + "\n")
        lines += extra
    return p if lines else None


def _merge_outcome(records, outcome, aborts):
    for r in records:
        key = (r["unit"], int(r["occurrence"]), r["test"])
        if r["result"] == "skip" and r["test"] in aborts:
            outcome.setdefault(key, "abort")
            continue
        outcome[key] = r["result"]


def _mark_aborts(outcome, unit, found, aborts):
    """Record each new aborting test as `abort` under its real occurrence."""
    new = []
    for test, detail in found:
        if test == "(unknown test)":
            continue
        if test in aborts:
            continue
        aborts.add(test)
        matched = [k for k in outcome if k[2] == test]
        for key in matched:
            outcome[key] = "abort"
        if not matched:
            outcome[(unit, 1, test)] = "abort"
        new.append((test, detail))
    return new


def _runner_truncation(completed, raw):
    """Return a truncation reason for a runner exit, or None.

    L5: a timeout or an incomplete run must fail the gate. A plain non-zero
    exit is NOT by itself a truncation: `run-external.sh`/`runtest` exit 1 when
    a test fails, which the parity table is meant to compare (and the known
    baseline does fail some tests). Only a non-zero exit whose log has no
    completion marker (``The End`` / ``Test Summary:``) means the suite did not
    finish."""
    if completed.returncode == 0:
        return None
    text = raw.read_text(errors="replace") if raw.exists() else ""
    if "The End" in text or "Test Summary:" in text:
        return None
    where = "timeout" if completed.returncode in (124, 137) else "incomplete"
    return f"runner rc {completed.returncode} ({where})"


def _run_parity_external(ferro, tree, out, port, pr, unit, stem, excl_name):
    dest = out / f"tcl-{stem}"
    dest.mkdir(exist_ok=True)
    log = (out / f"server-{stem}.log").open("wb")
    outcome, aborts = {}, set()
    runno = 0
    truncated = None
    proc = start_ferro(ferro, port, out / f"run-{stem}-{runno}", log)
    try:
        for iteration in range(PARITY_MAX_ABORTS + 1):
            skip = _parity_skipfile(out, stem, [excl_name] if excl_name else [], aborts)
            cmd = ["timeout", "3600s", str(SUITE / "run-external.sh"),
                   "127.0.0.1", str(port), str(dest),
                   "--single", unit, "--clients", "1"]
            if skip is not None:
                cmd += ["--skipfile", str(skip)]
            env = dict(os.environ, VALKEY_TREE=str(tree), RUN_TIMEOUT="55m")
            with (out / f"driver-{stem}-{iteration}.log").open("wb") as o:
                completed = subprocess.run(cmd, env=env, stdout=o, stderr=subprocess.STDOUT)
            raw = dest / "raw.log"
            if not raw.exists():
                sys.exit(f"TCL PARITY FAIL: no raw.log for {unit}")
            _merge_outcome(pr.parse(raw), outcome, aborts)
            found = find_aborts(raw)
            if found:
                new = _mark_aborts(outcome, unit, found, aborts)
                for test, detail in found:
                    print(f"TCL PARITY ABORT: {unit} {test!r} ({detail[:140]})")
                if not new:
                    truncated = f"no progress on abort ({found!r})"
                    print(f"TCL PARITY FAIL: {unit} truncation: {truncated}")
                    break
                # Restart for the abort first: an abort can itself make the
                # runner exit non-zero, which is not a truncation.
                stop_ferro(proc, tree, port)
                runno += 1
                proc = start_ferro(ferro, port, out / f"run-{stem}-{runno}", log)
                continue
            # L5: fail closed on a timeout or an incomplete run, but a suite
            # that reached its end with ordinary test failures is comparable.
            trunc = _runner_truncation(completed, raw)
            if trunc is not None:
                truncated = trunc
                print(f"TCL PARITY FAIL: {unit} truncation: {truncated}")
            break
        else:
            truncated = f"PARITY_MAX_ABORTS ({PARITY_MAX_ABORTS}) exhausted"
            print(f"TCL PARITY FAIL: {unit} truncation: {truncated}")
    finally:
        stop_ferro(proc, tree, port)
        log.close()
    return outcome, truncated


def _run_parity_integration(ferro, tree, out, baseport, pr, unit, stem, excl_name):
    dest = out / f"tcl-{stem}"
    dest.mkdir(exist_ok=True)
    outcome, aborts = {}, set()
    truncated = None
    for iteration in range(PARITY_MAX_ABORTS + 1):
        bindir = _ferro_bindir(tree, out, "ferro-bin-" + stem)
        env = dict(os.environ, FERRO_BIN=str(ferro), VALKEY_BIN_DIR=str(bindir))
        cmd = ["timeout", "3300s", "./runtest", "--single", unit,
               "--clients", "1", "--baseport", str(baseport), "--portcount", "40",
               "--verbose", "--dump-logs",
               "--failures-output", str(dest / "failures.json")]
        skip = _parity_skipfile(out, stem, [excl_name] if excl_name else [], aborts)
        if skip is not None:
            cmd += ["--skipfile", str(skip)]
        with (dest / "raw.log").open("wb") as o:
            completed = subprocess.run(cmd, cwd=tree, env=env, stdout=o, stderr=subprocess.STDOUT)
        _merge_outcome(pr.parse(dest / "raw.log", default_unit=unit), outcome, aborts)
        failures = dest / "failures.json"
        if failures.exists():
            for item in json.loads(failures.read_text() or "[]"):
                name = item.get("test_name")
                if name and not any(k[2] == name for k in outcome):
                    outcome[(unit, 1, name)] = "fail"
        found = find_aborts(dest / "raw.log")
        if found:
            new = _mark_aborts(outcome, unit, found, aborts)
            for test, detail in found:
                print(f"TCL PARITY ABORT: {unit} {test!r} ({detail[:140]})")
            if not new:
                truncated = f"no progress on abort ({found!r})"
                print(f"TCL PARITY FAIL: {unit} truncation: {truncated}")
                break
            # Restart for the abort first; an abort may make the runner exit
            # non-zero, which is not a truncation.
            continue
        # L5: fail closed on a timeout or an incomplete run, but a suite that
        # reached its end with ordinary test failures is comparable.
        trunc = _runner_truncation(completed, dest / "raw.log")
        if trunc is not None:
            truncated = trunc
            print(f"TCL PARITY FAIL: {unit} truncation: {truncated}")
        break
    else:
        truncated = f"PARITY_MAX_ABORTS ({PARITY_MAX_ABORTS}) exhausted"
        print(f"TCL PARITY FAIL: {unit} truncation: {truncated}")
    return outcome, truncated


def _write_parity_records(out, outcome):
    rows = [{"unit": u, "occurrence": o, "test": t, "result": r}
            for (u, o, t), r in sorted(outcome.items())]
    (out / "parity-records.json").write_text(json.dumps(rows, indent=1))
    lines = ["unit\toccurrence\ttest\tresult"]
    for r in rows:
        lines.append(f'{r["unit"]}\t{r["occurrence"]}\t{r["test"]}\t{r["result"]}')
    (out / "parity-outcomes.tsv").write_text("\n".join(lines) + "\n")


def parity_run(ferro, tree, out, port):
    """Runs the four parity suites against ONE binary; writes its outcomes."""
    out.mkdir(parents=True, exist_ok=True)
    out = out.resolve()
    pr = load_parser()
    combined = {}
    status = {}
    for unit, stem, excl_name, own_servers in PARITY_SUITES:
        print(f"TCL PARITY RUN: {unit} ({ferro})")
        if own_servers:
            outcome, truncated = _run_parity_integration(
                ferro, tree, out, port + 400, pr, unit, stem, excl_name)
        else:
            outcome, truncated = _run_parity_external(
                ferro, tree, out, port, pr, unit, stem, excl_name)
        combined.update(outcome)
        status[unit] = {"truncated": truncated is not None, "reason": truncated}
    _write_parity_records(out, combined)
    (out / "parity-status.json").write_text(json.dumps(status, indent=1) + "\n")
    return 0


def _load_parity(path):
    rows = json.loads((path / "parity-records.json").read_text())
    return {(r["unit"], int(r["occurrence"]), r["test"]): r["result"] for r in rows}


def _load_parity_status(path):
    """Return the per-suite status, or None when the file is missing.

    L5: a missing status file means the runner never produced a complete
    record; the caller treats that as a truncation, never as "nothing
    truncated" (which would make the gate vacuous)."""
    status = path / "parity-status.json"
    if not status.exists():
        return None
    return json.loads(status.read_text())


def _counts(outcome, unit):
    counts = {"ok": 0, "fail": 0, "abort": 0, "skip": 0}
    for (u, _o, _t), r in outcome.items():
        if u != unit:
            continue
        if r == "ok":
            counts["ok"] += 1
        elif r in ("err", "exception", "fail", "timeout"):
            counts["fail"] += 1
        elif r == "abort":
            counts["abort"] += 1
        elif r == "skip":
            counts["skip"] += 1
    counts["attempted"] = counts["ok"] + counts["fail"] + counts["abort"]
    return counts


def parity_compare(default_dir, thread_dir, out, require_must_pass):
    pr = load_parser()
    default = _load_parity(default_dir)
    thread = _load_parity(thread_dir)
    default_status = _load_parity_status(default_dir)
    thread_status = _load_parity_status(thread_dir)
    units = [s[0] for s in PARITY_SUITES]
    keys = sorted(set(default) | set(thread))
    rows, violations = [], []
    for key in keys:
        dv = default.get(key, "missing")
        tv = thread.get(key, "missing")
        ok = dv != "ok" or tv == "ok"
        if not ok:
            violations.append((key, dv, tv))
        rows.append((key[0], key[2], dv, tv, "ok" if ok else "VIOLATION"))
    # L3: a suite that stopped without attempting its tail (no progress on the
    # abort restart, or PARITY_MAX_ABORTS exhausted) cannot be compared as if
    # it had passed. Any truncation on either build fails the gate.
    truncations = []
    for unit in units:
        for label, status in (("default", default_status), ("thread", thread_status)):
            if status is None:
                truncations.append((label, unit, "missing parity-status.json"))
                continue
            info = status.get(unit) or {}
            if info.get("truncated"):
                truncations.append((label, unit, info.get("reason") or "truncated"))
    out.mkdir(parents=True, exist_ok=True)
    out = out.resolve()
    with (out / "parity-outcomes.tsv").open("w") as f:
        f.write("suite\ttest\tdefault\tthread\tparity\n")
        for suite, test, dv, tv, verdict in rows:
            f.write(f"{suite}\t{test}\t{dv}\t{tv}\t{verdict}\n")
    must = pr.read_applicable(VER / "must-pass.txt")
    must = [e for e in must if e[0] in units]
    must_bad = [(e, thread.get(e, "missing")) for e in must if thread.get(e) != "ok"]
    lines = ["# Q5 Tcl parity (default build vs thread build)", ""]
    lines += ["| suite | build | attempted | passed | failed | aborted | skipped |",
              "|---|---|---|---|---|---|---|"]
    for unit in units:
        for label, outcome in (("default", default), ("thread", thread)):
            c = _counts(outcome, unit)
            lines.append(f'| {unit} | {label} | {c["attempted"]} | {c["ok"]} | '
                         f'{c["fail"]} | {c["abort"]} | {c["skip"]} |')
    lines += ["", f"parity violations (default ok, thread not ok): {len(violations)}"]
    for (unit, occ, test), dv, tv in violations:
        lines.append(f"- {unit}\t{occ}\t{test}: default={dv} thread={tv}")
    lines += ["", f"truncated suites (no progress or PARITY_MAX_ABORTS exhausted): "
                  f"{len(truncations)}"]
    for label, unit, reason in truncations:
        lines.append(f"- {label} {unit}: {reason}")
    lines += ["", f"must-pass entries in these suites: {len(must)}; "
                  f"not ok on thread: {len(must_bad)}"]
    for (unit, occ, test), r in must_bad:
        lines.append(f"- {unit}\t{occ}\t{test}: {r}")
    passed = (not violations and not truncations
              and (not require_must_pass or not must_bad))
    lines += ["", f"RESULT: {'PASS' if passed else 'FAIL'}"]
    (out / "parity-summary.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))
    return 0 if passed else 1


def main():
    if sys.argv[1:] == ["--self-test"]:
        return self_test()
    if sys.argv[1:2] == ["--parity"]:
        return parity_run(pathlib.Path(sys.argv[2]).resolve(),
                          pathlib.Path(sys.argv[3]).resolve(),
                          pathlib.Path(sys.argv[4]),
                          int(sys.argv[5]) if len(sys.argv) > 5 else 17200)
    if sys.argv[1:2] == ["--parity-compare"]:
        return parity_compare(pathlib.Path(sys.argv[2]).resolve(),
                              pathlib.Path(sys.argv[3]).resolve(),
                              pathlib.Path(sys.argv[4]),
                              "--require-must-pass" in sys.argv[5:])
    ferro, tree, out = pathlib.Path(sys.argv[1]).resolve(), pathlib.Path(sys.argv[2]).resolve(), pathlib.Path(sys.argv[3])
    port = int(sys.argv[4]) if len(sys.argv) > 4 else 17200
    out.mkdir(parents=True, exist_ok=True)
    out = out.resolve()
    pr = load_parser()
    must = pr.read_applicable(VER / "must-pass.txt")
    scope = pr.read_applicable(VER / "p0-6-scope.txt")
    log = (out / "server.log").open("wb")
    # Its own working directory: the server loads dir/dump.rdb at startup and DEBUG RELOAD and
    # SAVE write it, so a shared directory would leak data from one gate run into the next.
    # Restarts (after a suite abort) use a fresh dir each, so no state leaks either.
    runno = 0
    proc = start_ferro(ferro, port, out / f"run-{runno}", log)
    excl = load_all_exclusions()
    unexcluded = False
    try:
        env = dict(os.environ, VALKEY_TREE=str(tree), RUN_TIMEOUT="55m")
        records = []

        def aborted(dest_name, units, raw):
            """Report aborts in one raw.log; restart the server when it aborted."""
            nonlocal proc, runno, unexcluded
            saw, bare = note_aborts(dest_name, units, find_aborts(raw), excl)
            unexcluded = unexcluded or bare
            if saw:
                stop_ferro(proc, tree, port)
                runno += 1
                proc = start_ferro(ferro, port, out / f"run-{runno}", log)
            return saw
        # One invocation per unit (M-D): a client exception aborting one
        # file (e.g. unit/expire on CONFIG SET appendonly) must not prevent
        # the other suites from running. Each invocation gets the skipfile
        # of its own suite only, so runtime skips stay exactly the evaluated
        # exclusions.
        for dest_name, units, skip_names in [
                ('tcl-string', ['unit/type/string'], ['string']),
                ('tcl-incr', ['unit/type/incr'], []),
                ('tcl-expire', ['unit/expire'], ['expire']),
                ('tcl-keyspace', ['unit/keyspace'], ['keyspace'])]:
            if not wanted(dest_name):
                continue
            dest = out / dest_name
            cmd = ['timeout', '3600s', str(SUITE / 'run-external.sh'), '127.0.0.1', str(port), str(dest)]
            for u in units:
                cmd += ['--single', u]
            cmd += ['--clients', '2']
            if skip_names:
                cmd += ['--skipfile', str(exclusion_skipfile(out, dest_name, *skip_names))]
            with (out / f'driver-{dest_name}.log').open('wb') as o:
                subprocess.run(cmd, env=env, stdout=o, stderr=subprocess.STDOUT)
            raw = dest / 'raw.log'
            if not raw.exists():
                print(f'TCL GATE FAIL: no raw.log for {units}')
                return 1
            records += pr.parse(raw)
            aborted(dest_name, units, raw)
        # The list files (a second invocation against the same server; the keyspace is
        # flushed by the tests themselves).
        if wanted("tcl-lists"):
            dest2 = out / "tcl-lists"
            cmd2 = ["timeout", "3600s", str(SUITE / "run-external.sh"), "127.0.0.1", str(port), str(dest2)]
            for u in LIST_UNITS:
                cmd2 += ["--single", u]
            cmd2 += ["--clients", "1", "--tags", "-resp3"]
            with (out / "driver-lists.log").open("wb") as o:
                subprocess.run(cmd2, env=env, stdout=o, stderr=subprocess.STDOUT)
            raw2 = dest2 / "raw.log"
            if not raw2.exists():
                print("TCL GATE FAIL: no raw.log for the list files")
                return 1
            records += pr.parse(raw2)
            aborted("tcl-lists", LIST_UNITS, raw2)
        # unit/multi runs in its own invocation: its skipfile holds only the tests that need
        # commands or features FerroKV does not have (SCRIPT, CLIENT REPLY, AUTH,
        # maxmemory guards, SAVE/SHUTDOWN inside MULTI); a test that calls a
        # missing command aborts the whole file, so they cannot just fail.
        # No --tags denials: replica and replication-stream tests run and any
        # failure is an honest baseline FAIL (gate (a) C2).
        if wanted("tcl-multi"):
            dest3 = out / "tcl-multi"
            cmd3 = ["timeout", "3600s", str(SUITE / "run-external.sh"), "127.0.0.1", str(port), str(dest3),
                    "--single", "unit/multi", "--clients", "1",
                    "--skipfile", str(exclusion_skipfile(out, "multi", "multi"))]
            with (out / "driver-multi.log").open("wb") as o:
                subprocess.run(cmd3, env=env, stdout=o, stderr=subprocess.STDOUT)
            raw3 = dest3 / "raw.log"
            if not raw3.exists():
                print("TCL GATE FAIL: no raw.log for unit/multi")
                return 1
            records += pr.parse(raw3)
            aborted("tcl-multi", ["unit/multi"], raw3)
        # unit/dump against the same server (DEBUG set-skip-checksum-validation and
        # rdb-version-check are implemented); its skipfile holds the tests of features FerroKV
        # lacks (RESTORE IDLETIME/FREQ, streams). Expired-RESTORE propagation
        # runs unskipped (gate (a) C2); failures are honest baseline FAILs.
        if wanted("tcl-dump"):
            dest4 = out / "tcl-dump"
            cmd4 = ["timeout", "3600s", str(SUITE / "run-external.sh"), "127.0.0.1", str(port), str(dest4),
                    "--single", "unit/dump", "--clients", "1", "--skipfile", str(exclusion_skipfile(out, "dump", "dump"))]
            with (out / "driver-dump.log").open("wb") as o:
                subprocess.run(cmd4, env=env, stdout=o, stderr=subprocess.STDOUT)
            raw4 = dest4 / "raw.log"
            if not raw4.exists():
                print("TCL GATE FAIL: no raw.log for unit/dump")
                return 1
            records += pr.parse(raw4)
            aborted("tcl-dump", ["unit/dump"], raw4)
        # unit/type/hash against the same server (the file flushes the keyspace
        # itself, like the list files). The hash skipfile holds the RESP3-only
        # test (HELLO 3 is not implemented).
        if wanted("tcl-hash"):
            dest5 = out / "tcl-hash"
            cmd5 = ["timeout", "3600s", str(SUITE / "run-external.sh"), "127.0.0.1", str(port), str(dest5)]
            for u in HASH_UNITS:
                cmd5 += ["--single", u]
            cmd5 += ["--clients", "1", "--tags", "-resp3",
                     "--skipfile", str(exclusion_skipfile(out, "hash", "hash"))]
            with (out / "driver-hash.log").open("wb") as o:
                subprocess.run(cmd5, env=env, stdout=o, stderr=subprocess.STDOUT)
            raw5 = dest5 / "raw.log"
            if not raw5.exists():
                print("TCL GATE FAIL: no raw.log for unit/type/hash")
                return 1
            records += pr.parse(raw5)
            aborted("tcl-hash", HASH_UNITS, raw5)
        # unit/hashexpire against the same server (the file flushes the
        # keyspace itself). The hashexpire skipfile holds the
        # keyspace-notification tests FerroKV does not emit yet.
        if wanted("tcl-hashexpire"):
            dest6 = out / "tcl-hashexpire"
            cmd6 = ["timeout", "3600s", str(SUITE / "run-external.sh"), "127.0.0.1", str(port), str(dest6)]
            for u in HEXPIRE_UNITS:
                cmd6 += ["--single", u]
            cmd6 += ["--clients", "1", "--tags", "-resp3",
                     "--skipfile", str(exclusion_skipfile(out, "hashexpire", "hashexpire"))]
            with (out / "driver-hashexpire.log").open("wb") as o:
                subprocess.run(cmd6, env=env, stdout=o, stderr=subprocess.STDOUT)
            raw6 = dest6 / "raw.log"
            if not raw6.exists():
                print("TCL GATE FAIL: no raw.log for unit/hashexpire")
                return 1
            records += pr.parse(raw6)
            aborted("tcl-hashexpire", HEXPIRE_UNITS, raw6)
        # unit/type/set against the same server (the file flushes the
        # keyspace itself). The set skipfile holds the tests FerroKV does not
        # cover yet.
        if wanted("tcl-set"):
            dest7 = out / "tcl-set"
            cmd7 = ["timeout", "3600s", str(SUITE / "run-external.sh"), "127.0.0.1", str(port), str(dest7)]
            for u in SET_UNITS:
                cmd7 += ["--single", u]
            cmd7 += ["--clients", "1", "--tags", "-resp3",
                     "--skipfile", str(exclusion_skipfile(out, "set", "set"))]
            with (out / "driver-set.log").open("wb") as o:
                subprocess.run(cmd7, env=env, stdout=o, stderr=subprocess.STDOUT)
            raw7 = dest7 / "raw.log"
            if not raw7.exists():
                print("TCL GATE FAIL: no raw.log for unit/type/set")
                return 1
            records += pr.parse(raw7)
            aborted("tcl-set", SET_UNITS, raw7)
        # unit/scan against the same server (N6). DEBUG tests are included
        # and RESP3 tests are denied; the scan skipfile is empty until the
        # first registration triages scan gaps.
        if wanted("tcl-scan"):
            dest8 = out / "tcl-scan"
            cmd8 = ["timeout", "3600s", str(SUITE / "run-external.sh"), "127.0.0.1", str(port), str(dest8)]
            for u in SCAN_UNITS:
                cmd8 += ["--single", u]
            cmd8 += ["--clients", "1", "--tags", "-resp3",
                     "--skipfile", str(exclusion_skipfile(out, "scan", "scan"))]
            with (out / "driver-scan.log").open("wb") as o:
                subprocess.run(cmd8, env=env, stdout=o, stderr=subprocess.STDOUT)
            raw8 = dest8 / "raw.log"
            if not raw8.exists():
                print("TCL GATE FAIL: no raw.log for unit/scan")
                return 1
            records += pr.parse(raw8)
            aborted("tcl-scan", SCAN_UNITS, raw8)
        # integration/corrupt-dump starts its own servers (tag external:skip), so it runs
        # through the runner directly with src/valkey-server replaced by a wrapper that starts
        # FerroKV; its skipfile holds the hash, set, zset and stream payload tests.
        records += run_corrupt_dump(ferro, tree, out, port + 100, pr)
        # The hash RDB-conversion suites start their own servers too (external:skip).
        records += run_convert_hash(ferro, tree, out, port + 200, pr)
        # integration/rdb and integration/aof start their own servers too (N6);
        # their skipfiles are empty until the first registration triages gaps.
        for i, unit in enumerate(RDB_AOF_UNITS):
            records += run_integration(ferro, tree, out, port + 300 + i * 100, pr,
                                       unit, unit.split("/")[-1])
        regress, gained = evaluate(records, must, scope)
        for e, r in regress:
            print(f"TCL GATE REGRESSION: {r}\t{e[0]}\t{e[1]}\t{e[2]}")
        for e in gained:
            print(f"newly passing (add to must-pass.txt): {e[0]}\t{e[1]}\t{e[2]}")
        # Hash tests are outside p0-6-scope.txt, so `gained` never lists them: report
        # every newly passing hash/convert/expiry test the same way for registration.
        must_set = set(must)
        for r in records:
            e = (r["unit"], r["occurrence"], r["test"])
            if e not in must_set and r["result"] == "ok" and (
                r["unit"] == "unit/type/hash"
                or r["unit"] == "unit/type/set"
                or r["unit"] == "unit/hashexpire"
                or r["unit"] == "unit/scan"
                or r["unit"] in ("integration/convert-ziplist-hash-on-load",
                                 "integration/convert-zipmap-hash-on-load",
                                 "integration/rdb",
                                 "integration/aof")
            ):
                print(f"newly passing (add to must-pass.txt): {e[0]}\t{e[1]}\t{e[2]}")
        if unexcluded:
            print("TCL GATE FAIL: suite-aborting test(s) without an exclusion line (see ABORT-NO-EXCLUSION above)")
        print(f"tcl gate: {len(must) - len(regress)}/{len(must)} must-pass ok;", "FAIL" if (regress or unexcluded) else "PASS")
        return 1 if (regress or unexcluded) else 0
    finally:
        stop_ferro(proc, tree, port)
        log.close()


if __name__ == "__main__":
    sys.exit(main())
