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
"""
import importlib.util, os, pathlib, socket, subprocess, sys, time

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


def main():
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
    rundir = out / "run"
    rundir.mkdir(exist_ok=True)
    proc = subprocess.Popen(["timeout", "--signal=TERM", "--kill-after=5s", "3700s", str(ferro), "--port", str(port), "--enable-debug-command", "yes", "--dir", str(rundir.resolve())],
                            stdout=log, stderr=subprocess.STDOUT)
    try:
        for _ in range(200):
            if proc.poll() is not None:
                sys.exit(f"server exited {proc.returncode}")
            try:
                socket.create_connection(("127.0.0.1", port), .2).close(); break
            except OSError:
                time.sleep(.05)
        else:
            sys.exit("server did not start")
        env = dict(os.environ, VALKEY_TREE=str(tree), RUN_TIMEOUT="55m")
        records = []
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
        # The list files (a second invocation against the same server; the keyspace is
        # flushed by the tests themselves).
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
        # unit/multi runs in its own invocation: its skipfile holds only the tests that need
        # commands or features FerroKV does not have (SCRIPT, CLIENT REPLY, AUTH,
        # maxmemory guards, SAVE/SHUTDOWN inside MULTI); a test that calls a
        # missing command aborts the whole file, so they cannot just fail.
        # No --tags denials: replica and replication-stream tests run and any
        # failure is an honest baseline FAIL (gate (a) C2).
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
        # unit/dump against the same server (DEBUG set-skip-checksum-validation and
        # rdb-version-check are implemented); its skipfile holds the tests of features FerroKV
        # lacks (RESTORE IDLETIME/FREQ, streams). Expired-RESTORE propagation
        # runs unskipped (gate (a) C2); failures are honest baseline FAILs.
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
        # unit/type/hash against the same server (the file flushes the keyspace
        # itself, like the list files). The hash skipfile holds the RESP3-only
        # test (HELLO 3 is not implemented).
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
        # unit/hashexpire against the same server (the file flushes the
        # keyspace itself). The hashexpire skipfile holds the
        # keyspace-notification tests FerroKV does not emit yet.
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
        # unit/type/set against the same server (the file flushes the
        # keyspace itself). The set skipfile holds the tests FerroKV does not
        # cover yet.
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
        # unit/scan against the same server (N6). DEBUG tests are included
        # and RESP3 tests are denied; the scan skipfile is empty until the
        # first registration triages scan gaps.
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
        print(f"tcl gate: {len(must) - len(regress)}/{len(must)} must-pass ok;", "FAIL" if regress else "PASS")
        return 1 if regress else 0
    finally:
        subprocess.run(["timeout", "10s", str(tree / "src/valkey-cli"), "-p", str(port), "SHUTDOWN", "NOSAVE"],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            proc.wait(15)
        except subprocess.TimeoutExpired:
            proc.kill()
        log.close()


if __name__ == "__main__":
    sys.exit(main())
