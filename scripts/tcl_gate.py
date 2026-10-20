#!/usr/bin/env python3
"""Tcl regression gate: every test in must-pass.txt (the set that passed at p0-7-complete) must still pass.
Usage: tcl_gate.py FERRO_BIN VALKEY_TREE OUT_DIR [PORT]
Runs the scoped units from p0-6-scope.txt through testkit/valkey-suite/run-external.sh against a fresh FerroKV.
Exit 1 if any must-pass test is not ok. Tests that newly pass are listed (promote them into must-pass.txt).
"""
import importlib.util, os, pathlib, socket, subprocess, sys, time

REPO = pathlib.Path(__file__).resolve().parent.parent
SUITE = REPO / "testkit/valkey-suite"
VER = SUITE / "valkey-9.1.2"
UNITS = ["unit/type/string", "unit/type/incr", "unit/expire", "unit/keyspace"]


def load_parser():
    spec = importlib.util.spec_from_file_location("parse_results", SUITE / "parse-results.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


def evaluate(records, must, scope):
    outcomes = {(r["unit"], r["occurrence"], r["test"]): r["result"] for r in records}
    regress = [(e, outcomes.get(e, "missing")) for e in must if outcomes.get(e) != "ok"]
    mset = set(must)
    gained = [e for e in scope if e not in mset and outcomes.get(e) == "ok"]
    return regress, gained


def main():
    ferro, tree, out = pathlib.Path(sys.argv[1]).resolve(), pathlib.Path(sys.argv[2]).resolve(), pathlib.Path(sys.argv[3])
    port = int(sys.argv[4]) if len(sys.argv) > 4 else 17200
    out.mkdir(parents=True, exist_ok=True)
    out = out.resolve()
    pr = load_parser()
    must = pr.read_applicable(VER / "must-pass.txt")
    scope = pr.read_applicable(VER / "p0-6-scope.txt")
    log = (out / "server.log").open("wb")
    proc = subprocess.Popen(["timeout", "--signal=TERM", "--kill-after=5s", "3700s", str(ferro), "--port", str(port), "--enable-debug-command", "yes"],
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
        dest = out / "tcl"
        cmd = ["timeout", "3600s", str(SUITE / "run-external.sh"), "127.0.0.1", str(port), str(dest)]
        for u in UNITS:
            cmd += ["--single", u]
        cmd += ["--clients", "2", "--tags", "-needs:debug", "--skipfile", str(VER / "p0-6-skipfile.txt")]
        env = dict(os.environ, VALKEY_TREE=str(tree), RUN_TIMEOUT="55m")
        with (out / "driver.log").open("wb") as o:
            subprocess.run(cmd, env=env, stdout=o, stderr=subprocess.STDOUT)
        raw = dest / "raw.log"
        if not raw.exists():
            print("TCL GATE FAIL: no raw.log")
            return 1
        regress, gained = evaluate(pr.parse(raw), must, scope)
        for e, r in regress:
            print(f"TCL GATE REGRESSION: {r}\t{e[0]}\t{e[1]}\t{e[2]}")
        for e in gained:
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
