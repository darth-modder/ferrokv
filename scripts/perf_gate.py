#!/usr/bin/env python3
"""FerroKV perf gate: Valkey vs FerroKV, interleaved, bootstrap CI of F/V per cell.

Exit 0 = every cell passes, 1 = some cell's median F/V ratio is below the
threshold (default 0.95), 3 = no FAIL but some cell ended in ERROR (any errored
attempt, benchmark timeout, unparseable output, server would not start; the run
continues past it), 2 = some cell is inconclusive (too few clean reps).
A median at/above the threshold with the 95% CI lower bound below it still
PASSes but is flagged borderline.
Each cell's -n is sized from a short pilot so a rep takes about --target-secs (default 25 s)
whatever the throughput (--no-pilot uses the cell's fixed n times --scale). --resume
continues a run from the records already in the output directory.
Run it through scripts/perf-gate.sh (flock, process group, cleanup trap).
Protocol: vault Benchmark Protocol; method follows artifacts/p0-6b/perf3/ryzen/run_matrix2.py.
"""
import argparse, hashlib, json, os, pathlib, random, re, signal, socket, statistics, subprocess, sys, time

SPIN = "import time;t=time.perf_counter();x=0\nfor i in range(4000000):x+=i\nprint(time.perf_counter()-t)"
REPO = pathlib.Path(__file__).resolve().parent.parent


def run(argv, secs):
    return subprocess.run(["timeout", "--signal=TERM", "--kill-after=5s", f"{secs}s", *map(str, argv)],
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)


class CellError(Exception):
    """One attempt of one cell failed in a way that says nothing about performance."""


MIN_N, MAX_N = 2000, 200_000_000


def sized_n(ops, target_secs, scale):
    """Requests that take about target_secs at ops/s."""
    return int(min(MAX_N, max(MIN_N, ops * target_secs * scale)))


def parse_bench(text):
    m = re.search(r"([\d.]+) requests per second", text)
    if not m:
        raise CellError("unparseable benchmark output: " + " ".join(text.split())[-200:])
    h = [(float(p_), float(t)) for p_, t in re.findall(r"([\d.]+)%\s*<=\s*([\d.]+) milliseconds", text)]
    if not h:
        raise CellError("benchmark output has no latency histogram")
    pc = lambda w: min(h, key=lambda q: abs(q[0] - w))[1]
    return float(m.group(1)), pc(50), pc(99)


def mhz():
    m = re.findall(r"cpu MHz\s*:\s*([\d.]+)", pathlib.Path("/proc/cpuinfo").read_text())
    return statistics.mean(float(x) for x in m) if m else 0.0


def load():
    return float(pathlib.Path("/proc/loadavg").read_text().split()[0])


def bootstrap_ratio(f, v, iters=10000, seed=12345):
    """95% percentile CI of median(f)/median(v), resampling rep pairs jointly."""
    rng = random.Random(seed)
    n = len(f)
    stats = []
    for _ in range(iters):
        idx = [rng.randrange(n) for _ in range(n)]
        stats.append(statistics.median(f[i] for i in idx) / statistics.median(v[i] for i in idx))
    stats.sort()
    return stats[int(0.025 * iters)], stats[int(0.975 * iters) - 1]


def analyse(records, cells, threshold, min_reps, baseline=None):
    """records: list of dict(cell, rep, att, spin_delta, accepted, runs=[valkey, ferro])."""
    rows = []
    for c in cells:
        recs = [r for r in records if r["cell"] == c["name"]]
        good = [r for r in recs if r["accepted"]]
        errs = [r["error"] for r in recs if r.get("error")]
        row = {"cell": c["name"], "reps_total": len({r["rep"] for r in recs}), "reps_accepted": len(good)}
        if errs:
            # H9: any errored attempt makes the cell ERROR, even with enough
            # clean reps. Only spin rejections (accepted=False, no error) may
            # be discarded toward the 3/5 rule.
            row.update(verdict="ERROR", error=f"{len(errs)} errored attempt(s); last: {errs[-1]}")
            rows.append(row)
            continue
        if len(good) < min_reps:
            row.update(verdict="INCONCLUSIVE")
            rows.append(row)
            continue
        v = [r["runs"][0]["ops"] for r in good]
        f = [r["runs"][1]["ops"] for r in good]
        lo, hi = bootstrap_ratio(f, v)
        ratio = statistics.median(f) / statistics.median(v)
        # H2: the gate is median ratio >= threshold. A median at/above the
        # threshold with the CI lower bound below it still PASSes but is
        # flagged borderline; a median below the threshold FAILs.
        borderline = ratio >= threshold and lo < threshold
        row.update(valkey_ops=statistics.median(v), ferro_ops=statistics.median(f), ratio=ratio, ci_lo=lo, ci_hi=hi,
                   valkey_p99_ms=statistics.median(r["runs"][0]["p99"] for r in good),
                   ferro_p99_ms=statistics.median(r["runs"][1]["p99"] for r in good),
                   rep_ratios=[a / b for a, b in zip(f, v)],
                   borderline=borderline,
                   verdict="PASS" if ratio >= threshold else "FAIL")
        if baseline and c["name"] in baseline:
            row["p0_ratio"] = baseline[c["name"]]
        rows.append(row)
    return rows


def exit_code(rows):
    if any(r["verdict"] == "FAIL" for r in rows):
        return 1
    if any(r["verdict"] == "ERROR" for r in rows):
        return 3
    if any(r["verdict"] == "INCONCLUSIVE" for r in rows):
        return 2
    return 0


def markdown(meta, rows, threshold):
    out = [f"# Perf gate {meta['sha']}", "",
           f"FerroKV `{meta['ferro_sha256'][:12]}` vs Valkey {meta['valkey_version']} on {meta['host']}, "
           f"interleaved, {meta['reps']} reps, pin server={meta['server_cpus']} client={meta['client_cpus']}. "
           f"Gate: PASS when the median F/V ratio >= {threshold} (borderline when the 95% CI lower bound < threshold).", "",
           "| cell | Valkey ops/s | FerroKV ops/s | F/V | 95% CI | P0 ratio | reps | p99 ms V/F | verdict |",
           "|---|---|---|---|---|---|---|---|---|"]
    for r in rows:
        if "ratio" not in r:
            out.append(f"| {r['cell']} | - | - | - | - | - | {r['reps_accepted']}/{r['reps_total']} | - | {r['verdict']} |")
            continue
        p0 = f"{r['p0_ratio']:.3f}" if "p0_ratio" in r else "-"
        flag = " (borderline)" if r.get("borderline") else ""
        out.append(f"| {r['cell']} | {r['valkey_ops']:,.0f} | {r['ferro_ops']:,.0f} | {r['ratio']:.3f} | "
                   f"[{r['ci_lo']:.3f}, {r['ci_hi']:.3f}] | {p0} | {r['reps_accepted']}/{r['reps_total']} | "
                   f"{r['valkey_p99_ms']:.3f}/{r['ferro_p99_ms']:.3f} | {r['verdict']}{flag} |")
    for r in rows:
        if r.get("error"):
            out.append(f"\nERROR {r['cell']}: {r['error']}")
    out += ["", f"Overall: **{ {0: 'PASS', 1: 'FAIL', 2: 'INCONCLUSIVE', 3: 'ERROR'}[exit_code(rows)] }**"]
    return "\n".join(out) + "\n"


def resume_error(old, ident, have_records):
    """Why --resume must be refused (stored identity `old` vs this run's `ident`), or None."""
    if old is None:
        return ("refusing --resume: the stored records have no run-identity.json, so their binary "
                "and --target-secs are unknown") if have_records else None
    if old != ident:
        diff = {k: (old.get(k), ident[k]) for k in ident if old.get(k) != ident[k]}
        return f"refusing --resume: this run differs from the stored one (stored, now): {diff}"
    return None


def self_test():
    a = dict(ferro_sha256="a", target_secs=25.0, scale=1.0)
    assert resume_error(None, a, False) is None
    assert resume_error(None, a, True)
    assert resume_error(a, a, True) is None
    assert "ferro_sha256" in resume_error(a, dict(a, ferro_sha256="b"), True)
    assert "target_secs" in resume_error(a, dict(a, target_secs=5.0), True)
    # CI math: identical engines straddle 1, a clear 20% loss is wholly below 0.95, a clear gain passes.
    same = bootstrap_ratio([100, 101, 99, 100, 102], [100, 99, 101, 100, 100])
    assert same[0] < 1 < same[1], same
    slow = bootstrap_ratio([80, 81, 79, 80, 80], [100, 101, 99, 100, 100])
    assert slow[1] < 0.95, slow
    cells = [{"name": "x"}]
    mk = lambda fv: [{"cell": "x", "rep": i, "att": 1, "accepted": True,
                      "runs": [{"ops": 100.0, "p99": 1}, {"ops": 100.0 * fv[i], "p99": 1}]} for i in range(5)]
    assert exit_code(analyse(mk([0.8] * 5), cells, 0.95, 3)) == 1
    assert exit_code(analyse(mk([1.0, 1.02, 0.99, 1.0, 1.01]), cells, 0.95, 3)) == 0
    assert exit_code(analyse(mk([1.0] * 5)[:2], cells, 0.95, 3)) == 2
    # H2: verdict follows the median. A median below the threshold FAILs even
    # when the CI straddles it; a median at/above it PASSes, flagged
    # borderline when the CI lower bound is below the threshold.
    rows = analyse(mk([0.93, 0.94, 0.96, 0.97, 0.99]), cells, 0.95, 3)
    assert rows[0]["verdict"] == "PASS" and rows[0]["borderline"] is True, rows
    rows = analyse(mk([0.90, 0.92, 0.94, 0.96, 1.10]), cells, 0.95, 3)
    assert rows[0]["verdict"] == "FAIL" and rows[0]["borderline"] is False, rows
    assert "borderline" in markdown(
        dict(sha="s", ferro_sha256="0" * 12, valkey_version="9", host="h", reps=5, server_cpus="0", client_cpus="1"),
        analyse(mk([0.93, 0.94, 0.96, 0.97, 0.99]), cells, 0.95, 3), 0.95)
    bad = [{"cell": "x", "rep": i, "att": 1, "accepted": False, "error": "benchmark timed out", "runs": []} for i in range(1, 3)]
    rows = analyse(bad, cells, 0.95, 3)
    assert rows[0]["verdict"] == "ERROR" and exit_code(rows) == 3 and "timed out" in markdown(
        dict(sha="s", ferro_sha256="0" * 12, valkey_version="9", host="h", reps=2, server_cpus="0", client_cpus="1"), rows, 0.95)
    # H9: any errored attempt makes the cell ERROR, even with clean reps.
    assert exit_code(analyse(mk([0.8] * 5) + bad, cells, 0.95, 3)) == 3
    assert exit_code(analyse(mk([1.0] * 5) + bad, cells, 0.95, 3)) == 3
    # Meta pins real data: reps is min reps_accepted, not the request.
    assert min(r["reps_accepted"] for r in analyse(mk([1.0] * 5), cells, 0.95, 3)) == 5
    assert min(r["reps_accepted"] for r in analyse(mk([1.0] * 5)[:2], cells, 0.95, 3)) == 2
    assert sized_n(1000.0, 25, 1.0) == 25000 and sized_n(1.0, 25, 1.0) == MIN_N and sized_n(1e12, 25, 1.0) == MAX_N
    try:
        parse_bench("garbage")
        raise SystemExit("parse_bench accepted garbage")
    except CellError:
        pass
    print("self-test ok")


class Gate:
    def __init__(self, a, cells, defaults):
        self.a, self.cells, self.d = a, cells, defaults
        self.port = 0
        self.cursor = 0
        self.burned = set()
        self.bench = pathlib.Path(a.valkey_src) / "valkey-benchmark"
        self.vsrv = pathlib.Path(a.valkey_src) / "valkey-server"

    def pick(self):
        """Next free port, round-robin through the range so a fresh port is used each run.
        Ports whose previous server would not release them are skipped for good."""
        n = self.a.port_hi - self.a.port_lo
        for i in range(n):
            p = self.a.port_lo + (self.cursor + i) % n
            if p in self.burned:
                continue
            s = socket.socket()
            try:
                s.bind(("127.0.0.1", p)); s.close(); self.port = p; self.cursor = (p - self.a.port_lo + 1) % n; return
            except OSError:
                s.close()
        raise CellError("no free port in range")

    def listening(self):
        try:
            socket.create_connection(("127.0.0.1", self.port), timeout=.2).close(); return True
        except OSError:
            return False

    def spin(self):
        return float(run(["taskset", "-c", self.a.server_cpus, "python3", "-c", SPIN], 60).stdout.strip())

    def start(self, eng, pol, d):
        self.pick(); d.mkdir(parents=True, exist_ok=True)
        fs = "everysec"; ao = "no" if pol == "off" else "yes"
        if eng == "valkey":
            argv = [self.vsrv, "--port", self.port, "--bind", "127.0.0.1", "--dir", d, "--io-threads", "1", "--save", "",
                    "--appendonly", ao, "--appendfsync", fs, "--logfile", d / "s.log"]
        else:
            argv = [self.a.ferro, "--port", self.port, "--bind", "127.0.0.1", "--dir", d, "--appendonly", ao, "--appendfsync", fs]
        p = subprocess.Popen(["timeout", "--kill-after=5s", "3000s", "taskset", "-c", self.a.server_cpus, *map(str, argv)],
                             stdout=open(d / "out.log", "w"), stderr=subprocess.STDOUT, start_new_session=True)
        # perf-gate.sh kills these by recorded PID (group leader) if the harness dies
        pid_dir = os.environ.get("PERF_GATE_PIDDIR")
        if pid_dir:
            try:
                (pathlib.Path(pid_dir) / str(p.pid)).write_text("")
            except OSError:
                pass
        for _ in range(100):
            if self.listening():
                return p
            if p.poll() is not None:
                break
            time.sleep(.1)
        self.stop(p)
        raise CellError(f"{eng} server did not start on port {self.port}")

    def stop(self, p):
        """Stop the server and wait until its port is closed. A port that will not close is
        retired (the next start picks another), so shutdown never aborts the run."""
        port = self.port
        pid_dir = os.environ.get("PERF_GATE_PIDDIR")
        if pid_dir:
            try:
                (pathlib.Path(pid_dir) / str(p.pid)).unlink()
            except OSError:
                pass
        for attempt in range(3):
            if attempt == 0:
                run(["fuser", "-k", f"{port}/tcp"], 10)
            else:
                try:
                    os.killpg(p.pid, signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    pass
            try:
                p.wait(10)
            except Exception:
                p.kill()
                try:
                    p.wait(10)
                except Exception:
                    pass
            for _ in range(200):
                if not self.listening_on(port):
                    return
                time.sleep(.1)
        self.burned.add(port)
        print(f"WARNING: port {port} still open after stop; retired it", flush=True)

    def listening_on(self, port):
        try:
            socket.create_connection(("127.0.0.1", port), timeout=.2).close(); return True
        except OSError:
            return False

    def bench_run(self, base, c, n, tmo):
        x = run(["taskset", "-c", self.a.client_cpus, self.bench, *base, "-P", c["P"], "-n", n, *c["bench"]], tmo)
        if x.returncode in (124, 137, -9, -15):
            raise CellError(f"benchmark timed out after {tmo}s (n={n})")
        return x

    def bench_timeout(self):
        return int(self.a.bench_timeout or max(120, self.a.target_secs * 8))

    def preload_n(self, c, n):
        """Pop-style cells preload a little more than n; fixed-size cells keep their own."""
        pn = c.get("preload_n", self.d["preload_n"])
        return max(1, int(n * pn / c["n"])) if pn > c["n"] else pn

    def prepare(self, c, n, d):
        base = ["-p", self.port, "-c", self.d["clients"], "-r", self.d["keyspace"], "-d", self.d["datasize"]]
        if c.get("preload"):
            x = run(["taskset", "-c", self.a.client_cpus, self.bench, *base, "-P", 16, "-n", self.preload_n(c, n), "--sequential", *c["preload"]],
                    max(600, int(self.a.target_secs * 20)))
            (d / "preload.log").write_text(x.stdout)
        return base

    def pilot(self, c):
        """Measure each engine briefly and return n for about target_secs on the slower one."""
        if self.a.no_pilot:
            return int(c["n"] * self.a.scale)
        ops = []
        for eng in ("valkey", "ferro"):
            n = int(min(c["n"], 20000))
            best = None
            for rnd in range(3):
                # Fresh dir per pilot round (H10: never clean); an old
                # appendonly file in a reused dir would replay on restart.
                d = self.a.work / c["name"] / "pilot" / eng / f"r{rnd}"
                p = self.start(eng, c["policy"], d)
                try:
                    base = self.prepare(c, max(n, 1), d) if c.get("preload") else ["-p", self.port, "-c", self.d["clients"], "-r", self.d["keyspace"], "-d", self.d["datasize"]]
                    t0 = time.time()
                    x = self.bench_run(base, c, n, self.bench_timeout())
                    el = time.time() - t0
                    best, _, _ = parse_bench(x.stdout)
                finally:
                    self.stop(p)
                if el >= 1.0 or n >= c["n"] * 50:
                    break
                n = sized_n(best, 2.0, 1.0)  # too short to trust: one longer pilot of about 2 s
            ops.append(best)
        n = sized_n(min(ops), self.a.target_secs, self.a.scale)
        print(f"pilot {c['name']}: valkey {ops[0]:,.0f} ferro {ops[1]:,.0f} ops/s -> n={n}", flush=True)
        return n

    def one(self, eng, c, rep, att, n):
        # Attempt dirs are unique per (rep, att, engine) and never cleaned
        # (H10); an old appendonly file in a reused dir would replay.
        d = self.a.work / c["name"] / f"rep{rep}-a{att}" / eng
        p = self.start(eng, c["policy"], d)
        try:
            base = self.prepare(c, n, d)
            while load() >= self.a.max_load:
                time.sleep(2)
            s0, m0, l = self.spin(), mhz(), load()
            x = self.bench_run(base, c, n, self.bench_timeout())
            (d / "bench.log").write_text(x.stdout)
            s1, m1 = self.spin(), mhz()
            ops, p50, p99 = parse_bench(x.stdout)
            return dict(engine=eng, ops=ops, p50=p50, p99=p99, spin=(s0 + s1) / 2, mhz=(m0 + m1) / 2, load=l, log=str(d / "bench.log"), n=n)
        finally:
            self.stop(p)

    def main(self):
        records = []
        rf = self.a.out / "records.json"
        pf = self.a.out / "pilots.json"
        pilots = {}
        # A resumed run must use the same binary and the same sizing as the stored records, or
        # records of different binaries or settings would be mixed in one verdict.
        kf = self.a.out / "run-identity.json"
        ident = dict(ferro_sha256=hashlib.sha256(pathlib.Path(self.a.ferro).read_bytes()).hexdigest(),
                     target_secs=self.a.target_secs, scale=self.a.scale)
        if self.a.resume:
            err = resume_error(json.loads(kf.read_text()) if kf.exists() else None, ident, rf.exists() or pf.exists())
            if err:
                sys.exit(err)
        kf.write_text(json.dumps(ident, indent=1))
        if self.a.resume:
            if rf.exists():
                records = json.loads(rf.read_text())
            if pf.exists():
                pilots = json.loads(pf.read_text())
            print(f"resume: {len(records)} records, pilots for {sorted(pilots)}", flush=True)
        for rep in range(1, self.a.reps + 1):
            # reps are the outer loop so a slow drift hits all cells equally
            for c in self.cells:
                mine = [r for r in records if r["cell"] == c["name"] and r["rep"] == rep]
                if any(r["accepted"] for r in mine) or len(mine) >= self.a.max_attempts:
                    continue  # finished in the resumed run
                att = max([r["att"] for r in mine], default=0)
                if c["name"] not in pilots:
                    try:
                        pilots[c["name"]] = self.pilot(c)
                    except Exception as e:  # a failed pilot falls back to the fixed n
                        print(c["name"], "PILOT ERROR", e, flush=True)
                        pilots[c["name"]] = int(c["n"] * self.a.scale)
                    pf.write_text(json.dumps(pilots, indent=1))
                n = pilots[c["name"]]
                while True:
                    att += 1
                    order = ("valkey", "ferro") if (rep + att) % 2 else ("ferro", "valkey")  # alternate who goes first
                    try:
                        res = {e: self.one(e, c, rep, att, n) for e in order}
                        pair = [res["valkey"], res["ferro"]]
                        dl = abs(pair[0]["spin"] - pair[1]["spin"]) / min(pair[0]["spin"], pair[1]["spin"])
                        ok = dl <= self.a.spin_tol
                        records.append(dict(cell=c["name"], rep=rep, att=att, spin_delta=dl, accepted=ok, runs=pair))
                        print(c["name"], rep, att, f"spin_delta={dl:.3f}", "ok" if ok else "DISCARD",
                              [r["ops"] for r in pair], flush=True)
                    except Exception as e:
                        ok = False
                        msg = f"{type(e).__name__}: {e}"[:400]
                        records.append(dict(cell=c["name"], rep=rep, att=att, spin_delta=None, accepted=False, error=msg, runs=[]))
                        print(c["name"], rep, att, "ERROR", msg, flush=True)
                    rf.write_text(json.dumps(records, indent=1))
                    if ok or att >= self.a.max_attempts:
                        break
        return records


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--ferro", help="FerroKV server binary")
    ap.add_argument("--valkey-src", help="dir holding valkey-server and valkey-benchmark (9.1.2)")
    ap.add_argument("--cells", default=str(REPO / "bench/cells.json"))
    ap.add_argument("--only", help="regex on cell name")
    ap.add_argument("--tags", help="comma list; cell must carry one")
    ap.add_argument("--baseline", default=str(REPO / "bench/baseline/p0-7.json"))
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--min-reps", type=int, default=3, help="clean reps needed for a verdict")
    ap.add_argument("--threshold", type=float, default=0.95)
    ap.add_argument("--spin-tol", dest="spin_tol", type=float, default=0.05)
    ap.add_argument("--max-attempts", type=int, default=4)
    ap.add_argument("--scale", type=float, default=1.0, help="multiply every cell's n (with a pilot: the target rep duration)")
    ap.add_argument("--target-secs", dest="target_secs", type=float, default=25.0, help="rep duration the pilot sizes -n for")
    ap.add_argument("--bench-timeout", dest="bench_timeout", type=float, default=0, help="seconds before a benchmark run is an ERROR (default max(120, 8 x target-secs))")
    ap.add_argument("--no-pilot", dest="no_pilot", action="store_true", help="use each cell's fixed n times --scale")
    ap.add_argument("--resume", action="store_true", help="continue from records.json in the output directory")
    ap.add_argument("--server-cpus", default=None)
    ap.add_argument("--client-cpus", default=None)
    ap.add_argument("--max-load", type=float, default=1.0)
    ap.add_argument("--port-lo", type=int, default=16850)
    ap.add_argument("--port-hi", type=int, default=16870)
    ap.add_argument("--sha", default=None)
    ap.add_argument("--out-root", default=None)
    ap.add_argument("--reanalyse", help="records.json from an earlier run: only (re)compute the verdict")
    ap.add_argument("--self-test", action="store_true")
    a = ap.parse_args()
    if a.self_test:
        return self_test()
    spec = json.load(open(a.cells))
    cells = spec["cells"]
    if a.only:
        cells = [c for c in cells if re.search(a.only, c["name"])]
    if a.tags:
        want = set(a.tags.split(","))
        cells = [c for c in cells if want & set(c.get("tags", []))]
    if not cells:
        sys.exit("no cells selected")
    baseline = {}
    if os.path.exists(a.baseline):
        baseline = {k: v["ratio"] for k, v in json.load(open(a.baseline)).get("perf", {}).items() if v.get("ratio") is not None}
    # The servers run with their own working directory and log paths: make every path absolute.
    if a.ferro:
        a.ferro = str(pathlib.Path(a.ferro).resolve())
    if a.valkey_src:
        a.valkey_src = str(pathlib.Path(a.valkey_src).resolve())
    ncpu = os.cpu_count() or 4
    a.server_cpus = a.server_cpus or ("0" if ncpu >= 8 else "0,2")
    a.client_cpus = a.client_cpus or ("4,6" if ncpu >= 8 else "1,3")
    sha = a.sha or subprocess.run(["git", "-C", str(REPO), "rev-parse", "--short=7", "HEAD"], capture_output=True, text=True).stdout.strip() or "unknown"
    root = pathlib.Path(a.out_root or os.environ.get("PERF_GATE_OUT") or REPO.parent / "artifacts" / "perf-gate").resolve()
    try:
        top = pathlib.Path(subprocess.run(
            ["git", "-C", str(REPO), "rev-parse", "--show-toplevel"],
            capture_output=True, text=True, check=True).stdout.strip())
    except (subprocess.CalledProcessError, OSError):
        top = REPO
    a.out = root / sha
    if a.out == top or top in a.out.parents:
        sys.exit(f"refusing OUT inside the repo (H10): {a.out}")
    a.work = a.out / "work"
    if not a.resume and a.out.exists() and any(a.out.iterdir()):
        sys.exit(f"refusing to reuse non-empty OUT (H10: fresh dir per run): {a.out} (use --resume to continue it)")
    a.out.mkdir(parents=True, exist_ok=True)
    ferro_sha = hashlib.sha256(pathlib.Path(a.ferro).read_bytes()).hexdigest() if a.ferro else "n/a"
    if a.reanalyse:
        records = json.load(open(a.reanalyse))
    else:
        if not (a.ferro and a.valkey_src):
            sys.exit("--ferro and --valkey-src are required")
        vver = re.search(r"v=(\S+)", run([pathlib.Path(a.valkey_src) / "valkey-server", "--version"], 10).stdout)
        a.work.mkdir(parents=True, exist_ok=True)
        records = Gate(a, cells, spec["defaults"]).main()
        # The work tree stays under the per-run OUT (H10: never cleaned).
    rows = analyse(records, cells, a.threshold, a.min_reps, baseline)
    measured = min((r.get("reps_accepted", 0) for r in rows), default=a.reps)
    meta = dict(sha=sha, ferro_sha256=ferro_sha, valkey_version=("9.1.2" if a.reanalyse else vver.group(1) if vver else "?"),
                host=os.uname().nodename, reps=measured, server_cpus=a.server_cpus, client_cpus=a.client_cpus,
                threshold=a.threshold, spin_tol=a.spin_tol, load_at_end=load(), date=time.strftime("%Y-%m-%dT%H:%M:%S"))
    (a.out / "gate.json").write_text(json.dumps(dict(meta=meta, rows=rows, exit=exit_code(rows)), indent=1))
    md = markdown(meta, rows, a.threshold)
    (a.out / "gate.md").write_text(md)
    print(md)
    return exit_code(rows)


if __name__ == "__main__":
    sys.exit(main() or 0)
