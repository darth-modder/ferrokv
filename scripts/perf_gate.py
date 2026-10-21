#!/usr/bin/env python3
"""FerroKV perf gate: Valkey vs FerroKV, interleaved, bootstrap CI of F/V per cell.

Exit 0 = every cell passes, 1 = some cell's 95% CI of F/V lies wholly below the
threshold (default 0.95), 2 = some cell is inconclusive (too few clean reps).
Run it through scripts/perf-gate.sh (flock, process group, cleanup trap).
Protocol: vault Benchmark Protocol; method follows artifacts/p0-6b/perf3/ryzen/run_matrix2.py.
"""
import argparse, hashlib, json, os, pathlib, random, re, shutil, socket, statistics, subprocess, sys, time

SPIN = "import time;t=time.perf_counter();x=0\nfor i in range(4000000):x+=i\nprint(time.perf_counter()-t)"
REPO = pathlib.Path(__file__).resolve().parent.parent


def run(argv, secs):
    return subprocess.run(["timeout", "--signal=TERM", "--kill-after=5s", f"{secs}s", *map(str, argv)],
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)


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
        row = {"cell": c["name"], "reps_total": len({r["rep"] for r in recs}), "reps_accepted": len(good)}
        if len(good) < min_reps:
            row.update(verdict="INCONCLUSIVE")
            rows.append(row)
            continue
        v = [r["runs"][0]["ops"] for r in good]
        f = [r["runs"][1]["ops"] for r in good]
        lo, hi = bootstrap_ratio(f, v)
        ratio = statistics.median(f) / statistics.median(v)
        row.update(valkey_ops=statistics.median(v), ferro_ops=statistics.median(f), ratio=ratio, ci_lo=lo, ci_hi=hi,
                   valkey_p99_ms=statistics.median(r["runs"][0]["p99"] for r in good),
                   ferro_p99_ms=statistics.median(r["runs"][1]["p99"] for r in good),
                   rep_ratios=[a / b for a, b in zip(f, v)],
                   verdict="FAIL" if hi < threshold else "PASS")
        if baseline and c["name"] in baseline:
            row["p0_ratio"] = baseline[c["name"]]
        rows.append(row)
    return rows


def exit_code(rows):
    if any(r["verdict"] == "FAIL" for r in rows):
        return 1
    if any(r["verdict"] == "INCONCLUSIVE" for r in rows):
        return 2
    return 0


def markdown(meta, rows, threshold):
    out = [f"# Perf gate {meta['sha']}", "",
           f"FerroKV `{meta['ferro_sha256'][:12]}` vs Valkey {meta['valkey_version']} on {meta['host']}, "
           f"interleaved, {meta['reps']} reps, pin server={meta['server_cpus']} client={meta['client_cpus']}. "
           f"Gate: FAIL when the 95% bootstrap CI of F/V lies wholly below {threshold}.", "",
           "| cell | Valkey ops/s | FerroKV ops/s | F/V | 95% CI | P0 ratio | reps | p99 ms V/F | verdict |",
           "|---|---|---|---|---|---|---|---|---|"]
    for r in rows:
        if "ratio" not in r:
            out.append(f"| {r['cell']} | - | - | - | - | - | {r['reps_accepted']}/{r['reps_total']} | - | {r['verdict']} |")
            continue
        p0 = f"{r['p0_ratio']:.3f}" if "p0_ratio" in r else "-"
        out.append(f"| {r['cell']} | {r['valkey_ops']:,.0f} | {r['ferro_ops']:,.0f} | {r['ratio']:.3f} | "
                   f"[{r['ci_lo']:.3f}, {r['ci_hi']:.3f}] | {p0} | {r['reps_accepted']}/{r['reps_total']} | "
                   f"{r['valkey_p99_ms']:.3f}/{r['ferro_p99_ms']:.3f} | {r['verdict']} |")
    out += ["", f"Overall: **{'PASS' if exit_code(rows) == 0 else ('FAIL' if exit_code(rows) == 1 else 'INCONCLUSIVE')}**"]
    return "\n".join(out) + "\n"


def self_test():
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
    print("self-test ok")


class Gate:
    def __init__(self, a, cells, defaults):
        self.a, self.cells, self.d = a, cells, defaults
        self.port = 0
        self.bench = pathlib.Path(a.valkey_src) / "valkey-benchmark"
        self.vsrv = pathlib.Path(a.valkey_src) / "valkey-server"

    def pick(self):
        for p in range(self.a.port_lo, self.a.port_hi):
            s = socket.socket()
            try:
                s.bind(("127.0.0.1", p)); s.close(); self.port = p; return
            except OSError:
                s.close()
        raise RuntimeError("no free port")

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
        for _ in range(100):
            if self.listening():
                return p
            time.sleep(.1)
        raise RuntimeError("server did not start")

    def stop(self, p):
        run(["fuser", "-k", f"{self.port}/tcp"], 10)
        try:
            p.wait(10)
        except Exception:
            p.kill()
        for _ in range(400):
            if not self.listening():
                return
            time.sleep(.1)
        raise RuntimeError("port still open after stop")

    def one(self, eng, c, rep, att):
        d = self.a.work / c["name"] / f"rep{rep}-a{att}" / eng
        p = self.start(eng, c["policy"], d)
        base = ["-p", self.port, "-c", self.d["clients"], "-r", self.d["keyspace"], "-d", self.d["datasize"]]
        try:
            if c.get("preload"):
                x = run(["taskset", "-c", self.a.client_cpus, self.bench, *base, "-P", 16, "-n", c.get("preload_n", self.d["preload_n"]), "--sequential", *c["preload"]], 600)
                (d / "preload.log").write_text(x.stdout)
            while load() >= self.a.max_load:
                time.sleep(2)
            s0, m0, l = self.spin(), mhz(), load()
            x = run(["taskset", "-c", self.a.client_cpus, self.bench, *base, "-P", c["P"], "-n", int(c["n"] * self.a.scale), *c["bench"]], 1200)
            (d / "bench.log").write_text(x.stdout)
            s1, m1 = self.spin(), mhz()
            ops = float(re.search(r"([\d.]+) requests per second", x.stdout).group(1))
            h = [(float(p_), float(t)) for p_, t in re.findall(r"([\d.]+)%\s*<=\s*([\d.]+) milliseconds", x.stdout)]
            pc = lambda w: min(h, key=lambda q: abs(q[0] - w))[1]
            return dict(engine=eng, ops=ops, p50=pc(50), p99=pc(99), spin=(s0 + s1) / 2, mhz=(m0 + m1) / 2, load=l, log=str(d / "bench.log"))
        finally:
            self.stop(p)
            for f in d.glob("append*"):
                shutil.rmtree(f, ignore_errors=True)

    def main(self):
        records = []
        rf = self.a.out / "records.json"
        for rep in range(1, self.a.reps + 1):
            # reps are the outer loop so a slow drift hits all cells equally
            for c in self.cells:
                att = 0
                while True:
                    att += 1
                    order = ("valkey", "ferro") if (rep + att) % 2 else ("ferro", "valkey")  # alternate who goes first
                    res = {e: self.one(e, c, rep, att) for e in order}
                    pair = [res["valkey"], res["ferro"]]
                    dl = abs(pair[0]["spin"] - pair[1]["spin"]) / min(pair[0]["spin"], pair[1]["spin"])
                    ok = dl <= self.a.spin_tol
                    records.append(dict(cell=c["name"], rep=rep, att=att, spin_delta=dl, accepted=ok, runs=pair))
                    rf.write_text(json.dumps(records, indent=1))
                    print(c["name"], rep, att, f"spin_delta={dl:.3f}", "ok" if ok else "DISCARD",
                          [r["ops"] for r in pair], flush=True)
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
    ap.add_argument("--scale", type=float, default=1.0, help="multiply every cell's n")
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
    ncpu = os.cpu_count() or 4
    a.server_cpus = a.server_cpus or ("0" if ncpu >= 8 else "0,2")
    a.client_cpus = a.client_cpus or ("4,6" if ncpu >= 8 else "1,3")
    sha = a.sha or subprocess.run(["git", "-C", str(REPO), "rev-parse", "--short=7", "HEAD"], capture_output=True, text=True).stdout.strip() or "unknown"
    root = pathlib.Path(a.out_root or os.environ.get("PERF_GATE_OUT") or REPO.parent / "artifacts" / "perf-gate")
    a.out = root / sha
    a.work = a.out / "work"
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
        shutil.rmtree(a.work, ignore_errors=True)
    rows = analyse(records, cells, a.threshold, a.min_reps, baseline)
    meta = dict(sha=sha, ferro_sha256=ferro_sha, valkey_version=("9.1.2" if a.reanalyse else vver.group(1) if vver else "?"),
                host=os.uname().nodename, reps=a.reps, server_cpus=a.server_cpus, client_cpus=a.client_cpus,
                threshold=a.threshold, spin_tol=a.spin_tol, load_at_end=load(), date=time.strftime("%Y-%m-%dT%H:%M:%S"))
    (a.out / "gate.json").write_text(json.dumps(dict(meta=meta, rows=rows, exit=exit_code(rows)), indent=1))
    md = markdown(meta, rows, a.threshold)
    (a.out / "gate.md").write_text(md)
    print(md)
    return exit_code(rows)


if __name__ == "__main__":
    sys.exit(main() or 0)
