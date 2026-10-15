#!/usr/bin/env python3
"""Self-test for the t24 failure mode: a restarted Valkey accepts TCP while it is still loading the AOF
and answers -LOADING. Durable data is on disk, so any 'lost' count taken in that window is a harness
artefact. Expectations (exit 0 only if all hold):
  A. the ORIGINAL verify (campaign_orig.verify) on a loading server reports every acked key lost (reproduces the defect)
  B. the NEW verify on a loading server raises HarnessError instead of counting losses
  C. wait_ready + NEW verify reports 0 lost on the same data dir
  D. a real loss (key deleted from the AOF) is still detected as lost by the new path (the check can fail)
Usage: selftest.py <port>"""
import json, shutil, subprocess, sys, time
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent))
import campaign as new, campaign_orig as old

port = int(sys.argv[1]) if len(sys.argv) > 1 else 16680
base = new.OUT / "selftest-run"
PAD, ACKED = 1_500_000, 20


def build(data, drop_last=False):
    shutil.rmtree(data, ignore_errors=True)
    d = data / "appendonlydir"
    d.mkdir(parents=True)
    (d / "appendonly.aof.1.base.aof").write_bytes(b"")
    with open(d / "appendonly.aof.1.incr.aof", "wb") as f:
        for i in range(PAD):
            f.write(new.wire("SET", "pad%d" % i, "x"))
        for n in range(ACKED - (1 if drop_last else 0)):
            f.write(new.wire("SET", *new.kv(0, n)))
    (d / "appendonly.aof.manifest").write_text(
        "file appendonly.aof.1.base.aof seq 1 type b\nfile appendonly.aof.1.incr.aof seq 1 type i\n")


def serve(data):
    cmd = [str(new.VALKEY), "--bind", "127.0.0.1", "--port", str(port), "--dir", str(data), "--logfile", str(data / "v.log"),
           "--pidfile", str(data / "v.pid"), "--save", "", "--appendonly", "yes", "--appendfsync", "always",
           "--aof-use-rdb-preamble", "no"]
    p = subprocess.Popen(["timeout", "120"] + cmd, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT, start_new_session=True)
    for _ in range(600):
        try:
            import socket; socket.create_connection(("127.0.0.1", port), 0.2).close(); return p
        except OSError:
            time.sleep(0.02)
    raise SystemExit("server did not listen")


def conns():
    return [{"cid": 0, "acked": ACKED}]


res = {}
def run(name, fn, drop_last=False):
    data = base / name
    build(data, drop_last)
    p = serve(data)
    try:
        res[name] = fn()
    finally:
        new.kill(p)
        subprocess.run(["bash", "-c", f"fuser -k -9 {port}/tcp >/dev/null 2>&1"])
        time.sleep(0.5)

run("A_old_verify_during_load", lambda: old.verify(port, conns()))
def b():
    try:
        new.verify(port, conns()); return "no-exception"
    except new.HarnessError as e:
        return "HarnessError: " + str(e)
run("B_new_verify_during_load", b)
def c():
    waited = new.wait_ready(port)
    return {"wait_ready": waited, "verify": [len(x) if isinstance(x, list) else x for x in new.verify(port, conns())]}
run("C_wait_then_verify", c)
def d():
    new.wait_ready(port)
    l, t = new.verify(port, conns()); return {"lost": len(l), "total": t, "reasons": [x[2] for x in l]}
run("D_real_loss_detected", d, drop_last=True)

ok = (res["A_old_verify_during_load"] == (ACKED, ACKED)
      and res["B_new_verify_during_load"].startswith("HarnessError")
      and res["C_wait_then_verify"]["verify"] == [0, ACKED]
      and res["D_real_loss_detected"] == {"lost": 1, "total": ACKED, "reasons": ["missing"]})
print(json.dumps(res, indent=1, default=str))
print("SELFTEST", "PASS" if ok else "FAIL")
sys.exit(0 if ok else 1)
