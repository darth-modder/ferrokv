#!/usr/bin/env python3
"""H5 crash campaign (design 4). One config per process:
  python3 campaign.py <config> <port> <trials>
configs: ferro-always, valkey-always, ferro-nobarrier (negative control), valkey-everysec (negative control).
Servers run under LD_PRELOAD=aofshim.so (SHIM_BUFFER=1, 2-20 ms fdatasync latency); kill -9 loses every unsynced
AOF byte. >=16 pipelined connections; an ack counts only after the full +OK reply was read; values are compared."""
import json, os, random, shutil, signal, socket, statistics, subprocess, sys, threading, time
from pathlib import Path

ROOT = Path("/home/gomputer-server/workspace/general/git/valkey-rust-project")
OUT = ROOT / "artifacts/p0-6a/crash2"
SHIM = OUT / "harness/aofshim.so"
FERRO = OUT / "server-regular"
FERRO_NEG = OUT / "server-negctl"
VALKEY = ROOT / "reference/valkey-9.1.2/src/valkey-server"
CONNS, DEPTH = 16, 8


def wire(*args):
    args = [a if isinstance(a, bytes) else str(a).encode() for a in args]
    return b"*%d\r\n" % len(args) + b"".join(b"$%d\r\n%s\r\n" % (len(a), a) for a in args)


def command(config, port, data, shim, shimlog=None):
    kind, policy = config.split("-")[0], config.split("-")[1]
    if kind == "valkey":
        data.mkdir(parents=True, exist_ok=True)
        cmd = [str(VALKEY), "--bind", "127.0.0.1", "--port", str(port), "--dir", str(data),
               "--logfile", str(data / "valkey.log"), "--pidfile", str(data / "valkey.pid"),
               "--save", "", "--appendonly", "yes", "--appendfsync", policy,
               "--aof-use-rdb-preamble", "no"]
    else:
        binary = FERRO_NEG if policy == "nobarrier" else FERRO
        cmd = [str(binary), "--port", str(port), "--dir", str(data), "--appendonly", "yes",
               "--enable-debug-command", "yes",
               "--appendfsync", "always"]
        if policy == "nobarrier":
            cmd += ["--aof-test-disable-barrier", "yes"]
    env = dict(os.environ)
    if shim:
        env.update(LD_PRELOAD=str(SHIM), SHIM_BUFFER="1", SHIM_LAT_MIN_US="2000", SHIM_LAT_MAX_US="20000")
        if shimlog:
            env["SHIM_LOG"] = str(shimlog)
    return cmd, env


def start(config, port, data, shim, log, shimlog=None):
    data.mkdir(parents=True, exist_ok=True)
    cmd, env = command(config, port, data, shim, shimlog)
    p = subprocess.Popen(["timeout", "600"] + cmd, stdout=log, stderr=subprocess.STDOUT, env=env,
                         start_new_session=True)
    for _ in range(600):
        if p.poll() is not None:
            raise RuntimeError(f"{config} exited {p.returncode} on start")
        try:
            socket.create_connection(("127.0.0.1", port), 0.2).close()
            return p
        except OSError:
            time.sleep(0.05)
    raise RuntimeError(f"{config} did not listen")


def kill(p):
    try:
        os.killpg(p.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    try:
        p.wait(10)
    except subprocess.TimeoutExpired:
        pass


def kv(cid, n):
    return f"c{cid}:{n}", f"v{cid}:{n}:{(cid * 1000003 + n * 7919) % (1 << 32):x}"


OK = b"+OK\r\n"


def warmup(port):
    """The server must answer a write with +OK before the clock starts."""
    deadline = time.time() + 15
    while time.time() < deadline:
        try:
            s = socket.create_connection(("127.0.0.1", port), 2)
            s.settimeout(5)
            s.sendall(wire("SET", "__warm__", "1"))
            r = s.recv(100)
            s.close()
            if r == b"+OK\r\n":
                return
        except OSError:
            pass
        time.sleep(0.1)
    raise RuntimeError("server never answered +OK to a warm-up SET")


def load_until(port, delay, window=16):
    """16 pipelined connections on one selector loop. Returns acked[c] = number of
    commands whose full +OK reply was read before the server was killed (set by the caller)."""
    import selectors
    sel = selectors.DefaultSelector()
    conns = []
    for cid in range(CONNS):
        s = socket.create_connection(("127.0.0.1", port), 5)
        s.setblocking(False)
        st = {"cid": cid, "sock": s, "sent": 0, "acked": 0, "buf": b"", "dead": False, "ack_t": []}
        conns.append(st)
        sel.register(s, selectors.EVENT_READ, st)

    def top_up(st):
        out = b""
        while st["sent"] - st["acked"] < window:
            key, val = kv(st["cid"], st["sent"])
            out += wire("SET", key, val)
            st["sent"] += 1
        try:
            st["sock"].sendall(out)  # small, fits the socket buffer
        except (BlockingIOError, OSError):
            st["dead"] = True

    for st in conns:
        top_up(st)
    return sel, conns, top_up


def pump(sel, conns, top_up, until, killer):
    killed = False
    while True:
        now = time.time()
        if not killed and now >= until:
            killer()
            killed = True
        timeout = 0.05 if killed else max(0.0, min(0.05, until - now))
        events = sel.select(timeout)
        live = False
        for key, _ in events:
            st = key.data
            try:
                data = st["sock"].recv(1 << 20)
            except (BlockingIOError, InterruptedError):
                continue
            except OSError:
                data = b""
            if not data:
                sel.unregister(st["sock"])
                st["dead"] = True
                continue
            st["buf"] += data
            k = len(st["buf"]) // 5
            if k:
                if st["buf"][:5 * k] == OK * k:
                    st["acked"] += k
                    st["ack_t"].extend([time.time()] * k)
                else:  # an error reply: stop counting at the first non-OK
                    st["err"] = st["buf"][:120].decode("latin1")
                    j = 0
                    while st["buf"][5 * j:5 * j + 5] == OK:
                        j += 1
                    st["acked"] += j
                    st["ack_t"].extend([time.time()] * j)
                    st["dead"] = True
                st["buf"] = st["buf"][5 * k:]
            if not killed and not st["dead"]:
                top_up(st)
        if killed and all(st["dead"] for st in conns):
            return
        if killed and not events and time.time() - until > 10:
            return


class HarnessError(RuntimeError):
    """The trial could not be evaluated (not a durability result)."""


def wait_ready(port, deadline_s=180):
    """A restarted server accepts TCP connections *while still loading its AOF* (Valkey opens the
    listener first and answers -LOADING). The verification must not start until PING answers
    +PONG. Returns (seconds waited, number of PING replies that were not +PONG)."""
    t0 = time.time()
    notready = 0
    while time.time() - t0 < deadline_s:
        try:
            s = socket.create_connection(("127.0.0.1", port), 2)
            s.settimeout(5)
            s.sendall(wire("PING"))
            r = s.recv(200)
            s.close()
            if r == b"+PONG\r\n":
                return round(time.time() - t0, 3), notready
            notready += 1
        except OSError:
            notready += 1
        time.sleep(0.05)
    raise HarnessError("restarted server never answered PING with +PONG")


def verify(port, conns):
    """Returns (lost list, total). lost entries: (cid, n, reason). Any reply that is neither a bulk
    string nor a nil bulk (e.g. -LOADING, -ERR) means the server could not answer: that is a
    harness error, never a lost key."""
    s = socket.create_connection(("127.0.0.1", port), 5)
    s.settimeout(120)
    items = [(st["cid"], n) + kv(st["cid"], n) for st in conns for n in range(st["acked"])]
    lost = []
    buf = b""
    for i in range(0, len(items), 500):
        chunk = items[i:i + 500]
        s.sendall(b"".join(wire("GET", k) for _, _, k, _ in chunk))
        for cid, n, _, expected in chunk:
            while True:
                head, sep, rest = buf.partition(b"\r\n")
                if sep and head[:1] == b"$":
                    ln = int(head[1:])
                    if ln < 0:
                        buf = rest
                        lost.append((cid, n, "missing"))
                        break
                    if len(rest) >= ln + 2:
                        if rest[:ln] != expected.encode():
                            lost.append((cid, n, "wrong-value"))
                        buf = rest[ln + 2:]
                        break
                elif sep:
                    raise HarnessError("verify GET got a non-bulk reply %r (not a lost key)" % head[:80])
                more = s.recv(1 << 20)
                if not more:
                    raise ConnectionError("verify closed")
                buf += more
    s.close()
    return lost, len(items)


def aof_blob(data):
    out = b""
    for f in sorted(data.rglob("*")):
        if f.is_file() and ".aof" in f.name and "manifest" not in f.name:
            out += f.read_bytes()
    return out


def shim_summary(path):
    d = {"write": 0, "sync_end": 0, "bypass": 0, "pids": set(), "inos": set(), "ftruncate": 0}
    try:
        for line in path.read_text().splitlines():
            f = line.split()
            d["pids"].add(f[1])
            op = f[2]
            d["inos"].add(f[4])
            if op == "write": d["write"] += 1
            elif op.endswith("-end"): d["sync_end"] += 1
            elif op.startswith("BYPASS"): d["bypass"] += 1
            elif op == "ftruncate": d["ftruncate"] += 1
    except OSError:
        pass
    d["pids"], d["inos"] = len(d["pids"]), len(d["inos"])
    return d


def trial(config, port, index, seed, base):
    data = base / f"t{index}"
    shutil.rmtree(data, ignore_errors=True)
    data.mkdir(parents=True)
    shimlog = data.parent / f"t{index}.shim.log"
    shimlog.unlink(missing_ok=True)
    log = (base / "server.log").open("ab")
    p = start(config, port, data, True, log, shimlog)
    delay = random.Random(seed * 100003 + index).uniform(0.5, 5.0)
    warmup(port)
    sel, conns, top_up = load_until(port, delay)
    t_kill = [None]

    def killer():
        t_kill[0] = time.time()
        kill(p)
    # SIGKILL at `delay`: the shim's in-process buffer vanishes with the process.
    pump(sel, conns, top_up, time.time() + delay, killer)
    for st in conns:
        st["sock"].close()
    blob = aof_blob(data)  # what is on disk right after the kill, before the restart touches it
    p2 = start(config, port, data, False, log)
    try:
        ready_s, notready = wait_ready(port)
        lost, total = verify(port, conns)
    finally:
        kill(p2)
    ss = shim_summary(shimlog)
    errs = [st["err"] for st in conns if "err" in st]
    if total == 0:
        raise HarnessError("no acked writes (%s)" % (errs[:1],))
    if ss["bypass"]:
        raise HarnessError("shim saw %d writev/pwrite onto the INCR file: durability model invalid" % ss["bypass"])
    row = {"trial": index, "kill_after_s": round(delay, 3), "acked": total, "lost": len(lost),
           "restart_ready_s": ready_s, "restart_not_ready_pings": notready, "shim": ss}
    if lost:
        detail = []
        for cid, n, why in lost[:40]:
            k, v = kv(cid, n)
            on_disk = (b"$%d\r\n%s\r\n$%d\r\n%s\r\n" % (len(k), k.encode(), len(v), v.encode())) in blob
            detail.append({"key": k, "conn": cid, "idx": n, "why": why, "on_disk_after_kill": on_disk,
                           "ack_t_rel_kill_s": round(conns[cid]["ack_t"][n] - t_kill[0], 4)})
        row["lost_detail_first40"] = detail
        row["lost_on_disk_after_kill_first40"] = sum(d["on_disk_after_kill"] for d in detail)
        row["lost_per_conn"] = {str(c): sum(1 for x in lost if x[0] == c) for c in sorted({x[0] for x in lost})}
    if errs:
        row["first_error_reply"] = errs[0]
    if lost:
        pass  # keep data dir + shim log as evidence
    else:
        shutil.rmtree(data, ignore_errors=True)
        shimlog.unlink(missing_ok=True)
    return row


def main():
    config, port, trials = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
    seed = int(os.environ.get("CAMPAIGN_SEED", "1"))
    base = OUT / "runs" / config
    base.mkdir(parents=True, exist_ok=True)
    results = []
    out = (base / "trials.jsonl").open("a")
    first = int(os.environ.get("CAMPAIGN_FIRST", "0"))
    for index in range(first, first + trials):
        r = None
        failures = []
        for attempt in range(4):  # harness-side retry: a trial that could not run is not a result
            try:
                r = trial(config, port, index, seed, base)
                break
            except Exception as e:
                failures.append(repr(e))
                subprocess.run(["bash", "-c", f"fuser -k -9 {port}/tcp >/dev/null 2>&1"], check=False)
                time.sleep(1)
        if r is None:
            r = {"trial": index, "error": failures[-1]}
        if failures:
            r["harness_retries"] = len(failures)
            r["harness_retry_causes"] = failures
            r["note"] = "harness retries do not count as results; see causes"
        results.append(r)
        out.write(json.dumps(r) + "\n")
        out.flush()
    ok = [r for r in results if "error" not in r]
    losses = [r["lost"] for r in ok]
    summary = {"config": config, "trials": len(results), "errors": len(results) - len(ok),
               "trials_with_loss": sum(1 for x in losses if x > 0),
               "loss_rate": round(sum(1 for x in losses if x > 0) / max(1, len(ok)), 4),
               "median_lost_keys": statistics.median(losses) if losses else None,
               "max_lost_keys": max(losses) if losses else None,
               "median_acked": statistics.median([r["acked"] for r in ok]) if ok else None}
    (base / "summary.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary))


if __name__ == "__main__":
    main()
