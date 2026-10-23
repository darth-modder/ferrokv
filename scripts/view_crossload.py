#!/usr/bin/env python3
"""ADR-0008 digest invariant, end to end: the RDB written by BGSAVE under a write storm holds the
pre-snapshot list; valkey-check-rdb accepts it and Valkey loads it to the same elements.

Usage: view_crossload.py FERRO_BIN VALKEY_SRC_DIR WORKDIR [--mb N] [--fills -2,-5] [--depths 0,1]
FERRO_BIN should be the snapshot-thread build (the default build is checked as well, trivially).
"""
import argparse, hashlib, os, pathlib, random, shutil, socket, subprocess, sys, threading, time


def enc(*a):
    out = b"*%d\r\n" % len(a)
    for x in a:
        x = x if isinstance(x, bytes) else str(x).encode()
        out += b"$%d\r\n%s\r\n" % (len(x), x)
    return out


class C:
    def __init__(s, port):
        s.s = socket.create_connection(("127.0.0.1", port))
        s.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        s.f = s.s.makefile("rb")

    def cmd(s, *a):
        s.s.sendall(enc(*a))
        return s.read()

    def read(s):
        l = s.f.readline().rstrip(b"\r\n")
        t, r = l[:1], l[1:]
        if t == b"$":
            n = int(r)
            return None if n < 0 else s.f.read(n + 2)[:-2]
        if t == b"*":
            return [s.read() for _ in range(int(r))]
        if t == b":":
            return int(r)
        return r


def start(argv, port, d):
    p = subprocess.Popen(argv, stdout=open(d / "out.log", "wb"), stderr=subprocess.STDOUT)
    for _ in range(200):
        try:
            c = C(port)
            if c.cmd("PING") == b"PONG":
                return p, c
            time.sleep(0.1)
        except OSError:
            time.sleep(0.1)
    sys.exit("server did not start: " + " ".join(map(str, argv)))


def digest(c, key):
    h = hashlib.sha1()
    n = c.cmd("LLEN", key)
    for i in range(0, n, 4000):
        for e in c.cmd("LRANGE", key, i, i + 3999):
            h.update(b"%d:" % len(e) + e)
    return n, h.hexdigest()


def case(args, fill, depth, work):
    d = work / f"f{fill}d{depth}"
    shutil.rmtree(d, ignore_errors=True)
    d.mkdir(parents=True)
    port = args.port
    p, c = start([args.ferro, "--port", str(port), "--dir", str(d), "--enable-debug-command", "yes"], port, d)
    ok = True
    try:
        c.cmd("CONFIG", "SET", "list-max-listpack-size", fill)
        c.cmd("CONFIG", "SET", "list-compress-depth", depth)
        rnd = random.Random(7)
        count = args.mb * 10000
        for i in range(0, count, 500):
            c.s.sendall(enc("RPUSH", "big", *[(b"%08d" % (i + j)) + rnd.randbytes(46).hex().encode() for j in range(500)]))
            c.read()
        for i in range(0, 200):  # plain nodes: 80 KB elements: one per node
            c.cmd("RPUSH", "mixed", rnd.randbytes(40000).hex() if i % 20 == 0 else b"x" * 100)
        pre = {k: digest(c, k) for k in ("big", "mixed")}
        print(f"fill {fill} depth {depth}: pre {pre}", flush=True)
        stop = threading.Event()
        w = C(port)
        errs = []

        def storm():
            k = 0
            ops = [
                ("LPUSH", "big", b"new"), ("RPOP", "big"), ("LSET", "big", 5, b"y"), ("LINSERT", "big", "BEFORE", b"y", b"z"),
                ("LTRIM", "big", 1, -2), ("LREM", "big", 1, b"nothere"), ("LPOP", "big"), ("RPUSH", "big", b"x"),
                ("RENAME", "big", "big2"), ("EXPIRE", "big2", 1000), ("PERSIST", "big2"), ("RENAME", "big2", "big"),
                ("LPUSH", "mixed", b"m"), ("RPOP", "mixed"), ("DEL", "tmp"), ("RPUSH", "tmp", b"1"),
            ]
            while not stop.is_set():
                a = ops[k % len(ops)]
                k += 1
                r = w.cmd(*a)
                if isinstance(r, bytes) and r.startswith(b"ERR"):
                    errs.append((a, r))
                    return

        th = threading.Thread(target=storm)
        c.cmd("BGSAVE")
        th.start()  # the storm starts right after the BGSAVE reply, so the dump must equal `pre`
        poll = C(port)
        t_end = time.time() + 300
        while time.time() < t_end and b"rdb_bgsave_in_progress:0" not in poll.cmd("INFO", "persistence"):
            time.sleep(0.05)
        time.sleep(0.2)
        stop.set()
        th.join()
        info = poll.cmd("INFO", "persistence").decode()
        orphan = [l for l in info.splitlines() if l.startswith("snapshot_orphan_bytes")]
        print("  orphan counters:", orphan, flush=True)
        if "snapshot_orphan_bytes:0" not in info and any(l.startswith("snapshot_orphan_bytes:") for l in info.splitlines()):
            print("  FAIL: snapshot_orphan_bytes not 0 after BGSAVE")
            ok = False
        if errs:
            print("  FAIL: storm error", errs)
            ok = False
        c.cmd("SHUTDOWN", "NOSAVE")
    finally:
        try:
            p.wait(20)
        except Exception:
            p.kill()
    dump = d / "dump.rdb"
    r = subprocess.run([args.valkey + "/valkey-check-rdb", str(dump)], capture_output=True, text=True)
    (d / "check-rdb.log").write_text(r.stdout + r.stderr)
    if r.returncode != 0:
        print("  FAIL: valkey-check-rdb", r.returncode, r.stdout[-300:], r.stderr[-300:])
        return False
    vd = d / "v"
    vd.mkdir()
    shutil.copy(dump, vd / "dump.rdb")
    vp, vc = start([args.valkey + "/valkey-server", "--port", str(port + 1), "--dir", str(vd), "--save", "", "--logfile", str(vd / "log")], port + 1, vd)
    try:
        for k in ("big", "mixed"):
            got = digest(vc, k)
            same = got == pre[k]
            print(f"  valkey {k}: {got} {'==' if same else '!='} pre")
            ok &= same
        vc.cmd("SHUTDOWN", "NOSAVE")
    finally:
        try:
            vp.wait(20)
        except Exception:
            vp.kill()
    return ok


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("ferro")
    ap.add_argument("valkey")
    ap.add_argument("workdir")
    ap.add_argument("--mb", type=int, default=20)
    ap.add_argument("--fills", default="-2,-5")
    ap.add_argument("--depths", default="0,1")
    ap.add_argument("--port", type=int, default=17610)
    args = ap.parse_args()
    work = pathlib.Path(args.workdir).resolve()
    work.mkdir(parents=True, exist_ok=True)
    allok = True
    for fill in args.fills.split(","):
        for depth in args.depths.split(","):
            allok &= case(args, fill, depth, work)
    print("CROSSLOAD", "PASS" if allok else "FAIL")
    sys.exit(0 if allok else 1)


main()
