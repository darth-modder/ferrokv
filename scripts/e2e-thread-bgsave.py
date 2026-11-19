#!/usr/bin/env python3
"""End-to-end thread-build BGSAVE with clone attach ON, over the wire.

Drives a real FerroKV process (real event loop, real reader and writer threads):
populate large hashes and sets (> 64 KiB) in two Dbs, then for each of at least
five saves pipeline DEBUG DIGEST + BGSAVE + a burst of mutations in one socket
write. The digest is the save's point-in-time pre-image, the mutations land
during the save, and INFO must show snapshot_clones_open > 0. Each dump is
checked with valkey-check-rdb, loaded into Valkey 9.1.2, and Valkey's
DEBUG DIGEST must equal FerroKV's pre-image digest (exactly-once: no duplicate,
no lost key). Any failed check makes the script exit nonzero.

usage: e2e-thread-bgsave.py [FERRO_BIN] [WORKDIR] [REF_SRC_DIR]
environment fallbacks:
  FERROKV_SERVER_BIN       the FerroKV server binary
  FERROKV_E2E_WORK         a writable work directory
  FERROKV_VALKEY_REF_DIR   the Valkey 9.x src dir with valkey-server and
                           valkey-check-rdb
No machine paths are embedded.
"""
import json
import os
import socket
import subprocess
import sys
import time

SAVES = 5
BIG_FIELDS = 1200
BIG_VALUE = 200
SET_MEMBERS = 1200
SET_MEMBER = 120
SMALL_KEYS = 2000


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def arg_or_env(index, env_name, what):
    if len(sys.argv) > index:
        return sys.argv[index]
    value = os.environ.get(env_name)
    if not value:
        raise SystemExit(f"missing {what}: pass argument {index} or set {env_name}")
    return value


FERRO = os.path.abspath(arg_or_env(1, "FERROKV_SERVER_BIN", "the FerroKV binary"))
WORK = os.path.abspath(arg_or_env(2, "FERROKV_E2E_WORK", "a work directory"))
REF = os.path.abspath(arg_or_env(3, "FERROKV_VALKEY_REF_DIR", "the Valkey reference dir"))
CHECK_RDB = os.path.join(REF, "valkey-check-rdb")
VALKEY = os.path.join(REF, "valkey-server")
for path in (FERRO, CHECK_RDB, VALKEY):
    if not os.path.isfile(path):
        raise SystemExit(f"missing required binary: {path}")

os.makedirs(WORK, exist_ok=True)
PORT = free_port()
VPORT = free_port()
fails = []
counts = {"saves": 0, "oracle": 0, "clone_open": 0, "mutations": 0}


def enc(*args):
    out = [b"*%d\r\n" % len(args)]
    for a in args:
        a = a if isinstance(a, bytes) else str(a).encode()
        out.append(b"$%d\r\n%s\r\n" % (len(a), a))
    return b"".join(out)


class Conn:
    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port), timeout=60)
        self.buf = b""

    def _fill(self):
        d = self.s.recv(1 << 20)
        if not d:
            raise EOFError("server closed")
        self.buf += d

    def _line(self):
        while b"\r\n" not in self.buf:
            self._fill()
        line, self.buf = self.buf.split(b"\r\n", 1)
        return line

    def _n(self, n):
        while len(self.buf) < n + 2:
            self._fill()
        value, self.buf = self.buf[:n], self.buf[n + 2:]
        return value

    def read(self):
        line = self._line()
        kind, rest = line[:1], line[1:]
        if kind in (b"+", b"-"):
            return (kind + rest).decode()
        if kind == b":":
            return int(rest)
        if kind == b"$":
            n = int(rest)
            return None if n < 0 else self._n(n)
        if kind == b"*":
            n = int(rest)
            return None if n < 0 else [self.read() for _ in range(n)]
        raise ValueError(line)

    def pipe(self, cmds):
        self.s.sendall(b"".join(enc(*c) for c in cmds))
        return [self.read() for _ in cmds]

    def cmd(self, *args):
        return self.pipe([args])[0]


def kv_of(text):
    text = text.decode() if isinstance(text, bytes) else text
    return dict(
        line.split(":", 1)
        for line in text.split("\r\n")
        if ":" in line and not line.startswith("#")
    )


def info(conn, field):
    return kv_of(conn.cmd("INFO", "everything")).get(field)


def config_get(conn, name):
    reply = conn.cmd("CONFIG", "GET", name)
    if not isinstance(reply, list) or len(reply) != 2:
        return None
    value = reply[1]
    return value.decode() if isinstance(value, bytes) else value


def check(cond, message):
    print(("ok   " if cond else "FAIL ") + message, flush=True)
    if not cond:
        fails.append(message)


def start_ferro(tag):
    directory = os.path.join(WORK, tag)
    os.makedirs(directory, exist_ok=True)
    log = open(os.path.join(directory, "ferro.log"), "wb")
    proc = subprocess.Popen(
        [FERRO, "--port", str(PORT), "--dir", directory,
         "--enable-debug-command", "yes"],
        stdout=log, stderr=subprocess.STDOUT,
    )
    for _ in range(600):
        try:
            conn = Conn(PORT)
            conn.cmd("PING")
            return proc, conn, directory
        except (OSError, EOFError):
            time.sleep(0.05)
    proc.kill()
    raise SystemExit("FerroKV did not start")


def wait_save(conn, limit=600):
    end = time.time() + limit
    while time.time() < end:
        if info(conn, "rdb_bgsave_in_progress") == "0":
            return True
        time.sleep(0.02)
    return False


def populate(conn):
    """At least two Dbs, each with hashes and sets > 64 KiB (plus small keys)."""
    value = b"v" * BIG_VALUE
    member = b"m" * SET_MEMBER
    cmds = []
    for db in (0, 1):
        cmds.append(("SELECT", db))
        for key in (b"H0", b"H1"):
            for base in range(0, BIG_FIELDS, 500):
                args = ["HSET", key]
                for i in range(base, min(base + 500, BIG_FIELDS)):
                    args += [b"f%06d" % i, value]
                cmds.append(tuple(args))
        for key in (b"S0", b"S1"):
            for base in range(0, SET_MEMBERS, 500):
                cmds.append(tuple(
                    ["SADD", key] + [b"m%06d" % i + member
                                     for i in range(base, min(base + 500, SET_MEMBERS))]))
        for base in range(0, SMALL_KEYS, 500):
            args = ["MSET"]
            for i in range(base, min(base + 500, SMALL_KEYS)):
                args += [b"k%07d" % i, b"val%d" % i]
            cmds.append(tuple(args))
    for i in range(0, len(cmds), 100):
        for reply in conn.pipe(cmds[i:i + 100]):
            if isinstance(reply, str) and reply.startswith("-"):
                raise SystemExit(f"populate error: {reply}")
    conn.cmd("SELECT", 0)


def oracle(dumpdir, pre, tag):
    dump = os.path.join(dumpdir, "dump.rdb")
    result = subprocess.run([CHECK_RDB, dump], capture_output=True)
    check(result.returncode == 0, f"{tag}: valkey-check-rdb accepts the dump")
    if result.returncode != 0:
        return
    vlog = os.path.join(dumpdir, f"valkey-{tag}.log")
    proc = subprocess.Popen(
        [VALKEY, "--port", str(VPORT), "--dir", dumpdir,
         "--dbfilename", "dump.rdb", "--save", "", "--appendonly", "no",
         "--enable-debug-command", "yes", "--logfile", vlog],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        conn = None
        for _ in range(600):
            try:
                conn = Conn(VPORT)
                if conn.cmd("PING") == "+PONG":
                    break
            except (OSError, EOFError, ValueError):
                conn = None
            time.sleep(0.05)
        check(conn is not None, f"{tag}: Valkey 9.x loads the dump")
        if conn is not None:
            got = conn.cmd("DEBUG", "DIGEST")
            check(got == pre,
                  f"{tag}: Valkey DIGEST(dump) == pre-image DIGEST "
                  f"({got!r} vs {pre!r})")
            if got == pre:
                counts["oracle"] += 1
            try:
                conn.cmd("SHUTDOWN", "NOSAVE")
            except EOFError:
                pass
    finally:
        try:
            proc.wait(timeout=20)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def mutations(round_no):
    """Commands pipelined after BGSAVE; each burst touches both Dbs."""
    member = b"m" * SET_MEMBER
    burst = [
        ("HSET", b"H0", b"f%06d" % (round_no * 7), b"changed"),
        ("HDEL", b"H0", b"f%06d" % (round_no * 7 + 1)),
        ("SADD", b"S0", b"new%d" % round_no),
        ("SREM", b"S0", b"m000000" + member),
        ("SET", b"k%07d" % round_no, b"changed"),
        ("DEL", b"k0000001"),
        ("SELECT", 1),
        ("HSET", b"H1", b"nf%d" % round_no, b"nv"),
        ("SADD", b"S1", b"z%d" % round_no),
        ("COPY", b"H1", b"H1copy%d" % round_no),
        ("MOVE", b"H1copy%d" % round_no, 2),
        ("SELECT", 0),
    ]
    return burst


def run():
    proc, conn, directory = start_ferro("main")
    try:
        populate(conn)
        check(config_get(conn, "snapshot-clone-attach") == "yes",
              "clone attach config is present and yes")
        for round_no in range(SAVES):
            burst = [("DEBUG", "DIGEST"), ("BGSAVE",), ("INFO", "everything")]
            burst += mutations(round_no)
            # L6: sample INFO and the digest AFTER the burst, so the check
            # proves the clones stayed open through it and the mutations really
            # changed the dataset (the post-image differs from the pre-image).
            burst += [("INFO", "everything"), ("DEBUG", "DIGEST")]
            replies = conn.pipe(burst)
            info_end = kv_of(replies[-2])
            post = replies[-1]
            pre = replies[0]
            save_reply = replies[1]
            info_at_burst = kv_of(replies[2])
            errs = [(burst[i][0], replies[i]) for i in range(len(burst))
                    if isinstance(replies[i], str) and replies[i].startswith("-")]
            check(save_reply == "+Background saving started",
                  f"save {round_no}: BGSAVE started ({save_reply})")
            clones = info_at_burst.get("snapshot_clones_open", "0")
            check(clones not in ("0", "", None),
                  f"save {round_no}: snapshot_clones_open > 0 during the save ({clones})")
            clones_end = info_end.get("snapshot_clones_open", "0")
            check(clones_end not in ("0", "", None),
                  f"save {round_no}: snapshot_clones_open > 0 after the burst ({clones_end})")
            if clones not in ("0", "", None) and clones_end not in ("0", "", None):
                counts["clone_open"] += 1
            check(post != pre,
                  f"save {round_no}: the burst changed the dataset "
                  f"({pre!r} -> {post!r})")
            check(not errs, f"save {round_no}: no error replies in the burst ({errs})")
            check(wait_save(conn), f"save {round_no}: the save ended")
            status = info(conn, "rdb_last_bgsave_status")
            check(status == "ok", f"save {round_no}: rdb_last_bgsave_status ok ({status})")
            check(info(conn, "snapshot_clones_open") == "0",
                  f"save {round_no}: every clone closed when the save ended")
            oracle(directory, pre, f"save{round_no}")
            counts["saves"] += 1
            counts["mutations"] += len(mutations(round_no))
        # The process must still be alive and able to serve a clean save.
        check(proc.poll() is None, "the server is still running after the saves")
        check(conn.cmd("PING") == "+PONG", "the server answers PING")
    finally:
        try:
            conn.cmd("SHUTDOWN", "NOSAVE")
        except (EOFError, OSError):
            pass
        try:
            proc.wait(timeout=60)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    log_path = os.path.join(directory, "ferro.log")
    log = open(log_path, "rb").read().decode(errors="replace")
    check("panicked" not in log, "no panic in the server log")
    print("COUNTS:", json.dumps(counts), flush=True)
    print("FAILS:", fails, flush=True)
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(run())
