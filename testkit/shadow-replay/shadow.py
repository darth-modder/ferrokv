#!/usr/bin/env python3
"""Shadow replay gate for ADR-0011 step 1a: run the same deterministic command
streams against two FerroKV binaries (main vs 1a) and compare byte for byte.

Main stream: the differential generator's mix (testkit/oracle/differential.py
generate()), filtered by an ALLOWLIST of deterministic verbs (M5) plus
hand-written MULTI/EXEC, CLIENT, CONFIG, DEBUG and error blocks.
Compares: per-command replies (canonicalised only for CLIENT LIST/INFO and
KEYS order), INFO commandstats/errorstats/stats, CLIENT LIST (tot-cmds exact,
volatile fields normalised), and the SYNC-captured propagation stream (exact).

Sub-cases (each with its own snapshots):
  A. RESETSTAT: INFO snapshots before/after, so the stats comparison covers
     the pre-reset stream too (H3).
  B. PAUSE (two connections): real CLIENT PAUSE ... WRITE with MULTI/EXEC
     from the first connection. Produces the DECLARED deltas (H2 + M1 dirty
     clear), each listed in the output; everything else must be identical.
  C. AOF: servers started with --appendonly yes --appendfsync always; the
     appendonly.aof bytes are compared, then both servers restart and a GET
     proves recovery. Disk-error *injection* has no command interface, so the
     injected-error EXEC branch is covered white-box (M2 unit test) instead.

Usage: shadow.py --main-bin BIN --test-bin BIN --out DIR [--seed S] [--count N]
"""
from __future__ import annotations

import argparse
import re
import socket
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "oracle"))
from differential import (  # noqa: E402
    Conn,
    atom,
    fixture_commands,
    generate,
    parse,
    wire,
)

# M5: allowlist of deterministic verbs. No expiry-setting/reading verbs (wall
# clock / absolute stamps), no random sampling, no cursor scans over hash
# order, no blocking reads, no pub/sub state changes, no connection-killing or
# reply-suppressing CLIENT modes, no memory-size replies.
ALLOW = {
    b"PING", b"ECHO", b"SET", b"SETBIT", b"GETBIT", b"GET", b"GETSET",
    b"MGET", b"MSET", b"MSETNX", b"SETNX", b"APPEND", b"STRLEN",
    b"GETRANGE", b"SUBSTR", b"SETRANGE", b"INCR", b"DECR", b"INCRBY",
    b"DECRBY", b"INCRBYFLOAT", b"GETDEL", b"DELIFEQ", b"LCS", b"DEL",
    b"UNLINK", b"EXISTS", b"TYPE", b"DBSIZE", b"FLUSHDB", b"FLUSHALL",
    b"RENAME", b"RENAMENX", b"COPY", b"MOVE", b"SWAPDB", b"PERSIST",
    b"KEYS", b"OBJECT", b"DUMP", b"RESTORE", b"CLIENT", b"CONFIG",
    b"INFO", b"COMMAND", b"FUNCTION", b"SADD", b"SREM", b"SISMEMBER",
    b"SMISMEMBER", b"SCARD", b"SMOVE", b"SMEMBERS", b"SINTER",
    b"SINTERCARD", b"SINTERSTORE", b"SUNION", b"SUNIONSTORE", b"SDIFF",
    b"SDIFFSTORE", b"LPUSH", b"RPUSH", b"RPOP", b"LRANGE", b"HSET",
    b"HMSET", b"HSETNX", b"HGET", b"HMGET", b"HDEL", b"HGETDEL", b"HLEN",
    b"HSTRLEN", b"HEXISTS", b"HKEYS", b"HVALS", b"HGETALL", b"HINCRBY",
    b"HINCRBYFLOAT", b"SELECT", b"DEBUG", b"WAIT",
}
DROP_CLIENT_SUBS = {b"KILL", b"REPLY", b"TRACKING", b"CACHING"}
# Only KEYS iterates hash order (single-threaded replay is otherwise ordered).
ORDER_FREE = {b"KEYS"}
# Expiry options disqualify SET/GETEX (absolute stamps / future expiries).
EXPIRY_OPTS = {b"EX", b"PX", b"EXAT", b"PXAT"}
DEBUG_ALLOW = {b"SLEEP", b"DIGEST", b"DIGEST-VALUE", b"OBJECT", b"ENCODING"}


def keep(cmd):
    if not cmd:
        return False
    verb = cmd[0].upper()
    if verb not in ALLOW:
        return False
    if verb in (b"SET", b"GETEX") and any(
        isinstance(p, bytes) and p.upper() in EXPIRY_OPTS for p in cmd
    ):
        return False
    if verb == b"OBJECT" and len(cmd) > 1 and cmd[1].upper() == b"IDLETIME":
        return False
    if verb == b"DEBUG" and (len(cmd) < 2 or cmd[1].upper() not in DEBUG_ALLOW):
        return False
    # M5: RESTORE is deterministic only with TTL 0 and without
    # ABSTTL/IDLETIME/FREQ (absolute stamps / lazy policies).
    if verb == b"RESTORE":
        upper = [p.upper() if isinstance(p, bytes) else p for p in cmd]
        if any(o in upper for o in (b"ABSTTL", b"IDLETIME", b"FREQ")):
            return False
        try:
            if int(cmd[2]) != 0:
                return False
        except (ValueError, IndexError):
            return False
    # M5: CONFIG GET only reads; CONFIG SET is limited to options with no
    # observable replay effect (hz timing source, keyspace notifications,
    # lazyfree policy). Anything else could silently diverge the two sides.
    if verb == b"CONFIG" and len(cmd) > 1 and cmd[1].upper() == b"SET":
        opt = cmd[2].lower() if len(cmd) > 2 and isinstance(cmd[2], bytes) else None
        if len(cmd) != 4 or opt not in (
            b"hz", b"notify-keyspace-events", b"lazyfree-lazy-expire",
        ):
            return False
    # M5: FUNCTION LIST/FLUSH only; LOAD/DELETE/RESTORE change script state.
    if verb == b"FUNCTION" and (
        len(cmd) < 2 or cmd[1].upper() not in (b"LIST", b"FLUSH")
    ):
        return False
    if verb == b"CLIENT" and len(cmd) > 1 and cmd[1].upper() in DROP_CLIENT_SUBS:
        return False
    if verb == b"CLIENT" and len(cmd) > 2 and cmd[1].upper() == b"PAUSE":
        try:
            return int(cmd[2]) == 0
        except ValueError:
            return False
    if verb == b"INFO" and len(cmd) > 1 and cmd[1].upper() == b"SERVER":
        # INFO server carries uptime/start time; stats covers counters.
        return False
    if verb == b"INFO" and len(cmd) == 1:
        # Bare INFO includes the volatile server section (truncated form).
        return False
    if verb == b"INFO" and len(cmd) > 1 and cmd[1].upper() == b"STATS":
        # L-4: INFO stats carries timing-derived fields; compared raw in the
        # stream it can flake (the snapshot path normalises it instead).
        return False
    return True


def extra_blocks():
    return [
        [b"MULTI"], [b"SET", b"m1", b"v"], [b"HSET", b"mh", b"f", b"v"],
        [b"SADD", b"ms", b"m"], [b"EXEC"],
        [b"MULTI"], [b"SET", b"m2", b"v"], [b"INCR", b"m2"], [b"EXEC"],
        [b"MULTI"], [b"BOGUSCMD"], [b"EXEC"],
        [b"EXEC"], [b"DISCARD"], [b"MULTI"], [b"MULTI"],
        [b"DISCARD"],
        [b"CLIENT", b"SETNAME", b"shadow"], [b"CLIENT", b"GETNAME"],
        [b"CLIENT", b"ID"], [b"CLIENT", b"LIST"], [b"CLIENT", b"INFO", b"__SELF__"],
        [b"CLIENT", b"GETREDIR"], [b"CLIENT", b"TRACKINGINFO"],
        [b"CLIENT", b"NO-TOUCH", b"ON"], [b"CLIENT", b"NO-TOUCH", b"OFF"],
        [b"CLIENT", b"SETINFO", b"lib-name", b"shadow"],
        [b"CLIENT", b"HELP"], [b"CLIENT", b"UNBLOCK", b"999999"],
        [b"CLIENT", b"PAUSE", b"0"], [b"CLIENT", b"UNPAUSE"],
        [b"CONFIG", b"GET", b"maxmemory"], [b"CONFIG", b"GET", b"hz"],
        [b"CONFIG", b"GET", b"m*"], [b"CONFIG", b"GET", b"no-such-option"],
        [b"CONFIG", b"SET", b"hz", b"11"], [b"CONFIG", b"SET", b"hz", b"10"],
        [b"DEBUG", b"SLEEP", b"0"], [b"DEBUG", b"DIGEST"],
        [b"FOO"], [b"CLIENT", b"BOGUS"], [b"GET", b"a", b"b"],
        [b"SET", b"onlykey"], [b"INCR", b"m1"], [b"LPOP", b"m1"],
        [b"SELECT", b"99"], [b"SELECT", b"-1"], [b"SELECT", b"x"],
        [b"GETRANGE", b"m1", b"notanum", b"1"], [b"EVAL", b"return 1", b"0"],
        [b"EVALSHA", b"abc", b"0"], [b"SCRIPT", b"FLUSH"],
        [b"CLUSTER", b"INFO"], [b"WAIT", b"0", b"0"],
    ]


def build_stream(seed, count):
    now = int(time.time() * 1000)
    stream = []
    for setup in fixture_commands():
        stream.append((0, setup))
    for _conn, db, cmd, _invalid, _meta in generate(seed, count, now):
        if keep(cmd):
            stream.append((db, cmd))
    for cmd in extra_blocks():
        stream.append((0, cmd))
    return stream


def canon_reply(verb, raw, cmd=None):
    """Canonical form only for CLIENT LIST/INFO and KEYS; raw otherwise (M4)."""
    if verb == b"CLIENT" and cmd is not None and len(cmd) > 1 and cmd[1] in (b"LIST", b"INFO"):
        try:
            (mark, val), _ = parse(raw)
        except (EOFError, ValueError):
            return raw
        if mark == b"$" and isinstance(val, bytes):
            rows = norm_client_list(val)
            joined = b"\n".join(rows)
            return b"$%d\r\n%s\r\n" % (len(joined), joined)
        return raw
    if verb not in ORDER_FREE:
        return raw
    try:
        (mark, val), _ = parse(raw)
    except (EOFError, ValueError):
        return raw
    if mark != b"*" or not isinstance(val, list):
        return raw
    items = []
    for item in val:
        if item[0] != b"$" or not isinstance(item[1], bytes):
            return raw
        items.append(item[1])
    flat = sorted(items)
    return b"*%d\r\n" % len(flat) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in flat)


def start_server(binary, port, rundir, extra=()):
    rundir = Path(rundir)
    rundir.mkdir(parents=True, exist_ok=True)
    proc = subprocess.Popen(
        [str(binary), "--port", str(port), "--dir", str(rundir), *extra],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        start_new_session=True,
    )
    deadline = time.time() + 30
    while time.time() < deadline:
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=2)
            s.sendall(b"*1\r\n$4\r\nPING\r\n")
            if s.recv(64).startswith(b"+"):
                s.close()
                return proc
            s.close()
        except OSError:
            time.sleep(0.2)
    proc.kill()
    raise RuntimeError(f"server {binary} did not come up on {port}")


class SyncTap:
    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.sock.sendall(wire([b"SYNC"]))
        f = self.sock.makefile("rb")
        head = f.readline()
        if head != b"$0\r\n":
            raise RuntimeError(f"SYNC preamble: {head!r}")
        self.buf = bytearray()

    def drain(self):
        self.sock.settimeout(0.5)
        frames = []
        try:
            while True:
                data = self.sock.recv(262144)
                if not data:
                    break
                self.buf.extend(data)
                while True:
                    try:
                        val, end = parse(self.buf)
                        del self.buf[:end]
                        frames.append(val)
                    except EOFError:
                        break
        except socket.timeout:
            pass
        return frames

    def close(self):
        self.sock.close()


def snapshot_info(conn):
    out = {}
    for section in (b"commandstats", b"errorstats", b"stats"):
        mark, val = conn.call([b"INFO", section])
        if mark == b"$":
            out[section.decode()] = val or b""
        else:
            out[section.decode()] = b"".join(
                v if isinstance(v, bytes) else b"" for _m, v in val
            )
    return out


def snapshot_list(conn):
    raw = conn.call([b"CLIENT", b"LIST"])
    if isinstance(raw, bytes):
        return raw
    mark, val = raw
    if mark == b"$":
        return val or b""
    return b"".join(v if isinstance(v, bytes) else b"" for _m, v in val)


US_EQ = re.compile(rb"usec=\d+")
US_PER = re.compile(rb"usec_per_call=[\d.]+")
CPU_MS = re.compile(rb"expire_cycle_cpu_milliseconds:\d+")


def norm_info_commandstats(raw):
    lines = [US_PER.sub(b"usec_per_call=X", US_EQ.sub(b"usec=N", ln)) for ln in raw.split(b"\n")]
    return sorted(ln for ln in lines if ln.strip() and not ln.startswith(b"#"))


def norm_info_errorstats(raw):
    return sorted(ln for ln in raw.split(b"\n") if ln.strip() and not ln.startswith(b"#"))


def norm_info_stats(raw):
    lines = [CPU_MS.sub(b"expire_cycle_cpu_milliseconds:N", ln) for ln in raw.split(b"\n")]
    return sorted(ln for ln in lines if ln.strip() and not ln.startswith(b"#"))


def norm_client_list(raw):
    rows = []
    for line in raw.split(b"\n"):
        line = line.strip()
        if not line.startswith(b"id="):
            continue
        line = re.sub(rb"\bid=\S+", b"id=N", line)
        line = re.sub(rb"\baddr=\S+", b"addr=A", line)
        line = re.sub(rb"\bladdr=\S+", b"laddr=L", line)
        line = re.sub(rb"\bfd=\d+", b"fd=F", line)
        line = re.sub(rb"\bage=\d+", b"age=G", line)
        line = re.sub(rb"\bidle=\d+", b"idle=I", line)
        rows.append(line)
    return sorted(rows)


def tot_cmds(rows):
    return sorted(re.search(rb"tot-cmds=(\d+)", r).group(1) for r in rows)


def wire_frame(parsed):
    """Re-serialise a parsed frame for comparison."""
    mark, val = parsed
    if mark in (b"+", b"-"):
        return mark + val + b"\r\n"
    if mark == b":":
        return b":%d\r\n" % val
    if mark == b"$":
        return b"$-1\r\n" if val is None else b"$%d\r\n%s\r\n" % (len(val), val)
    if mark == b"*":
        if val is None:
            return b"*-1\r\n"
        return b"*%d\r\n" % len(val) + b"".join(wire_frame(i) for i in val)
    raise ValueError(mark)


def run_stream(conn, stream):
    """Run (db, cmd) pairs on one connection; CLIENT INFO __SELF__ resolves."""
    replies = []
    cur_db = 0
    own_id = None
    for db, cmd in stream:
        if cmd[:2] == [b"CLIENT", b"INFO"] and cmd[2:] == [b"__SELF__"]:
            if own_id is None:
                own_id = atom(conn.call([b"CLIENT", b"ID"]))
            cmd = [b"CLIENT", b"INFO", str(own_id).encode()]
        if db != cur_db:
            conn.call([b"SELECT", str(db).encode()])
            cur_db = db
        replies.append((db, cmd, conn.call(cmd)))
    return replies


def save_run(outdir, replies, client_list, propagated):
    outdir = Path(outdir)
    outdir.mkdir(parents=True, exist_ok=True)
    with open(outdir / "replies.bin", "wb") as fh:
        for _db, cmd, reply in replies:
            fh.write(b"CMD " + b" ".join(cmd) + b"\n")
            fh.write(wire_frame(reply))
    (outdir / "client-list.txt").write_bytes(bytes(client_list))
    frames = [wire_frame(f) for f in propagated]
    (outdir / "sync-stream.bin").write_bytes(b"".join(frames))
    (outdir / "sync-frames.txt").write_text(f"{len(frames)} frames\n")


def run_main_case(binary, port, rundir, stream, outdir):
    proc = start_server(binary, port, rundir)
    try:
        tap = SyncTap(port)
        conn = Conn(port)
        info_before = snapshot_info(conn)
        replies = run_stream(conn, stream)
        info_after = snapshot_info(conn)
        client_list = snapshot_list(conn)
        conn.close()
        time.sleep(0.3)
        propagated = tap.drain()
        tap.close()
        save_run(outdir, replies, client_list, propagated)
        for tag, body in (("before", info_before), ("after", info_after)):
            for section, text in body.items():
                (Path(outdir) / f"info-{tag}-{section}.txt").write_bytes(bytes(text))
        return (replies, info_before, info_after, client_list, propagated)
    finally:
        proc.kill()
        proc.wait()


def read_timeout(conn, secs=2.0):
    conn.sock.settimeout(secs)
    try:
        while True:
            try:
                value, end = parse(conn.buf)
                del conn.buf[:end]
                return value
            except EOFError:
                data = conn.sock.recv(262144)
                if not data:
                    raise ConnectionError("peer closed")
                conn.buf.extend(data)
    except socket.timeout:
        return None
    finally:
        conn.sock.settimeout(10)


def run_pause_case(binary, port, rundir, outdir):
    """Two-connection CLIENT PAUSE choreography.

    Steps are (tag, cmd, kind, reply) with kind "immediate" or "postponed";
    postponed steps carry the reply that arrived after UNPAUSE. The H2
    subcommand loops run first, then the M1 dirty-transaction case, then the
    H-2 watch-dirty (dirty_cas) case.
    """
    proc = start_server(binary, port, rundir)
    try:
        c1 = Conn(port)
        c2 = Conn(port)
        steps = []

        def try_exec():
            c1.sock.sendall(wire([b"EXEC"]))
            r = read_timeout(c1, 2.0)
            if r is None:  # postponed: unpause, then the EXEC result arrives
                c2.call([b"CLIENT", b"UNPAUSE"])
                return ("postponed", read_timeout(c1, 5.0))
            c2.call([b"CLIENT", b"UNPAUSE"])
            return ("immediate", r)

        # H2: FUNCTION write subcommands inside MULTI under PAUSE WRITE.
        for sub in ([b"FUNCTION", b"FLUSH"],
                    [b"FUNCTION", b"LOAD", b"code"],
                    [b"FUNCTION", b"DELETE", b"lib"],
                    [b"FUNCTION", b"RESTORE", b"dump"]):
            c1.call([b"MULTI"])
            c1.call(sub)
            c2.call([b"CLIENT", b"PAUSE", b"5000", b"WRITE"])
            kind, reply = try_exec()
            steps.append(("pause-h2", sub, kind, reply))
        # M1 delta #2: queue-time error clears the flags; EXEC fails fast.
        c1.call([b"MULTI"])
        c1.call([b"SET", b"pk", b"v"])
        c1.call([b"BOGUSCMD"])
        c2.call([b"CLIENT", b"PAUSE", b"5000", b"WRITE"])
        kind, reply = try_exec()
        steps.append(("pause-m1", [b"EXEC"], kind, reply))
        # H-2 delta #2 (dirty_cas): a CAS-dirty transaction drops the queued
        # write, so EXEC is not postponed by it (null array immediately);
        # main accumulates the WRITE and postpones.
        c1.call([b"WATCH", b"pk2"])
        c2.call([b"SET", b"pk2", b"v"])
        c1.call([b"MULTI"])
        c1.call([b"SET", b"x", b"v"])
        c2.call([b"CLIENT", b"PAUSE", b"5000", b"WRITE"])
        kind, reply = try_exec()
        steps.append(("pause-watch-dirty", [b"EXEC"], kind, reply))
        c1.close()
        c2.close()
        Path(outdir).mkdir(parents=True, exist_ok=True)
        with open(Path(outdir) / "pause-transcript.txt", "w") as fh:
            for tag, cmd, kind, reply in steps:
                fh.write(f"{tag} {b' '.join(cmd).decode(errors='replace')} "
                         f"[{kind}] => {reply!r}\n")
        return steps
    finally:
        proc.kill()
        proc.wait()


def run_resetstat_case(binary, port, rundir, outdir):
    proc = start_server(binary, port, rundir)
    try:
        conn = Conn(port)
        snaps = {}
        snaps["initial"] = snapshot_info(conn)
        conn.call([b"SET", b"rk", b"v"])
        conn.call([b"GET", b"rk"])
        conn.call([b"BOGUS"])
        snaps["pre-reset"] = snapshot_info(conn)
        conn.call([b"CONFIG", b"RESETSTAT"])
        snaps["post-reset"] = snapshot_info(conn)
        conn.call([b"PING"])
        snaps["final"] = snapshot_info(conn)
        conn.close()
        outdir = Path(outdir)
        outdir.mkdir(parents=True, exist_ok=True)
        for tag, body in snaps.items():
            for section, text in body.items():
                (outdir / f"info-{tag}-{section}.txt").write_bytes(bytes(text))
        return snaps
    finally:
        proc.kill()
        proc.wait()


def run_aof_case(binary, port, rundir, outdir):
    rundir = Path(rundir)
    proc = start_server(binary, port, rundir,
                        extra=(b"--appendonly", b"yes", b"--appendfsync", b"always"))
    try:
        conn = Conn(port)
        stream = [(0, cmd) for cmd in (
            [b"SET", b"ak", b"v"], [b"HSET", b"ah", b"f", b"v"],
            [b"MULTI"], [b"SET", b"am", b"1"], [b"EXEC"],
        )]
        replies = run_stream(conn, stream)
        conn.close()
        time.sleep(0.5)
        aofs = sorted(rundir.rglob("appendonly.aof*"))
        assert aofs, f"no AOF file under {rundir}"
        blob = b"".join(p.read_bytes() for p in aofs if p.is_file())
        outdir = Path(outdir)
        outdir.mkdir(parents=True, exist_ok=True)
        (outdir / "aof.bin").write_bytes(blob)
        (outdir / "replies.bin").write_bytes(b"".join(wire_frame(r) for _, _, r in replies))
    finally:
        proc.kill()
        proc.wait()
    # Restart on the same dir: recovery must replay the AOF identically.
    proc = start_server(binary, port, rundir,
                        extra=(b"--appendonly", b"yes", b"--appendfsync", b"always"))
    try:
        conn = Conn(port)
        got = conn.call([b"GET", b"ak"])
        gotm = conn.call([b"GET", b"am"])
        goth = conn.call([b"HGETALL", b"ah"])
        conn.close()
        (outdir / "after-restart.txt").write_text(f"{got!r} {gotm!r} {goth!r}\n")
        return blob, (got, gotm, goth)
    finally:
        proc.kill()
        proc.wait()


DELTAS_DECLARED = [
    "delta-1 (H2): MULTI + FUNCTION write subcommand (FLUSH/LOAD/DELETE/RESTORE) + EXEC under CLIENT PAUSE WRITE is postponed; main runs it immediately.",
    "delta-2 (M1): MULTI + write + queue-time error + EXEC under CLIENT PAUSE WRITE fails fast with EXECABORT; main postpones on the uncleared flags.",
    "delta-2 (H-2): MULTI + write queued while CAS-dirty (WATCH touched) + EXEC under CLIENT PAUSE WRITE runs immediately with a null array; main postpones on the accumulated WRITE.",
]


def compare_replies(a, b):
    diffs = []
    if len(a) != len(b):
        return [f"reply count {len(a)} != {len(b)}"]
    for i, ((dba, ca, rxa), (dbb, cb, rxb)) in enumerate(zip(a, b)):
        if dba != dbb or ca != cb:
            diffs.append(f"cmd {i}: stream diverged {ca} != {cb}")
            continue
        xa = canon_reply(bytes(ca[0]).upper(), wire_frame(rxa), list(ca))
        xb = canon_reply(bytes(cb[0]).upper(), wire_frame(rxb), list(cb))
        if xa != xb:
            diffs.append(f"cmd {i} {ca}: {xa[:160]!r} != {xb[:160]!r}")
    return diffs


def compare_info(a, b):
    diffs = []
    for section, norm in (("commandstats", norm_info_commandstats),
                          ("errorstats", norm_info_errorstats),
                          ("stats", norm_info_stats)):
        if norm(bytes(a[section])) != norm(bytes(b[section])):
            diffs.append(f"INFO {section} differ")
    return diffs


def compare_list(a, b):
    na, nb = norm_client_list(bytes(a)), norm_client_list(bytes(b))
    diffs = []
    if tot_cmds(na) != tot_cmds(nb):
        diffs.append(f"CLIENT LIST tot-cmds differ: {tot_cmds(na)} != {tot_cmds(nb)}")
    if na != nb:
        diffs.append("CLIENT LIST rows differ")
    return diffs


def compare_pause(a_steps, b_steps):
    """Pause transcripts: kinds may differ only as the declared deltas.

    a_steps = main, b_steps = test. Returns (diffs, delta_records).
    Expected: H2 steps main=immediate/test=postponed; M1 and watch-dirty
    steps main=postponed/test=immediate. Anything else is unexpected.
    """
    diffs, records = [], []
    if len(a_steps) != len(b_steps):
        return [f"pause transcript length {len(a_steps)} != {len(b_steps)}"], records
    for i, ((ta, ca, ka, ra), (tb, cb, kb, rb)) in enumerate(zip(a_steps, b_steps)):
        if ta != tb or ca != cb:
            diffs.append(f"pause step {i}: choreography diverged")
            continue
        xa = wire_frame(ra) if not isinstance(ra, bytes) else ra
        xb = wire_frame(rb) if not isinstance(rb, bytes) else rb
        if ka == kb:
            if xa != xb:
                diffs.append(f"pause step {i} {ta} {ca}: {xa[:160]!r} != {xb[:160]!r}")
            continue
        want = ("postponed", "immediate") if ta in ("pause-m1", "pause-watch-dirty") else ("immediate", "postponed")
        if (ka, kb) != want:
            diffs.append(f"pause step {i} {ta}: unexpected kinds {ka} vs {kb}")
            continue
        if ta == "pause-h2":
            delta = "delta-1 (H2)"
        elif ta == "pause-m1":
            delta = "delta-2 (M1)"
        else:
            delta = "delta-2 (H-2 dirty_cas)"
        records.append(f"{delta} at pause step {i} {ta} {ca}: main[{ka}]={xa[:120]!r} test[{kb}]={xb[:120]!r}")
        if rb is None or (kb == "postponed" and rb is None):
            diffs.append(f"pause step {i} {ta}: missing test reply after unpause")
        elif xa != xb:
            diffs.append(f"pause step {i} {ta}: delta replies differ: {xa[:160]!r} != {xb[:160]!r}")
    return diffs, records


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--main-bin", required=True)
    ap.add_argument("--test-bin", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--seed", type=int, default=20261031)
    ap.add_argument("--count", type=int, default=9500)
    ap.add_argument("--main-port", type=int, default=7791)
    ap.add_argument("--test-port", type=int, default=7792)
    args = ap.parse_args()

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    stream = build_stream(args.seed, args.count)
    (out / "stream-info.txt").write_text(f"{len(stream)} commands seed={args.seed}\n")
    with open(out / "commands.txt", "w") as fh:
        for db, cmd in stream:
            fh.write(f"db={db} {' '.join(p.decode(errors='replace') for p in cmd)}\n")
    print(f"stream: {len(stream)} commands", flush=True)
    results = {}
    for tag, binary, port in (("main", args.main_bin, args.main_port),
                              ("test", args.test_bin, args.test_port)):
        base = out / tag
        replies, ib, ia, cl, prop = run_main_case(
            binary, port, base / "run-main", stream, base / "case-main")
        save_run(base / "case-main", replies, cl, prop)
        pause_steps = run_pause_case(binary, port + 10, base / "run-pause", base / "case-pause")
        reset_snaps = run_resetstat_case(binary, port + 20, base / "run-reset", base / "case-reset")
        aof_blob, aof_restart = run_aof_case(binary, port + 30, base / "run-aof", base / "case-aof")
        results[tag] = {
            "replies": replies, "info_before": ib, "info_after": ia,
            "list": cl, "prop": prop, "pause": pause_steps,
            "reset": reset_snaps, "aof": aof_blob, "aof_restart": aof_restart,
        }
        print(f"{tag}: {len(replies)} replies, {len(prop)} sync frames, "
              f"{len(pause_steps)} pause steps, aof {len(aof_blob)} bytes", flush=True)

    m, t = results["main"], results["test"]
    diffs = []
    diffs += ["main: " + d for d in compare_replies(m["replies"], t["replies"])]
    diffs += ["main-before: " + d for d in compare_info(m["info_before"], t["info_before"])]
    diffs += ["main-after: " + d for d in compare_info(m["info_after"], t["info_after"])]
    diffs += ["main-list: " + d for d in compare_list(m["list"], t["list"])]
    fa = [wire_frame(f) for f in m["prop"]]
    fb = [wire_frame(f) for f in t["prop"]]
    if fa != fb:
        diffs.append(f"propagation stream differs ({len(fa)} vs {len(fb)} frames)")
    for tag in ("initial", "pre-reset", "post-reset", "final"):
        dd = compare_info(
            {s: m["reset"][tag][s] for s in ("commandstats", "errorstats", "stats")},
            {s: t["reset"][tag][s] for s in ("commandstats", "errorstats", "stats")},
        )
        diffs += [f"reset-{tag}: " + d for d in dd]
    pause_diffs, records = compare_pause(m["pause"], t["pause"])
    diffs += ["pause: " + d for d in pause_diffs]
    if m["aof"] != t["aof"]:
        diffs.append(f"AOF bytes differ ({len(m['aof'])} vs {len(t['aof'])})")
    if m["aof_restart"] != t["aof_restart"]:
        diffs.append(f"AOF restart reads differ: {m['aof_restart']!r} != {t['aof_restart']!r}")
    with open(out / "diff.txt", "w") as fh:
        fh.write("DECLARED DELTAS (allowed):\n")
        for line in DELTAS_DECLARED:
            fh.write(f"- {line}\n")
        fh.write("OBSERVED DELTA INSTANCES:\n")
        for line in records:
            fh.write(f"- {line}\n")
        if diffs:
            fh.write("UNEXPECTED DIFFS:\n")
            for line in diffs:
                fh.write(f"- {line}\n")
        else:
            fh.write("NO UNEXPECTED DIFFS\n")
    print("DECLARED DELTAS:", flush=True)
    for line in DELTAS_DECLARED:
        print(f" - {line}", flush=True)
    print("OBSERVED:", flush=True)
    for line in records:
        print(f" - {line[:220]}", flush=True)
    if diffs:
        print(f"{len(diffs)} UNEXPECTED diffs:", flush=True)
        for line in diffs[:20]:
            print(f" - {line[:300]}", flush=True)
        return 1
    print("NO UNEXPECTED DIFFS", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
