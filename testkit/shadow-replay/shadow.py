#!/usr/bin/env python3
"""Shadow replay gate for ADR-0011 step 1a: run the same deterministic command
stream against two FerroKV binaries (main vs 1a) and compare byte for byte.

Stream: the differential generator's mix (testkit/oracle/differential.py
generate(), filtered to clock/order-independent commands, TTLs rewritten to
3600s) plus hand-written MULTI/EXEC, CLIENT, CONFIG, DEBUG and error blocks.

Compares: per-command replies (canonicalised for order-insensitive commands),
INFO commandstats/errorstats/stats, CLIENT LIST (tot-cmds exact, volatile
fields normalised), and the SYNC-captured propagation stream (exact).

Usage: shadow.py --main-bin BIN --test-bin BIN --out DIR [--seed S] [--count N]
"""
from __future__ import annotations

import argparse
import os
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

# Verbs dropped: wall-clock reads (TIME, TTL family, LASTSAVE, OBJECT IDLETIME),
# random sampling (RANDOMKEY, SPOP, SRANDMEMBER, HRANDFIELD), cursor scans over
# hash order (SCAN, HSCAN, SSCAN), blocking reads, pub/sub state changes,
# connection-killing/reply-suppressing CLIENT modes, memory-size replies, and
# every expiry-setting command (absolute PXAT/EXAT stamps and RDB payload
# expiries are wall clock; expiry paths stay covered by the differential).
DROP_VERBS = {
    b"TIME", b"RANDOMKEY", b"LASTSAVE", b"WAIT", b"WAITAOF",
    b"SPOP", b"SRANDMEMBER", b"HRANDFIELD",
    b"BLPOP", b"BRPOP", b"BLMOVE", b"BRPOPLPUSH", b"BLMPOP",
    b"TTL", b"PTTL", b"EXPIRETIME", b"PEXPIRETIME",
    b"SCAN", b"HSCAN", b"SSCAN",
    b"SUBSCRIBE", b"PSUBSCRIBE", b"UNSUBSCRIBE", b"PUNSUBSCRIBE",
    b"PUBLISH", b"SPUBLISH", b"SSUBSCRIBE", b"SUNSUBSCRIBE",
    b"MEMORY", b"LOLWUT",
    b"SETEX", b"PSETEX", b"MSETEX",
    b"EXPIRE", b"PEXPIRE", b"EXPIREAT", b"PEXPIREAT",
}
# Expiry options that disqualify SET/GETEX (KEEPTTL is expiry-free and stays).
EXPIRY_OPTS = {b"EX", b"PX", b"EXAT", b"PXAT"}
DROP_CLIENT_SUBS = {b"KILL", b"REPLY", b"TRACKING", b"CACHING"}
ORDER_FREE = {b"KEYS", b"HKEYS", b"HVALS", b"HGETALL", b"SMEMBERS", b"SINTER", b"SUNION", b"SDIFF"}

def keep(cmd):
    if not cmd:
        return False
    verb = cmd[0].upper()
    if verb in DROP_VERBS:
        return False
    if verb in (b"SET", b"GETEX") and any(
        isinstance(p, bytes) and p.upper() in EXPIRY_OPTS for p in cmd
    ):
        return False
    if verb == b"OBJECT" and len(cmd) > 1 and cmd[1].upper() == b"IDLETIME":
        return False
    if verb == b"CLIENT" and len(cmd) > 1 and cmd[1].upper() in DROP_CLIENT_SUBS:
        return False
    if verb == b"INFO" and len(cmd) > 1 and cmd[1].upper() == b"SERVER":
        # INFO server carries uptime/start time; the stats section covers counters.
        return False
    if verb == b"INFO" and len(cmd) == 1:
        # Bare INFO includes the volatile server section (truncated form).
        return False
    if verb == b"CLIENT" and len(cmd) > 2 and cmd[1].upper() == b"PAUSE":
        try:
            return int(cmd[2]) == 0
        except ValueError:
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
        [b"CLIENT", b"CACHING", b"YES"],
        [b"CLIENT", b"HELP"], [b"CLIENT", b"UNBLOCK", b"999999"],
        [b"CLIENT", b"PAUSE", b"0"], [b"CLIENT", b"UNPAUSE"],
        [b"CONFIG", b"GET", b"maxmemory"], [b"CONFIG", b"GET", b"hz"],
        [b"CONFIG", b"GET", b"m*"], [b"CONFIG", b"GET", b"no-such-option"],
        [b"CONFIG", b"SET", b"hz", b"11"], [b"CONFIG", b"SET", b"hz", b"10"],
        [b"CONFIG", b"RESETSTAT"],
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
    gen_count = 0
    for _conn, db, cmd, _invalid, _meta in generate(seed, count, now):
        if keep(cmd):
            stream.append((db, cmd))
            gen_count += 1
    for cmd in extra_blocks():
        stream.append((0, cmd))
    return stream


def canon_reply(verb, raw, cmd=None):
    """Canonical form for order- or time-volatile replies; raw bytes otherwise."""
    if cmd == [b"CLIENT", b"ID"] and re.fullmatch(rb":\d+\r\n", raw):
        return b":N\r\n"
    if verb == b"CLIENT":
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
    if verb == b"HGETALL":
        if len(items) % 2:
            return raw
        pairs = sorted(zip(items[::2], items[1::2]))
        flat = [x for pair in pairs for x in pair]
    else:
        flat = sorted(items)
    return b"*%d\r\n" % len(flat) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in flat)


def start_server(binary, port, rundir):
    rundir.mkdir(parents=True, exist_ok=True)
    proc = subprocess.Popen(
        [str(binary), "--port", str(port), "--dir", str(rundir)],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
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


def run_suite(binary, port, rundir, stream, cli_id_fixup=True):
    proc = start_server(binary, port, rundir)
    try:
        tap = SyncTap(port)
        conn = Conn(port)
        # Resolve our own client id for CLIENT INFO.
        own_id = None
        replies = []
        cur_db = 0
        for db, cmd in stream:
            if cmd[:2] == [b"CLIENT", b"INFO"] and cmd[2:] == [b"__SELF__"]:
                if own_id is None:
                    own_id = atom(conn.call([b"CLIENT", b"ID"]))
                cmd = [b"CLIENT", b"INFO", str(own_id).encode()]
            if db != cur_db:
                conn.call([b"SELECT", str(db).encode()])
                cur_db = db
            replies.append((db, cmd, conn.call(cmd)))
        info = {}
        for section in (b"commandstats", b"errorstats", b"stats"):
            mark, val = conn.call([b"INFO", section])
            if mark == b"$":
                info[section.decode()] = val or b""
            else:
                info[section.decode()] = b"".join(
                    v if isinstance(v, bytes) else b"" for _m, v in val
                )
        raw = conn.call([b"CLIENT", b"LIST"])
        if isinstance(raw, bytes):
            client_list = raw
        else:
            mark, val = raw
            if mark == b"$":
                client_list = val or b""
            else:
                client_list = b"".join(
                    v if isinstance(v, bytes) else b"" for _m, v in val
                )
        conn.close()
        time.sleep(0.3)
        propagated = tap.drain()
        tap.close()
        return replies, info, client_list, propagated
    finally:
        proc.kill()
        proc.wait()


US_EQ = re.compile(rb"usec=\d+")
# Absolute expiries in the propagation stream (the server rewrites EX to PXAT
# with now_ms, like Valkey): wall clock, normalised to a placeholder.
ABS_EXPIRY = re.compile(rb"((?:PXAT|EXAT|PEXPIREAT|EXPIREAT)\r\n\$1[0-3]\r\n)\d{10,13}")
US_PER = re.compile(rb"usec_per_call=[\d.]+")
CPU_MS = re.compile(rb"expire_cycle_cpu_milliseconds:\d+")
WS = re.compile(rb"\s+")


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


def compare_run(a, b):
    diffs = []
    ra, ia, ca, pa = a
    rb, ib, cb, pb = b
    if len(ra) != len(rb):
        return [f"reply count {len(ra)} != {len(rb)}"]
    for i, ((dba, ca_, rxa), (dbb, cb_, rxb)) in enumerate(zip(ra, rb)):
        if dba != dbb or ca_ != cb_:
            diffs.append(f"cmd {i}: stream diverged {ca_} != {cb_}")
            continue
        xa = canon_reply(bytes(ca_[0]).upper(), bytes(rxa) if isinstance(rxa, (bytes, bytearray)) else wire_frame(rxa), [bytes(p).upper() if isinstance(p, (bytes, bytearray)) else p for p in ca_])
        xb = canon_reply(bytes(cb_[0]).upper(), bytes(rxb) if isinstance(rxb, (bytes, bytearray)) else wire_frame(rxb), [bytes(p).upper() if isinstance(p, (bytes, bytearray)) else p for p in cb_])
        if xa != xb:
            diffs.append(f"cmd {i} {ca_}: {xa[:120]!r} != {xb[:120]!r}")
    if norm_info_commandstats(bytes(ia["commandstats"])) != norm_info_commandstats(bytes(ib["commandstats"])):
        diffs.append("INFO commandstats differ")
    if norm_info_errorstats(bytes(ia["errorstats"])) != norm_info_errorstats(bytes(ib["errorstats"])):
        diffs.append("INFO errorstats differ")
    if norm_info_stats(bytes(ia["stats"])) != norm_info_stats(bytes(ib["stats"])):
        diffs.append("INFO stats differ")
    na, nb = norm_client_list(bytes(ca)), norm_client_list(bytes(cb))
    if tot_cmds(na) != tot_cmds(nb):
        diffs.append(f"CLIENT LIST tot-cmds differ: {tot_cmds(na)} != {tot_cmds(nb)}")
    if na != nb:
        diffs.append("CLIENT LIST rows differ")
    fa = [ABS_EXPIRY.sub(rb"\1T", wire_frame(f)) if not isinstance(f, bytes) else ABS_EXPIRY.sub(rb"\1T", f) for f in pa]
    fb = [ABS_EXPIRY.sub(rb"\1T", wire_frame(f)) if not isinstance(f, bytes) else ABS_EXPIRY.sub(rb"\1T", f) for f in pb]
    if fa != fb:
        diffs.append(f"propagation stream differs ({len(fa)} vs {len(fb)} frames)")
    return diffs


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
    (out / "main").mkdir(parents=True, exist_ok=True)
    (out / "test").mkdir(parents=True, exist_ok=True)
    stream = build_stream(args.seed, args.count)
    (out / "stream.txt").write_text(f"{len(stream)} commands seed={args.seed}\n")
    with open(out / "commands.txt", "w") as fh:
        for db, cmd in stream:
            fh.write(f"db={db} {' '.join(p.decode(errors='replace') for p in cmd)}\n")
    print(f"stream: {len(stream)} commands", flush=True)
    results = {}
    for tag, binary, port in (("main", args.main_bin, args.main_port),
                              ("test", args.test_bin, args.test_port)):
        replies, info, client_list, propagated = run_suite(
            binary, port, out / tag / "run", stream)
        with open(out / tag / "replies.bin", "wb") as fh:
            for _db, cmd, reply in replies:
                fh.write(b"CMD " + b" ".join(cmd) + b"\n")
                fh.write(wire_frame(reply) if not isinstance(reply, bytes) else reply)
        for section, body in info.items():
            (out / tag / f"info-{section}.txt").write_bytes(bytes(body))
        (out / tag / "client-list.txt").write_bytes(bytes(client_list))
        frames = [wire_frame(f) for f in propagated]
        (out / tag / "sync-stream.bin").write_bytes(b"".join(frames))
        (out / tag / "sync-frames.txt").write_text(f"{len(frames)} frames\n")
        results[tag] = (replies, info, client_list, propagated)
        print(f"{tag}: {len(replies)} replies, {len(frames)} sync frames", flush=True)
    diffs = compare_run(results["main"], results["test"])
    (out / "diff.txt").write_text(
        "IDENTICAL\n" if not diffs else "\n".join(diffs) + "\n")
    print("IDENTICAL" if not diffs else f"{len(diffs)} diffs", flush=True)
    for line in diffs[:20]:
        print(" -", line[:300], flush=True)
    return 1 if diffs else 0


if __name__ == "__main__":
    sys.exit(main())
