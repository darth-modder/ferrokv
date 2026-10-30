#!/usr/bin/env python3
"""Independent RESP2 differential oracle for the P0 command surface."""
from __future__ import annotations

import argparse
from collections import Counter
import fnmatch
import gzip
import hashlib
import json
import os
from pathlib import Path
import random
import re
import socket
import time


SPEC_PATH = Path(__file__).with_name("SPEC.md")
GENERATOR_HASH = hashlib.sha256(Path(__file__).read_bytes() + SPEC_PATH.read_bytes()).hexdigest()
REFERENCE = Path(__file__).resolve().parents[3] / "reference/valkey-9.1.2/src/commands"


def surface_names():
    return re.findall(r"^\| `([^`]+)` \|", SPEC_PATH.read_text(), re.MULTILINE)


def render_node(node):
    """Render syntax, including tokens on oneof parents."""
    kind = node["type"]
    token = node.get("token", "")
    if kind == "oneof":
        body = "{" + " | ".join(render_node(c) for c in node["arguments"]) + "}"
    elif kind == "block":
        body = "(" + " ".join(render_node(c) for c in node["arguments"]) + ")"
    elif kind == "pure-token":
        body = ""
    else:
        body = "<" + node["name"] + ":" + kind + ">"
    result = " ".join(x for x in (token, body) if x)
    if node.get("multiple"):
        result += " ..."
    if node.get("optional"):
        result = "[" + result + "]"
    return result


def json_grammar():
    grammar = {}
    for path in sorted(REFERENCE.glob("*.json")):
        data = json.loads(path.read_text())
        for name, entry in data.items():
            full = " ".join((entry.get("container", ""), name)).strip().upper()
            grammar[full] = entry
    return grammar


def grammar_nodes(entry):
    nodes = {}
    def visit(node, path):
        ident = path + "/" + node["name"]
        nodes[ident] = node
        if node.get("token"):
            nodes[ident + "/token:" + node["token"].upper()] = node
        for i, child in enumerate(node.get("arguments", [])):
            visit(child, ident + "/" + str(i))
    for i, node in enumerate(entry.get("arguments", [])):
        visit(node, str(i))
    return nodes


def test_renderer():
    for name, entry in json_grammar().items():
        source = {n["token"] for n in grammar_nodes(entry).values() if n.get("token")}
        rendered = " ".join(render_node(n) for n in entry.get("arguments", []))
        for token in source:
            if token not in rendered:
                raise AssertionError((name, token))
    client = json_grammar()["CLIENT LIST"]
    rendered = " ".join(render_node(n) for n in client["arguments"])
    assert all(x in rendered for x in ("TYPE", "SKIPME", "NOT-TYPE"))


def wire(args):
    return b"*" + str(len(args)).encode() + b"\r\n" + b"".join(
        b"$" + str(len(a)).encode() + b"\r\n" + a + b"\r\n" for a in args)


def parse(buf, pos=0):
    if pos >= len(buf):
        raise EOFError
    mark = bytes(buf[pos:pos + 1])
    end = buf.find(b"\r\n", pos)
    if end < 0:
        raise EOFError
    head = bytes(buf[pos + 1:end])
    p = end + 2
    if mark in (b"+", b"-", b":"):
        return (mark, int(head) if mark == b":" else head), p
    if mark == b"$":
        n = int(head)
        if n == -1:
            return (mark, None), p
        if n < 0 or n > 128 * 1024 * 1024:
            raise ValueError("invalid bulk length")
        if p + n + 2 > len(buf):
            raise EOFError
        if buf[p + n:p + n + 2] != b"\r\n":
            raise ValueError("bulk terminator")
        return (mark, bytes(buf[p:p + n])), p + n + 2
    if mark == b"*":
        n = int(head)
        if n == -1:
            return (mark, None), p
        if n < 0 or n > 100000:
            raise ValueError("invalid array length")
        out = []
        for _ in range(n):
            item, p = parse(buf, p)
            out.append(item)
        return (mark, out), p
    raise ValueError("invalid RESP type " + repr(mark))


class Conn:
    def __init__(self, port, db=0):
        self.sock = socket.create_connection(("127.0.0.1", port), 5)
        self.sock.settimeout(10)
        self.buf = bytearray()
        self.db = db
        if db:
            self.call([b"SELECT", str(db).encode()])

    def read(self):
        while True:
            try:
                value, end = parse(self.buf)
                del self.buf[:end]
                return value
            except EOFError:
                data = self.sock.recv(262144)
                if not data:
                    raise ConnectionError("peer closed")
                self.buf.extend(data)

    def batch(self, commands):
        start = time.time_ns() // 1_000_000
        self.sock.sendall(b"".join(wire(c) for c in commands))
        replies = []
        self.last_times = []
        for _ in commands:
            replies.append(self.read())
            self.last_times.append((start, time.time_ns() // 1_000_000))
        return replies

    def call(self, args):
        return self.batch([args])[0]

    def close(self):
        self.sock.close()


def atom(reply):
    return reply[1]


def keys(conn, pattern=b"*"):
    r = conn.call([b"KEYS", pattern])
    if r[0] != b"*" or r[1] is None or any(x[0] != b"$" for x in r[1]):
        raise ValueError("malformed KEYS")
    a = [atom(x) for x in r[1]]
    if len(a) != len(set(a)):
        raise ValueError("duplicate KEYS result")
    return set(a)


def scan_all(conn, options=()):
    cursor, seen, out = b"0", set(), set()
    for _ in range(10000):
        r = conn.call([b"SCAN", cursor, *options])
        next_cursor, values = scan_page(conn, r, options)
        out.update(values)
        cursor = next_cursor
        if cursor == b"0":
            return out
        if cursor in seen:
            raise ValueError("SCAN cursor cycle")
        seen.add(cursor)
    raise ValueError("SCAN never ended")


def scan_page(conn, reply, options=()):
    if reply[0] != b"*" or reply[1] is None or len(reply[1]) != 2:
        raise ValueError("malformed SCAN response")
    cursor, page = reply[1]
    if cursor[0] not in (b"$", b"+") or cursor[1] is None or not cursor[1].isdigit():
        raise ValueError("malformed SCAN cursor")
    if page[0] != b"*" or page[1] is None or any(item[0] != b"$" or item[1] is None for item in page[1]):
        raise ValueError("malformed SCAN page")
    values = [atom(item) for item in page[1]]
    if len(values) != len(set(values)):
        raise ValueError("duplicate SCAN page key")
    universe = keys(conn)
    if not set(values) <= universe:
        raise ValueError("SCAN returned absent key")
    upper = [part.upper() for part in options]
    if b"MATCH" in upper:
        pat = options[upper.index(b"MATCH") + 1].decode("latin1")
        if any(not fnmatch.fnmatchcase(value.decode("latin1"), pat) for value in values):
            raise ValueError("SCAN MATCH violation")
    if b"TYPE" in upper:
        expected = options[upper.index(b"TYPE") + 1].lower()
        if any(atom(conn.call([b"TYPE", value])) != expected for value in values):
            raise ValueError("SCAN TYPE violation")
    return cursor[1], values


def hscan_all(conn, args):
    """All field/value pairs of a hash, following HSCAN cursors to 0 (like
    scan_all). Returns the set of pairs; duplicates across pages collapse."""
    key = args[0]
    cursor = args[1] if len(args) > 1 else b"0"
    opts = args[2:]
    seen, out = set(), set()
    for _ in range(10000):
        r = conn.call([b"HSCAN", key, cursor, *opts])
        if r[0] != b"*" or r[1] is None or len(r[1]) != 2:
            raise ValueError("malformed HSCAN response")
        cur, page = r[1]
        # Like scan_all: the cursor is a bulk (or simple) string. An integer
        # cursor is malformed, so a cursor-type regression stays a bucket.
        if cur[0] not in (b"$", b"+") or cur[1] is None or not cur[1].isdigit():
            raise ValueError("malformed HSCAN cursor")
        c = int(cur[1])
        if page[0] != b"*" or page[1] is None or len(page[1]) % 2:
            raise ValueError("malformed HSCAN page")
        for i in range(0, len(page[1]), 2):
            f, v = page[1][i], page[1][i + 1]
            if f[0] != b"$" or f[1] is None or v[0] != b"$" or v[1] is None:
                raise ValueError("malformed HSCAN pair")
            out.add((atom(f), atom(v)))
        if c == 0:
            return out
        cursor = str(c).encode()
        if cursor in seen:
            raise ValueError("HSCAN cursor cycle")
        seen.add(cursor)
    raise ValueError("HSCAN never ended")


def sscan_all(conn, args):
    """All members of a set, following SSCAN cursors to 0 (like hscan_all).
    Returns the set of members; duplicates across pages collapse."""
    key = args[0]
    cursor = args[1] if len(args) > 1 else b"0"
    opts = args[2:]
    seen, out = set(), set()
    for _ in range(10000):
        r = conn.call([b"SSCAN", key, cursor, *opts])
        if r[0] != b"*" or r[1] is None or len(r[1]) != 2:
            raise ValueError("malformed SSCAN response")
        cur, page = r[1]
        if cur[0] not in (b"$", b"+") or cur[1] is None or not cur[1].isdigit():
            raise ValueError("malformed SSCAN cursor")
        c = int(cur[1])
        if page[0] != b"*" or page[1] is None:
            raise ValueError("malformed SSCAN page")
        for item in page[1]:
            if item[0] != b"$" or item[1] is None:
                raise ValueError("malformed SSCAN member")
            out.add(atom(item))
        if c == 0:
            return out
        cursor = str(c).encode()
        if cursor in seen:
            raise ValueError("SSCAN cursor cycle")
        seen.add(cursor)
    raise ValueError("SSCAN never ended")


def value(conn, kind, key):
    if kind == b"string":
        return conn.call([b"GET", key])
    if kind == b"list":
        return conn.call([b"LRANGE", key, b"0", b"-1"])
    if kind == b"set":
        # FerroKV has SMEMBERS since P1-3a; members compare sorted (hash tables
        # seed per process, so raw order differs across servers).
        return sorted(atom(x) for x in conn.call([b"SMEMBERS", key])[1])
    # FerroKV has neither HGETALL (hashes compare via a generator model and
    # their TYPE/EXISTS/WRONGTYPE replies); other types likewise.
    return None


def snapshot(conn):
    result = {}
    for db in range(16):
        conn.call([b"SELECT", str(db).encode()])
        for key in sorted(keys(conn)):
            kind = atom(conn.call([b"TYPE", key]))
            expire = atom(conn.call([b"PEXPIRETIME", key]))
            result[(db, key)] = (kind, value(conn, kind, key), expire)
    return result


def encoded(x):
    if isinstance(x, bytes):
        return {"hex": x.hex()}
    if isinstance(x, tuple):
        return [encoded(y) for y in x]
    if isinstance(x, list):
        return [encoded(y) for y in x]
    if isinstance(x, dict):
        return {str(k): encoded(v) for k, v in x.items()}
    return x


def info_fields(reply):
    if reply[0] != b"$" or reply[1] is None:
        raise ValueError("INFO reply shape")
    result = {}
    section = ""
    for raw in reply[1].splitlines():
        if raw.startswith(b"# "):
            section = raw[2:].decode("ascii", "replace").lower()
        elif raw and b":" in raw:
            key, val = raw.split(b":", 1)
            result[(section, key.decode("ascii", "replace"))] = val
    return result


INFO_VOLATILE = {
    ("server", "process_id"), ("server", "run_id"), ("server", "uptime_in_seconds"),
    ("server", "uptime_in_days"), ("server", "config_file"),
    ("server", "pid"), ("server", "tcp_port"), ("server", "listener0"),
    ("server", "server_time_usec"), ("server", "lru_clock"),
    ("server", "monotonic_clock"),
    # clients_hz follows CONFIG SET hz only at the next serverCron tick (50-100 ms): two Valkeys given the same
    # `CONFIG SET hz 20; CONFIG SET hz 10` pair disagree for a few ms (seen in A/A, seed 10032). CONFIG GET hz stays exact.
    ("server", "clients_hz"),
    # per-instance identity / history-dependent fields (a server that once served a SYNC capture
    # has a backlog and an rdb save time; the replid is random per instance)
    ("replication", "master_replid"), ("replication", "master_replid2"), ("replication", "repl_backlog_active"),
    ("replication", "repl_backlog_size"),
    ("persistence", "rdb_last_save_time"), ("persistence", "rdb_last_bgsave_time_sec"),
    ("persistence", "rdb_last_cow_size"), ("persistence", "rdb_changes_since_last_save"),
    ("persistence", "rdb_saves"), ("persistence", "rdb_last_bgsave_status"),
}


def timing_deadline(reply, interval, kind):
    if reply[0] != b":" or not isinstance(reply[1], int):
        return False
    lo, hi = interval
    value = reply[1]
    if kind == b"PEXPIRETIME":
        return lo - 1 <= value <= hi + 1
    if kind == b"PTTL":
        return lo - hi - 1 <= value <= hi - lo + 1  # replaced below by caller
    return False


def ttl_reply_valid(reply, deadline_range, query_bracket, kind):
    if reply[0] != b":" or not isinstance(reply[1], int):
        return False
    d0, d1 = deadline_range
    q0, q1 = query_bracket
    value = reply[1]
    if kind == b"PEXPIRETIME":
        return d0 <= value <= d1
    if kind == b"EXPIRETIME":
        return d0 // 1000 <= value <= d1 // 1000
    if kind == b"PTTL":
        return d0 - q1 - 1 <= value <= d1 - q0 + 1
    if kind == b"TTL":
        return (d0 - q1) // 1000 - 1 <= value <= (d1 - q0) // 1000 + 1
    return False


def time_reply_valid(reply, bracket):
    if reply[0] != b"*" or reply[1] is None or len(reply[1]) != 2:
        return False
    try:
        parts = [int(atom(item)) for item in reply[1]]
    except (ValueError, TypeError):
        return False
    if not 0 <= parts[1] < 1000000:
        return False
    observed = parts[0] * 1000000 + parts[1]
    return bracket[0] * 1000 - 1000 <= observed <= bracket[1] * 1000 + 1000


def rebase_stamps(cmd, seed_now, delta):
    """Shift the absolute expiry stamps of one command by `delta` ms (send time minus the time
    the seed was generated), so a loaded host cannot push a stamp such as `now + 10 s` into the
    past between generation and sending. Stamps far from `seed_now` (deliberate past or
    far-future values) are left alone."""
    name = cmd[0].upper()
    spots = []
    if name in (b"EXPIREAT", b"PEXPIREAT") and len(cmd) > 2:
        spots.append((2, 1000 if name == b"EXPIREAT" else 1))
    elif name == b"RESTORE" and len(cmd) > 4 and any(a.upper() == b"ABSTTL" for a in cmd[4:]):
        spots.append((2, 1))
    elif name in (b"SET", b"GETEX", b"MSETEX"):
        for i, arg in enumerate(cmd[:-1]):
            if arg.upper() == b"EXAT":
                spots.append((i + 1, 1000))
            elif arg.upper() == b"PXAT":
                spots.append((i + 1, 1))
    if not spots:
        return cmd
    out = list(cmd)
    for i, unit in spots:
        try:
            ms = int(out[i]) * unit
        except ValueError:
            continue
        if abs(ms - seed_now) <= 5 * 86400000:
            out[i] = str(int(out[i]) + delta // unit).encode()
    return out


def deadline_from_command(cmd, left_bracket, right_bracket):
    name = cmd[0].upper()
    options = {arg.upper(): i for i, arg in enumerate(cmd)}
    relative = None
    absolute = None
    try:
        if name in (b"EXPIRE", b"PEXPIRE"):
            relative = int(cmd[2]) * (1000 if name == b"EXPIRE" else 1)
        elif name in (b"EXPIREAT", b"PEXPIREAT"):
            absolute = int(cmd[2]) * (1000 if name == b"EXPIREAT" else 1)
        elif name in (b"SETEX", b"PSETEX"):
            relative = int(cmd[2]) * (1000 if name == b"SETEX" else 1)
        elif name == b"SET":
            for token, scale in ((b"EX", 1000), (b"PX", 1), (b"EXAT", -1000), (b"PXAT", -1)):
                if token in options:
                    val = int(cmd[options[token] + 1])
                    if scale > 0:
                        relative = val * scale
                    else:
                        absolute = val * -scale
        elif name == b"GETEX":
            for token, scale in ((b"EX", 1000), (b"PX", 1), (b"EXAT", -1000), (b"PXAT", -1)):
                if token in options:
                    val = int(cmd[options[token] + 1])
                    if scale > 0:
                        relative = val * scale
                    else:
                        absolute = val * -scale
        elif name == b"RESTORE" and len(cmd) >= 4:
            if b"ABSTTL" in options:
                absolute = int(cmd[2])
            else:
                relative = int(cmd[2])
    except (ValueError, IndexError, OverflowError):
        return None
    if absolute is not None:
        return ((absolute, absolute), (absolute, absolute))
    if relative is not None and relative > 0:
        return ((left_bracket[0] + relative, left_bracket[1] + relative),
                (right_bracket[0] + relative, right_bracket[1] + relative))
    return None


def update_deadlines(model, db, cmd, a, b, left_bracket, right_bracket):
    if a[0] == b"-" or b[0] == b"-":
        return
    name = cmd[0].upper()
    if name == b"FLUSHALL":
        model.clear()
        return
    if name == b"FLUSHDB":
        for item in list(model):
            if item[0] == db:
                del model[item]
        return
    if name == b"SWAPDB" and len(cmd) == 3:
        try:
            first, second = int(cmd[1]), int(cmd[2])
        except ValueError:
            return
        for key, value in list(model.items()):
            if key[0] in (first, second):
                del model[key]
                model[(second if key[0] == first else first, key[1])] = value
        return
    if len(cmd) < 2:
        return
    key = (db, cmd[1])
    new = deadline_from_command(cmd, left_bracket, right_bracket)
    success = a[1] not in (0, None) and b[1] not in (0, None)
    if name in (b"MSET", b"MSETNX", b"MSETEX") and success:
        try:
            pairs = int(cmd[1]) if name == b"MSETEX" else (len(cmd) - 1) // 2
            start = 2 if name == b"MSETEX" else 1
            for i in range(pairs):
                model.pop((db, cmd[start + i * 2]), None)
            if name == b"MSETEX":
                opts = cmd[start + pairs * 2:]
                for opt, scale in ((b"EX", 1000), (b"PX", 1), (b"EXAT", -1000), (b"PXAT", -1)):
                    if opt in [x.upper() for x in opts]:
                        idx = [x.upper() for x in opts].index(opt)
                        ttl = int(opts[idx + 1])
                        bounds = (((ttl * -scale, ttl * -scale),) * 2 if scale < 0 else
                                  ((left_bracket[0] + ttl * scale, left_bracket[1] + ttl * scale),
                                   (right_bracket[0] + ttl * scale, right_bracket[1] + ttl * scale)))
                        for i in range(pairs):
                            model[(db, cmd[start + i * 2])] = bounds
                        break
        except (ValueError, IndexError):
            pass
        return
    if new and success:
        model[key] = new
    elif name in (b"DEL", b"UNLINK", b"GETDEL", b"PERSIST", b"GETSET", b"SETNX", b"RESTORE"):
        if success:
            model.pop(key, None)
    elif name == b"GETEX" and b"PERSIST" in [x.upper() for x in cmd]:
        model.pop(key, None)
    elif name == b"SET" and success and b"KEEPTTL" not in [x.upper() for x in cmd] and not new:
        model.pop(key, None)
    elif name == b"RENAME" and success and len(cmd) > 2:
        val = model.pop(key, None)
        model.pop((db, cmd[2]), None)
        if val:
            model[(db, cmd[2])] = val
    elif name == b"COPY" and success and len(cmd) > 2:
        try:
            target_db = int(cmd[cmd.index(b"DB") + 1]) if b"DB" in cmd else db
        except (ValueError, IndexError):
            target_db = db
        val = model.get(key)
        model.pop((target_db, cmd[2]), None)
        if val:
            model[(target_db, cmd[2])] = val
    elif name == b"MOVE" and success and len(cmd) > 2:
        val = model.pop(key, None)
        if val:
            model[(int(cmd[2]), cmd[1])] = val


def quiesce_deadlines(model, left, right, db=None, horizon_ms=250):
    now = time.time_ns() // 1_000_000
    due = [(key, interval) for key, pair in model.items()
           if (db is None or key[0] == db) for interval in [pair[0]]
           if interval[1] <= now + horizon_ms]
    if not due:
        return
    latest = max(interval[1] for _, interval in due)
    delay = (latest + 251 - now) / 1000
    if delay > 0:
        time.sleep(delay)
    for (target_db, key), _ in due:
        for side in (left, right):
            side[target_db].call([b"EXISTS", key])
        model.pop((target_db, key), None)


def snapshot_differences(a, b, model, skew=0):
    differences = []
    for key in sorted(a.keys() | b.keys()):
        va, vb = a.get(key), b.get(key)
        if va == vb:
            continue
        if va is not None and vb is not None and va[:2] == vb[:2] and key in model:
            bounds = model[key]
            if all(lo <= exp <= hi for exp, (lo, hi) in zip((va[2], vb[2]), bounds)):
                continue
        if (skew and va is not None and vb is not None and va[:2] == vb[:2]
                and isinstance(va[2], int) and isinstance(vb[2], int) and abs(va[2] - vb[2]) <= skew):
            continue  # relative-TTL deadline set by two servers at different ms (carried across keys by COPY/SWAPDB/...)
        differences.append((key, va, vb))
    return differences


def minimize_input_window(work, end, bucket, left, right, aa=None):
    """Find the shortest contiguous suffix ending at a divergent command."""
    fixture = [[b"SET", b"lcs-a", b"abcdef"], [b"SET", b"lcs-b", b"acdf"],
               [b"LPUSH", b"fixture-list", b"a\0b"], [b"SADD", b"fixture-set", b"member"],
               [b"HSET", b"fixture-hash", b"field", b"value"]]
    def trial(segment, sides):
        for side in sides:
            side[0].call([b"FLUSHALL"])
            side[16].call([b"SELECT", b"0"])
            side[16].db = 0
            for db in range(16):
                side[db].batch(fixture)
            side[0].call([b"CONFIG", b"RESETSTAT"])
        result = None
        for connection, db, cmd, _, _ in segment:
            for side in sides:
                if connection == 16 and side[16].db != db:
                    side[16].call([b"SELECT", str(db).encode()])
                    side[16].db = db
            start = time.time_ns() // 1_000_000
            left_cmd = translated_client_filter(cmd, sides[0][connection].call([b"CLIENT", b"ID"])[1]) if b"@CLIENT_ID@" in cmd else cmd
            right_cmd = translated_client_filter(cmd, sides[1][connection].call([b"CLIENT", b"ID"])[1]) if b"@CLIENT_ID@" in cmd else cmd
            a = sides[0][connection].call(left_cmd)
            middle = time.time_ns() // 1_000_000
            b = sides[1][connection].call(right_cmd)
            end_time = time.time_ns() // 1_000_000
            result = (cmd, a, b, sides[0][connection], sides[1][connection],
                      ((start, middle), (middle, end_time)))
        if result is None:
            return False
        if bucket == "SNAPSHOT":
            return snapshot(sides[0][16]) != snapshot(sides[1][16])
        cmd, a, b, la, rb, brackets = result
        return command_name(cmd) == bucket and not same_special(cmd, a, b, la, rb, brackets)[0]
    budget = time.time() + 150  # per-bucket wall-clock cap; exponential then binary search over suffix length

    def reproduces(length):
        segment = work[end - length:end]
        try:
            if not all(trial(segment, (left, right)) for _ in range(3)):
                return None
            if aa is None or any(trial(segment, (left, aa)) for _ in range(3)):
                return None
        except (ValueError, ConnectionError, socket.timeout):
            return None
        return segment

    lengths, n = [], 1
    while n < end:
        lengths.append(n)
        n *= 2
    lengths.append(end)
    found, previous = None, 0
    for length in lengths:
        if time.time() > budget:
            break
        segment = reproduces(length)
        if segment is not None:
            found = (length, segment)
            break
        previous = length
    if found:
        lo, hi = previous, found[0]
        while hi - lo > 1 and time.time() < budget:
            mid = (lo + hi) // 2
            segment = reproduces(mid)
            if segment is not None:
                hi, found = mid, (mid, segment)
            else:
                lo = mid
        length, segment = found
        return {"start": end - length, "end": end, "reproductions": 3, "valkey_control_clean": True,
                "commands": [{"db": db, "connection": conn, "argv": encoded(cmd)}
                             for conn, db, cmd, _, _ in segment]}
    return {"start": 0, "end": end, "error": "no stable A/A-clean contiguous reproduction"}


# Identity register: build-identity INFO fields that FerroKV reports truthfully and Valkey cannot match.
# They are never silently ignored: each differing or one-sided field is counted per name in the
# `identity` section of differential-summary.json. redis_version and valkey_version are NOT here (hard).
INFO_IDENTITY = {
    ("server", "server_name"), ("server", "ferrokv_version"), ("server", "rustc_version"),
    ("server", "redis_git_sha1"), ("server", "redis_git_dirty"), ("server", "redis_build_id"),
    ("server", "gcc_version"), ("server", "executable"), ("memory", "mem_allocator"),
}
INFO_IDENTITY_PREFIXES = ("ferrokv_", "rustc_", "valkey_git_", "valkey_build_")


def is_identity(section, key):
    return (section, key) in INFO_IDENTITY or (section == "server" and key.startswith(INFO_IDENTITY_PREFIXES)
                                               and key not in ("redis_version", "valkey_version"))


def info_identity_diffs(a, b):
    """Names of identity-register fields whose value differs or that exist on one side only."""
    left, right = info_fields(a), info_fields(b)
    return sorted(f"{s}.{k}" for (s, k) in set(left) | set(right)
                  if is_identity(s, k) and left.get((s, k)) != right.get((s, k)))


IDENTITY_DIFFS = Counter()


def info_equal(a, b, brackets=None):
    left, right = info_fields(a), info_fields(b)
    left = {k: v for k, v in left.items() if not is_identity(*k)}
    right = {k: v for k, v in right.items() if not is_identity(*k)}
    if left.keys() != right.keys():
        return False
    for (section, key), va in left.items():
        vb = right[(section, key)]
        if va == vb:
            continue
        if section == "commandstats" and key.startswith("cmdstat_"):
            def fields(value):
                return dict(part.split(b"=", 1) for part in value.split(b",") if b"=" in part)
            a_fields, b_fields = fields(va), fields(vb)
            if a_fields.keys() != b_fields.keys():
                return False
            volatile = {b"usec", b"usec_per_call"}
            if any(a_fields[k] != b_fields[k] for k in a_fields if k not in volatile):
                return False
            try:
                if all(float(row[k]) >= 0 for row in (a_fields, b_fields) for k in volatile if k in row):
                    continue
            except ValueError:
                pass
            return False
        if section == "server" and key == "lru_clock":
            try:
                if abs(int(va) - int(vb)) <= 1:
                    continue
            except ValueError:
                pass
            return False
        if section == "server" and key == "server_time_usec" and brackets:
            if all(start * 1000 - 1000 <= int(value) <= end * 1000 + 1000
                   for value, (start, end) in zip((va, vb), brackets)):
                continue
            return False
        if (section, key) in INFO_VOLATILE:
            continue
        if section == "clients" and key in ("client_recent_max_output_buffer", "client_recent_max_input_buffer"):
            continue
        if section == "memory" and (key.startswith(("used_memory", "allocator_", "mem_fragmentation", "rss_overhead", "mem_clients")) or key in ("maxmemory", "lazyfree_pending_objects", "mem_overhead_db_hashtable_rehashing", "mem_replication_backlog", "mem_total_replication_buffers", "mem_not_counted_for_evict")):
            continue
        if section == "replication" and key in ("repl_backlog_histlen", "repl_backlog_first_byte_offset", "master_repl_offset"):
            continue
        if section == "stats" and (key == "expired_keys" or key.startswith("instantaneous_") or
                                   key in ("eventloop_cycles", "eventloop_duration_sum", "eventloop_duration_cmd_sum",
                                           "expire_cycle_cpu_milliseconds", "reply_buffer_shrinks", "reply_buffer_expands",
                                           "total_reads_processed", "total_writes_processed", "total_net_input_bytes",
                                           "total_net_output_bytes", "expired_stale_perc")):
            continue
        if section == "replication" and key in ("master_replid", "master_replid2"):
            continue
        if section == "cpu" and key.startswith(("used_cpu_", "used_active_time_")):
            continue
        if section == "keyspace" and key.startswith("db"):
            # Keep keys, expires, and keys_with_volatile_items exact; only
            # avg_ttl is a sampled clock value.
            def stable(value):
                return tuple(part for part in value.split(b",") if not part.startswith(b"avg_ttl="))
            if stable(va) == stable(vb):
                continue
        return False
    return True


CLIENT_FIELDS = (b"name", b"db", b"flags", b"cmd", b"resp", b"multi", b"sub", b"psub", b"user",
                 b"ssub", b"watch", b"capa", b"events", b"redir", b"lib-name", b"lib-ver")
CLIENT_VOLATILE = {b"id", b"addr", b"laddr", b"fd", b"age", b"idle", b"qbuf", b"qbuf-free",
                   b"argv-mem", b"multi-mem", b"rbs", b"rbp", b"obl", b"oll", b"omem",
                   b"tot-mem", b"tot-net-in", b"tot-net-out", b"tot-cmds"}


def client_rows(reply):
    if reply[0] != b"$" or reply[1] is None:
        raise ValueError("CLIENT LIST reply shape")
    rows = []
    for line in reply[1].splitlines():
        fields = dict(part.split(b"=", 1) for part in line.split() if b"=" in part)
        if not all(name in fields for name in CLIENT_FIELDS):
            raise ValueError("CLIENT LIST semantic field missing")
        if set(fields) - set(CLIENT_FIELDS) - CLIENT_VOLATILE:
            raise ValueError("CLIENT LIST unregistered field")
        rows.append(tuple(fields[name] for name in CLIENT_FIELDS))
    return sorted(rows)


def client_id_row(conn, ident):
    reply = conn.call([b"CLIENT", b"LIST", b"ID", str(ident).encode()])
    if reply[0] != b"$" or reply[1] is None:
        raise ValueError("CLIENT LIST ID reply shape")
    rows = [dict(part.split(b"=", 1) for part in line.split() if b"=" in part)
            for line in reply[1].splitlines()]
    if len(rows) != 1 or rows[0].get(b"id") != str(ident).encode():
        raise ValueError("CLIENT ID not present in LIST")
    local_port = str(conn.sock.getsockname()[1]).encode()
    if not rows[0].get(b"addr", b"").endswith(b":" + local_port):
        raise ValueError("CLIENT ID belongs to another connection")
    return tuple(rows[0].get(field) for field in CLIENT_FIELDS)


def config_pairs(reply):
    if reply[0] != b"*" or reply[1] is None or len(reply[1]) % 2:
        raise ValueError("CONFIG GET reply shape")
    pairs = [(atom(reply[1][i]), atom(reply[1][i + 1])) for i in range(0, len(reply[1]), 2)]
    if len({x[0] for x in pairs}) != len(pairs):
        raise ValueError("CONFIG GET duplicate")
    return sorted(pairs)


LENGTHS = (0, 1, 20, 21, 22, 47, 64, 110, 255, 256, 4095, 4096, 16384, 32767, 32768, 32769, 65535, 65536, 65537)
NUMBERS = (b"-9223372036854775809", b"-9223372036854775808", b"-1", b"-0", b"0", b"1", b"+1", b"01", b"9223372036854775807", b"9223372036854775808", b"x")
FLOATS = (b"0.5", b"-1.25", b"0x10", b"0x.8", b"1e", b"1e+", b"1e-4960", b"1e5000", b"nan", b"inf")
NAMES = (b"k%02d",)


def command_case(name, rng, key, other, val, now):
    n = name.upper().encode()
    num = rng.choice(NUMBERS)
    # Hash fields cycle through a small pool so multi-field hashes accumulate
    # and updates collide; values reuse the shared length pool (up to 64 KiB,
    # so conversions trigger) and the integer/float pools for INCR/INCRBYFLOAT.
    hf = lambda: b"f%02d" % rng.randrange(16)
    hval = val[:110]
    ttl = rng.choices((b"1", b"2", b"10", b"100", b"999", b"1000", b"60000", b"86400000"),
                      weights=(2, 2, 1, 5, 5, 5, 40, 40))[0]
    future = str(now + rng.choice((10000, 60000, 86400000, 259200000))).encode()
    sec = str(int(future) // 1000).encode()
    condition = rng.choice(([], [b"NX"], [b"XX"], [b"GT"], [b"LT"]))
    relative_condition = rng.choice(([], [b"NX"], [b"XX"]))
    simple = {
        "PING": [n], "ECHO": [n, val], "GET": [n, key], "GETSET": [n, key, val],
        "MGET": [n, key, other], "MSET": [n, key, val, other, b"v"],
        "MSETNX": [n, key, val, other, b"v"], "SETNX": [n, key, val],
        "SETEX": [n, key, b"60", val], "PSETEX": [n, key, ttl, val],
        "APPEND": [n, key, val[:110]], "STRLEN": [n, key],
        "GETRANGE": [n, key, rng.choice((b"0", b"-1", b"-100", num)), rng.choice((b"-1", b"0", b"3"))],
        "SUBSTR": [n, key, b"0", b"-1"], "SETRANGE": [n, key, rng.choice((b"0", b"4", b"-1")), val[:110]],
        "SETBIT": [n, key, rng.choice((b"0", b"7", b"4095", b"-1")), rng.choice((b"0", b"1", b"2"))],
        "GETBIT": [n, key, rng.choice((b"0", b"7", b"4095", b"-1"))],
        "INCR": [n, key], "DECR": [n, key], "INCRBY": [n, key, num], "DECRBY": [n, key, num],
        "INCRBYFLOAT": [n, key, rng.choice(FLOATS)], "GETDEL": [n, key],
        "DELIFEQ": [n, key, val], "LCS": [n, b"lcs-a", b"lcs-b", *rng.choice(([], [b"LEN"], [b"IDX"], [b"IDX", b"WITHMATCHLEN"], [b"LEN", b"IDX"]))],
        "DEL": [n, key, other], "UNLINK": [n, key], "EXISTS": [n, key, other],
        "TYPE": [n, key], "DBSIZE": [n], "RENAME": [n, key, other],
        "RENAMENX": [n, key, other], "COPY": [n, key, other, *rng.choice(([], [b"REPLACE"], [b"DB", str(rng.randrange(16)).encode()]))],
        "MOVE": [n, key, str(rng.randrange(16)).encode()],
        "SWAPDB": [n, str(rng.randrange(16)).encode(), str(rng.randrange(16)).encode(),
                   *([] if rng.randrange(25) == 0 else [b"BOGUS"])],
        "EXPIRE": [n, key, b"60", *relative_condition], "PEXPIRE": [n, key, ttl, *relative_condition],
        "EXPIREAT": [n, key, sec, *condition], "PEXPIREAT": [n, key, future, *condition],
        "EXPIRETIME": [n, key], "PEXPIRETIME": [n, key], "TTL": [n, key], "PTTL": [n, key],
        "PERSIST": [n, key], "KEYS": [n, b"*"], "RANDOMKEY": [n],
        "SCAN": [n, b"0", b"COUNT", rng.choice((b"1", b"10", b"100", b"0", b"-1")), *rng.choice(([], [b"MATCH", b"k*"], [b"TYPE", b"string"]))],
        "OBJECT": [n, rng.choice((b"ENCODING", b"IDLETIME", b"FREQ", b"REFCOUNT")), key],
        "MEMORY": [n, b"USAGE", key, *rng.choice(([], [b"SAMPLES", b"0"], [b"SAMPLES", b"-1"], [b"FOO"]))],
        "DUMP": [n, key], "RESTORE": [n, key, b"0", b"@VALKEY_DUMP@", b"REPLACE"],
        "TIME": [n], "CLIENT": [n, rng.choice((b"ID", b"LIST", b"HELP"))],
        "CONFIG": [n, b"GET", rng.choice((b"maxmemory", b"appendonly", b"no-such-option"))],
        "INFO": [n, rng.choice((b"keyspace", b"stats", b"server", b"foo"))],
        "COMMAND": [n, rng.choice((b"COUNT", b"DOCS", b"INFO", b""))] if rng.randrange(4) else [n],
        "FUNCTION": [n, rng.choice((b"LIST", b"FLUSH"))],
        "SADD": [n, key, val[:110]], "LPUSH": [n, key, val[:110]],
        "RPUSH": [n, key, val[:110]], "RPOP": [n, key], "LRANGE": [n, key, b"0", b"-1"],
        "SREM": [n, key, val[:110]], "SISMEMBER": [n, key, val[:110]],
        "SMISMEMBER": [n, key, val[:110], val[:110]], "SCARD": [n, key],
        "SMOVE": [n, key, other, val[:110]], "SMEMBERS": [n, key],
        "SINTER": [n, key, other], "SUNION": [n, key, other], "SDIFF": [n, key, other],
        "SINTERCARD": [n, b"2", key, other,
                       *rng.choice(([], [b"LIMIT", b"1"], [b"LIMIT", b"100"]))],
        "SINTERSTORE": [n, key, key, other], "SUNIONSTORE": [n, key, key, other],
        "SDIFFSTORE": [n, key, key, other],
        "SSCAN": [n, key, rng.choice((b"0", b"0", b"1", b"7")),
                  *rng.choice(([], [b"COUNT", b"1"], [b"COUNT", b"100"], [b"MATCH", b"m*"],
                               [b"COUNT", b"10", b"MATCH", b"m0*"], [b"COUNT", b"0"]))],
        "HSET": [n, key, hf(), hval, *([hf(), hval] if rng.randrange(4) == 0 else [])],
        "HMSET": [n, key, hf(), hval, *([hf(), hval] if rng.randrange(4) == 0 else [])],
        "HSETNX": [n, key, hf(), hval],
        "HGET": [n, key, hf()], "HSTRLEN": [n, key, hf()], "HEXISTS": [n, key, hf()],
        "HMGET": [n, key, hf(), hf(), hf()], "HDEL": [n, key, hf(), hf()],
        "HGETDEL": [n, key, b"FIELDS", b"2", hf(), hf()],
        "HLEN": [n, key], "HKEYS": [n, key], "HVALS": [n, key], "HGETALL": [n, key],
        "HSCAN": [n, key, rng.choice((b"0", b"0", b"1", b"7")),
                  *rng.choice(([], [b"COUNT", b"1"], [b"COUNT", b"100"], [b"MATCH", b"f*"],
                               [b"COUNT", b"10", b"MATCH", b"f0*"], [b"COUNT", b"0"]))],
        "HINCRBY": [n, key, hf(), num], "HINCRBYFLOAT": [n, key, hf(), rng.choice(FLOATS)],
    }
    if name == "SET":
        return [n, key, val, *rng.choice(([], [b"NX"], [b"XX"], [b"GET"], [b"KEEPTTL"], [b"PXAT", future], [b"EXAT", sec], [b"IFEQ", b"v"], [b"NX", b"XX"], [b"PX", b"0"]))]
    if name == "MSETEX":
        return [n, b"2", key, val[:110], other, b"v", *rng.choice(([], [b"NX"], [b"XX"], [b"PXAT", future], [b"EX", b"60"]))]
    if name == "GETEX":
        return [n, key, *rng.choice(([], [b"PERSIST"], [b"PXAT", future], [b"EXAT", sec], [b"EX", b"60"], [b"EX", b"0"], [b"EX", b"10", b"EX", b"20"]))]
    if name == "FLUSHDB":
        return [n] if rng.randrange(5000) == 0 else [n, b"BOGUS"]
    if name == "FLUSHALL":
        return [n] if rng.randrange(20000) == 0 else [n, b"BOGUS"]
    return simple[name]


SURFACE = ["PING", "ECHO", "SET", "SETBIT", "GETBIT", "GET", "GETSET", "MGET", "MSET", "MSETNX", "MSETEX", "SETNX", "SETEX", "PSETEX", "APPEND", "STRLEN", "GETRANGE", "SUBSTR", "SETRANGE", "INCR", "DECR", "INCRBY", "DECRBY", "INCRBYFLOAT", "GETDEL", "GETEX", "DELIFEQ", "LCS", "DEL", "UNLINK", "EXISTS", "TYPE", "DBSIZE", "FLUSHDB", "FLUSHALL", "RENAME", "RENAMENX", "COPY", "MOVE", "SWAPDB", "EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT", "EXPIRETIME", "PEXPIRETIME", "TTL", "PTTL", "PERSIST", "KEYS", "RANDOMKEY", "SCAN", "OBJECT", "MEMORY", "DUMP", "RESTORE", "TIME", "CLIENT", "CONFIG", "INFO", "COMMAND", "FUNCTION", "SADD", "SREM", "SISMEMBER", "SMISMEMBER", "SCARD", "SMOVE", "SMEMBERS", "SINTER", "SINTERCARD", "SINTERSTORE", "SUNION", "SUNIONSTORE", "SDIFF", "SDIFFSTORE", "SSCAN", "LPUSH", "RPUSH", "RPOP", "LRANGE", "HSET", "HMSET", "HSETNX", "HGET", "HMGET", "HDEL", "HGETDEL", "HLEN", "HSTRLEN", "HEXISTS", "HKEYS", "HVALS", "HGETALL", "HSCAN", "HINCRBY", "HINCRBYFLOAT"]

FAMILIES = (
    ("PING", "ECHO", "SET", "SETBIT", "GETBIT", "GET", "GETSET", "MGET", "MSET", "MSETNX", "MSETEX", "SETNX", "SETEX", "PSETEX", "APPEND", "STRLEN", "GETRANGE", "SUBSTR", "SETRANGE", "INCR", "DECR", "INCRBY", "DECRBY", "INCRBYFLOAT", "GETDEL", "GETEX", "DELIFEQ", "LCS"),
    ("DEL", "UNLINK", "EXISTS", "TYPE", "DBSIZE", "RENAME", "RENAMENX", "COPY", "MOVE", "KEYS", "RANDOMKEY", "SCAN"),
    ("EXPIRE", "PEXPIRE", "EXPIREAT", "PEXPIREAT", "EXPIRETIME", "PEXPIRETIME", "TTL", "PTTL", "PERSIST"),
    ("OBJECT", "MEMORY", "DUMP", "RESTORE", "TIME", "CLIENT", "INFO", "COMMAND", "FUNCTION"),
    ("SADD", "SREM", "SISMEMBER", "SMISMEMBER", "SCARD", "SMOVE", "SMEMBERS",
     "SINTER", "SINTERCARD", "SINTERSTORE", "SUNION", "SUNIONSTORE", "SDIFF", "SDIFFSTORE",
     "SSCAN", "LPUSH", "RPUSH", "RPOP", "LRANGE", "HSET"),
    ("FLUSHDB", "FLUSHALL", "SWAPDB", "CONFIG"),
    ("HMSET", "HSETNX", "HGET", "HMGET", "HDEL", "HGETDEL", "HLEN", "HSTRLEN", "HEXISTS", "HKEYS", "HVALS", "HGETALL", "HSCAN", "HINCRBY", "HINCRBYFLOAT"),
)
FAMILY_WEIGHTS = (30, 18, 18, 14, 15, 5, 15)

NESTED = {"OBJECT", "MEMORY", "CLIENT", "CONFIG", "COMMAND", "FUNCTION"}
STUBS = {(b"COMMAND",), (b"COMMAND", b"DOCS"), (b"COMMAND", b"INFO"),
         (b"COMMAND", b"COUNT"), (b"FUNCTION", b"LIST")}


# ADR-0005: exact data-structure ports are P1 work. Replies to these three commands for NON-STRING keys are
# counted in a separate, pre-registered `p1_deferred` register (like expected_stubs), never exempted silently.
P1_DEFERRED_TYPES = {b"list", b"hash", b"set", b"zset", b"stream"}


def p1_deferred_label(cmd, valkey_type):
    """Label when `cmd` is a pre-registered P1-deferred probe of a non-string key, else None.
    `valkey_type` is TYPE of the key on the VALKEY side; FerroKV's type is never consulted."""
    name = cmd[0].upper()
    if name == b"DUMP" and len(cmd) == 2:
        label = "DUMP"
    elif name == b"MEMORY" and len(cmd) >= 3 and cmd[1].upper() == b"USAGE":
        label = "MEMORY USAGE"
    elif name == b"OBJECT" and len(cmd) == 3 and cmd[1].upper() == b"ENCODING":
        label = "OBJECT ENCODING"
    else:
        return None
    return label + ":" + valkey_type.decode() if valkey_type in P1_DEFERRED_TYPES else None


def command_name(cmd):
    name = cmd[0].upper().decode("ascii", "replace")
    if name in NESTED and len(cmd) > 1:
        return name + " " + cmd[1].decode("ascii", "replace").upper()
    return name


# P1-3a fix3: the PEXPIREAT GT/LT millisecond race. A conditional PEXPIREAT
# whose argv deadline lands within ~1 ms of the key's live expiry replies 0 on
# one side and 1 on the other: the two servers sample "now" milliseconds
# apart on the same host (and truncate to ms), so the deadline can sit exactly
# on the expiry on one server but past it on the other. Reproduced outside the
# harness in all three pairings with the generator's own shape (SETEX rk 60,
# then PEXPIREAT rk <sampled-now+60s> GT): FerroKV-vs-Valkey, Valkey-vs-Valkey
# and FerroKV-vs-FerroKV all diverge :1 vs :0 with PTTLs a millisecond apart
# (60000 vs 59999); the LT mirror (deadline sampled before SETEX) diverges :0
# vs :1 the same way. The tolerated window is 5 ms around the tracked expiry:
# that covers the observed ~1 ms race with margin for same-host scheduling
# jitter, while anything further out stays in PEXPIREAT and fails loud. The
# argv deadline is time-invariant against the tracked expiry, so the harness's
# own deadline model (kept from before this command) proves the adjacency: a
# GT/LT 0-vs-1 split whose deadline is further than the window from the
# tracked expiry stays in PEXPIREAT and fails loud.
def pexpireat_ms_race(cmd, a, b, model, window_ms=5):
    if cmd[0].upper() != b"PEXPIREAT" or len(cmd) < 4 or model is None:
        return None
    if not ({x.upper() for x in cmd[3:]} & {b"GT", b"LT"}):
        return None
    if not (a[0] == b[0] == b":" and {a[1], b[1]} == {0, 1}):
        return None
    try:
        deadline = int(cmd[2])
        (l0, l1), (r0, r1) = model
    except (ValueError, TypeError):
        return None
    if min(abs(deadline - x) for x in (l0, l1, r0, r1)) <= window_ms:
        return "PEXPIREAT_GT_LT_MS"
    return None


# P1-3a fix3: DUMP of a hashtable-encoded set is nondeterministic across
# processes: dict iteration order follows the per-process hash seed, so two
# servers holding the same members emit different bytes (Valkey-vs-Valkey A/A
# control in the registers note: two 9.1.2 instances, 600 members, both
# hashtable, equal-length DUMPs that differ). Narrow: only a DUMP whose key is
# a hashtable-encoded set on BOTH sides, with differing bulk-string replies,
# is exempted as DUMP_set_order (returned like a same_special exemption).
# Anything else — a missing key, another type or encoding, or the two sides
# disagreeing — returns not-equal with no exemption and keeps the plain DUMP
# bucket, which fails loud.
def dump_set_order(cmd, a, b, left, right):
    if cmd[0].upper() != b"DUMP" or len(cmd) != 2:
        return False, None
    if a[0] != b"$" or b[0] != b"$" or a[1] is None or b[1] is None or a == b:
        return False, None
    try:
        key = cmd[1]
        v_type, f_type = left.call([b"TYPE", key]), right.call([b"TYPE", key])
        if atom(v_type) != b"set" or atom(f_type) != b"set":
            return False, None
        v_enc = left.call([b"OBJECT", b"ENCODING", key])
        f_enc = right.call([b"OBJECT", b"ENCODING", key])
        if atom(v_enc) != b"hashtable" or atom(f_enc) != b"hashtable":
            return False, None
    except (ValueError, TypeError, ConnectionError, socket.timeout):
        return False, None
    return True, "DUMP_set_order"


def size_bucket(cmd):
    n = max(map(len, cmd[1:]), default=0)
    return next((i for i, limit in enumerate((0, 110, 4096, 32769, 65537)) if n <= limit), 4)


def coverage_case(cmd, db, invalid, manifest, grammar):
    name = command_name(cmd)
    entry = grammar.get(name)
    if entry is None:
        return
    words = {arg.upper() for arg in cmd}
    size = size_bucket(cmd)
    minimum = abs(entry["arity"])
    validity = "invalid" if invalid else "valid"
    def visit(node, path):
        ident = path + "/" + node["name"]
        token = node.get("token")
        if token and token.upper().encode() not in words:
            return False
        children = node.get("arguments", [])
        if children:
            active = [visit(child, ident + "/" + str(i)) for i, child in enumerate(children)]
            if not any(active) and (node.get("optional") or node["type"] == "oneof"):
                return False
        elif not token and len(cmd) < minimum + int(bool(node.get("optional"))):
            return False
        manifest[(name, ident, validity, db, size)] += 1
        if token:
            manifest[(name, ident + "/token:" + token.upper(), validity, db, size)] += 1
        return True
    for i, node in enumerate(entry.get("arguments", [])):
        visit(node, str(i))


def coverage_report(manifest, grammar, plan, skipped=None):
    skipped = skipped or {}
    required = Counter((name, ident) for name, ident, _, _, _ in plan)
    result = {}
    for name in surface_names():
        entry = grammar.get(name)
        if entry is None:
            continue
        for ident in grammar_nodes(entry):
            rows = [(v, db, size) for (n, i, v, db, size) in manifest if n == name and i == ident]
            result[name + "/" + ident] = {
                "covered": len(rows), "valid": sum(v == "valid" for v, _, _ in rows),
                "invalid": sum(v == "invalid" for v, _, _ in rows),
                "dbs": sorted({db for _, db, _ in rows}),
                "sizes": sorted({size for _, _, size in rows}),
                "skipped": skipped.get(name + "/" + ident),
                "required_cells": required[(name, ident)],
                "uncovered_cells": sum(manifest[case] == 0 for case in plan if case[:2] == (name, ident)),
            }
            result[name + "/" + ident]["uncovered"] = result[name + "/" + ident]["uncovered_cells"] > 0
    return result


def compare_exact(a, b):
    return a == b


def compare_deadline(a, b):
    return a == b


def comparator_selftests():
    test_renderer()
    assert not compare_exact((b"$", b"abc"), (b"$", b"abd"))
    assert not compare_exact((b"*", [(b"$", b"a")]), (b"*", [(b"$", b"b")]))
    assert not compare_deadline(1000, 1001)
    assert not compare_exact((b"-", b"ERR one"), (b"-", b"ERR two"))
    assert not compare_exact({b"k"}, {b"j"})
    assert rdb_seal(b"\x00\x03abc").hex() == "000361626350001686f9acdf20c516"
    assert embstr_boundary(3, False) == 110 and embstr_boundary(3, True) == 102
    assert not info_equal((b"$", b"# Keyspace\r\ndb0:keys=1,expires=0\r\n"),
                          (b"$", b"# Keyspace\r\ndb0:keys=2,expires=0\r\n"))
    row = b" ".join(f + b"=" + (b"a" if f == b"name" else b"0") for f in CLIENT_FIELDS)
    assert client_rows((b"$", row)) != client_rows((b"$", row.replace(b"name=a", b"name=b")))
    assert config_pairs((b"*", [(b"$", b"a"), (b"$", b"1")])) != config_pairs(
        (b"*", [(b"$", b"a"), (b"$", b"2")]))
    assert not ttl_reply_valid((b":", 1001), (1000, 1000), (0, 0), b"PEXPIRETIME")
    assert not time_reply_valid((b"*", [(b"$", b"2"), (b"$", b"0")]), (0, 0))
    class Fake:
        def call(self, command):
            if command[0] == b"KEYS":
                return (b"*", [(b"$", b"a")])
            if command[:2] == [b"CLIENT", b"LIST"]:
                return (b"$", b"id=1 addr=127.0.0.1:1000 " + row)
            return (b"+", b"string")
        class sock:
            @staticmethod
            def getsockname():
                return ("127.0.0.1", 1000)
    fake = Fake()
    assert not same_special([b"KEYS", b"*"], (b"*", [(b"$", b"a")]),
                            (b"*", [(b"$", b"b")]), fake, fake)[0]
    sent = []
    class Rec:
        def __init__(self, tag):
            self.tag = tag
        def call(self, command):
            sent.append((self.tag, command))
            return (b"+", b"string")
    assert type_probe(Rec("v"), Rec("f"), b"k") == (b"+", b"string")
    assert sent == [("v", [b"TYPE", b"k"]), ("f", [b"TYPE", b"k"])], sent
    base = b"# Server\r\nredis_version:7.2.4\r\nvalkey_version:9.1.2\r\nserver_name:valkey\r\nredis_git_sha1:0\r\n"
    ferro = b"# Server\r\nredis_version:7.2.4\r\nvalkey_version:9.1.2\r\nserver_name:ferrokv\r\nredis_git_sha1:abc\r\nferrokv_version:0.1\r\nrustc_version:1.9\r\n# Memory\r\nmem_allocator:system\r\n"
    va, fb = (b"$", base + b"# Memory\r\nmem_allocator:jemalloc-5.3.0\r\n"), (b"$", ferro)
    assert info_equal(va, fb)
    assert info_identity_diffs(va, fb) == ["memory.mem_allocator", "server.ferrokv_version", "server.redis_git_sha1",
                                           "server.rustc_version", "server.server_name"]
    for field in (b"redis_version:7.2.4", b"valkey_version:9.1.2"):
        assert not info_equal(va, (b"$", ferro.replace(field, field[:-1] + b"0")))
    assert not info_equal(va, (b"$", ferro + b"# Stats\r\ntotal_commands_processed:5\r\n"))
    bad_page = (b"*", [(b"$", b"0"), (b"*", [(b"$", b"b")])])
    assert not same_special([b"SCAN", b"0"], bad_page, bad_page, fake, fake)[0]
    assert not same_special([b"RANDOMKEY"], (b"$", b"a"), (b"$", b"b"), fake, fake)[0]
    assert not same_special([b"CLIENT", b"ID"], (b":", 1), (b":", 2), fake, fake)[0]
    # p1_deferred classification uses Valkey's type only, covers only the three probes, and nothing else
    assert p1_deferred_label([b"MEMORY", b"USAGE", b"k"], b"list") == "MEMORY USAGE:list"
    assert p1_deferred_label([b"memory", b"usage", b"k", b"SAMPLES", b"0"], b"hash") == "MEMORY USAGE:hash"
    assert p1_deferred_label([b"OBJECT", b"ENCODING", b"k"], b"set") == "OBJECT ENCODING:set"
    assert p1_deferred_label([b"DUMP", b"k"], b"hash") == "DUMP:hash"
    assert p1_deferred_label([b"MEMORY", b"USAGE", b"k"], b"string") is None
    assert p1_deferred_label([b"DUMP", b"k"], b"none") is None
    for hard in ([b"LPUSH", b"k", b"x"], [b"HSET", b"k", b"f", b"v"], [b"SADD", b"k", b"x"],
                 [b"LRANGE", b"k", b"0", b"-1"], [b"TYPE", b"k"], [b"OBJECT", b"REFCOUNT", b"k"],
                 [b"OBJECT", b"IDLETIME", b"k"], [b"EXPIRE", b"k", b"5"], [b"MEMORY", b"DOCTOR"]):
        assert p1_deferred_label(hard, b"list") is None
    # DUMP of a hashtable-encoded set is exempt on seed order only: both
    # sides hashtable sets with differing bytes. Equal bytes, another type
    # or encoding on either side, or a missing key all stay loud.
    class DumpFake:
        def __init__(self, typ, enc):
            self.typ, self.enc = typ, enc
        def call(self, command):
            if command[0] == b"TYPE":
                return (b"+", self.typ)
            if command[:2] == [b"OBJECT", b"ENCODING"]:
                return (b"$", self.enc)
            raise AssertionError(command)
    both_ht = DumpFake(b"set", b"hashtable")
    assert dump_set_order([b"DUMP", b"k"], (b"$", b"aaa"), (b"$", b"bbb"), both_ht, both_ht) == (True, "DUMP_set_order")
    assert dump_set_order([b"DUMP", b"k"], (b"$", b"aaa"), (b"$", b"aaa"), both_ht, both_ht) == (False, None)
    assert dump_set_order([b"DUMP", b"k"], (b"$", b"aaa"), (b"$", b"bbb"),
                          DumpFake(b"set", b"listpack"), both_ht) == (False, None)
    assert dump_set_order([b"DUMP", b"k"], (b"$", b"aaa"), (b"$", b"bbb"),
                          both_ht, DumpFake(b"set", b"intset")) == (False, None)
    assert dump_set_order([b"DUMP", b"k"], (b"$", b"aaa"), (b"$", b"bbb"),
                          DumpFake(b"string", b"hashtable"), both_ht) == (False, None)
    assert dump_set_order([b"DUMP", b"k"], (b"$", b"aaa"), (b"$", b"bbb"),
                          DumpFake(b"none", b"none"), DumpFake(b"none", b"none")) == (False, None)
    assert dump_set_order([b"DUMP", b"k"], (b"$", None), (b"$", b"bbb"), both_ht, both_ht) == (False, None)
    assert dump_set_order([b"MEMORY", b"USAGE", b"k"], (b"$", b"1"), (b"$", b"2"), both_ht, both_ht) == (False, None)
    # PEXPIREAT_GT_LT_MS pins the <= boundary at 5 ms: a GT 0-vs-1 split
    # whose deadline is exactly 5 ms from the tracked expiry is tolerated, 6
    # ms is not (a `<` instead of `<=` would fail the first line, a wider
    # window the second). Non-GT/LT flags and non-0/1 splits never match.
    race = lambda dl, ms: pexpireat_ms_race([b"PEXPIREAT", b"k", str(dl).encode(), b"GT"],
                                            (b":", 1), (b":", 0), ((ms, ms), (ms, ms)))
    assert race(1000, 995) == "PEXPIREAT_GT_LT_MS"
    assert race(1001, 995) is None
    assert race(995, 1000) == "PEXPIREAT_GT_LT_MS"
    assert race(994, 1000) is None
    assert pexpireat_ms_race([b"PEXPIREAT", b"k", b"1000"],
                             (b":", 1), (b":", 0), ((995, 995), (995, 995))) is None
    assert pexpireat_ms_race([b"PEXPIREAT", b"k", b"1000", b"GT"],
                             (b":", 1), (b":", 1), ((995, 995), (995, 995))) is None
    assert pexpireat_ms_race([b"PEXPIREAT", b"k", b"1000", b"LT"],
                             (b":", 0), (b":", 1), ((995, 995), (995, 995))) == "PEXPIREAT_GT_LT_MS"
    return {"p1_deferred": "pass", "string_byte": "pass", "array_byte": "pass", "deadline_ms": "pass",
            "error_byte": "pass", "keyset_byte": "pass", "renderer": "pass", "crc64": "pass",
            "info": "pass", "client_list": "pass", "config_get": "pass", "ttl": "pass",
            "time": "pass", "keys": "pass", "scan": "pass", "randomkey": "pass", "client_id": "pass"}


def rdb_seal(body, version=80):
    data = body + version.to_bytes(2, "little")
    crc, poly, mask = 0, 0xad93d23594c935a9, (1 << 64) - 1
    for byte in data:
        for bit in (1, 2, 4, 8, 16, 32, 64, 128):
            high = bool(crc & (1 << 63)) ^ bool(byte & bit)
            crc = (crc << 1) & mask
            if high:
                crc ^= poly
    reflected = int(f"{crc:064b}"[::-1], 2)
    return data + reflected.to_bytes(8, "little")


def salted_key(salt, key):
    return b"k:" + hashlib.sha256(salt + key).hexdigest()[:24].encode() if salt else key


def salted_value(salt, value):
    return hashlib.shake_256(salt + value).digest(len(value)) if salt else value


def fixture_commands(salt=b""):
    return [[b"SET", salted_key(salt, b"lcs-a"), salted_value(salt, b"abcdef")],
            [b"SET", salted_key(salt, b"lcs-b"), salted_value(salt, b"acdf")],
            [b"LPUSH", salted_key(salt, b"fixture-list"), salted_value(salt, b"a\0b")],
            [b"SADD", salted_key(salt, b"fixture-set"), salted_value(salt, b"member")],
            [b"HSET", salted_key(salt, b"fixture-hash"), salted_value(salt, b"field"),
             salted_value(salt, b"value")]]


def embstr_boundary(key_len, volatile):
    key_header = 1 if key_len < 32 else 3 if key_len <= 255 else 5
    overhead = 8 + (key_header + key_len + 1) + 1 + (8 if volatile else 0) + 4
    return 128 - overhead


def embstr_probe_cases(now, salt=b""):
    cases = []
    for key_len in (1, 3, 7, 31, 32, 64, 255, 256):
        raw_key = b"k" + b"x" * (key_len - 1)
        key = hashlib.shake_256(salt + b":embed:" + raw_key).digest(key_len) if salt else raw_key
        for volatile in (False, True):
            boundary = embstr_boundary(key_len, volatile)
            lengths = (max(0, boundary - 1), boundary, boundary + 1) if boundary >= 1 else (0, 1)
            for length in lengths:
                value = salted_value(salt, b"a" * length)
                option = [b"PXAT", str(now + 86400000).encode()] if volatile else []
                cases.extend(([b"SET", key, value, *option],
                              [b"OBJECT", b"ENCODING", key], [b"MEMORY", b"USAGE", key]))
    return cases


def hostile_restore_payloads():
    return {
        "trailing_valid_crc": rdb_seal(b"\x00\x01ab"),
        "int8_trailing_valid_crc": rdb_seal(b"\x00\xc0\x05\x05"),
        "zero_lzf_valid_crc": rdb_seal(b"\x00\xc3\x02\x00\x00a"),
        "lzf_clen_valid_crc": rdb_seal(b"\x00\xc3\x05\x0a\x00a"),
        "lzf_len_valid_crc": rdb_seal(b"\x00\xc3\x03\x81" + (1 << 62).to_bytes(8, "big") + b"\x00ab"),
        "length_valid_crc": rdb_seal(b"\x00\x81" + (1 << 62).to_bytes(8, "big") + b"a"),
    }


SKIPPED_GRAMMAR = {
    "SHUTDOWN": "real shutdown is a final dedicated-connection probe",
    "PSYNC": "replication handshake is a dedicated-connection probe",
}


def has_value_size(entry):
    return any(n["type"] == "string" and any(word in n["name"] for word in
               ("value", "message", "element", "member", "field", "serialized"))
               for n in grammar_nodes(entry).values())


def planned_coverage(grammar):
    plan = []
    skipped = {}
    for name in surface_names():
        entry = grammar[name]
        for ident in grammar_nodes(entry):
            full = name + "/" + ident
            if name in SKIPPED_GRAMMAR:
                skipped[full] = SKIPPED_GRAMMAR[name]
                continue
            sizes = range(5) if has_value_size(entry) else (1,)
            for db in range(16):
                for size in sizes:
                    for validity in ("valid", "invalid"):
                        if validity == "invalid" and name in ("INFO", "COMMAND DOCS", "COMMAND INFO"):
                            # These optional free-form names accept any byte string.
                            continue
                        plan.append((name, ident, validity, db, size))
    return plan, skipped


def materialize_case(entry, name, target, db, size, now, salt=b""):
    lengths = (0, 110, 4096, 32769, 65537)
    value = b"a" * lengths[size]
    if salt:
        value = hashlib.shake_256(salt + name.encode() + target.encode() + bytes((db, size))).digest(len(value))
    key = salted_key(salt, b"k%02d" % size)
    def scalar(node):
        typ, label = node["type"], node["name"]
        if typ == "key":
            return salted_key(salt, b"lcs-b") if label in ("key2", "newkey", "destination") else key
        if typ in ("integer", "unix-time"):
            if "client-id" in label:
                return b"@CLIENT_ID@"
            if "numkeys" in label:
                return b"1"
            if "index2" in label or "destination-db" in label:
                return b"2"
            if "db" in label or "index" in label:
                return str(db).encode()
            if "unix" in label or typ == "unix-time":
                stamp = now + 86400000
                return str(stamp // 1000 if "seconds" in label else stamp).encode()
            if "seconds" in label:
                return b"60"
            if "milliseconds" in label:
                return b"60000"
            if label == "ttl":
                return b"60000"
            if "count" in label:
                return b"10"
            return b"1"
        if typ == "double":
            return b"1.25"
        if typ == "pattern":
            return b"*"
        if "serialized" in label:
            return b"@VALKEY_DUMP@"
        if any(word in label for word in ("value", "message", "element", "member", "field")):
            return value
        if label == "parameter":
            return b"lazyfree-lazy-expire" if name == "CONFIG SET" else b"lazyfree-*"
        if label == "connection-name":
            return b"oracle"
        if label == "section":
            return b"keyspace"
        if label == "command-name":
            return b"GET"
        if label in ("normal", "master", "replica", "pubsub"):
            return label.encode()
        return b"x"
    def build(node, path):
        ident = path + "/" + node["name"]
        if node.get("optional") and not target.startswith(ident):
            return []
        args = [node["token"].encode()] if node.get("token") else []
        if node["type"] == "oneof":
            choices = [(ident + "/" + str(i) + "/" + child["name"], child, i)
                       for i, child in enumerate(node["arguments"])]
            selected = next(((child, i) for path2, child, i in choices if target.startswith(path2)),
                            (node["arguments"][0], 0))
            return args + build(selected[0], ident + "/" + str(selected[1]))
        if node["type"] == "block":
            for i, child in enumerate(node["arguments"]):
                args += build(child, ident + "/" + str(i))
            return args
        if node["type"] == "pure-token":
            return args
        return args + [scalar(node)]
    cmd = [part.encode() for part in name.split()]
    for i, node in enumerate(entry.get("arguments", [])):
        cmd += build(node, str(i))
    if name == "CONFIG SET":
        cmd = [b"CONFIG", b"SET", b"lazyfree-lazy-expire", b"no"]
    if name == "RESTORE":
        if b"ABSTTL" in cmd:
            cmd[2] = str(now + 86400000).encode()
        if b"REPLACE" not in cmd:
            cmd.append(b"REPLACE")
    if name == "LCS" and b"WITHMATCHLEN" in cmd and b"IDX" not in cmd:
        cmd.insert(4, b"IDX")
    return cmd


def invalidate_case(cmd, node):
    result = list(cmd)
    if result[0].upper() == b"PING":
        return result + [b"ORACLE_UNKNOWN_OPTION"]
    token = node.get("token")
    if token and token.encode() in result:
        result[result.index(token.encode())] = b"ORACLE_UNKNOWN_OPTION"
    elif node["type"] in ("key", "string", "integer", "unix-time", "double", "pattern"):
        result = result[:2] if result[0].upper() in {x.encode() for x in NESTED} else result[:1]
    else:
        result.append(b"ORACLE_UNKNOWN_OPTION")
    return result


def generate(seed, count, now, salt=b"", coverage_cases=(), dump_payload=None, lcs_cap=False):
    rng = random.Random(seed)
    if dump_payload is None:
        dump_payload = rdb_seal(b"\x00\x03abc")
    grammar = json_grammar() if coverage_cases else None
    embstr_cases = embstr_probe_cases(now, salt) if lcs_cap else []
    cap_count = (3 if lcs_cap else 0) + len(embstr_cases)
    if len(coverage_cases) + cap_count > count:
        raise ValueError("coverage plan exceeds commands-per-seed")
    for name, ident, validity, db, size in coverage_cases:
        cmd = materialize_case(grammar[name], name, ident, db, size, now, salt)
        if validity == "invalid":
            cmd = invalidate_case(cmd, grammar_nodes(grammar[name])[ident])
        cmd = [dump_payload if part == b"@VALKEY_DUMP@" else part for part in cmd]
        yield db, db, cmd, validity == "invalid", (name, ident, validity, db, size)
    values = [b"a" * n for n in LENGTHS] + [b"ab" * 11, b"a" * 21, bytes(rng.randrange(256) for _ in range(65537))] + list(NUMBERS) + list(FLOATS) + [b"x\0y", b"a b"]
    size_groups = ([v for v in values if len(v) <= 110],
                   [v for v in values if 110 < len(v) <= 4096],
                   [v for v in values if 4096 < len(v) <= 32769],
                   [v for v in values if len(v) > 32769])
    prelude = (
        lambda k, v: [b"PING", b"hello"],
        lambda k, v: [b"CLIENT", b"SETNAME", b"oracle"],
        lambda k, v: [b"CLIENT", b"GETNAME"],
        lambda k, v: [b"CONFIG", b"SET", b"hz", b"20"],
        lambda k, v: [b"CONFIG", b"SET", b"hz", b"10"],
        lambda k, v: [b"CONFIG", b"SET", b"notify-keyspace-events", b"Ex"],
        lambda k, v: [b"CONFIG", b"SET", b"notify-keyspace-events", b""],
        lambda k, v: [b"CONFIG", b"SET", b"lazyfree-lazy-expire", b"yes"],
        lambda k, v: [b"CONFIG", b"SET", b"lazyfree-lazy-expire", b"no"],
        lambda k, v: [b"COMMAND", b"DOCS", b"GET"],
        lambda k, v: [b"COMMAND", b"INFO", b"GET"],
        lambda k, v: [b"FLUSHDB", b"ASYNC"],
        lambda k, v: [b"FLUSHDB", b"SYNC"],
        lambda k, v: [b"FLUSHALL", b"ASYNC"],
        lambda k, v: [b"FLUSHALL", b"SYNC"],
        lambda k, v: [b"SET", k, v, b"EX", b"60"],
        lambda k, v: [b"GETEX", k, b"PX", b"60000"],
        lambda k, v: [b"MSETEX", b"1", k, v, b"PX", b"60000"],
        lambda k, v: [b"MSETEX", b"1", k, v, b"EXAT", str((now + 60000) // 1000).encode()],
        lambda k, v: [b"MSETEX", b"1", k, v, b"KEEPTTL"],
        lambda k, v: [b"LCS", b"lcs-a", b"lcs-b", b"IDX", b"MINMATCHLEN", b"1"],
        lambda k, v: [b"RPOP", b"fixture-list", b"1"],
    )
    block_db = 0
    for i in range(count - len(coverage_cases) - cap_count):
        if len(prelude) <= i < len(prelude) + len(SURFACE):
            name = SURFACE[i - len(prelude)]
        elif i < len(prelude):
            name = "PING"
        else:
            family = rng.choices(FAMILIES, weights=FAMILY_WEIGHTS)[0]
            name = rng.choice(family)
        if i >= 16 and (i == 16 or i % 64 == 0):
            block_db = 0 if rng.randrange(4) == 0 else rng.randrange(1, 16)
        db = i % 16 if i < 16 else block_db
        conn = 16 if i < 16 or i % 97 == 0 else db
        key_index = rng.randrange(8) if rng.random() < 0.6 else rng.randrange(8, 64)
        other_index = rng.randrange(8) if rng.random() < 0.6 else rng.randrange(8, 64)
        key = b"k%02d" % key_index
        other = b"k%02d" % other_index
        if i % 41 == 0:
            key = b"k\0 *?[]"
        value_group = rng.choices(range(4), weights=(55, 20, 15, 10))[0]
        val = rng.choice(size_groups[value_group])
        if salt:
            key = salted_key(salt, key)
            other = salted_key(salt, other)
            val = hashlib.shake_256(salt + val + i.to_bytes(8, "big")).digest(len(val))
        if name == "LCS" and len(val) > 110:
            val = b"a"
        cmd = prelude[i](key, val) if i < len(prelude) else command_case(name, rng, key, other, val, now)
        if salt:
            cmd = [salted_key(salt, part) if part in (b"lcs-a", b"lcs-b", b"fixture-list",
                                                   b"fixture-set", b"fixture-hash") else part for part in cmd]
        invalid = i >= len(prelude) and rng.randrange(10) == 0
        if invalid:
            cmd = cmd[:max(1, len(cmd) - 1)]
        cmd = [dump_payload if part == b"@VALKEY_DUMP@" else part for part in cmd]
        yield conn, db, cmd, invalid, None
    if lcs_cap:
        first, second = salted_key(salt, b"lcs-a"), salted_key(salt, b"lcs-b")
        cap = salted_value(salt, b"a" * 4096)
        yield 0, 0, [b"SET", first, cap], False, None
        yield 0, 0, [b"SET", second, cap], False, None
        yield 0, 0, [b"LCS", first, second, b"LEN"], False, None
        for command in embstr_cases:
            yield 0, 0, command, False, None


def same_special(cmd, a, b, left, right, brackets=None, id_history=None):
    name = cmd[0].upper()
    if a[0] == b"-" or b[0] == b"-":
        return a == b, None
    if name == b"SCAN":
        try:
            scan_page(left, a, cmd[2:])
            scan_page(right, b, cmd[2:])
        except (ValueError, IndexError, ConnectionError, socket.timeout):
            return False, None
    if name == b"KEYS":
        try:
            for reply in (a, b):
                if reply[0] != b"*" or reply[1] is None:
                    return False, None
                values = [atom(item) for item in reply[1] if item[0] == b"$"]
                if len(values) != len(reply[1]) or len(values) != len(set(values)):
                    return False, None
        except (ValueError, TypeError):
            return False, None
    if name == b"CLIENT" and len(cmd) > 1 and cmd[1].upper() == b"LIST":
        try:
            client_rows(a)
            client_rows(b)
        except ValueError:
            return False, None
    if name == b"CONFIG" and len(cmd) > 1 and cmd[1].upper() == b"GET":
        try:
            config_pairs(a)
            config_pairs(b)
        except ValueError:
            return False, None
    if name == b"TIME" and brackets and not (time_reply_valid(a, brackets[0]) and time_reply_valid(b, brackets[1])):
        return False, None
    if name == b"CLIENT" and len(cmd) > 1 and cmd[1].upper() == b"ID":
        if a[0] != b":" or b[0] != b":" or a[1] <= 0 or b[1] <= 0:
            return False, None
        try:
            if client_id_row(left, a[1]) != client_id_row(right, b[1]):
                return False, None
        except ValueError:
            return False, None
        if id_history is not None:
            if any((a[1] < x) != (b[1] < y) or (a[1] > x) != (b[1] > y)
                   for x, y in id_history):
                return False, None
            id_history.append((a[1], b[1]))
        return True, "CLIENT_ID" if a != b else None
    if a == b:
        return True, None
    if name == b"KEYS" and a[0] == b"*" and b[0] == b"*":
        la, lb = [atom(x) for x in a[1]], [atom(x) for x in b[1]]
        if len(la) == len(set(la)) and len(lb) == len(set(lb)) and set(la) == set(lb):
            return True, "KEYS_order"
    if name == b"CONFIG" and len(cmd) > 1 and cmd[1].upper() == b"GET":
        try:
            if config_pairs(a) == config_pairs(b):
                return True, "CONFIG_GET_order"
        except ValueError:
            pass
    if name == b"INFO":
        try:
            if info_equal(a, b, brackets):
                return True, "INFO_volatile"
        except ValueError:
            pass
    if name == b"CLIENT" and len(cmd) > 1 and cmd[1].upper() == b"LIST":
        try:
            if client_rows(a) == client_rows(b):
                return True, "CLIENT_LIST_volatile"
        except ValueError:
            pass
    if name == b"SCAN" and len(cmd) >= 2:
        try:
            opts = cmd[2:]
            if scan_all(left, opts) == scan_all(right, opts):
                return True, "SCAN_page"
        except (ValueError, IndexError, ConnectionError, socket.timeout):
            pass
    # Hash iteration order differs across processes (each seeds its hash table
    # randomly), so the HGETALL family and HSCAN compare as sets, like KEYS.
    if name in (b"HKEYS", b"HVALS") and a[0] == b"*" and b[0] == b"*":
        try:
            la, lb = [atom(x) for x in a[1]], [atom(x) for x in b[1]]
            if len(la) == len(set(la)) and len(lb) == len(set(lb)) and set(la) == set(lb):
                return True, name.decode() + "_order"
        except (ValueError, TypeError):
            pass
    if name == b"HGETALL" and a[0] == b"*" and b[0] == b"*":
        try:
            if len(a[1]) % 2 or len(b[1]) % 2:
                return False, None
            pa = sorted((atom(a[1][i]), atom(a[1][i + 1])) for i in range(0, len(a[1]), 2))
            pb = sorted((atom(b[1][i]), atom(b[1][i + 1])) for i in range(0, len(b[1]), 2))
            if len(pa) == len(set(pa)) and pa == pb:
                return True, "HGETALL_order"
        except (ValueError, TypeError):
            pass
    # Set iteration order differs across processes (each seeds its hash table
    # randomly), so the member-listing replies compare as sets. STOREs reply
    # with integer counts and stay exact.
    if name in (b"SMEMBERS", b"SINTER", b"SUNION", b"SDIFF") and a[0] == b"*" and b[0] == b"*":
        try:
            la, lb = [atom(x) for x in a[1]], [atom(x) for x in b[1]]
            if len(la) == len(set(la)) and len(lb) == len(set(lb)) and set(la) == set(lb):
                return True, name.decode() + "_order"
        except (ValueError, TypeError):
            pass
    if name == b"SSCAN" and len(cmd) >= 2:
        try:
            if sscan_all(left, cmd[1:]) == sscan_all(right, cmd[1:]):
                return True, "SSCAN_page"
        except (ValueError, IndexError, ConnectionError, socket.timeout):
            pass
    if name == b"HSCAN" and len(cmd) >= 2:
        try:
            if hscan_all(left, cmd[1:]) == hscan_all(right, cmd[1:]):
                return True, "HSCAN_page"
        except (ValueError, IndexError, ConnectionError, socket.timeout):
            pass
    if name == b"TIME" and brackets and time_reply_valid(a, brackets[0]) and time_reply_valid(b, brackets[1]):
        return True, "TIME_clock"
    if name == b"RANDOMKEY" and a[0] == b[0] == b"$":
        try:
            if a[1] in keys(left) and b[1] in keys(right) and keys(left) == keys(right):
                return True, "RANDOMKEY_choice"
        except ValueError:
            pass
    return False, None


def translated_client_filter(cmd, ident):
    return [str(ident).encode() if part == b"@CLIENT_ID@" else part for part in cmd]


def run(args):
    if args.minimize and args.control_valkey_port is None:
        raise ValueError("--minimize requires --control-valkey-port")
    seed_base = int(os.environ[args.hidden_seed]) if args.hidden_seed else args.seed_base
    salt = os.environ[args.hidden_salt].encode() if args.hidden_salt else b""
    hidden = bool(args.hidden_seed or args.hidden_salt)
    out = Path(args.output)
    out.mkdir(parents=True, exist_ok=True)
    log = (out / "differential.jsonl").open("w")
    summary = Counter()
    exemptions = Counter()
    examples = {}
    expected_stubs = Counter()
    p1_deferred = Counter()
    p1_examples = {}
    grammar = json_grammar()
    plan, skipped = planned_coverage(grammar)
    coverage = Counter()
    observed_coverage = Counter()
    planned_batches = Counter()
    actual_batches = Counter()
    id_history = []
    id_pairs = []
    deadlines = {}
    total = 0
    skew = 1
    left = [Conn(args.valkey_port, i if i < 16 else 0) for i in range(17)]
    right = [Conn(args.ferro_port, i if i < 16 else 0) for i in range(17)]
    control_side = ([Conn(args.control_valkey_port, i if i < 16 else 0) for i in range(17)]
                    if args.control_valkey_port is not None else None)
    try:
        for i, (lconn, rconn) in enumerate(zip(left, right)):
            a = lconn.call([b"CLIENT", b"ID"])
            b = rconn.call([b"CLIENT", b"ID"])
            id_pairs.append((a[1] if a[0] == b":" else -1, b[1] if b[0] == b":" else -1))
            if not same_special([b"CLIENT", b"ID"], a, b, lconn, rconn, id_history=id_history)[0]:
                summary["CLIENT_ID_MAPPING"] += 1
                log.write(json.dumps({"generator_hash": GENERATOR_HASH, "bucket": "CLIENT_ID_MAPPING",
                    "connection": i, "valkey": encoded(a), "ferro": encoded(b)}) + "\n")
        for index in range(args.seeds):
            seed = seed_base + index
            deadlines.clear()
            for side in (left, right):
                side[0].call([b"FLUSHALL"])
                side[16].call([b"SELECT", b"0"])
                side[16].db = 0
                for db in range(16):
                    side[db].batch(fixture_commands(salt))
                side[0].call([b"SET", salted_key(salt, b"oracle-dump-source"), salted_value(salt, b"abc")])
            dump_payload = atom(left[0].call([b"DUMP", salted_key(salt, b"oracle-dump-source")]))
            for side in (left, right):
                side[0].call([b"DEL", salted_key(salt, b"oracle-dump-source")])
                side[0].call([b"CONFIG", b"RESETSTAT"])
            now = int(time.time() * 1000)
            seed_plan = [case for j, case in enumerate(plan) if j % 60 == index]
            work = list(generate(seed, args.commands_per_seed, now, salt, seed_plan, dump_payload,
                                 lcs_cap=index == 0))
            work = [x for x in work if x[2][0].upper() != b"SCAN"] + [x for x in work if x[2][0].upper() == b"SCAN"]
            if not hidden:
                workload_path = out / f"workload-{index:02d}.json.gz"
                with gzip.open(workload_path, "wt") as stream:
                    for connection, db, command, invalid, target in work:
                        stream.write(json.dumps({"connection": connection, "db": db,
                            "argv": encoded(command), "invalid": invalid, "target": target}) + "\n")
            crashed = False
            offset = 0
            try:
                batch_rng = random.Random(seed ^ 0xF00DBA5E)
                while offset < len(work):
                    connection, db, cmd, _ = work[offset][:4]
                    end = offset + 1
                    chosen_size = min(args.batch_size, batch_rng.choices((1, 4, 16, 64),
                                                              weights=(50, 25, 20, 5))[0])
                    planned_batches[chosen_size] += 1
                    special = {b"SCAN", b"KEYS", b"RANDOMKEY", b"TIME", b"INFO", b"CLIENT", b"CONFIG", b"OBJECT",
                               b"TTL", b"PTTL", b"EXPIRETIME", b"PEXPIRETIME", b"MEMORY", b"DUMP", b"DBSIZE"}
                    if cmd[0].upper() not in special:
                        while end < min(len(work), offset + chosen_size):
                            next_conn, next_db, next_cmd, _ = work[end][:4]
                            if (next_conn, next_db) != (connection, db) or next_cmd[0].upper() in special:
                                break
                            end += 1
                    send_delta = int(time.time() * 1000) - now
                    batch = [(it[0], it[1], rebase_stamps(it[2], now, send_delta), *it[3:])
                             for it in work[offset:end]]
                    left_replies = None
                    actual_batches[len(batch)] += 1
                    wide = any(item[2][0].upper() in (b"DBSIZE", b"KEYS", b"SCAN", b"RANDOMKEY", b"INFO") for item in batch)
                    quiesce_deadlines(deadlines, left, right, None if any(item[2][0].upper() == b"INFO" for item in batch) else db, 250)
                    for side in (left, right):
                        if connection == 16 and side[16].db != db:
                            side[16].call([b"SELECT", str(db).encode()])
                            side[16].db = db
                    if cmd[0].upper() == b"OBJECT" and len(cmd) > 2 and cmd[1].upper() == b"IDLETIME":
                        for side in (left, right):
                            side[connection].call([b"TYPE", cmd[2]])
                    left_replies = left[connection].batch([translated_client_filter(item[2], id_pairs[connection][0])
                                                           for item in batch])
                    left_times = left[connection].last_times[:]
                    bb = right[connection].batch([translated_client_filter(item[2], id_pairs[connection][1])
                                                  for item in batch])
                    right_times = right[connection].last_times[:]
                    for j, (item, a, b) in enumerate(zip(batch, left_replies, bb)):
                        _, _, command, invalid, target = item
                        coverage_case(command, db, invalid, observed_coverage, grammar)
                        if target:
                            syntax_error = a[0] == b"-" and any(x in a[1].lower() for x in
                                       (b"syntax", b"wrong number", b"unknown option", b"unknown subcommand"))
                            if (target[2] == "valid" and not syntax_error) or (target[2] == "invalid" and a[0] == b"-"):
                                coverage[target] += 1
                        report(seed, offset + j, db, command, a, b, left[connection], right[connection],
                               summary, exemptions, expected_stubs, examples, log, hidden,
                               deadlines, left_times[j], right_times[j], id_history, p1_deferred, p1_examples)
                        dl = deadline_from_command(command, left_times[j], right_times[j])
                        if dl:
                            skew = max(skew, dl[1][1] - dl[0][0])
                        update_deadlines(deadlines, db, command, a, b, left_times[j], right_times[j])
                        total += 1
                    offset = end
            except (ConnectionError, EOFError, socket.timeout, BrokenPipeError, OSError) as exc:
                # Treat a dead FerroKV (panic/abort) as a finding, record the in-flight batch, reconnect and
                # continue with the next seed; the remainder of this seed is not run.
                crashed = True
                summary["FERRO_CRASH"] += 1
                log.write(json.dumps({"generator_hash": GENERATOR_HASH, "bucket": "FERRO_CRASH",
                    "seed": None if hidden else seed, "index": offset, "error": repr(exc),
                    "batch": None if hidden else [encoded(item[2]) for item in work[offset:end]],
                    "valkey_replies": None if hidden else (encoded(left_replies) if left_replies is not None else None)}) + "\n")
                log.flush()
                for _ in range(60):
                    try:
                        fresh = [Conn(args.ferro_port, i if i < 16 else 0) for i in range(17)]
                        break
                    except OSError:
                        time.sleep(1)
                else:
                    raise
                for old in right:
                    try:
                        old.close()
                    except Exception:
                        pass
                right[:] = fresh
                for i, rconn in enumerate(right):
                    r = rconn.call([b"CLIENT", b"ID"])
                    id_pairs[i] = (id_pairs[i][0], r[1] if r[0] == b":" else -1)
                deadlines.clear()
            try:
                if crashed:
                    raise RuntimeError('snapshot skipped: FerroKV crashed during this seed')
                quiesce_deadlines(deadlines, left, right, horizon_ms=2500)
                sa, sb = snapshot(left[16]), snapshot(right[16])
                differences = snapshot_differences(sa, sb, deadlines, skew)
                if differences:
                    summary["SNAPSHOT"] += len(differences)
                    for item in differences[:20]:
                        log.write(json.dumps({"seed": None if hidden else seed, "bucket": "SNAPSHOT", "difference": None if hidden else encoded(item), "generator_hash": GENERATOR_HASH}) + "\n")
            except Exception as exc:
                summary["SNAPSHOT_ERROR"] += 1
                log.write(json.dumps({"seed": None if hidden else seed, "bucket": "SNAPSHOT_ERROR", "error": str(exc), "generator_hash": GENERATOR_HASH}) + "\n")
            if args.minimize and not hidden:
                for bucket, example in list(examples.items()):
                    if example["seed"] != seed or "reproduction" in example:
                        continue
                    window = minimize_input_window(work, example["index"] + 1, bucket, left, right, control_side)
                    repro_path = out / ("repro-" + re.sub(r"[^A-Za-z0-9]+", "_", bucket) + ".json")
                    repro_path.write_text(json.dumps({"generator_hash": GENERATOR_HASH, "bucket": bucket,
                        "seed": seed, "window": window}, indent=2) + "\n")
                    example["reproduction"] = str(repro_path)
                    if "error" in window:
                        summary["MINIMIZATION_FAILURE"] += 1
            print(f"seed_index={index} completed={total} differences={sum(summary.values())}", flush=True)
        nodes = coverage_report(coverage, grammar, plan, skipped)
        (out / "coverage.json").write_text(json.dumps({"generator_hash": GENERATOR_HASH,
            "required_cells": len(plan), "covered_cells": sum(coverage[case] > 0 for case in plan),
            "nodes": nodes}, indent=2) + "\n")
        uncovered = [name for name, row in nodes.items() if row["uncovered"]]
        if uncovered:
            summary["COVERAGE_FAILURE"] = len(uncovered)
        result = {"generator_hash": GENERATOR_HASH, "commands": total, "seeds": args.seeds,
                  "buckets": dict(summary), "exemptions": dict(exemptions), "expected_stubs": dict(expected_stubs),
                  "identity": dict(IDENTITY_DIFFS), "p1_deferred": dict(p1_deferred), "p1_deferred_examples": p1_examples,
                  "planned_batch_sizes": dict(planned_batches), "actual_batch_sizes": dict(actual_batches),
                  "uncovered_nodes": len(uncovered), "examples": examples if not hidden else {}, "hidden_seed": hidden}
        (out / "differential-summary.json").write_text(json.dumps(result, indent=2) + "\n")
        print(json.dumps({k: v for k, v in result.items() if k != "examples"}, sort_keys=True))
        return 1 if summary else 0
    finally:
        log.close()
        for side in (left, right):
            for c in side:
                c.close()
        if control_side is not None:
            for c in control_side:
                c.close()


def type_probe(left, right, key):
    """Stats-neutral TYPE probe: identical command to both endpoints; returns Valkey's reply only."""
    kind = left.call([b"TYPE", key])
    right.call([b"TYPE", key])
    return kind


def report(seed, index, db, cmd, a, b, left, right, summary, exemptions, expected_stubs, examples, log, hidden,
           deadlines, left_bracket, right_bracket, id_history, p1_deferred, p1_examples):
    name = cmd[0].upper()
    model = deadlines.get((db, cmd[1])) if len(cmd) > 1 else None
    if name in (b"TTL", b"PTTL", b"EXPIRETIME", b"PEXPIRETIME") and model and a != b and a[0] == b[0] == b":":
        equal = (ttl_reply_valid(a, model[0], left_bracket, name) and
                 ttl_reply_valid(b, model[1], right_bracket, name))
        exemption = None
    else:
        equal, exemption = same_special(cmd, a, b, left, right, (left_bracket, right_bracket), id_history)
    if exemption:
        exemptions[exemption] += 1
    if cmd[0].upper() == b"INFO" and a[0] == b[0] == b"$" and a[1] is not None and b[1] is not None:
        for name in info_identity_diffs(a, b):
            IDENTITY_DIFFS[name] += 1
    if not equal:
        signature = tuple(x.upper() for x in cmd[:2])
        if signature in STUBS or signature[:1] in STUBS:
            label = " ".join(x.decode("ascii", "replace") for x in signature)
            expected_stubs[label] += 1
            log.write(json.dumps({"generator_hash": GENERATOR_HASH, "seed": None if hidden else seed,
                "index": index, "expected_stub": label, "command": None if hidden else encoded(cmd),
                "valkey": None if hidden else encoded(a), "ferro": None if hidden else encoded(b)}) + "\n")
            return
        label = None
        key_at = 1 if cmd[0].upper() == b"DUMP" else 2
        if cmd[0].upper() in (b"DUMP", b"MEMORY", b"OBJECT") and len(cmd) > key_at:
            # Symmetric probe: the identical TYPE goes to both endpoints on the same connection at the same
            # point, so INFO counters and CLIENT LIST cmd= stay comparable. Only Valkey's reply is used.
            kind = type_probe(left, right, cmd[key_at])
            label = p1_deferred_label(cmd, kind[1]) if kind[0] == b"+" else None
            if label == "DUMP:set":
                # Hashtable-encoded sets serialize in per-process hash-seed
                # order, so their DUMP bytes differ even Valkey-vs-Valkey
                # (A/A control in the registers note): exempt only that
                # narrow case. Any other DUMP:set divergence (packed
                # encodings are deterministic) keeps label None, i.e. the
                # plain DUMP bucket, which fails loud.
                label = None
                set_equal, set_exemption = dump_set_order(cmd, a, b, left, right)
                if set_exemption is not None:
                    exemptions[set_exemption] += 1
                if set_equal:
                    return
        if label:
            p1_deferred[label] += 1
            entry = {"generator_hash": GENERATOR_HASH, "seed": None if hidden else seed, "index": index, "db": db,
                     "p1_deferred": label, "command": None if hidden else encoded(cmd),
                     "valkey": None if hidden else encoded(a), "ferro": None if hidden else encoded(b)}
            p1_examples.setdefault(label, [])
            if len(p1_examples[label]) < 3 and not hidden:
                p1_examples[label].append(entry)
            log.write(json.dumps(entry) + "\n")
            return
        bucket = pexpireat_ms_race(cmd, a, b, model) or command_name(cmd)
        summary[bucket] += 1
        entry = {"generator_hash": GENERATOR_HASH, "seed": None if hidden else seed, "index": index, "db": db,
                 "bucket": bucket, "command": None if hidden else encoded(cmd),
                 "valkey": None if hidden else encoded(a), "ferro": None if hidden else encoded(b)}
        examples.setdefault(bucket, entry)
        log.write(json.dumps(entry) + "\n")


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--valkey-port", type=int, default=16500)
    p.add_argument("--ferro-port", type=int, default=16501)
    p.add_argument("--seed-base", type=int, default=10000)
    p.add_argument("--hidden-seed", metavar="ENV_VAR")
    p.add_argument("--hidden-salt", metavar="ENV_VAR")
    p.add_argument("--self-test", action="store_true")
    p.add_argument("--seeds", type=int, default=60)
    p.add_argument("--commands-per-seed", type=int, default=5000)
    p.add_argument("--batch-size", type=int, default=64)
    p.add_argument("--minimize", action="store_true")
    p.add_argument("--control-valkey-port", type=int)
    p.add_argument("--output", default="../artifacts/p0-6a/oracles")
    args = p.parse_args()
    if args.self_test:
        print(json.dumps({"generator_hash": GENERATOR_HASH, "self_tests": comparator_selftests()}))
        return 0
    return run(args)


if __name__ == "__main__":
    raise SystemExit(main())
