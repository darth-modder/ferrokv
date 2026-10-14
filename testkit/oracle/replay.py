#!/usr/bin/env python3
"""Capture SYNC propagation and cross replay it into clean servers."""
from __future__ import annotations

import argparse
from collections import Counter
import json
import os
from pathlib import Path
import socket
import sys
import threading
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
from differential import Conn, GENERATOR_HASH, deadline_from_command, encoded, fixture_commands, generate, json_grammar, parse, planned_coverage, quiesce_deadlines, salted_key, salted_value, snapshot, translated_client_filter, update_deadlines, wire


def canonical_stream(commands):
    """Return db/argv units, retaining transaction boundaries."""
    db = 0
    units = []
    transaction = None
    for cmd in commands:
        if not cmd:
            raise ValueError("empty propagation command")
        verb = cmd[0].upper()
        if verb in (b"PING", b"REPLCONF"):
            continue
        if verb == b"SELECT":
            if len(cmd) != 2 or not cmd[1].isdigit():
                raise ValueError("bad propagated SELECT")
            db = int(cmd[1])
            if not 0 <= db < 16:
                raise ValueError("propagated DB outside 0..15")
            continue
        unit = (db, tuple(cmd))
        if verb == b"MULTI":
            if transaction is not None:
                raise ValueError("nested MULTI")
            transaction = [unit]
        elif verb == b"EXEC":
            if transaction is None:
                raise ValueError("EXEC without MULTI")
            transaction.append(unit)
            units.append(tuple(transaction))
            transaction = None
        elif transaction is not None:
            transaction.append(unit)
        else:
            units.append(unit)
    if transaction is not None:
        raise ValueError("unterminated MULTI")
    # Expiry-originated DEL/UNLINK of distinct keys land in the stream in the server's own
    # reclaim order (activeExpireCycle walks DBs from a rotating cursor). Adjacent bare
    # single-key deletions commute, so they are compared as a sorted run; counts and verbs stay exact.
    def bare_delete(unit):
        return (len(unit) == 2 and isinstance(unit[1], tuple) and len(unit[1]) == 2
                and unit[1][0].upper() in (b"DEL", b"UNLINK"))
    result, run = [], []
    for unit in units:
        if bare_delete(unit):
            run.append(unit)
            continue
        result.extend(sorted(run))
        run = []
        result.append(unit)
    result.extend(sorted(run))
    return result


def stream_form_diff(valkey_stream, ferro_stream, relative_ranges=None):
    relative_ranges = relative_ranges or {}
    left, right = canonical_stream(valkey_stream), canonical_stream(ferro_stream)
    if left == right:
        return None
    def equivalent(a, b):
        if a == b:
            return True
        if isinstance(a, tuple) and isinstance(b, tuple) and a and b and isinstance(a[0], tuple):
            return len(a) == len(b) and all(equivalent(x, y) for x, y in zip(a, b))
        if not (isinstance(a, tuple) and isinstance(b, tuple) and len(a) == len(b) == 2):
            return False
        db_a, cmd_a = a
        db_b, cmd_b = b
        if db_a != db_b or len(cmd_a) != len(cmd_b) or len(cmd_a) < 3:
            return False
        indices = []
        verb = cmd_a[0].upper()
        if verb in (b"PEXPIREAT", b"EXPIREAT") and cmd_b[0].upper() == verb:
            indices = [2]
        elif verb == b"RESTORE" and cmd_b[0].upper() == verb and b"ABSTTL" in [x.upper() for x in cmd_a[4:]]:
            indices = [2]
        elif verb in (b"SET", b"GETEX", b"MSETEX") and cmd_b[0].upper() == verb:
            indices = [i + 1 for i, value in enumerate(cmd_a[:-1]) if value.upper() in (b"PXAT", b"EXAT")]
        if len(indices) != 1:
            return False
        index = indices[0]
        if any(x != y for i, (x, y) in enumerate(zip(cmd_a, cmd_b)) if i != index):
            return False
        key = cmd_a[2] if verb == b"MSETEX" else cmd_a[1]
        ranges = relative_ranges.get((db_a, key), [])
        try:
            va, vb = int(cmd_a[index]), int(cmd_b[index])
        except ValueError:
            return False
        if verb == b"EXPIREAT" or cmd_a[index - 1].upper() == b"EXAT":
            va, vb = va * 1000, vb * 1000
        return any(l0 - 1 <= va <= l1 + 1 and r0 - 1 <= vb <= r1 + 1
                   for (l0, l1), (r0, r1) in ranges)
    for i, (a, b) in enumerate(zip(left, right)):
        if not equivalent(a, b):
            return {"index": i, "valkey": encoded(a), "ferro": encoded(b)}
    if len(left) == len(right):
        return None
    return {"index": min(len(left), len(right)), "valkey_length": len(left), "ferro_length": len(right)}


def stream_selftests():
    base = [[b"SELECT", b"2"], [b"SET", b"k", b"v"]]
    assert canonical_stream(base) == [(2, (b"SET", b"k", b"v"))]
    assert stream_form_diff(base, [[b"SELECT", b"2"], [b"SET", b"k", b"w"]])
    assert stream_form_diff([[b"DEL", b"missing"]], [])
    assert stream_form_diff([[b"MULTI"], [b"UNLINK", b"k"], [b"EXEC"]], [[b"UNLINK", b"k"]])
    a = [[b"SET", b"k", b"v", b"PXAT", b"1000"]]
    b = [[b"SET", b"k", b"v", b"PXAT", b"1001"]]
    assert stream_form_diff(a, b, {(0, b"k"): [((1000, 1000), (1001, 1001))]}) is None
    assert stream_form_diff(a, b) is not None
    ma = [[b"MSETEX", b"1", b"k", b"v", b"PXAT", b"1000"]]
    mb = [[b"MSETEX", b"1", b"k", b"v", b"PXAT", b"1001"]]
    assert stream_form_diff(ma, mb, {(0, b"k"): [((1000, 1000), (1001, 1001))]}) is None
    ra = [[b"RESTORE", b"k", b"1000", b"payload", b"ABSTTL"]]
    rb = [[b"RESTORE", b"k", b"1001", b"payload", b"ABSTTL"]]
    assert stream_form_diff(ra, rb, {(0, b"k"): [((1000, 1000), (1001, 1001))]}) is None
    assert unequal({(0, b"k"): (b"string", b"v", 1000)},
                   {(0, b"k"): (b"string", b"w", 1000)})
    assert unequal({(0, b"k"): (b"string", b"v", 1000)},
                   {(0, b"k"): (b"string", b"v", 1001)})
    # active-expiry probe: all accept -> run; one rejects -> skip with the reason and switch accepted ones back
    class FakeConn:
        def __init__(self, ok):
            self.ok, self.sent = ok, []
        def call(self, cmd):
            self.sent.append(cmd[-1])
            return (b"+", b"OK") if self.ok else (b"-", b"ERR unknown subcommand")
    good, bad = FakeConn(True), FakeConn(False)
    assert probe_active_expiry([("a", good), ("b", FakeConn(True))])[0] is True
    enabled, reason = probe_active_expiry([("a", good), ("b", bad)])
    assert not enabled and "b:" in reason and good.sent[-1] == b"1"
    ex = Examples(False, 3)
    for n in range(5):
        ex.add("stream_form", n, b"k", 0, [(0, 0, [b"SET", b"k", b"v"], 0, 0)], [[[b"SET", b"k", b"v"]], []], index=0)
    assert len(ex.rows["stream_form"]) == 3 and ex.counts["stream_form"] == 5
    assert "Example 3" in ex.markdown("h") and "Example 4" not in ex.markdown("h")
    assert not Examples(True).rows.get("x") and Examples(True).markdown("h")
    return {"active_expiry_probe": "pass", "bucket_examples": "pass", "byte": "pass", "missing_del": "pass", "multi_group": "pass",
            "relative_bracket": "pass", "absolute_deadline": "pass", "snapshot_value": "pass",
            "snapshot_ttl": "pass"}


def probe_active_expiry(conns):
    """DEBUG SET-ACTIVE-EXPIRE 0 on every server. Returns (enabled, reason). If any server rejects it the
    slice is skipped with the reason, and servers that accepted are switched back on."""
    rejected = []
    for name, conn in conns:
        try:
            reply = conn.call([b"DEBUG", b"SET-ACTIVE-EXPIRE", b"0"])
        except Exception as exc:  # connection failure counts as a rejection
            reply = (b"-", repr(exc).encode())
        if reply[0] != b"+":
            rejected.append(name + ": " + repr(reply[1])[:80])
    if rejected:
        set_active_expiry(conns, b"1")
        return False, "skipped: DEBUG SET-ACTIVE-EXPIRE rejected by " + "; ".join(rejected)
    return True, "run: DEBUG SET-ACTIVE-EXPIRE 0 accepted by all servers"


def set_active_expiry(conns, flag):
    for _, conn in conns:
        try:
            conn.call([b"DEBUG", b"SET-ACTIVE-EXPIRE", flag])
        except Exception:
            pass


def flat_units(unit):
    """(db, argv) pairs inside a canonical unit (a transaction is a tuple of pairs)."""
    return [unit] if isinstance(unit[1], tuple) else list(unit)


def text(x):
    """Compact printable rendering of bytes / nested argv (for replay-buckets.md)."""
    if isinstance(x, bytes):
        return repr(x.decode("latin1")) if len(x) <= 60 else repr(x[:60].decode("latin1")) + "...(%d B)" % len(x)
    if isinstance(x, (tuple, list)):
        return "[" + " ".join(text(y) for y in x) + "]"
    return repr(x)


class Examples:
    """Up to `per_bucket` concrete reproductions per bucket: input command window, both stream fragments,
    snapshot difference. Suppressed in hidden mode (counts only)."""
    def __init__(self, hidden, per_bucket=3):
        self.hidden, self.per_bucket, self.rows, self.counts = hidden, per_bucket, {}, Counter()

    def add(self, bucket, seed, key=None, db=None, workload=None, streams=None, index=None, difference=None, note=None):
        self.counts[bucket] += 1
        rows = self.rows.setdefault(bucket, [])
        if self.hidden or len(rows) >= self.per_bucket:
            return
        window = []
        if workload is not None and key is not None:
            hits = [w for w in workload if key in w[2][1:] and (db is None or w[1] == db)]
            window = ["db%d %s" % (w[1], text(w[2])) for w in hits[-8:]]
        fragments = {}
        if streams is not None:
            for name, stream in zip(("valkey_stream", "ferro_stream"), streams):
                try:
                    units = canonical_stream(stream)
                except ValueError as exc:
                    fragments[name] = ["unparsable: " + str(exc)]
                    continue
                if index is not None:
                    chosen = units[max(0, index - 3):index + 4]
                else:
                    chosen = [u for u in units if key is not None and
                              any(key in x[1][1:] for x in flat_units(u))][-6:]
                fragments[name] = [text(u) for u in chosen]
        rows.append({"seed": seed, "key": text(key) if key is not None else None, "db": db,
                     "command_window": window, "stream_fragments": fragments,
                     "snapshot_difference": [text(d) for d in difference] if difference is not None else None,
                     "note": note})

    def markdown(self, generator_hash):
        lines = ["# Replay buckets", "", f"Generator hash `{generator_hash}`.", ""]
        if self.hidden:
            lines += ["Hidden-seed run: key/value bytes and seeds are suppressed; counts only.", ""]
        for bucket in sorted(self.counts):
            lines += [f"## {bucket}: {self.counts[bucket]} seed(s)", ""]
            for n, row in enumerate(self.rows.get(bucket, []), 1):
                lines += [f"### Example {n} (seed {row['seed']}, db {row['db']}, key {row['key']})", ""]
                if row["note"]:
                    lines += ["Note: " + str(row["note"]), ""]
                lines += ["Command window (input commands naming the key, oldest first):", "```"] + row["command_window"] + ["```"]
                for name, frag in row["stream_fragments"].items():
                    lines += [name + " (canonical db/argv units):", "```"] + [str(u) for u in frag] + ["```"]
                lines += ["Snapshot difference ((db, key) -> (valkey-state, other-state)):", "```"] + (row["snapshot_difference"] or ["(none)"]) + ["```", ""]
        return "\n".join(lines) + "\n"


class Capture:
    def __init__(self, port, empty_rdb=False, replica_db=0):
        self.sock = socket.create_connection(("127.0.0.1", port), 10)
        self.sock.settimeout(20)
        if replica_db:
            self.sock.sendall(wire([b"SELECT", str(replica_db).encode()]))
            selection = bytearray()
            while True:
                try:
                    reply, end = parse(selection)
                    if reply != (b"+", b"OK"):
                        raise ValueError("replica pre-SYNC SELECT rejected")
                    selection = selection[end:]
                    break
                except EOFError:
                    selection.extend(self.sock.recv(65536))
            if selection:
                raise ValueError("unexpected pre-SYNC bytes")
        self.sock.sendall(wire([b"SYNC"]))
        buffer = bytearray()
        while b"\r\n" not in buffer:
            buffer.extend(self.sock.recv(65536))
        end = buffer.index(b"\r\n")
        header = bytes(buffer[:end]).lstrip(b"\r\n")
        if not header.startswith(b"$"):
            raise ValueError("SYNC header: " + repr(header))
        count = int(header[1:])
        buffer = buffer[end + 2:]
        while len(buffer) < count:
            buffer.extend(self.sock.recv(65536))
        self.rdb_bytes = count
        if empty_rdb and not bytes(buffer[:count]).startswith((b"REDIS", b"VALKEY")):
            raise ValueError("Valkey SYNC did not supply RDB")
        if not empty_rdb and count != 0:
            raise ValueError("FerroKV SYNC-lite preamble was not $0")
        self.raw = bytearray(buffer[count:])
        self.pos = 0
        self.polled = 0
        self.error = None
        self.stop = threading.Event()
        self.sock.settimeout(0.1)
        self.thread = threading.Thread(target=self._read, daemon=True)
        self.thread.start()

    def _read(self):
        try:
            while not self.stop.is_set():
                try:
                    data = self.sock.recv(262144)
                except socket.timeout:
                    continue
                if not data:
                    break
                self.raw.extend(data)
        except Exception as exc:
            self.error = str(exc)

    def poll(self):
        """Commands whose frames are complete since the last poll (live replay feed); PING dropped as in finish()."""
        out = []
        tail = bytes(self.raw[self.pos:])
        pos = 0
        while pos < len(tail):
            try:
                value, end = parse(tail, pos)
            except EOFError:
                break
            pos = end
            if value[0] != b"*" or value[1] is None or any(i[0] not in (b"$", b"+") or i[1] is None for i in value[1]):
                raise ValueError("bad replication frame")
            args = [i[1] for i in value[1]]
            if args and args[0].upper() != b"PING":
                out.append(args)
        self.pos += pos
        self.polled += len(out)
        return out

    def finish(self):
        time.sleep(0.2)
        self.stop.set()
        self.thread.join(2)
        self.sock.close()
        if self.error:
            raise ValueError(self.error)
        commands = []
        pos = 0
        while pos < len(self.raw):
            try:
                value, end = parse(self.raw, pos)
            except EOFError as exc:
                raise ValueError("truncated replication stream") from exc
            pos = end
            if value[0] != b"*" or value[1] is None:
                raise ValueError("non-array replication frame")
            args = []
            for item in value[1]:
                if item[0] not in (b"$", b"+") or item[1] is None:
                    raise ValueError("non-string replication argument")
                args.append(item[1])
            if args and args[0].upper() != b"PING":
                commands.append(args)
        return commands


def apply(conn, commands, strict=True):
    """Feed propagated commands to a replay target. strict=True raises on the first rejected
    command (used for window minimisation); strict=False skips it and returns the rejections,
    so the final-state comparison still runs and the invalid propagation is its own finding."""
    rejected = []
    for offset in range(0, len(commands), 64):
        replies = conn.batch(commands[offset:offset + 64])
        for cmd, reply in zip(commands[offset:offset + 64], replies):
            if reply[0] == b"-":
                if strict:
                    raise ValueError("replay rejected " + repr(cmd[:3]) + ": " + repr(reply))
                rejected.append((cmd, reply))
    return rejected


def digest(conn):
    r = conn.call([b"DEBUG", b"DIGEST"])
    return r if r[0] != b"-" else None


def unequal(a, b, relative_ranges=None, skew=0):
    """Snapshot diff. With relative_ranges (cross-server comparisons only), a key whose
    deadline came from a relative TTL command may differ in expire by the two servers'
    clock brackets; value and type remain exact and both expires must lie in the union."""
    out = []
    for k in sorted(a.keys() | b.keys()):
        x, y = a.get(k), b.get(k)
        if x == y:
            continue
        ranges = (relative_ranges or {}).get(k)
        if ranges and x and y and x[:2] == y[:2] and isinstance(x[2], int) and isinstance(y[2], int):
            bounds = [iv for entry in ranges for iv in (entry if isinstance(entry[0], tuple) else (entry,))]
            lo, hi = min(i[0] for i in bounds), max(i[1] for i in bounds)
            if lo <= x[2] <= hi and lo <= y[2] <= hi:
                continue
        if (relative_ranges is not None and x and y and x[:2] == y[:2] and isinstance(x[2], int)
                and isinstance(y[2], int) and abs(x[2] - y[2]) <= skew):
            # same value, both volatile; skew = widest two-server execution span of any relative TTL command
            # (covers deadlines carried across keys by COPY/RENAME/MOVE)
            continue
        out.append((k, x, y))
    return out


def quiesce_snapshot(deadlines, connections):
    now = time.time_ns() // 1_000_000
    due = [(key, max(pair[0][1], pair[1][1])) for key, pair in deadlines.items()
           if max(pair[0][1], pair[1][1]) <= now + 2500]
    if due:
        until = max(value for _, value in due) + 251
        delay = (until - now) / 1000
        if delay > 0:
            time.sleep(delay)
        for (db, key), _ in due:
            for conn in connections:
                conn.call([b"SELECT", str(db).encode()])
                conn.call([b"EXISTS", key])
            deadlines.pop((db, key), None)


def deadline_in_window(deadlines, start, end):
    return any(start - 250 <= bound <= end + 250 for pair in deadlines.values()
               for interval in pair for bound in interval)


def needs_active_expiry_switch(cmd):
    if cmd[0].upper() not in (b"PEXPIRE", b"PSETEX") or len(cmd) < 3:
        return False
    try:
        return 0 < int(cmd[2]) < 1000
    except ValueError:
        return False


def first_cross_window(stream, valkey, ferro, control_valkey):
    """Find the shortest suffix of the first divergent stream prefix."""
    def reset(*connections):
        for conn in connections:
            conn.call([b"FLUSHALL"])
            conn.call([b"SELECT", b"0"])
    def trial(commands, control=False):
        reset(valkey, control_valkey if control else ferro)
        try:
            apply(valkey, commands)
            apply(control_valkey if control else ferro, commands)
            a = snapshot(valkey)
            b = snapshot(control_valkey if control else ferro)
            return unequal(a, b)
        except (ValueError, ConnectionError, socket.timeout):
            return []
    reset(valkey, ferro)
    end = None
    for i, command in enumerate(stream):
        apply(valkey, [command])
        apply(ferro, [command])
        if unequal(snapshot(valkey), snapshot(ferro)):
            end = i + 1
            break
    if end is None:
        return None
    for start in range(end - 1, -1, -1):
        segment = stream[start:end]
        differences = [trial(segment) for _ in range(3)]
        if all(differences):
            clean = not trial(segment, control=True)
            return {"start": start, "end": end, "commands": encoded(segment),
                    "propagated_bytes_hex": b"".join(wire(command) for command in segment).hex(),
                    "difference": encoded(differences[0][:5]), "reproductions": 3,
                    "valkey_control_clean": clean}
    return {"start": 0, "end": end, "error": "no stable contiguous reproduction"}


def run(args):
    base = int(os.environ[args.hidden_seed]) if args.hidden_seed else args.seed_base
    salt = os.environ[args.hidden_salt].encode() if args.hidden_salt else b""
    hidden = bool(args.hidden_seed or args.hidden_salt)
    out = Path(args.output)
    out.mkdir(parents=True, exist_ok=True)
    log = (out / "replay.jsonl").open("w")
    summary = Counter()
    total = 0
    skipped_total = 0
    expiry_ran_total = 0
    minimized = set()
    plan, _ = planned_coverage(json_grammar())
    sources = [[Conn(port, i if i < 16 else 0) for i in range(17)] for port in (args.valkey_port, args.ferro_port)]
    source_ids = [[conn.call([b"CLIENT", b"ID"])[1] for conn in side] for side in sources]
    replay_v = Conn(args.replay_valkey_port)
    replay_fv = Conn(args.replay_ferro_valkey_port)
    replay_f = Conn(args.replay_ferro_port)
    examples = Examples(bool(args.hidden_seed or args.hidden_salt))
    expiry_conns = [("valkey:%d" % args.valkey_port, sources[0][0]), ("ferro:%d" % args.ferro_port, sources[1][0]),
                    ("replay-valkey:%d" % args.replay_valkey_port, replay_v),
                    ("replay-ferro-valkey:%d" % args.replay_ferro_valkey_port, replay_fv),
                    ("replay-ferro:%d" % args.replay_ferro_port, replay_f)]
    # Probe at start-up: the UNLINK/DEL expiry-stream slice needs active expiry off on both primaries and
    # on the replay targets (so targets cannot self-expire).
    expiry_slice, expiry_reason = probe_active_expiry(expiry_conns)
    print("active_expiry_slice: " + expiry_reason, flush=True)
    try:
        for ix in range(args.seeds):
            seed = base + ix
            try:
                for side in sources:
                    side[0].call([b"FLUSHALL"])
                    side[16].call([b"SELECT", b"0"])
                    side[16].db = 0
                # The only CONFIG SET the generator issues is lazyfree-lazy-expire (DEL vs UNLINK form of expiry
                # propagation); restore the 9.x default so seeds do not inherit each other's setting. FerroKV
                # rejects it as unknown (a separate finding), so errors are ignored.
                for conn in [side[0] for side in sources] + [replay_v, replay_fv, replay_f]:
                    conn.call([b"CONFIG", b"SET", b"lazyfree-lazy-expire", b"yes"])
                for conn in (replay_v, replay_fv, replay_f):
                    conn.call([b"FLUSHALL"])
                    conn.call([b"SELECT", b"0"])
                sources[0][0].call([b"SET", salted_key(salt, b"oracle-dump-source"), salted_value(salt, b"abc")])
                dump_payload = sources[0][0].call([b"DUMP", salted_key(salt, b"oracle-dump-source")])[1]
                sources[0][0].call([b"FLUSHALL"])
                captures = [Capture(args.valkey_port, empty_rdb=True),
                            Capture(args.ferro_port, empty_rdb=args.ferro_source_valkey)]
                now = int(time.time() * 1000)
                seed_plan = [case for j, case in enumerate(plan) if j % 60 == ix]
                generated = list(generate(seed, args.commands_per_seed, now, salt, seed_plan, dump_payload,
                                          lcs_cap=ix == 0))
                skipped_expiry = ([] if expiry_slice else
                                  [item for item in generated if needs_active_expiry_switch(item[2])])
                skipped_total += len(skipped_expiry)
                workload = [item for item in generated if expiry_slice or not needs_active_expiry_switch(item[2])]
                ran_expiry = sum(1 for item in workload if needs_active_expiry_switch(item[2]))
                expiry_ran_total += ran_expiry
                workload = [x for x in workload if x[2][0].upper() != b"SCAN"] + [x for x in workload if x[2][0].upper() == b"SCAN"]
                for side in sources:
                    for db in range(16):
                        side[db].batch(fixture_commands(salt))
                relative_ranges = {}
                deadlines = {}
                skew = 1
                # Replay targets are fed while the workload runs (never in a burst after it): a target that
                # applied the stream minutes later would lazily expire keys the source still held.
                rejections = {"V(Vstream)": [], "V(Fstream)": [], "F(Vstream)": []}
                fed = [[], []]
                def feed():
                    for i in (0, 1):
                        fed[i].extend(captures[i].poll())
                    new0, new1 = fed[0][done[0]:], fed[1][done[1]:]
                    done[0], done[1] = len(fed[0]), len(fed[1])
                    if new0:
                        rejections["V(Vstream)"].extend(apply(replay_v, new0, False))
                        rejections["F(Vstream)"].extend(apply(replay_f, new0, False))
                    if new1:
                        rejections["V(Fstream)"].extend(apply(replay_fv, new1, False))
                done = [0, 0]
                step = 0
                for connection, db, cmd, _, _ in workload:
                    brackets = []
                    replies = []
                    # Design out the expiry race: no command runs within 250 ms of a modelled deadline.
                    quiesce_deadlines(deadlines, sources[0], sources[1], None, 250)
                    for side_index, side in enumerate(sources):
                        if connection == 16 and side[16].db != db:
                            side[16].call([b"SELECT", str(db).encode()])
                            side[16].db = db
                        start = time.time_ns() // 1_000_000
                        replies.append(side[connection].call(translated_client_filter(cmd,
                                                                                      source_ids[side_index][connection])))
                        brackets.append((start, time.time_ns() // 1_000_000))
                    if len(cmd) > 1:
                        deadline = deadline_from_command(cmd, brackets[0], brackets[1])
                        relative = (cmd[0].upper() in (b"EXPIRE", b"PEXPIRE", b"SETEX", b"PSETEX") or
                                    any(part.upper() in (b"EX", b"PX") for part in cmd[2:]) or
                                    (cmd[0].upper() == b"RESTORE" and len(cmd) > 2 and cmd[2] != b"0" and
                                     b"ABSTTL" not in [part.upper() for part in cmd]))
                        if deadline and relative:
                            skew = max(skew, deadline[1][1] - deadline[0][0])
                            relative_ranges.setdefault((db, cmd[1]), []).append(deadline)
                        if cmd[0].upper() == b"MSETEX":
                            try:
                                pairs = int(cmd[1])
                                opts = [part.upper() for part in cmd[2 + 2 * pairs:]]
                                for token, scale in ((b"EX", 1000), (b"PX", 1)):
                                    if token in opts:
                                        ttl = int(opts[opts.index(token) + 1]) * scale
                                        bounds = ((brackets[0][0] + ttl, brackets[0][1] + ttl),
                                                  (brackets[1][0] + ttl, brackets[1][1] + ttl))
                                        for i in range(pairs):
                                            relative_ranges.setdefault((db, cmd[2 + 2 * i]), []).append(bounds)
                                        break
                            except (ValueError, IndexError):
                                pass
                    update_deadlines(deadlines, db, cmd, replies[0], replies[1], brackets[0], brackets[1])
                    total += 1
                    step += 1
                    if step % 4 == 0:
                        feed()
                # no deadline may fall inside the capture-close window either (an active-expiry DEL would reach
                # only one stream): drain everything due within 1.5 s, then feed, then close
                quiesce_deadlines(deadlines, sources[0], sources[1], None, 1500)
                feed()
                streams = [capture.finish() for capture in captures]
                form = stream_form_diff(*streams, relative_ranges)
                if form:
                    summary["stream_form"] += 1
                    idx = form["index"]
                    left_units = canonical_stream(streams[0])
                    hint = None
                    for u in (left_units[idx:idx + 1] + canonical_stream(streams[1])[idx:idx + 1]):
                        for x in flat_units(u):
                            if len(x[1]) > 1:
                                hint, hint_db = x[1][1], x[0]
                                break
                        if hint:
                            break
                    examples.add("stream_form", seed, hint, hint_db if hint else None, workload, streams, index=idx,
                                 note="index %d of the canonical (db, argv) units" % idx)
                event = {"seed": None if hidden else seed, "generator_hash": GENERATOR_HASH,
                         "generated_commands": len(generated), "input_commands": len(workload),
                         "skipped_active_expiry_commands": len(skipped_expiry),
                         "valkey_stream_commands": len(streams[0]), "ferro_stream_commands": len(streams[1]),
                         "rdb_bytes": [capture.rdb_bytes for capture in captures],
                         "stream_form_difference": None if hidden else form,
                         "active_expiry_slice": expiry_reason, "active_expiry_commands_run": ran_expiry}
                try:
                    # tail not yet fed (finish() parsed everything the live polls had not)
                    tail0, tail1 = streams[0][len(fed[0]):], streams[1][len(fed[1]):]
                    rejections["V(Vstream)"].extend(apply(replay_v, tail0, False))
                    rejections["F(Vstream)"].extend(apply(replay_f, tail0, False))
                    rejections["V(Fstream)"].extend(apply(replay_fv, tail1, False))
                    for name, rows in rejections.items():
                        if rows:
                            summary["replay_rejected_" + name] += 1
                            rcmd = rows[0][0]
                            examples.add("replay_rejected_" + name, seed, rcmd[1] if len(rcmd) > 1 else None, None,
                                         workload, streams, note="first rejection %r -> %r (%d total)" % (
                                             encoded(rcmd[:4]), encoded(rows[0][1]), len(rows)))
                            event["replay_rejected_" + name] = {"count": len(rows), "first": None if hidden else
                                [encoded(rows[0][0][:4]), encoded(rows[0][1])]}
                    all_conns = [sources[0][16], sources[1][16], replay_v, replay_fv, replay_f]
                    for attempt in range(4):
                        # a snapshot that overlaps a deadline is invalid, not a finding: re-quiesce and retake
                        quiesce_snapshot(deadlines, all_conns)
                        snapshot_start = time.time_ns() // 1_000_000
                        original_v, original_f = snapshot(sources[0][16]), snapshot(sources[1][16])
                        replayed_v, replayed_fv, replayed_f = snapshot(replay_v), snapshot(replay_fv), snapshot(replay_f)
                        da, db = digest(sources[0][16]), digest(replay_v)
                        snapshot_end = time.time_ns() // 1_000_000
                        if not deadline_in_window(deadlines, snapshot_start, snapshot_end):
                            break
                    else:
                        summary["snapshot_race"] += 1
                        examples.add("snapshot_race", seed, note="snapshot overlapped a modelled deadline 4 times")
                        event["snapshot_race"] = True
                    event["snapshot_attempts"] = attempt + 1
                    comparisons = {
                        "V(Vstream)_liveV": unequal(original_v, replayed_v),
                        "V(Fstream)_liveV": unequal(original_v, replayed_fv, relative_ranges, skew),
                        "F(Vstream)_liveV": unequal(original_v, replayed_f),
                        "liveF_snapshot": unequal(original_v, original_f, relative_ranges, skew),
                    }
                    for name, differences in comparisons.items():
                        if differences:
                            summary[name] += 1
                            (kdb, kkey), kx, ky = differences[0]
                            examples.add(name, seed, kkey, kdb, workload, streams, difference=differences[:3],
                                         note="%d differing keys" % len(differences))
                            event[name] = {"count": len(differences), "sample": None if hidden else encoded(differences[:5])}
                    event["debug_digest_equal"] = da == db if da and db else None
                    if da and db and da != db:
                        summary["digest"] += 1
                        examples.add("digest", seed, note="DEBUG DIGEST of live Valkey != V(Vstream) target")
                    if comparisons["F(Vstream)_liveV"] and args.minimize and "F(Vstream)_liveV" not in minimized:
                        window = first_cross_window(streams[0], replay_v, replay_f, replay_fv)
                        event["minimal_window"] = None if hidden else window
                        if window and window.get("reproductions") == 3 and window.get("valkey_control_clean"):
                            minimized.add("F(Vstream)_liveV")
                        else:
                            summary["minimization_failure"] += 1
                            examples.add("minimization_failure", seed, note=json.dumps(window)[:300] if window else None)
                except Exception as exc:
                    summary["replay_error"] += 1
                    examples.add("replay_error", seed, note=str(exc)[:300])
                    event["error"] = str(exc)
            except (ConnectionError, EOFError, socket.timeout, OSError) as exc:
                # FerroKV died (panic/abort) while this seed ran: record it, reconnect, go on.
                summary["ferro_crash"] += 1
                examples.add("ferro_crash", seed, note=repr(exc)[:300])
                log.write(json.dumps({"seed": None if hidden else seed, "generator_hash": GENERATOR_HASH,
                                      "ferro_crash": repr(exc)}) + "\n")
                log.flush()
                for capture in locals().get("captures", []):
                    try:
                        if capture.thread.is_alive():
                            capture.finish()
                    except Exception:
                        pass
                for _ in range(60):
                    try:
                        fresh = [Conn(args.ferro_port, i if i < 16 else 0) for i in range(17)]
                        fresh_replay = Conn(args.replay_ferro_port)
                        break
                    except OSError:
                        time.sleep(1)
                else:
                    raise
                for conn in sources[1] + [replay_f]:
                    try:
                        conn.close()
                    except Exception:
                        pass
                sources[1][:] = fresh
                source_ids[1][:] = [conn.call([b"CLIENT", b"ID"])[1] for conn in fresh]
                replay_f = fresh_replay
                continue
            log.write(json.dumps(event) + "\n")
            log.flush()
            print(f"seed_index={ix} input={total} replay_differences={sum(summary.values())}", flush=True)
        result = {"generator_hash": GENERATOR_HASH, "input_commands": total, "seeds": args.seeds,
                  "buckets": dict(summary), "hidden_seed": hidden,
                  "active_expiry_slice": expiry_reason,
                  "active_expiry_commands_run": expiry_ran_total,
                  "skipped_active_expiry_commands": skipped_total,
                  "p1_deferred": "not applicable: replay compares streams and snapshots, never MEMORY USAGE / "
                                 "OBJECT ENCODING / DUMP replies (see differential-summary.json)"}
        (out / "replay-buckets.md").write_text(examples.markdown(GENERATOR_HASH))
        (out / "replay-summary.json").write_text(json.dumps(result, indent=2) + "\n")
        print(json.dumps(result, sort_keys=True))
        return 1 if summary else 0
    finally:
        if expiry_slice:
            set_active_expiry(expiry_conns, b"1")
        log.close()
        for side in sources:
            for conn in side:
                conn.close()
        for conn in (replay_v, replay_fv, replay_f):
            conn.close()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--valkey-port", type=int, default=16500)
    p.add_argument("--ferro-port", type=int, default=16501)
    p.add_argument("--replay-valkey-port", type=int, default=16502)
    p.add_argument("--replay-ferro-valkey-port", type=int, default=16503)
    p.add_argument("--replay-ferro-port", type=int, default=16504)
    p.add_argument("--ferro-source-valkey", action="store_true")
    p.add_argument("--seed-base", type=int, default=10000)
    p.add_argument("--hidden-seed", metavar="ENV_VAR")
    p.add_argument("--hidden-salt", metavar="ENV_VAR")
    p.add_argument("--self-test", action="store_true")
    p.add_argument("--seeds", type=int, default=60)
    p.add_argument("--commands-per-seed", type=int, default=5200)
    p.add_argument("--minimize", action="store_true")
    p.add_argument("--output", default="../artifacts/p0-6a/oracles")
    args = p.parse_args()
    if args.self_test:
        print(json.dumps({"generator_hash": GENERATOR_HASH, "self_tests": stream_selftests()}))
        return 0
    return run(args)


if __name__ == "__main__":
    raise SystemExit(main())
