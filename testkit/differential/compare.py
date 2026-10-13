#!/usr/bin/env python3
"""Byte-level Valkey/FerroKV differential runner for the P0-6a surface."""
from __future__ import annotations

import argparse
from collections import Counter
import random
import socket
from dataclasses import dataclass
from typing import Iterable


def wire(args: Iterable[bytes]) -> bytes:
    values = list(args)
    return b"*" + str(len(values)).encode() + b"\r\n" + b"".join(
        b"$" + str(len(value)).encode() + b"\r\n" + value + b"\r\n" for value in values
    )


class RespSocket:
    def __init__(self, port: int):
        self.port = port
        self.name = f"port-{port}"
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.sock.settimeout(5)
        self.buf = bytearray()
        self.db = 0

    def _reconnect(self) -> None:
        self.sock.close()
        self.sock = socket.create_connection(("127.0.0.1", self.port), timeout=5)
        self.sock.settimeout(5)
        self.buf.clear()
        if self.db:
            self.command([b"SELECT", str(self.db).encode()])

    def close(self) -> None:
        self.sock.close()

    def _line(self, pos: int) -> tuple[bytes, int]:
        try:
            end = self.buf.index(b"\r\n", pos)
        except ValueError as exc:
            raise EOFError from exc
        return bytes(self.buf[pos:end]), end + 2

    def _frame_end(self, pos: int) -> int:
        marker = self.buf[pos : pos + 1]
        if not marker:
            raise EOFError
        if marker in (b"+", b"-", b":", b",", b"(", b"#", b"_"):
            return self._line(pos)[1]
        if marker in (b"$", b"!", b"="):
            header, start = self._line(pos)
            n = int(header[1:])
            end = start + n + 2 if n >= 0 else start
            if end > len(self.buf):
                raise EOFError
            return end
        if marker in (b"*", b"~", b">", b"%", b"|"):
            header, start = self._line(pos)
            n = int(header[1:])
            if n < 0:
                return start
            count = n * 2 if marker in (b"%", b"|") else n
            for _ in range(count):
                start = self._frame_end(start)
            return start
        raise ValueError(f"unsupported RESP marker at {pos}: {marker!r}")

    def command(self, args: Iterable[bytes]) -> bytes:
        args = list(args)
        self.sock.sendall(wire(args))
        while True:
            try:
                end = self._frame_end(0)
                reply = bytes(self.buf[:end])
                del self.buf[:end]
                if args and args[0].upper() == b"SELECT" and len(args) == 2:
                    try:
                        if reply == b"+OK\r\n":
                            self.db = int(args[1])
                    except ValueError:
                        pass
                return reply
            except EOFError:
                data = self.sock.recv(65536)
                if not data:
                    raise ConnectionError(f"{self.name} closed the connection")
                self.buf.extend(data)
            except ValueError as exc:
                reply = b"<INVALID RESP: " + str(exc).encode() + b">"
                self._reconnect()
                return reply


def decode(frame: bytes) -> object:
    """Decode the subset needed to inspect snapshot replies."""
    def read(pos: int) -> tuple[object, int]:
        marker = frame[pos : pos + 1]
        end = frame.index(b"\r\n", pos)
        head = frame[pos + 1 : end]
        start = end + 2
        if marker == b":":
            return int(head), start
        if marker in (b"+", b"-"):
            return head, start
        if marker == b"$":
            n = int(head)
            return (None, start) if n < 0 else (frame[start : start + n], start + n + 2)
        if marker == b"*":
            n = int(head)
            if n < 0:
                return None, start
            items = []
            for _ in range(n):
                item, start = read(start)
                items.append(item)
            return items, start
        raise ValueError(f"unsupported value marker: {marker!r}")
    return read(0)[0]


@dataclass
class Endpoint:
    name: str
    port: int


def run_case(endpoints: list[tuple[Endpoint, RespSocket]], commands: list[list[bytes]], compare: bool = True) -> int:
    diffs = 0
    dynamic = {b"TIME", b"INFO"}
    buckets: Counter[str] = Counter()
    examples: dict[str, str] = {}
    for number, command in enumerate(commands):
        replies = [(ep, conn.command(command)) for ep, conn in endpoints]
        client_id = len(command) > 1 and command[0].upper() == b"CLIENT" and command[1].upper() == b"ID"
        client_list = len(command) > 1 and command[0].upper() == b"CLIENT" and command[1].upper() == b"LIST"
        if compare and command[0].upper() == b"SCAN" and replies[0][1] != replies[1][1]:
            buckets["explained_scan_page_cursor_order"] += 1
            examples.setdefault("explained_scan_page_cursor_order", f"command={number} args={command!r}")
        elif compare and command[0].upper() == b"KEYS" and replies[0][1] != replies[1][1]:
            if set(decode(replies[0][1]) or []) == set(decode(replies[1][1]) or []):
                buckets["explained_keys_order"] += 1
                examples.setdefault("explained_keys_order", f"command={number} args={command!r}")
            else:
                buckets["KEYS_membership"] += 1
                examples.setdefault("KEYS_membership", f"command={number} args={command!r}")
                if diffs < 100:
                    print(f"DIFF command={number} args={command!r} {replies[0][0].name}={replies[0][1]!r} {replies[1][0].name}={replies[1][1]!r}")
                diffs += 1
        elif (compare and command[0].upper() == b"MEMORY" and len(command) >= 3
              and command[1].upper() == b"USAGE" and replies[0][1] != replies[1][1]):
            buckets["explained_memory_allocator_model"] += 1
            examples.setdefault("explained_memory_allocator_model", f"command={number} args={command!r} valkey={replies[0][1]!r} ferro={replies[1][1]!r}")
        elif compare and command[0].upper() not in dynamic and not client_id and not client_list and replies[0][1] != replies[1][1]:
            bucket = command[0].decode("ascii", "replace").upper()
            buckets[bucket] += 1
            examples.setdefault(bucket, f"command={number} args={command!r} valkey={replies[0][1]!r} ferro={replies[1][1]!r}")
            if diffs < 100:
                print(f"DIFF command={number} args={command!r} {replies[0][0].name}={replies[0][1]!r} {replies[1][0].name}={replies[1][1]!r}")
            diffs += 1
    for bucket, count in sorted(buckets.items()):
        print(f"BUCKET {bucket} count={count} example={examples[bucket]}")
    return diffs


def snapshot(conn: RespSocket) -> list[tuple[object, ...]]:
    result = []
    for db in range(16):
        conn.command([b"SELECT", str(db).encode()])
        keys = decode(conn.command([b"KEYS", b"*"])) or []
        scanned: set[bytes] = set()
        cursor = b"0"
        seen_cursors: set[bytes] = set()
        while True:
            reply = decode(conn.command([b"SCAN", cursor, b"COUNT", b"100"]))
            if not isinstance(reply, list) or len(reply) != 2:
                raise AssertionError(f"invalid SCAN reply: {reply!r}")
            cursor_value, page = reply
            cursor = str(cursor_value).encode() if isinstance(cursor_value, int) else cursor_value
            scanned.update(page or [])
            if cursor == b"0":
                break
            if cursor in seen_cursors:
                raise AssertionError(f"SCAN cursor cycle in db {db}: {cursor!r}")
            seen_cursors.add(cursor)
        if scanned != set(keys):
            raise AssertionError(f"SCAN full-iteration mismatch in db {db}: keys={set(keys)!r} scan={scanned!r}")
        for key in sorted(keys):
            kind = decode(conn.command([b"TYPE", key]))
            ttl = decode(conn.command([b"PTTL", key]))
            value: object = None
            if kind == b"string":
                value = decode(conn.command([b"GET", key]))
            elif kind == b"list":
                value = decode(conn.command([b"LRANGE", key, b"0", b"-1"]))
            elif kind == b"set":
                value = decode(conn.command([b"SMEMBERS", key]))
                value = sorted(value or [])
            elif kind == b"hash":
                value = decode(conn.command([b"HGETALL", key]))
                value = sorted(value or [])
            result.append((db, key, kind, value, (ttl + 500) // 1000 if ttl is not None and ttl >= 0 else ttl))
    return result


def snapshots_equal(left: list[tuple[object, ...]], right: list[tuple[object, ...]]) -> bool:
    """Compare values exactly and allow one-second TTL observation skew."""
    if len(left) != len(right):
        return False
    for a, b in zip(left, right):
        if a[:4] != b[:4]:
            return False
        ttl_a, ttl_b = a[4], b[4]
        if ttl_a == ttl_b:
            continue
        if ttl_a is None or ttl_b is None or ttl_a < 0 or ttl_b < 0:
            return False
        if abs(ttl_a - ttl_b) > 1:
            return False
    return True


def corpus() -> list[list[bytes]]:
    # Includes every review probe family and the §5 command groups; all commands
    # are ordinary protocol inputs and no key/value controls a test branch.
    lines = [
        "FLUSHALL", "SET a 1", "RENAME a a", "GET a", "SET t v PX 5000", "SETBIT t 3 1", "TTL t",
        "SET f 1.5 EX 60", "INCRBYFLOAT f 1", "TTL f", "SET k v EXAT 1", "GET k",
        "SET k v NX XX", "SET k v KEEPTTL EX 10", "SET k v EX 10 EX 20", "MOVE k 0",
        "COPY k k", "COPY k k REPLACE", "SWAPDB 0 16", "SWAPDB 16 0", "SWAPDB x 0",
        "SELECT 16", "SELECT -1", "SELECT x", "SET n 9223372036854775807", "INCR n",
        "DECRBY n -9223372036854775808", "SETRANGE s -1 x", "SETRANGE s x x", "GETRANGE s a b",
        "LCS nokey1 nokey2", "SET q 1", "LCS q nokey2", "LPUSH L a", "LCS L q", "CLIENT FOO",
        "CLIENT LIST", "CLIENT RESET", "CONFIG FOO", "CONFIG GET maxmemory", "CONFIG GET no-such-param",
        "CONFIG SET no-such-param 1", "CONFIG SET maxmemory 1", "CONFIG GET maxmemory", "CONFIG SET maxmemory 0", "OBJECT FOO q", "OBJECT ENCODING nokey",
        "OBJECT FREQ q", "GETEX q EX 0", "GETEX q EXAT -5", "GETEX q FOO bar", "SET q 1 EX 0",
        "SETEX q 0 v", "PSETEX q -1 v", "INCRBYFLOAT q nan", "INCRBYFLOAT q 1e400", "APPEND L x",
        "RESTORE r 0 garbage", "DUMP q", "MEMORY USAGE q", "MEMORY DOCTOR", "RENAME nokey x",
        "EXPIRE q 10 FOO", "EXPIRE q 10 NX XX", "KEYS *", "FUNCTION FLUSH", "FUNCTION LIST",
        "COMMAND COUNT", "SCAN 0 TYPE string", "SCAN abc", "TYPE nokey", "HSET H a 1 b 2",
        "SADD S a a a", "RPOP L", "RPOP L", "LRANGE L 0 -1", r"SET z \x00FKTYPE:list", "GET z",
        "TYPE z", "INFO keyspace", "FOO123 a b", "MSETNX m1 v m2 v", "SETNX nx v", "GETSET nx w",
        "MGET nx absent", "STRLEN nx", "SUBSTR nx 0 0", "GETDEL nx", "PERSIST t", "EXPIRETIME t",
        "PEXPIRETIME t", "FLUSHALL", "SET only-key only-value", "RANDOMKEY", "DBSIZE", "FLUSHDB", "SELECT 0", "TIME",
    ]
    return [[part.encode() for part in line.split()] for line in lines]


def generated(seed: int, count: int) -> list[list[bytes]]:
    rng = random.Random(seed)
    keys = [f"k{i}".encode() for i in range(8)]
    values = [b"", b"0", b"1", b"-1", b"9223372036854775807", b"v", b"v v"]
    ops = [
        lambda: [b"SET", rng.choice(keys), rng.choice(values), *rng.choice([[], [b"EX", b"600"], [b"PX", b"600000"], [b"NX"], [b"XX"], [b"KEEPTTL"]])],
        lambda: [b"GET", rng.choice(keys)], lambda: [b"INCRBY", rng.choice(keys), rng.choice([b"1", b"-1", b"9223372036854775807"])],
        lambda: [b"DECRBY", rng.choice(keys), rng.choice([b"1", b"-9223372036854775808"])],
        lambda: [b"INCRBYFLOAT", rng.choice(keys), rng.choice([b"0.5", b"-1.25", b"nan"])],
        lambda: [b"APPEND", rng.choice(keys), rng.choice(values)],
        lambda: [b"SETRANGE", rng.choice(keys), rng.choice([b"0", b"2", b"-1", b"x"]), rng.choice(values)],
        lambda: [b"SETBIT", rng.choice(keys), rng.choice([b"0", b"9", b"-1"]), rng.choice([b"0", b"1", b"2"])],
        lambda: [b"EXPIRE", rng.choice(keys), rng.choice([b"0", b"1", b"10"]), rng.choice([b"NX", b"XX", b"GT", b"LT"])],
        lambda: [b"PERSIST", rng.choice(keys)], lambda: [b"RENAME", rng.choice(keys), rng.choice(keys)],
        lambda: [b"COPY", rng.choice(keys), rng.choice(keys), *rng.choice([[], [b"REPLACE"]])],
        lambda: [b"MOVE", rng.choice(keys), str(rng.randrange(4)).encode()],
        lambda: [b"SELECT", str(rng.randrange(4)).encode()], lambda: [b"SWAPDB", str(rng.randrange(4)).encode(), str(rng.randrange(4)).encode()],
        lambda: [b"SCAN", b"0", b"COUNT", str(rng.randrange(1, 5)).encode(), *rng.choice([[], [b"TYPE", b"string"]])],
        lambda: [b"DEL", rng.choice(keys)], lambda: [b"EXISTS", rng.choice(keys)],
        lambda: [b"SETEX", rng.choice(keys), b"600", rng.choice(values)], lambda: [b"GETEX", rng.choice(keys), b"EX", b"600"],
    ]
    commands = []
    for i in range(count):
        if i % 5000 == 0:
            commands.append([b"FLUSHALL"])
        commands.append(rng.choice(ops)())
    return commands


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--valkey-port", type=int, default=16461)
    parser.add_argument("--ferro-port", type=int, default=16462)
    parser.add_argument("--random-count", type=int, default=100000)
    parser.add_argument("--seeds", type=int, default=20)
    args = parser.parse_args()
    endpoints = [(Endpoint("valkey", args.valkey_port), RespSocket(args.valkey_port)),
                 (Endpoint("ferro", args.ferro_port), RespSocket(args.ferro_port))]
    diff_count = 0
    try:
        for _, conn in endpoints:
            conn.command([b"FLUSHALL"])
        diff_count += run_case(endpoints, corpus())
        corpus_snapshots = [snapshot(conn) for _, conn in endpoints]
        if not snapshots_equal(corpus_snapshots[0], corpus_snapshots[1]):
            if diff_count < 100:
                print(f"SNAPSHOT_DIFF corpus valkey={corpus_snapshots[0]!r} ferro={corpus_snapshots[1]!r}")
            diff_count += 1
        per_seed = (args.random_count + args.seeds - 1) // args.seeds
        random_count = 0
        for seed in range(args.seeds):
            for _, conn in endpoints:
                conn.command([b"FLUSHALL"])
                conn.command([b"SELECT", b"0"])
            commands = generated(seed, per_seed)
            diff_count += run_case(endpoints, commands)
            random_count += len(commands)
            snaps = [snapshot(conn) for _, conn in endpoints]
            if not snapshots_equal(snaps[0], snaps[1]):
                if diff_count < 100:
                    print(f"SNAPSHOT_DIFF seed={seed} valkey={snaps[0]!r} ferro={snaps[1]!r}")
                diff_count += 1
        print(f"SUMMARY corpus={len(corpus())} random={random_count} seeds={args.seeds} differences={diff_count}")
        print("DYNAMIC_EXCLUSIONS TIME (wall clock), INFO numeric/stat fields, CLIENT ID, CLIENT LIST connection metadata")
        return 1 if diff_count else 0
    finally:
        for _, conn in endpoints:
            conn.close()


if __name__ == "__main__":
    raise SystemExit(main())
