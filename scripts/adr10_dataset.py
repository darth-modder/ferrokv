#!/usr/bin/env python3
"""ADR-0010 (c) step 4e: seeded dataset generator and RDB cache.

Builds a dataset in Valkey 9.1.2 with pipelined writes, checks that
`used_memory - used_memory_startup` is within 2% of the requested size
(gate-spec §2.1), SAVEs, caches the RDB under a parameter-named file with its
sha256 in a manifest, and reloads a cached RDB without regenerating it.

Naming shared with testkit/loadgen:
  hash field names = b'f' + zero-padded base 36 index, `field_bytes` long
  set members      = b'm' + zero-padded base 36 index (never integers)
The manifest carries a `loadgen_spec` object matching the generated dataset.

Layouts (S / N per key; the 10k/16k names describe the 1 GB case):
  one        N = 1       one key holding one large field/member
  10k100k    N = 10000   one large field/member per key (10k attaches)
  16k65k     N = 16000   one large field/member per key (16k attaches)
  clone-only N = 1       one key of many 16 KiB fields/members

`field-shape` sizes the hash field name (8 or 100 B); the layout size is the
value/member size. A key of many 8 B fields would make the total impossible to
hold inside +/-2%: a hash or set table doubling is a 10-50% memory step, so
every key would cross it at the same count. One large value per key (and a
clone-only key of 16 KiB values) makes the size linear; a single auxiliary
entry at the end of one key closes the remaining gap and is placed at an index
the load generator never addresses.

Usage:
  adr10_dataset.py --type hash|set --size-mb N --field-shape tiny|100b \
      --layout one|10k100k|16k65k|clone-only --cache-dir DIR \
      [--seed N] [--valkey-bin PATH] [--port N] [--timeout SEC] [--out FILE]

Standard library only; run with python3 -I.
"""
import argparse
import hashlib
import json
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

VERSION = "adr10-dataset/1"
VALKEY_VERSION = "9.1.2"
TOLERANCE_PCT = 2.0
LAYOUT_KEYS = {"one": 1, "10k100k": 10000, "16k65k": 16000, "clone-only": 1}
SHAPE_BYTES = {"tiny": 8, "100b": 100}
CLONE_VALUE_BYTES = 16 * 1024


def refuse_inside_repo(path):
    here = Path(__file__).resolve().parent.parent
    try:
        top = Path(subprocess.run(
            ["git", "-C", str(here), "rev-parse", "--show-toplevel"],
            capture_output=True, text=True, check=True).stdout.strip())
    except (subprocess.CalledProcessError, OSError):
        top = here
    rp = Path(path).resolve()
    if rp == top or top in rp.parents:
        sys.exit(f"refusing cache dir inside the repo: {path}")


def base36(value):
    digits = "0123456789abcdefghijklmnopqrstuvwxyz"
    if value == 0:
        return "0"
    out = []
    while value:
        out.append(digits[value % 36])
        value //= 36
    return "".join(reversed(out))


def entry_name(prefix, index, size):
    digits = base36(index).encode()
    width = size - 1
    if len(digits) >= width:
        digits = digits[-width:] if width else b""
    else:
        digits = b"0" * (width - len(digits)) + digits
    return prefix + digits


def hash_field(index, size):
    return entry_name(b"f", index, size)


def set_member(index, size):
    return entry_name(b"m", index, size)


def enc(*args):
    out = [b"*%d\r\n" % len(args)]
    for arg in args:
        arg = arg if isinstance(arg, bytes) else str(arg).encode()
        out.append(b"$%d\r\n%s\r\n" % (len(arg), arg))
    return b"".join(out)


class Err(bytes):
    pass


class Client:
    def __init__(self, port):
        self.port = port
        self._open()

    def _open(self):
        self.sock = socket.create_connection(("127.0.0.1", self.port))
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.reader = self.sock.makefile("rb")

    def reconnect(self):
        """Drop and reopen: the server frees the input-buffer allocation."""
        self.close()
        self._open()

    def read(self):
        line = self.reader.readline()
        if not line:
            raise RuntimeError("connection closed by server")
        line = line.rstrip(b"\r\n")
        kind, rest = line[:1], line[1:]
        if kind == b"$":
            n = int(rest)
            if n < 0:
                return None
            data = self.reader.read(n + 2)
            return data[:-2]
        if kind == b"*":
            n = int(rest)
            if n < 0:
                return None
            return [self.read() for _ in range(n)]
        if kind == b":":
            return int(rest)
        if kind == b"-":
            return Err(rest)
        return rest

    def cmd(self, *args):
        self.sock.sendall(enc(*args))
        return self.read()

    def pipeline(self, commands):
        self.sock.sendall(b"".join(commands))
        return [self.read() for _ in commands]

    def close(self):
        try:
            self.reader.close()
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Server:
    def __init__(self, binary, port, directory, dbfilename, timeout_s):
        self.log_path = Path(directory) / "valkey.log"
        argv = [
            "timeout", "--signal=KILL", f"{timeout_s}s", binary,
            "--bind", "127.0.0.1", "--port", str(port),
            "--dir", str(directory), "--dbfilename", dbfilename,
            "--save", "", "--appendonly", "no",
            "--io-threads", "1", "--protected-mode", "no",
            "--enable-debug-command", "yes", "--loglevel", "warning",
        ]
        with open(self.log_path, "wb") as log:
            self.proc = subprocess.Popen(
                argv, stdout=log, stderr=subprocess.STDOUT,
                start_new_session=True)
        self.port = port

    def wait_ready(self, timeout_s=60):
        deadline = time.monotonic() + timeout_s
        last = None
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(
                    f"valkey exited rc={self.proc.returncode}; see {self.log_path}")
            try:
                c = Client(self.port)
                try:
                    if not isinstance(c.cmd("PING"), Err):
                        return
                finally:
                    c.close()
            except OSError as exc:
                last = exc
                time.sleep(0.05)
        raise RuntimeError(f"valkey did not become ready: {last}")

    def close(self):
        if self.proc.poll() is None:
            try:
                os.killpg(os.getpgid(self.proc.pid), signal.SIGKILL)
            except ProcessLookupError:
                pass
            try:
                self.proc.kill()
            except ProcessLookupError:
                pass
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            pass


def info_map(client):
    raw = client.cmd("INFO", "memory")
    if isinstance(raw, Err):
        raise RuntimeError(f"INFO failed: {raw!r}")
    out = {}
    for line in raw.decode(errors="replace").splitlines():
        if ":" in line and not line.startswith("#"):
            key, value = line.split(":", 1)
            out[key] = value
    return out


def used_delta(client):
    mem = info_map(client)
    used = int(mem.get("used_memory", "0"))
    startup = int(mem.get("used_memory_startup", "0"))
    return used, startup, used - startup


def measure_delta(client):
    """Dataset memory with a fresh connection, so no input buffer pollutes it.

    The server frees the previous connection's input buffer on its next event
    loop turn, so poll until the value settles instead of trusting one read.
    """
    client.reconnect()
    last = None
    used, startup, delta = used_delta(client)
    for _ in range(20):
        if last is not None and delta == last:
            break
        last = delta
        time.sleep(0.01)
        used, startup, delta = used_delta(client)
    return used, startup, delta


def parse_shape(args):
    field_bytes = SHAPE_BYTES[args.field_shape]
    if args.type == "hash":
        value_bytes = CLONE_VALUE_BYTES if args.layout == "clone-only" else field_bytes
        member_bytes = None
    else:
        value_bytes = None
        member_bytes = CLONE_VALUE_BYTES if args.layout == "clone-only" else field_bytes
    return field_bytes, value_bytes, member_bytes


def make_keys(args):
    count = LAYOUT_KEYS[args.layout]
    if count == 1:
        return [f"adr10:{args.type}:{args.layout}"]
    tag = "10k" if args.layout == "10k100k" else "16k"
    return [f"adr10:{args.type}:{tag}:{i}" for i in range(count)]


def value_bytes_for(args, field_bytes, value_bytes, member_bytes):
    return value_bytes if args.type == "hash" else member_bytes


def build_command(args, key, start, stop, field_bytes, value_bytes, member_bytes):
    """One multi-field/member write for indices [start, stop)."""
    if start >= stop:
        return b""
    if args.type == "hash":
        value = b"v" * value_bytes
        parts = [b"HSET", key]
        for i in range(start, stop):
            parts.append(hash_field(i, field_bytes))
            parts.append(value)
        return enc(*parts)
    parts = [b"SADD", key]
    for i in range(start, stop):
        parts.append(set_member(i, member_bytes))
    return enc(*parts)


def append_range(args, client, key, start, stop, field_bytes, value_bytes,
                 member_bytes, batch_entries, batch_commands=128):
    """Queue writes for [start, stop) with bounded command and pipeline size."""
    commands = []
    total_bytes = 0
    i = start
    while i < stop:
        j = min(stop, i + batch_entries)
        commands.append(build_command(args, key, i, j, field_bytes,
                                      value_bytes, member_bytes))
        total_bytes += len(commands[-1])
        i = j
        if len(commands) >= batch_commands or total_bytes >= 1024 * 1024:
            replies = client.pipeline(commands)
            for reply in replies:
                if isinstance(reply, Err):
                    raise RuntimeError(f"write failed: {reply!r}")
            commands = []
            total_bytes = 0
    if commands:
        replies = client.pipeline(commands)
        for reply in replies:
            if isinstance(reply, Err):
                raise RuntimeError(f"write failed: {reply!r}")


MAX_PRIMARY_VALUE = 400 * 1024 * 1024
MAX_TUNING_CHUNK = 64 * 1024 * 1024
PER_KEY_OVERHEAD = 256


def primary_layout(per_key):
    """Split a per-key payload into <= 400 MiB values (proto-max-bulk-len)."""
    parts = max(1, (int(per_key) + MAX_PRIMARY_VALUE - 1) // MAX_PRIMARY_VALUE)
    chunk = max(1, int(per_key) // parts)
    return parts, chunk


def batch_for_chunk(chunk):
    return max(1, min(64, (64 * 1024 * 1024) // max(1, chunk)))


def tuning_member(idx, size):
    """A unique, non-integer member of exactly `size` bytes."""
    size = max(1, size)
    prefix = f"q{idx}:".encode()
    if len(prefix) >= size:
        return prefix[:size]
    return prefix + b"z" * (size - len(prefix))


def add_tuning_members(client, keys, idx, size):
    for chunk in range(0, len(keys), 256):
        commands = []
        for key in keys[chunk:chunk + 256]:
            commands.append(enc(b"SADD", key, tuning_member(idx, size)))
        for reply in client.pipeline(commands):
            if isinstance(reply, Err):
                raise RuntimeError(f"tuning SADD failed: {reply!r}")


def add_tuning_fields(client, keys, idx, size):
    field = f"tuning:{idx}".encode()
    value = b"t" * max(1, size)
    for chunk in range(0, len(keys), 256):
        commands = []
        for key in keys[chunk:chunk + 256]:
            commands.append(enc(b"HSET", key, field, value))
        for reply in client.pipeline(commands):
            if isinstance(reply, Err):
                raise RuntimeError(f"tuning HSET failed: {reply!r}")


def in_band(delta, target):
    return abs(delta - target) <= target * TOLERANCE_PCT / 100


def tune_one_key(client, args, key, index, target_bytes):
    """Close the size gap with auxiliary entries on one key.

    Tuning on a single key gives byte-level granularity (unlike spreading a
    few bytes over 10k keys, where allocator size classes round every key the
    same way) and leaves the load generator's indexed entries untouched.
    """
    goal = target_bytes * 0.995
    for _ in range(64):
        delta = measure_delta(client)[2]
        if in_band(delta, target_bytes):
            break
        gap = goal - delta
        if gap <= 0:
            break
        size = max(1, min(int(gap), MAX_TUNING_CHUNK))
        if args.type == "hash":
            add_tuning_fields(client, [key], index, size)
        else:
            add_tuning_members(client, [key], index, size)
        index += 1
    return measure_delta(client)


def write_hash_values(client, keys, parts, chunk, field_bytes):
    value = b"v" * chunk
    batch = batch_for_chunk(chunk)
    for i in range(parts):
        field = entry_name(b"f", i, field_bytes)
        for start in range(0, len(keys), batch):
            commands = [enc(b"HSET", key, field, value)
                        for key in keys[start:start + batch]]
            for reply in client.pipeline(commands):
                if isinstance(reply, Err):
                    raise RuntimeError(f"primary HSET failed: {reply!r}")


def write_set_members(client, keys, parts, chunk):
    batch = batch_for_chunk(chunk)
    for i in range(parts):
        member = entry_name(b"m", i, chunk)
        for start in range(0, len(keys), batch):
            commands = [enc(b"SADD", key, member)
                        for key in keys[start:start + batch]]
            for reply in client.pipeline(commands):
                if isinstance(reply, Err):
                    raise RuntimeError(f"primary SADD failed: {reply!r}")


def grow_clone_only(client, args, keys, field_bytes, value_bytes, member_bytes,
                    target_bytes):
    aim = target_bytes * 0.95
    count = 0
    while count < 200_000_000:
        delta = measure_delta(client)[2]
        if delta >= aim:
            break
        remaining = aim - delta
        step = max(1, min(64, int(remaining / (16 * 1024)) or 1))
        append_range(args, client, keys[0], count, count + step, field_bytes,
                     value_bytes, member_bytes, 4)
        count += step
    return count


def build_dataset(args, client, keys, field_bytes, value_bytes, member_bytes,
                  target_bytes):
    """Build the dataset and return (used, startup, delta, loadgen info).

    Non-clone layouts hold one large field (hash) or member (set) per key, of
    roughly the layout's per-key size; `field_shape` sizes the hash field name.
    `clone-only` holds many 16 KiB entries in one key. The primary payload is
    first brought *under* the target, then an auxiliary entry on one key closes
    the gap: a few bytes spread over 10k keys would not work because allocator
    size classes round every key identically.
    """
    n_keys = len(keys)
    per_key_target = target_bytes / n_keys

    if args.layout == "clone-only":
        count = grow_clone_only(client, args, keys, field_bytes, value_bytes,
                                member_bytes, target_bytes)
        used, startup, delta = tune_one_key(client, args, keys[0], count,
                                            target_bytes)
        info = {
            "entries": count,
            "field_bytes": field_bytes if args.type == "hash" else member_bytes,
            "value_bytes": value_bytes if args.type == "hash" else 8,
        }
        return used, startup, delta, info

    if args.type == "set":
        # Set members cannot be shrunk (SADD only adds), so start safely
        # under the target and tune upwards on one key.
        value = max(1, int(per_key_target * 0.80) - PER_KEY_OVERHEAD)
        parts, chunk = primary_layout(value)
        write_set_members(client, keys, parts, chunk)
        used, startup, delta = tune_one_key(client, args, keys[0], parts,
                                            target_bytes)
        info = {"entries": parts, "field_bytes": chunk, "value_bytes": 8}
        return used, startup, delta, info

    parts, chunk = primary_layout(per_key_target)
    goal = target_bytes * 0.995
    previous = None
    for _ in range(10):
        write_hash_values(client, keys, parts, chunk, field_bytes)
        delta = measure_delta(client)[2]
        if delta <= target_bytes:
            break
        excess = int((delta - goal) / n_keys)
        step = max(1, excess + 1)
        if previous is not None and delta == previous:
            step = max(step, max(1, chunk // 32))
        previous = delta
        if chunk <= step:
            chunk = 1
            break
        chunk -= step

    used, startup, delta = tune_one_key(client, args, keys[0], parts,
                                        target_bytes)
    info = {"entries": parts, "field_bytes": field_bytes,
            "value_bytes": chunk}
    return used, startup, delta, info


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def cache_names(args):
    key = (f"valkey-{VALKEY_VERSION}_{args.type}_S{args.size_mb}MB_"
           f"{args.field_shape}_{args.layout}_seed{args.seed}")
    return key + ".rdb", key + ".json"


def loadgen_spec(args, keys, info):
    if args.type == "hash":
        return {
            "type": "hash",
            "keys": keys,
            "entries_per_key": info["entries"],
            "field_bytes": info["field_bytes"],
            "value_bytes": info["value_bytes"],
            "read_pct": 90,
            "write_pct": 10,
        }
    return {
        "type": "set",
        "keys": keys,
        "entries_per_key": info["entries"],
        # loadgen uses field_bytes as the member-name size for sets.
        "field_bytes": info["field_bytes"],
        "value_bytes": 8,
        "read_pct": 90,
        "write_pct": 10,
    }


def verify_memory(delta, target):
    if abs(delta - target) > target * TOLERANCE_PCT / 100:
        raise RuntimeError(
            f"dataset size {delta} is outside {target} +/- {TOLERANCE_PCT}% "
            "(gate-spec §2.1)")


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="ADR-0010 4e seeded dataset generator / RDB cache")
    parser.add_argument("--type", choices=["hash", "set"], required=True)
    parser.add_argument("--size-mb", type=int, required=True,
                        help="dataset size in MB (gate cells use 100 or 1000)")
    parser.add_argument("--field-shape", choices=["tiny", "100b"], required=True)
    parser.add_argument("--layout", choices=list(LAYOUT_KEYS), required=True)
    parser.add_argument("--cache-dir", required=True)
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--valkey-bin",
                        default=os.environ.get("VALKEY_SERVER", "valkey-server"))
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--timeout", type=float, default=7200.0,
                        help="server kill timeout in seconds")
    parser.add_argument("--out", help="also write the manifest JSON here")
    parser.add_argument("--no-verify-reload", action="store_true",
                        help="skip the fresh-process reload check")
    args = parser.parse_args(argv)

    if args.size_mb <= 0:
        parser.error("--size-mb must be > 0")
    refuse_inside_repo(args.cache_dir)
    cache_dir = Path(args.cache_dir).resolve()
    cache_dir.mkdir(parents=True, exist_ok=True)

    rdb_name, manifest_name = cache_names(args)
    rdb_path = cache_dir / rdb_name
    manifest_path = cache_dir / manifest_name
    target_bytes = args.size_mb * 1024 * 1024
    keys = make_keys(args)
    field_bytes, value_bytes, member_bytes = parse_shape(args)

    manifest = None
    sha = None
    rebuilt = False

    if rdb_path.exists():
        sha = sha256_file(rdb_path)
        if manifest_path.exists():
            manifest = json.loads(manifest_path.read_text())
            recorded = manifest.get("rdb", {}).get("sha256")
            if recorded and recorded != sha:
                sys.exit(f"cached RDB sha256 mismatch for {rdb_path}: "
                         f"manifest {recorded}, file {sha}; choose a new "
                         "--cache-dir (no deletes)")
        else:
            manifest = None
    elif manifest_path.exists():
        # A manifest without its RDB is a broken cache; rebuild the RDB but
        # keep the manifest name.
        manifest = None

    port = args.port or free_port()
    server = Server(args.valkey_bin, port, cache_dir, rdb_name, args.timeout)
    client = None
    try:
        server.wait_ready()
        client = Client(port)

        if rdb_path.exists():
            if manifest is None:
                sys.exit(f"{rdb_path} exists without its manifest; choose a "
                         "new --cache-dir (no deletes)")
            used, startup, delta = used_delta(client)
            verify_memory(delta, target_bytes)
            dbsize = client.cmd("DBSIZE")
            entries = manifest["dataset"]["entries_per_key"]
            expected_keys = len(manifest["dataset"]["keys"])
            if dbsize != expected_keys:
                raise RuntimeError(
                    f"cached RDB has {dbsize} keys, manifest says {expected_keys}")
            info = manifest["loadgen_spec"]
        else:
            client.cmd("FLUSHALL")
            used, startup, delta, info = build_dataset(
                args, client, keys, field_bytes, value_bytes, member_bytes,
                target_bytes)
            entries = info["entries"]
            verify_memory(delta, target_bytes)
            reply = client.cmd("SAVE")
            if isinstance(reply, Err):
                raise RuntimeError(f"SAVE failed: {reply!r}")
            if not rdb_path.exists():
                raise RuntimeError(f"SAVE did not create {rdb_path}")
            sha = sha256_file(rdb_path)
            rebuilt = True

        actual_keys = client.cmd("DBSIZE")
        if actual_keys != len(keys):
            raise RuntimeError(
                f"dataset has {actual_keys} keys, expected {len(keys)}")

        if manifest is None:
            used, startup, delta = used_delta(client)
            manifest = {
                "generator": VERSION,
                "valkey_version": VALKEY_VERSION,
                "params": {
                    "type": args.type,
                    "size_mb": args.size_mb,
                    "field_shape": args.field_shape,
                    "layout": args.layout,
                    "seed": args.seed,
                },
                "rdb": {
                    "file": rdb_name,
                    "sha256": sha,
                    "bytes": rdb_path.stat().st_size,
                },
                "dataset": {
                    "used_memory": used,
                    "used_memory_startup": startup,
                    "used_memory_delta": delta,
                    "target_bytes": target_bytes,
                    "tolerance_pct": TOLERANCE_PCT,
                    "keys": keys,
                    "entries_per_key": entries,
                    "field_bytes": field_bytes,
                    "value_bytes": value_bytes,
                    "member_bytes": member_bytes,
                },
                "loadgen_spec": loadgen_spec(args, keys, info),
            }
            manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")

        client.close()
        client = None
        server.close()

        if not args.no_verify_reload and rebuilt:
            # Prove the cache reloads in a fresh process without rebuilding.
            server = Server(args.valkey_bin, port, cache_dir, rdb_name,
                            args.timeout)
            server.wait_ready()
            client = Client(port)
            used, startup, delta = measure_delta(client)
            verify_memory(delta, target_bytes)
            dbsize = client.cmd("DBSIZE")
            if dbsize != len(keys):
                raise RuntimeError(
                    f"reloaded RDB has {dbsize} keys, expected {len(keys)}")
            manifest["dataset"].update({
                "used_memory": used,
                "used_memory_startup": startup,
                "used_memory_delta": delta,
            })

        manifest["reload_verified"] = not args.no_verify_reload
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
        text = json.dumps(manifest, indent=2)
        if args.out:
            Path(args.out).write_text(text + "\n")
        print(text)
    finally:
        if client is not None:
            client.close()
        server.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
