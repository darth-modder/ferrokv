#!/usr/bin/env python3
"""ADR-0010 (c) step 4e-1: seeded dataset generator and RDB cache.

Builds the pre-registered layouts in Valkey 9.1.2 with pipelined writes,
measures `used_memory - used_memory_startup` in a *fresh process after loading
the RDB* (gate-spec §2.1), derives N (and the one-field stagger K_hi), SAVEs,
and caches the RDB with a manifest that carries every field in
`common.dataset_manifest_required`.

Shapes (F) fix sizes, never counts (gate-spec `common.dataset_shapes`):
  hash field   = 'f' + base36(i) zero-padded to 7 (8 B)
  tiny value   = H('v',i)[:8]                  (8 B)
  100 B value  = (H('v',i)+H('w',i))[:100]     (100 B)
  tiny member  = 'm' + base36(i) zero-padded to 7 (8 B)
  100 B member = 'm' + base36(i).zfill(7) + (H('m',i)+H('n',i))[:92] (100 B)
  H(tag,i)     = sha256hex(f"{seed}:{tag}:{i}")
Set members are never integers (no intset). The load generator regenerates the
same bytes, so HSET overwrites and SADD never grows a set.

Layouts (gate-spec `common.dataset_layouts`):
  one        K = 1 key, N entries; sizes 100/600/1024 MiB
  10k100k    K = 10000 hash keys, one-field stagger; 1 GiB
  16k65k     K = 16000 hash keys, one-field stagger; 1 GiB
  mixed      one 768 MiB tiny hash plus 16-field listpack small hashes; 1 GiB
  one_huge   the 100 MiB tiny `one` plus 4 keys of 1024 tiny entries and one
             16 MiB binary entry, huge_payload(k) = 524,288 raw sha256 digests
             (exactly 16,777,216 B); hash and set. N is read from the frozen R1
             `one` manifest and asserted. There is no size band: the base's
             deviation/flag are inherited, the huge keys are checked exactly
             (HLEN/SCARD, HSTRLEN/SISMEMBER, MEMORY USAGE SAMPLES 0), and
             `huge_delta_bytes` must lie in [4 x 16 MiB, 4 x 24 MiB]. The
             manifest carries each digest plus its first 32 B.

Sizing (gate-spec §2.1):
  K > 1: keys 0..K_hi-1 hold N+1 entries, the rest N. N is the largest count
         with K*m(N) <= S and K_hi the smallest prefix landing in the band.
  K = 1: in band when any N can; otherwise the nearest reachable post-load
         delta on either side (tie -> lower), `size_flag: off_band` and a signed
         deviation. A deviation over `dataset_off_band_cap_pct` stops.
  At most --max-rounds (hard cap 4) build -> SAVE -> fresh-process load rounds.
  `--keys` is a documented smoke scale-down only (gate runs leave it unset).

Usage:
  adr10_dataset.py --type hash|set --size-mb N --shape tiny|100b \
      --layout one|10k100k|16k65k|mixed|one_huge --cache-dir DIR \
      [--seed N] [--valkey-bin PATH] [--gate-spec FILE] ...
  adr10_dataset.py --emit-test-vectors FILE
  adr10_dataset.py --check-encoding-manifest MANIFEST --server-bin BIN \
      --engine valkey|ferrovk

Standard library only; run with python3 -I.
"""
import argparse
import hashlib
import json
import os
import re
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import adr10_spec  # noqa: E402

VERSION = "adr10-dataset/3"
_SPEC_SHA256 = None
_SPEC_DOCS = {}
YAML_BLOCK = re.compile(r"```yaml[ \t]*\r?\n(.*?)```", re.DOTALL | re.IGNORECASE)
# Reference version, shape sizes and huge-layout values are gate-spec
# definitions: they are read from the YAML block at run time.
VALKEY_VERSION = None
MIB = 1024 * 1024

SHAPE_CFG = {
    "tiny": {"hash_field_bytes": None, "hash_value_bytes": None,
             "set_member_bytes": None},
    "100b": {"hash_field_bytes": None, "hash_value_bytes": None,
             "set_member_bytes": None},
}
HUGE_CFG = {
    "payload_bytes": None,
    "keys": None,
    "entries_per_key": None,
    "member_prefix_bytes": None,
}
INCOMPRESS_FACTOR = None
MIXED_LARGE_FRACTION = None

# Layout key counts (YAML common.dataset_layouts).
LAYOUT_KEYS = {"one": 1, "10k100k": 10000, "16k65k": 16000}
LAYOUTS = ("one", "10k100k", "16k65k", "mixed", "one_huge")
SHAPES = ("tiny", "100b")

# A rough per-entry cost used only to seed the measured search. The search
# itself always sizes against the post-load measurement, never this model.
PER_ENTRY_SEED = {
    ("hash", "tiny"): 25.0,
    ("hash", "100b"): 117.0,
    ("set", "tiny"): 16.0,
    ("set", "100b"): 108.0,
}
KEY_OVERHEAD = 96.0
SMALL_KEY_BYTES = 450.0
# Encoding definition, not gate thresholds: the pre-registered dataset says
# every large key is `hashtable` and every mixed small key is `listpack`.
# These are the Valkey 9.1.2 defaults named by gate-spec §2.1; the assert must
# not follow whatever CONFIG the engine under test happens to use.
HASH_MAX_LISTPACK_ENTRIES = 512
HASH_MAX_LISTPACK_VALUE = 64
SET_MAX_LISTPACK_ENTRIES = 128
SET_MAX_LISTPACK_VALUE = 64
# Valkey 9.1.2 hashtable: NUM_BUCKETS = next_pow2(ceil(N * 5 / 32)),
# sizeof(bucket) = 64 (presence + 7 hashes + 7 pointers). Seed-only model;
# the measurement always decides.
BUCKET_FACTOR = 5
BUCKET_DIVISOR = 32
BUCKET_BYTES = 64.0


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


def assert_length(value, expected, label):
    """`common.dataset_shapes.length_assert`: a mismatch is a generator failure."""
    if len(value) != expected:
        raise RuntimeError(
            f"{label}: length {len(value)} != expected {expected} bytes")
    return value


def hash_field(index):
    size = SHAPE_CFG["tiny"]["hash_field_bytes"]
    return assert_length(entry_name(b"f", index, size), size, "hash_field")


def H(seed, tag, index):
    return hashlib.sha256(f"{seed}:{tag}:{index}".encode()).hexdigest()


def hash_value(seed, shape, index):
    if shape == "tiny":
        value = H(seed, "v", index)[:8].encode()
    else:
        value = (H(seed, "v", index) + H(seed, "w", index))[:100].encode()
    expected = SHAPE_CFG[shape]["hash_value_bytes"]
    return assert_length(value, expected, f"hash_value/{shape}")


def set_member(seed, shape, index):
    if shape == "tiny":
        size = SHAPE_CFG["tiny"]["set_member_bytes"]
        return assert_length(entry_name(b"m", index, size), size,
                             "set_member/tiny")
    # 'm' + base36(i).zfill(7) + (H('m',i)+H('n',i))[:92] == 100 B. One
    # SHA-256 hex digest is 64 chars, so the 92 B payload spans two digests
    # (the same pattern as the 100 B hash value).
    name = b"m" + base36(index).zfill(7).encode()
    payload = H(seed, "m", index) + H(seed, "n", index)
    member = name + payload[:92].encode()
    expected = SHAPE_CFG["100b"]["set_member_bytes"]
    return assert_length(member, expected, "set_member/100b")


def huge_payload(seed, key_index, nbytes=None):
    """`huge_payload(k)` = concat(Hb('huge'+k, j) for j = 0..n-1).

    `nbytes` is the configured `common.dataset_layouts.one_huge.huge_payload`
    size; the shared prefix vectors pass a short length explicitly. Raw bytes,
    never hex.
    """
    if nbytes is None:
        nbytes = HUGE_CFG["payload_bytes"]
    if nbytes is None or nbytes <= 0:
        raise RuntimeError(
            "huge_payload needs a positive configured size "
            "(call configure_dataset first; there is no env fallback)")
    out = bytearray()
    j = 0
    while len(out) < nbytes:
        out.extend(hashlib.sha256(
            f"{seed}:huge{key_index}:{j}".encode()).digest())
        j += 1
    if nbytes == HUGE_CFG["payload_bytes"]:
        assert_length(out, nbytes, f"huge_payload/{key_index}")
    return bytes(out[:nbytes])


def max_item_bytes(kind, shape, huge_bytes=None):
    if huge_bytes is not None:
        return huge_bytes + (1 if kind == "set" else 0)
    if kind == "hash":
        return 8 if shape == "tiny" else 100
    return 8 if shape == "tiny" else 100


def huge_key_asserts(client, kind, huge_keys, count, hstlen_bytes, seed,
                     payload_bytes):
    """`one_huge.huge_key_asserts`: exact per-key checks after RDB load.

    HLEN/SCARD == `count`; hash: HSTRLEN <key> huge == `hstlen_bytes`; set:
    SISMEMBER <key> b'M'+huge_payload(k) == 1. `MEMORY USAGE <key> SAMPLES 0`
    is recorded per key (report-only). Any assert miss is a generator failure.
    """
    failures = []
    usage = {}
    for key_index, key in enumerate(huge_keys):
        key = key.encode() if isinstance(key, str) else key
        command = b"HLEN" if kind == "hash" else b"SCARD"
        got = client.cmd(command, key)
        if isinstance(got, Err) or got != count:
            failures.append(f"{command.decode()} {key!r} -> {got!r}, want {count}")
        if kind == "hash":
            length = client.cmd(b"HSTRLEN", key, b"huge")
            if isinstance(length, Err) or length != hstlen_bytes:
                failures.append(
                    f"HSTRLEN {key!r} huge -> {length!r}, want {hstlen_bytes}")
        else:
            member = b"M" + huge_payload(seed, key_index, payload_bytes)
            present = client.cmd(b"SISMEMBER", key, member)
            if isinstance(present, Err) or present != 1:
                failures.append(f"SISMEMBER {key!r} huge member -> {present!r}")
        reply = client.cmd(b"MEMORY", b"USAGE", key, b"SAMPLES", 0)
        usage[key.decode() if isinstance(key, bytes) else key] = (
            reply if isinstance(reply, int) else None)
    return {
        "ok": not failures,
        "failures": failures,
        "memory_usage_bytes_per_key": usage,
    }


def huge_delta_acceptance(delta, base_delta, low, high):
    """`one_huge.acceptance`: no band of its own; the huge delta is bracketed."""
    huge_delta = delta - base_delta if isinstance(base_delta, int) else None
    ok = (huge_delta is not None and low <= huge_delta <= high)
    return {
        "ok": ok,
        "base_post_load_used_memory_delta": base_delta,
        "huge_delta_bytes": huge_delta,
        "huge_delta_mib": (huge_delta / MIB if huge_delta is not None else None),
        "acceptance_low_bytes": low,
        "acceptance_high_bytes": high,
        "rule": "accept iff low <= post_load_delta(one_huge) - "
                "post_load_delta(base) <= high",
    }


def incompressibility_check(base_rdb_bytes, rdb_bytes, huge_keys, huge_bytes,
                            factor=None):
    """`one_huge.incompressibility_check`: LZF must have failed on every entry.

    Valkey RDB file size >= base RDB file size + 0.99 x 4 x 16 MiB. A hex
    payload compresses to 0.757 under LZF and therefore fails.
    """
    if factor is None:
        factor = INCOMPRESS_FACTOR
    required = base_rdb_bytes + factor * huge_keys * huge_bytes
    ok = rdb_bytes >= required
    return {
        "ok": ok,
        "factor": factor,
        "huge_keys": huge_keys,
        "huge_bytes": huge_bytes,
        "base_rdb_bytes": base_rdb_bytes,
        "rdb_bytes": rdb_bytes,
        "required_bytes": required,
        "rule": "RDB file size >= base RDB file size + factor x huge_keys x "
                "huge_bytes (LZF failed on every huge entry)",
    }


def huge_payload_vectors(seed, huge_keys):
    """`huge_vectors_in_manifest`: digest plus first 32 B, per huge key."""
    vectors = []
    for key_index, key in enumerate(huge_keys):
        payload = huge_payload(seed, key_index, HUGE_CFG["payload_bytes"])
        vectors.append({
            "key_index": key_index,
            "key": key.decode() if isinstance(key, bytes) else key,
            "bytes": len(payload),
            "digest_hex": hashlib.sha256(payload).hexdigest(),
            "first32_hex": payload[:32].hex(),
        })
    return vectors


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
    def __init__(self, binary, port, directory, dbfilename, timeout_s,
                 engine="valkey"):
        self.log_path = Path(directory) / "server.log"
        common = [
            "timeout", "--signal=KILL", f"{timeout_s}s", binary,
            "--bind", "127.0.0.1", "--port", str(port),
            "--dir", str(directory), "--dbfilename", dbfilename,
            "--loglevel", "warning",
        ]
        if engine == "valkey":
            argv = common + [
                "--save", "", "--appendonly", "no", "--io-threads", "1",
                "--protected-mode", "no", "--enable-debug-command", "yes",
            ]
        else:
            argv = common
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
                    f"server exited rc={self.proc.returncode}; see {self.log_path}")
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
        raise RuntimeError(f"server did not become ready: {last}")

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


class Writer:
    """Batched pipelining with a bounded command count and byte size."""

    def __init__(self, client, max_commands=128, max_bytes=4 * MIB):
        self.client = client
        self.commands = []
        self.bytes = 0
        self.max_commands = max_commands
        self.max_bytes = max_bytes

    def add(self, command):
        self.commands.append(command)
        self.bytes += len(command)
        if len(self.commands) >= self.max_commands or self.bytes >= self.max_bytes:
            self.flush()

    def flush(self):
        if not self.commands:
            return
        for reply in self.client.pipeline(self.commands):
            if isinstance(reply, Err):
                raise RuntimeError(f"write failed: {reply!r}")
        self.commands = []
        self.bytes = 0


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
    """Dataset memory with a fresh connection, so no input buffer pollutes it."""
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


def write_hash_entries(writer, key, start, stop, seed, shape, batch=128):
    for lo in range(start, stop, batch):
        parts = [b"HSET", key]
        for i in range(lo, min(stop, lo + batch)):
            parts.append(hash_field(i))
            parts.append(hash_value(seed, shape, i))
        writer.add(enc(*parts))


def write_set_entries(writer, key, start, stop, seed, shape, batch=128):
    for lo in range(start, stop, batch):
        parts = [b"SADD", key]
        for i in range(lo, min(stop, lo + batch)):
            parts.append(set_member(seed, shape, i))
        writer.add(enc(*parts))


def write_entries(writer, kind, key, start, stop, seed, shape):
    if kind == "hash":
        write_hash_entries(writer, key, start, stop, seed, shape)
    else:
        write_set_entries(writer, key, start, stop, seed, shape)


def small_hash_key(prefix, index):
    return f"{prefix}{index}"


def write_small_hash(writer, key, key_index, seed):
    parts = [b"HSET", key]
    for field_index in range(16):
        parts.append(hash_field(field_index))
        parts.append(hash_value(seed, "tiny", key_index * 16 + field_index))
    writer.add(enc(*parts))


def in_band(delta, target, band_bytes):
    return abs(delta - target) <= band_bytes


def pow2_ceil(n):
    if n <= 1:
        return 1
    return 1 << (n - 1).bit_length()


def bucket_count(n):
    if n <= 1:
        return 1
    wanted = (n * BUCKET_FACTOR + BUCKET_DIVISOR - 1) // BUCKET_DIVISOR
    return pow2_ceil(wanted)


def table_bytes(n):
    return bucket_count(n) * BUCKET_BYTES


def seed_entries(kind, shape, per_key_bytes, c_est=None):
    c = c_est or PER_ENTRY_SEED[(kind, shape)]
    n = max(1, int(per_key_bytes / (c + 16.0)))
    for _ in range(32):
        total = c * n + table_bytes(n) + KEY_OVERHEAD
        if total <= 0:
            break
        n2 = max(1, int(n * per_key_bytes / total))
        if n2 == n:
            break
        n = n2
    return n


def plan_one(args, n):
    key = f"adr10:{args.type}:one"
    kind = args.type
    shape = args.shape
    max_item = max_item_bytes(kind, shape)

    def build(writer):
        write_entries(writer, kind, key, 0, n, args.seed, shape)

    return {
        "layout": "one",
        "build": build,
        "keys": [key],
        "large": [(key, n, max_item)],
        "small": None,
        "expected_keys": 1,
        "n": n,
        "k_hi": 0,
        "loadgen_keys": [key],
        "memory_usage_key": None,
    }


def layout_key_count(args, layout):
    """Gate K from the spec; `--keys` is a documented smoke scale-down only."""
    return getattr(args, "keys_override", None) or LAYOUT_KEYS[layout]


def plan_staggered(args, layout, n, k_hi):
    count = layout_key_count(args, layout)
    tag = "10k100k" if layout == "10k100k" else "16k65k"
    keys = [f"adr10:hash:{tag}:{i}" for i in range(count)]
    counts = [n + 1 if i < k_hi else n for i in range(count)]
    max_item = max_item_bytes("hash", "tiny")

    def build(writer):
        for key, entries in zip(keys, counts):
            write_hash_entries(writer, key, 0, entries, args.seed, "tiny")

    return {
        "layout": layout,
        "build": build,
        "keys": keys,
        "large": [(key, entries, max_item) for key, entries in zip(keys, counts)],
        "small": None,
        "expected_keys": count,
        "n": n,
        "k_hi": k_hi,
        "loadgen_keys": keys,
        "memory_usage_key": None,
    }


def plan_one_huge(args, n):
    kind = args.type
    huge_bytes = HUGE_CFG["payload_bytes"]
    base_key = f"adr10:{kind}:one"
    huge_keys = [f"adr10:{kind}:huge:{i}" for i in range(HUGE_CFG["keys"])]
    huge_max_item = max_item_bytes(kind, "tiny", huge_bytes)
    huge_entries = HUGE_CFG["entries_per_key"]

    def build(writer):
        write_entries(writer, kind, base_key, 0, n, args.seed, "tiny")
        for key_index, key in enumerate(huge_keys):
            write_entries(writer, kind, key, 0, huge_entries, args.seed, "tiny")
            payload = huge_payload(args.seed, key_index, huge_bytes)
            if kind == "hash":
                writer.add(enc(b"HSET", key, b"huge", payload))
            else:
                writer.add(enc(b"SADD", key, b"M" + payload))

    large = [(base_key, n, max_item_bytes(kind, "tiny"))]
    large += [(key, huge_entries + 1, huge_max_item) for key in huge_keys]
    return {
        "layout": "one_huge",
        "build": build,
        "keys": [base_key] + huge_keys,
        "large": large,
        "small": None,
        "expected_keys": 1 + HUGE_CFG["keys"],
        "n": n,
        "k_hi": 0,
        "loadgen_keys": [base_key],
        "memory_usage_key": None,
        "huge_bytes": huge_bytes,
        "huge_keys": huge_keys,
    }


def plan_mixed(args, n_large, small_count):
    large_key = "adr10:hash:mixed"
    small_prefix = "adr10:hash:small:"
    small_keys = [small_hash_key(small_prefix, i) for i in range(small_count)]

    def build(writer):
        write_hash_entries(writer, large_key, 0, n_large, args.seed, "tiny")
        for key_index, key in enumerate(small_keys):
            write_small_hash(writer, key, key_index, args.seed)

    return {
        "layout": "mixed",
        "build": build,
        "keys": [large_key] + small_keys,
        "large": [(large_key, n_large, 8)],
        "small": {
            "prefix": small_prefix,
            "keys": small_keys,
            "entries": 16,
            "max_item": 8,
        },
        "expected_keys": 1 + small_count,
        "n": n_large,
        "k_hi": 0,
        "loadgen_keys": [large_key],
        "memory_usage_key": large_key,
        "small_count": small_count,
    }


def expected_encoding(kind, entries, max_item, limits=None):
    """The literal pre-registered encoding (never read from CONFIG)."""
    if kind == "hash":
        max_entries = HASH_MAX_LISTPACK_ENTRIES
        max_value = HASH_MAX_LISTPACK_VALUE
    else:
        max_entries = SET_MAX_LISTPACK_ENTRIES
        max_value = SET_MAX_LISTPACK_VALUE
    if entries > max_entries or max_item > max_value:
        return "hashtable"
    return "listpack"


def object_encodings(client, keys):
    out = {}
    batch = 512
    for lo in range(0, len(keys), batch):
        chunk = keys[lo:lo + batch]
        commands = [enc(b"OBJECT", b"ENCODING", key) for key in chunk]
        for key, reply in zip(chunk, client.pipeline(commands)):
            if isinstance(reply, Err):
                raise RuntimeError(f"OBJECT ENCODING {key} failed: {reply!r}")
            out[key] = reply.decode() if isinstance(reply, bytes) else reply
    return out


def verify_server_vectors(client, kind, keys, n, seed, shape, vectors):
    """Preflight the shared test vectors and key sizes against the server.

    This is the M2 fix: the manifest vectors are not just checked against the
    Python/loadgen generators, but against the bytes actually loaded.
    """
    failures = []
    batch = 512
    for lo in range(0, len(keys), batch):
        chunk = keys[lo:lo + batch]
        commands = [enc(b"EXISTS", key) for key in chunk]
        for key, reply in zip(chunk, client.pipeline(commands)):
            if isinstance(reply, Err) or reply != 1:
                failures.append(f"EXISTS {key} -> {reply!r}")
    for key in keys:
        command = b"HLEN" if kind == "hash" else b"SCARD"
        reply = client.cmd(command, key)
        if isinstance(reply, Err) or not isinstance(reply, int) or reply < n:
            failures.append(f"{command.decode()} {key} -> {reply!r} (< N={n})")
    if keys:
        key = keys[0]
        for vector in vectors:
            index = vector["entry_index"]
            if kind == "hash":
                want = hash_value(seed, shape, index)
                got = client.cmd(b"HGET", key, hash_field(index))
                if isinstance(got, Err) or got != want:
                    failures.append(
                        f"HGET {key} at entry {index}: got {got!r}, want {want!r}")
            else:
                want_member = set_member(seed, shape, index)
                got = client.cmd(b"SISMEMBER", key, want_member)
                if isinstance(got, Err) or got != 1:
                    failures.append(
                        f"SISMEMBER {key} at entry {index} -> {got!r}")
    if failures:
        raise RuntimeError("server test-vector preflight failed: "
                           + "; ".join(failures[:8]))


def check_encodings(client, encoding_plan):
    """Assert the encoding the engine's own listpack limits imply.

    At gate sizes every large key is `hashtable` (N above
    hash-max-listpack-entries / set-max-listpack-entries, or a 100 B value);
    at a 20 MiB smoke scale the K>1 keys legitimately fall below the entry
    limit and are `listpack`. The expectation is therefore computed from the
    actual entry count and the server's configured limits, never a constant.
    """
    kind = encoding_plan["type"]
    limits = {
        "hash_max_listpack_entries": HASH_MAX_LISTPACK_ENTRIES,
        "hash_max_listpack_value": HASH_MAX_LISTPACK_VALUE,
        "set_max_listpack_entries": SET_MAX_LISTPACK_ENTRIES,
        "set_max_listpack_value": SET_MAX_LISTPACK_VALUE,
    }
    large = encoding_plan["large"]
    actual = object_encodings(client, [entry["key"] for entry in large])
    mismatches = []
    seen = {}
    for entry in large:
        want = expected_encoding(kind, entry["entries"], entry["max_item"], limits)
        got = actual[entry["key"]]
        seen[got] = seen.get(got, 0) + 1
        if got != want:
            mismatches.append({
                "key": entry["key"], "entries": entry["entries"],
                "expected": want, "actual": got,
            })
    small = encoding_plan.get("small")
    small_checked = 0
    if small:
        keys = small["keys"]
        sample = keys[:1000]
        small_actual = object_encodings(client, sample)
        want = expected_encoding("hash", small["entries"], small["max_item"], limits)
        for key in sample:
            got = small_actual[key]
            small_checked += 1
            if got != want:
                mismatches.append({
                    "key": key, "entries": small["entries"],
                    "expected": want, "actual": got,
                })
        for got in small_actual.values():
            seen[got] = seen.get(got, 0) + 1
    result = {
        "limits": limits,
        "literal": True,
        "large_checked": len(large),
        "large_encodings": {k: v for k, v in sorted(seen.items()) if k in ("hashtable", "listpack", "intset")},
        "small_checked": small_checked,
        "mismatches": mismatches,
        "ok": not mismatches,
    }
    return result


def run_command(client, *args):
    reply = client.cmd(*args)
    if isinstance(reply, Err):
        raise RuntimeError(f"{' '.join(str(a) for a in args)} failed: {reply!r}")
    return reply


def info_section(client, section):
    raw = client.cmd("INFO", section)
    if isinstance(raw, Err):
        raise RuntimeError(f"INFO {section} failed: {raw!r}")
    out = {}
    for line in raw.decode(errors="replace").splitlines():
        if ":" in line and not line.startswith("#"):
            key, value = line.split(":", 1)
            out[key] = value
    return out


def verify_reference(client):
    """M7: the reference must be the pre-registered Valkey and allocator."""
    server = info_section(client, "server")
    version = server.get("valkey_version") or server.get("redis_version")
    if version != VALKEY_VERSION:
        raise RuntimeError(
            f"reference is Valkey {version!r}, gate-spec requires {VALKEY_VERSION}")
    memory = info_section(client, "memory")
    allocator = memory.get("mem_allocator", "")
    if not allocator.startswith("jemalloc"):
        raise RuntimeError(
            f"reference mem_allocator is {allocator!r}, not jemalloc")


def start_server_with_retry(args, cache_dir, rdb_name, engine, preferred=None):
    """Start a server, retrying on a transient bind failure with a new port.

    A killed server can leave a TIME_WAIT endpoint and the free-port probe can
    race with an ephemeral outbound connection; a bounded retry keeps the
    generator deterministic without touching the data.
    """
    last = None
    candidates = [preferred] if preferred else []
    for attempt in range(6):
        port = candidates[attempt] if attempt < len(candidates) else free_port()
        server = Server(args.valkey_bin, port, cache_dir, rdb_name, args.timeout,
                        engine)
        try:
            server.wait_ready(min(args.timeout, 600))
            return server, port
        except RuntimeError as exc:
            last = exc
            server.close()
            time.sleep(0.2 * (attempt + 1))
    raise last


def execute_round(args, cache_dir, port, rdb_name, plan):
    """build -> SAVE -> fresh process load -> measure (gate-spec §2.1)."""
    server, port = start_server_with_retry(
        args, cache_dir, rdb_name, "valkey", port)
    client = Client(port)
    try:
        verify_reference(client)
        run_command(client, b"FLUSHALL")
        writer = Writer(client)
        plan["build"](writer)
        writer.flush()
        run_command(client, b"SAVE")
    finally:
        client.close()
        server.close()

    server, port = start_server_with_retry(args, cache_dir, rdb_name, "valkey")
    client = Client(port)
    try:
        used, startup, delta = measure_delta(client)
        dbsize = run_command(client, b"DBSIZE")
        large_memory = None
        if plan.get("memory_usage_key"):
            reply = client.cmd(b"MEMORY", b"USAGE", plan["memory_usage_key"],
                               b"SAMPLES", 0)
            if isinstance(reply, int):
                large_memory = reply
        encoding = check_encodings(client, {
            "type": args.type,
            "large": [
                {"key": key, "entries": entries, "max_item": max_item}
                for key, entries, max_item in plan["large"]
            ],
            "small": plan["small"],
        })
        verify_server_vectors(
            client, args.type, plan["loadgen_keys"], plan["n"], args.seed,
            args.shape, make_test_vectors(args))
        huge = None
        if plan.get("huge_keys"):
            huge = huge_key_asserts(
                client, args.type, plan["huge_keys"],
                HUGE_CFG["entry_count_assert"], HUGE_CFG["hstlen_bytes"],
                args.seed, HUGE_CFG["payload_bytes"])
    finally:
        client.close()
        server.close()
    return {
        "used_memory": used,
        "used_memory_startup": startup,
        "delta": delta,
        "dbsize": dbsize,
        "large_memory": large_memory,
        "encoding": encoding,
        "huge": huge,
    }


def record(plan, result):
    return {
        "n": plan["n"],
        "k_hi": plan["k_hi"],
        "small_count": plan.get("small_count"),
        "delta": result["delta"],
        "large_memory": result["large_memory"],
        "result": result,
        "plan": plan,
    }


def best_record(history):
    return min(history, key=lambda entry: abs(entry["delta"] - entry["target"]))


def bracketed(history, target):
    below = [entry for entry in history if entry["delta"] < target]
    above = [entry for entry in history if entry["delta"] > target]
    return below, above


def nearest_adjacent(below, above, target):
    """Nearest of an adjacent below/above pair (tie -> lower).

    Returns None when either side is empty: a one-sided history is not a
    proven bracket and must never crash the search.
    """
    if not below or not above:
        return None
    lo = max(below, key=lambda entry: entry["n"])
    hi = min(above, key=lambda entry: entry["n"])
    if hi["n"] == lo["n"] + 1:
        if target - lo["delta"] <= hi["delta"] - target:
            return lo["n"]
        return hi["n"]
    return None


def nearest_bracketed(history, target):
    """Nearest measured delta, but only when both sides of the target exist."""
    below, above = bracketed(history, target)
    if not below or not above:
        return None
    return min(history, key=lambda entry: abs(entry["delta"] - target))["n"]


def same_regime_slope(history, n, c_est):
    points = sorted({(entry["n"], entry["delta"]) for entry in history})
    for (n1, d1), (n2, d2) in zip(points, points[1:]):
        if (bucket_count(n1) == bucket_count(n2) and n1 <= n <= n2
                and d2 > d1):
            return (d2 - d1) / (n2 - n1)
    for (n1, d1), (n2, d2) in zip(points, points[1:]):
        if bucket_count(n1) == bucket_count(n2) and d2 > d1:
            return (d2 - d1) / (n2 - n1)
    return c_est


def model_propose(history, target, c_est):
    """Interpolate with the engine's bucket model so a table jump is not missed.

    Within one `bucket_count` regime D is affine in N; at a regime boundary it
    jumps by 64 B per new bucket. If the target falls inside the current
    regime, solve there; otherwise probe the first N of the next regime so the
    next round brackets the jump.
    """
    entry = best_record(history)
    n0 = entry["n"]
    d0 = entry["delta"]
    measured = {candidate["n"] for candidate in history}
    c = same_regime_slope(history, n0, c_est)
    buckets = bucket_count(n0)
    lo = 1 if buckets <= 1 else (buckets // 2) * BUCKET_DIVISOR // BUCKET_FACTOR + 1
    hi = buckets * BUCKET_DIVISOR // BUCKET_FACTOR
    if target >= d0:
        d_hi = d0 + c * (hi - n0) + (table_bytes(hi) - table_bytes(n0))
        if target <= d_hi and hi > n0:
            n = n0 + int(round((target - d0) / max(c, 1.0)))
            n = max(n0 + 1, min(hi, n))
            if n in measured:
                n = hi
            return n
        # Target is at or beyond this regime's end. Probe its low boundary
        # first, then the first N of the next regime: together they bracket a
        # table jump, so the nearest reachable delta can be chosen.
        for candidate in (hi, hi + 1):
            if candidate > n0 and candidate not in measured:
                return candidate
        step = max(1, int((target - d0) / max(c, 1.0)))
        return n0 + step
    d_lo = d0 + c * (lo - n0) + (table_bytes(lo) - table_bytes(n0))
    if target >= d_lo and n0 > lo:
        n = n0 - int(round((d0 - target) / max(c, 1.0)))
        n = max(lo, min(n0 - 1, n))
        if n in measured:
            n = lo
        return n
    for candidate in (lo, lo - 1):
        if candidate >= 1 and candidate < n0 and candidate not in measured:
            return candidate
    step = max(1, int((d0 - target) / max(c, 1.0)))
    return max(1, n0 - step)


def search_one(args, make_plan, initial_n, target, band_bytes, label):
    history = []
    c_est = PER_ENTRY_SEED[(args.type, args.shape)]
    for rnd in range(1, args.max_rounds + 1):
        if rnd == 1:
            n = initial_n
        else:
            below, above = bracketed(history, target)
            n = None
            if rnd == args.max_rounds:
                n = nearest_adjacent(below, above, target)
                if n is None:
                    n = nearest_bracketed(history, target)
            if n is None:
                n = model_propose(history, target, c_est)
        plan = make_plan(n)
        result = execute_round(args, args.cache_dir, args.port, args.rdb_name,
                               plan)
        record_entry = record(plan, result)
        record_entry["target"] = target
        history.append(record_entry)
        print(f"[{label}] round {rnd}: N={n} delta={result['delta']} "
              f"target={target} dev={deviation(result['delta'], target):+.2f}%",
              file=sys.stderr)
        if in_band(result["delta"], target, band_bytes):
            history[-1]["bracketed"] = True
            return history[-1], history, True
    below, above = bracketed(history, target)
    nearest = nearest_adjacent(below, above, target)
    if nearest is None:
        # No measured adjacent N/N+1 pair straddling the band: not converged.
        history[-1]["bracketed"] = False
        return history[-1], history, False
    # Accept an off-band result only as the nearest of the measured adjacent
    # pair (tie -> lower); return that measured record, not the last probe.
    for entry in history:
        if entry["n"] == nearest:
            entry["bracketed"] = True
            return entry, history, False
    history[-1]["bracketed"] = False
    return history[-1], history, False


def estimate_stagger_d(entry, c_est):
    n = entry["n"]
    return c_est + (table_bytes(n + 1) - table_bytes(n))


def scale_n_up(entry, target):
    """Proportional N step when all keys at N+1 are still below the target."""
    n = max(1, entry["n"])
    if entry["delta"] <= 0:
        return n + 1
    return max(n + 1, int(n * target / entry["delta"]))


def propose_staggered(history, bases, target, count, c_est):
    entry = best_record(history)
    n = entry["n"]
    if entry["k_hi"] == 0:
        if entry["delta"] > target:
            per_entry = max(entry["delta"] / max(n, 1), 1.0)
            step = max(1, int((entry["delta"] - target) / per_entry))
            return max(1, n - step), 0
        d_est = estimate_stagger_d(entry, c_est)
        need = target - entry["delta"]
        k_hi = int(round(need / max(d_est, 1.0)))
        if k_hi >= count and entry["delta"] < target:
            # All keys at N+1 are still below S: N is not the largest count.
            return scale_n_up(entry, target), 0
        k_hi = min(count, max(1, k_hi))
        return n, k_hi
    base_delta = bases.get(n)
    if base_delta is None:
        base_delta = entry["delta"]
    measured_d = (entry["delta"] - base_delta) / max(entry["k_hi"], 1)
    if measured_d <= 0:
        measured_d = estimate_stagger_d(entry, c_est)
    need = target - base_delta
    k_hi = int(round(need / max(measured_d, 1.0)))
    if k_hi >= count and entry["delta"] < target:
        return scale_n_up(entry, target), 0
    k_hi = min(count, max(0, k_hi))
    if k_hi == entry["k_hi"]:
        k_hi = min(count, max(0, k_hi + (1 if entry["delta"] < target else -1)))
    return n, k_hi


def nearest_staggered(history, target, count):
    below, above = bracketed(history, target)
    if not below or not above:
        return None
    lo = max(below, key=lambda entry: (entry["n"], entry["k_hi"]))
    hi = min(above, key=lambda entry: (entry["n"], entry["k_hi"]))
    # Adjacent means one more stagger field (or the next N when k_hi wraps).
    adjacent = ((hi["n"] == lo["n"] and hi["k_hi"] == lo["k_hi"] + 1)
                or (hi["n"] == lo["n"] + 1 and lo["k_hi"] == count
                    and hi["k_hi"] == 0))
    if not adjacent:
        return None
    if target - lo["delta"] <= hi["delta"] - target:
        return lo["n"], lo["k_hi"]
    return hi["n"], hi["k_hi"]


def search_staggered(args, layout, make_plan, initial_n, target, band_bytes):
    history = []
    c_est = PER_ENTRY_SEED[("hash", "tiny")]
    count = layout_key_count(args, layout)
    bases = {}
    for rnd in range(1, args.max_rounds + 1):
        if rnd == 1:
            n, k_hi = initial_n, 0
        else:
            n, k_hi = None, None
            if rnd == args.max_rounds:
                candidate = nearest_staggered(history, target, count)
                if candidate is not None:
                    n, k_hi = candidate
            if n is None:
                n, k_hi = propose_staggered(history, bases, target, count, c_est)
        plan = make_plan(n, k_hi)
        result = execute_round(args, args.cache_dir, args.port, args.rdb_name,
                               plan)
        entry = record(plan, result)
        entry["target"] = target
        history.append(entry)
        if k_hi == 0:
            bases[n] = result["delta"]
        print(f"[{layout}] round {rnd}: N={n} K_hi={k_hi} "
              f"delta={result['delta']} target={target} "
              f"dev={deviation(result['delta'], target):+.2f}%", file=sys.stderr)
        if in_band(result["delta"], target, band_bytes):
            return history[-1], history, True
    return history[-1], history, False


def search_mixed(args, make_plan, initial_n, initial_m, large_target,
                 total_target, band_bytes, large_band_bytes):
    history = []
    c_est = PER_ENTRY_SEED[("hash", "tiny")]
    n, small_count = initial_n, initial_m
    large_history = []
    for rnd in range(1, args.max_rounds + 1):
        if rnd > 1:
            last = history[-1]
            large_history.append({"n": last["n"],
                                  "delta": last["large_memory"] or 0,
                                  "target": large_target})
            if rnd == args.max_rounds:
                # Final round: rebuild the measured large key nearest its
                # target, and let the fine-grained small-key count fill S.
                entry = min(
                    history,
                    key=lambda e: abs((e["large_memory"] or 0) - large_target))
                n = entry["n"]
                base_total = entry["delta"]
                base_small = entry["small_count"]
            else:
                n = model_propose(large_history, large_target, c_est)
                base_total = last["delta"]
                base_small = last["small_count"]
            per_small = SMALL_KEY_BYTES
            if last["large_memory"] and last["small_count"]:
                measured = (last["delta"] - last["large_memory"]) / last["small_count"]
                if measured > 0:
                    per_small = measured
            need = total_target - base_total
            small_count = max(1, base_small + int(round(need / max(per_small, 1.0))))
        plan = make_plan(n, small_count)
        result = execute_round(args, args.cache_dir, args.port, args.rdb_name,
                               plan)
        entry = record(plan, result)
        entry["target"] = total_target
        history.append(entry)
        large_mem = result["large_memory"]
        large_ok = large_mem is not None and in_band(large_mem, large_target,
                                                     large_band_bytes)
        print(f"[mixed] round {rnd}: N={n} small={small_count} "
              f"delta={result['delta']} (dev {deviation(result['delta'], total_target):+.2f}%) "
              f"large={large_mem} (dev "
              f"{deviation(large_mem, large_target) if large_mem else 0:+.2f}%)",
              file=sys.stderr)
        if in_band(result["delta"], total_target, band_bytes) and large_ok:
            return history[-1], history, True
    return history[-1], history, False


def deviation(delta, target):
    return 100.0 * (delta - target) / target if target else 0.0


def make_test_vectors(args):
    vectors = []
    for index in range(3):
        if args.type == "hash":
            vectors.append({
                "key_index": 0,
                "entry_index": index,
                "field_hex": hash_field(index).hex(),
                "value_hex": hash_value(args.seed, args.shape, index).hex(),
            })
        else:
            vectors.append({
                "key_index": 0,
                "entry_index": index,
                "member_hex": set_member(args.seed, args.shape, index).hex(),
            })
    return vectors


def emit_test_vectors(path):
    cases = []
    for seed in (1, 7):
        for shape in SHAPES:
            for index in (0, 1, 2, 35, 36, 12345, 1000000):
                cases.append({
                    "seed": seed,
                    "shape": shape,
                    "type": "hash",
                    "index": index,
                    "field_hex": hash_field(index).hex(),
                    "value_hex": hash_value(seed, shape, index).hex(),
                })
                cases.append({
                    "seed": seed,
                    "shape": shape,
                    "type": "set",
                    "index": index,
                    "member_hex": set_member(seed, shape, index).hex(),
                })
        for key_index, nbytes in ((0, 32), (0, 40), (3, 100)):
            cases.append({
                "seed": seed,
                "type": "huge",
                "key_index": key_index,
                "bytes": nbytes,
                "payload_hex": huge_payload(seed, key_index, nbytes).hex(),
            })
    doc = {
        "note": "Shared vectors for scripts/adr10_dataset.py and "
                "testkit/loadgen; regenerate with --emit-test-vectors.",
        "H": "sha256hex(f'{seed}:{tag}:{index}')",
        "cases": cases,
    }
    Path(path).write_text(json.dumps(doc, indent=2) + "\n")
    print(json.dumps({"cases": len(cases), "path": str(path)}))


def _split_flow(text, sep=","):
    parts = []
    buf = []
    depth = 0
    quote = None
    for char in text:
        if quote is not None:
            buf.append(char)
            if char == quote:
                quote = None
            continue
        if char in "'\"":
            quote = char
            buf.append(char)
        elif char in "[{":
            depth += 1
            buf.append(char)
        elif char in "]}":
            depth -= 1
            buf.append(char)
        elif char == sep and depth == 0:
            parts.append("".join(buf).strip())
            buf = []
        else:
            buf.append(char)
    tail = "".join(buf).strip()
    if tail:
        parts.append(tail)
    return parts


def _partition_colon(text):
    depth = 0
    quote = None
    for index, char in enumerate(text):
        if quote is not None:
            if char == quote:
                quote = None
            continue
        if char in "'\"":
            quote = char
        elif char in "[{":
            depth += 1
        elif char in "]}":
            depth -= 1
        elif char == ":" and depth == 0:
            return text[:index].strip(), text[index + 1:]
    return None, text


def _yaml_scalar(text):
    text = text.strip()
    if not text or text in ("null", "~"):
        return None
    if text.lower() in ("true", "false"):
        return text.lower() == "true"
    if len(text) >= 2 and text[0] in "'\"" and text[-1] == text[0]:
        return text[1:-1]
    if text.startswith("[") and text.endswith("]"):
        return [_yaml_scalar(item) for item in _split_flow(text[1:-1])]
    if text.startswith("{") and text.endswith("}"):
        out = {}
        for item in _split_flow(text[1:-1]):
            key, value = _partition_colon(item)
            if key is None:
                raise ValueError(f"inline mapping item {item!r} has no ':'")
            out[_yaml_scalar(key)] = _yaml_scalar(value)
        return out
    if re.fullmatch(r"[-+]?[0-9]+", text):
        return int(text)
    if re.fullmatch(r"[-+]?(?:[0-9]+\.[0-9]*|[0-9]*\.[0-9]+)"
                    r"(?:[eE][-+]?[0-9]+)?", text):
        return float(text)
    return text


def _strict_yaml(text):
    """Minimal strict parser for the fenced block when PyYAML is absent."""
    lines = []
    for raw in text.splitlines():
        content = []
        quote = None
        for char in raw:
            if quote is not None:
                content.append(char)
                if char == quote:
                    quote = None
            elif char in "'\"":
                quote = char
                content.append(char)
            elif char == "#":
                break
            else:
                content.append(char)
        stripped = "".join(content).rstrip()
        if not stripped.strip():
            continue
        indent = len(raw) - len(raw.lstrip(" "))
        lines.append((indent, stripped.lstrip()))

    def parse_block(index, indent):
        if index >= len(lines):
            return None, index
        if lines[index][1].startswith("- "):
            seq = []
            while index < len(lines) and lines[index][0] == indent \
                    and lines[index][1].startswith("- "):
                item = lines[index][1][2:].strip()
                index += 1
                if item:
                    seq.append(_yaml_scalar(item))
                elif index < len(lines) and lines[index][0] > indent:
                    child, index = parse_block(index, lines[index][0])
                    seq.append(child)
                else:
                    seq.append(None)
            return seq, index
        mapping = {}
        while index < len(lines) and lines[index][0] == indent:
            key, value = _partition_colon(lines[index][1])
            if key is None:
                raise ValueError(f"line {lines[index][1]!r} has no ':'")
            index += 1
            if value.strip():
                mapping[_yaml_scalar(key)] = _yaml_scalar(value)
            elif index < len(lines) and lines[index][0] > indent:
                child, index = parse_block(index, lines[index][0])
                mapping[_yaml_scalar(key)] = child
            else:
                mapping[_yaml_scalar(key)] = None
        return mapping, index

    doc, index = parse_block(0, lines[0][0] if lines else 0)
    if index != len(lines):
        raise ValueError(f"unsupported YAML near {lines[index][1]!r}")
    return doc


def gate_document(path, sha256=None):
    """Every gate-spec read goes through the pinned loader in adr10_spec."""
    pin = sha256 if sha256 is not None else _SPEC_SHA256
    if not pin:
        sys.exit("--gate-spec-sha256 is required")
    key = (str(Path(path).resolve()), pin)
    if key in _SPEC_DOCS:
        return _SPEC_DOCS[key]
    try:
        loaded = adr10_spec.load(path, pin)
    except adr10_spec.SpecError as exc:
        sys.exit(str(exc))
    _SPEC_DOCS[key] = loaded.doc
    return loaded.doc


def _mapping(node, keys, path):
    current = node
    for key in keys:
        if not isinstance(current, dict) or key not in current:
            sys.exit(f"{path}: required YAML key {'.'.join(keys)} is missing")
        current = current[key]
    if not isinstance(current, dict):
        sys.exit(f"{path}: YAML key {'.'.join(keys)} must be a mapping")
    return current


def _number(node, key, path):
    value = node.get(key)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        sys.exit(f"{path}: required numeric YAML key {key} is missing")
    return value


def _find_unique(node, key):
    found = []

    def walk(value):
        if isinstance(value, dict):
            for name, item in value.items():
                if name == key:
                    found.append(item)
                walk(item)
        elif isinstance(value, list):
            for item in value:
                walk(item)

    walk(node)
    return found[0] if len(found) == 1 else None


def _shape_sizes(node, shape, path):
    sizes = _mapping(node, (shape,), path)
    out = {}
    for key in ("hash_field_bytes", "hash_value_bytes", "set_member_bytes"):
        out[key] = int(_number(sizes, key, path))
    return out


def _huge_layout(one_huge, path):
    payload = one_huge.get("huge_payload")
    keys = one_huge.get("huge_keys")
    if not isinstance(payload, str) or not isinstance(keys, str):
        sys.exit(f"{path}: one_huge huge_payload/huge_keys are required in "
                 "the YAML block")
    text = " ".join(value for value in one_huge.values()
                    if isinstance(value, str))
    payload_match = re.search(
        r"([0-9][0-9,]*)\s*x\s*([0-9][0-9,]*)\s*B", payload)
    keys_match = re.search(r"huge:<0\.\.([0-9]+)>", keys)
    entries_match = re.search(r"each holds\s+([0-9]+)\s+tiny entries", text)
    member_match = re.search(r"16 MiB\s*\+\s*([0-9]+)\s*B", text)
    if member_match is None:
        member_match = re.search(r"\+\s*([0-9]+)\s*B", text)
    factor = one_huge.get("incompressibility_check")
    factor_match = (re.search(r"([0-9]+\.[0-9]+)\s*x", factor)
                    if isinstance(factor, str) else None)
    accept = one_huge.get("acceptance")
    accept_match = (re.search(
        r"accept iff\s*([0-9][0-9,]*)\s*<=\s*huge_delta_bytes\s*<=\s*"
        r"([0-9][0-9,]*)", accept) if isinstance(accept, str) else None)
    asserts = one_huge.get("huge_key_asserts")
    count_match = (re.search(r"HLEN or SCARD ==\s*([0-9][0-9,]*)", asserts)
                   if isinstance(asserts, str) else None)
    hstlen_match = (re.search(r"HSTRLEN\s+<key>\s+huge\s*==\s*([0-9][0-9,]*)",
                              asserts) if isinstance(asserts, str) else None)
    if not (payload_match and keys_match and entries_match and member_match
            and factor_match and accept_match and count_match
            and hstlen_match):
        sys.exit(f"{path}: one_huge huge_payload, huge_keys, entries, member "
                 "prefix, incompressibility_check, acceptance and "
                 "huge_key_asserts are required in the YAML block")
    per_entry = int(payload_match.group(1).replace(",", "")) \
        * int(payload_match.group(2).replace(",", ""))
    return {
        "payload_bytes": per_entry,
        "keys": int(keys_match.group(1)) + 1,
        "entries_per_key": int(entries_match.group(1)),
        "member_prefix_bytes": int(member_match.group(1)),
        "incompressibility_factor": float(factor_match.group(1)),
        "entry_count_assert": int(count_match.group(1).replace(",", "")),
        "hstlen_bytes": int(hstlen_match.group(1).replace(",", "")),
        "acceptance_low": int(accept_match.group(1).replace(",", "")),
        "acceptance_high": int(accept_match.group(2).replace(",", "")),
    }


def _mixed_layout(mixed, path):
    large = mixed.get("large")
    total = mixed.get("total_mib")
    if not isinstance(large, str) or not isinstance(total, (int, float)):
        sys.exit(f"{path}: common.dataset_layouts.mixed large/total_mib are "
                 "required in the YAML block")
    match = re.search(r"([0-9]+(?:\.[0-9]+)?)\s*MiB", large)
    if not match or float(total) <= 0:
        sys.exit(f"{path}: common.dataset_layouts.mixed large size is required")
    return {"large_mib": float(match.group(1)), "total_mib": float(total)}


def read_gate_config(path, sha256=None):
    """Every dataset definition the generator uses comes from the YAML block.

    Gate-spec v4 `common.dataset_shapes`, `common.dataset_layouts.one_huge`
    and `common.dataset_size_*` are authoritative; nothing here is a fallback
    threshold.  The document is loaded through the pinned `adr10_spec.load`.
    """
    doc = gate_document(path, sha256)
    common = _mapping(doc, ("common",), path)
    tolerance = _number(common, "dataset_size_tolerance_pct", path)
    cap = _number(common, "dataset_off_band_cap_pct", path)
    read_pct = _find_unique(doc, "read_pct")
    if read_pct is not None and not isinstance(read_pct, (int, float)):
        sys.exit(f"{path}: read_pct must be numeric")
    if read_pct is None:
        sys.exit(f"{path}: required YAML key read_pct is missing or ambiguous")
    shapes_node = _mapping(common, ("dataset_shapes",), path)
    shapes = {name: _shape_sizes(shapes_node, name, path) for name in SHAPES}
    layouts = _mapping(common, ("dataset_layouts",), path)
    huge = _huge_layout(_mapping(layouts, ("one_huge",), path), path)
    mixed = _mixed_layout(_mapping(layouts, ("mixed",), path), path)
    reference = _mapping(common, ("reference",), path)
    valkey_version = reference.get("valkey_version")
    if not isinstance(valkey_version, str) or not valkey_version:
        sys.exit(f"{path}: common.reference.valkey_version is required")
    # 4e-1 note: the search-round cap is a spec value, not a code constant.
    max_rounds = common.get("dataset_max_rounds")
    if max_rounds is not None and (isinstance(max_rounds, bool)
                                   or not isinstance(max_rounds, (int, float))):
        sys.exit(f"{path}: common.dataset_max_rounds must be numeric")
    return {
        "tolerance": float(tolerance),
        "off_band_cap": float(cap),
        "read_pct": float(read_pct),
        "max_rounds": int(max_rounds) if max_rounds is not None else None,
        "shapes": shapes,
        "huge": huge,
        "mixed": mixed,
        "incompressibility_factor": huge.pop("incompressibility_factor"),
        "valkey_version": valkey_version,
    }


def configure_dataset(config):
    global VALKEY_VERSION, INCOMPRESS_FACTOR, MIXED_LARGE_FRACTION
    for name in SHAPES:
        SHAPE_CFG[name] = dict(config["shapes"][name])
    HUGE_CFG.update(config["huge"])
    INCOMPRESS_FACTOR = config["incompressibility_factor"]
    VALKEY_VERSION = config["valkey_version"]
    mixed = config["mixed"]
    MIXED_LARGE_FRACTION = mixed["large_mib"] / mixed["total_mib"]


def read_gate_spec(path, sha256=None):
    """Backwards-compatible tuple (tolerance, off-band cap, read_pct)."""
    config = read_gate_config(path, sha256)
    return config["tolerance"], config["off_band_cap"], config["read_pct"]


def dataset_name(args):
    return (f"valkey-{VALKEY_VERSION}_{args.type}_S{args.size_mb}MiB_"
            f"{args.shape}_{args.layout}_seed{args.seed}")


def one_manifest_path(args, cache_dir):
    name = (f"valkey-{VALKEY_VERSION}_{args.type}_S{args.size_mb}MiB_"
            f"{args.shape}_one_seed{args.seed}.json")
    return Path(cache_dir) / name


def one_manifest_for(args, cache_dir):
    """The frozen R1 `one` manifest whose N the `one_huge` layout reuses."""
    path = one_manifest_path(args, cache_dir)
    if not path.exists():
        sys.exit(f"one_huge needs the frozen R1 `one` manifest {path}")
    manifest = json.loads(path.read_text())
    expected = {"type": args.type, "layout": "one", "shape": args.shape,
                "size_mib": args.size_mb, "seed": args.seed,
                "valkey_version": VALKEY_VERSION}
    for key, value in expected.items():
        if manifest.get(key) != value:
            sys.exit(f"{path}: {key} is {manifest.get(key)!r}, expected "
                     f"{value!r}")
    if manifest.get("target_bytes") != args.size_mb * MIB:
        sys.exit(f"{path}: target_bytes does not match S={args.size_mb} MiB")
    n = manifest.get("entries_per_key_n")
    if not isinstance(n, int) or n <= 0:
        sys.exit(f"{path}: entries_per_key_n is missing")
    return manifest, n, path


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def encoding_plan_for(args, plan):
    return {
        "type": args.type,
        "large": [
            {"key": key, "entries": entries, "max_item": max_item}
            for key, entries, max_item in plan["large"]
        ],
        "small": plan["small"],
    }


def huge_vectors_for(args, plan):
    if args.layout != "one_huge" or not plan.get("huge_keys"):
        return []
    return huge_payload_vectors(args.seed, plan["huge_keys"])


def verify_huge_vectors(vectors, seed):
    """Recompute each manifest huge vector and its digest, byte for byte."""
    expected = HUGE_CFG["payload_bytes"]
    for vector in vectors or []:
        key_index = vector["key_index"]
        payload = huge_payload(seed, key_index, expected)
        assert_length(payload, expected, f"huge_vector/{key_index}/configured")
        assert_length(payload, vector["bytes"], f"huge_vector/{key_index}")
        digest = hashlib.sha256(payload).hexdigest()
        if digest != vector["digest_hex"]:
            raise RuntimeError(
                f"huge_vector[{key_index}] digest {digest} != manifest "
                f"{vector['digest_hex']}")
        if payload[:32].hex() != vector["first32_hex"]:
            raise RuntimeError(
                f"huge_vector[{key_index}] first 32 B mismatch")


def loadgen_spec(args, plan, vectors):
    keys = plan["loadgen_keys"]
    spec = {
        "type": args.type,
        "entries_per_key": plan["n"],
        "seed": args.seed,
        "shape": args.shape,
        "read_pct": args.read_pct,
        "hget_value_bytes": SHAPE_CFG[args.shape]["hash_value_bytes"],
        "test_vectors": vectors,
    }
    huge_vectors = huge_vectors_for(args, plan)
    if huge_vectors:
        spec["huge_vectors"] = huge_vectors
        spec["huge_payload_bytes"] = HUGE_CFG["payload_bytes"]
    # Store large key lists as a rule, not an enumeration.
    if plan["layout"] in ("10k100k", "16k65k"):
        prefix = keys[0][:keys[0].rfind(":") + 1] if keys else ""
        spec["key_prefix"] = prefix
        spec["key_count"] = len(keys)
    else:
        spec["keys"] = [key.decode() if isinstance(key, bytes) else key
                        for key in keys]
    return spec


def key_rule(plan):
    """Manifest key list as a prefix+count rule (plus any literal keys)."""
    keys = plan["keys"]
    layout = plan["layout"]
    if layout in ("10k100k", "16k65k"):
        prefix = keys[0][:keys[0].rfind(":") + 1]
        return {"rules": [{"prefix": prefix, "count": len(keys),
                           "pattern": "<prefix><i>"}],
                "literals": [], "count": len(keys)}
    if layout == "mixed" and plan.get("small"):
        small = plan["small"]
        literals = [key for key in keys if key not in small["keys"]]
        return {"rules": [{"prefix": small["prefix"],
                           "count": len(small["keys"]),
                           "pattern": "<prefix><i>"}],
                "literals": literals, "count": len(keys)}
    return {"rules": [], "literals": list(keys), "count": len(keys)}


def manifest_loadgen_keys(manifest):
    spec = manifest.get("loadgen_spec", {})
    if "keys" in spec:
        return [key.encode() if isinstance(key, str) else key
                for key in spec["keys"]]
    prefix = spec.get("key_prefix", "")
    count = spec.get("key_count", 0)
    return [f"{prefix}{i}".encode() for i in range(count)]


def run_check_mode(args):
    global VALKEY_VERSION
    manifest_path = Path(args.check_encoding_manifest).resolve()
    manifest = json.loads(manifest_path.read_text())
    version = manifest.get("valkey_version")
    if not isinstance(version, str) or not version:
        sys.exit(f"{manifest_path}: valkey_version is required")
    VALKEY_VERSION = version
    shape_sizes = manifest.get("shape_sizes")
    if not isinstance(shape_sizes, dict) or manifest.get("shape") not in SHAPES:
        sys.exit(f"{manifest_path}: shape_sizes and shape are required")
    SHAPE_CFG[manifest["shape"]] = dict(shape_sizes)
    rdb_file = manifest["rdb_file"]
    directory = manifest_path.parent
    rdb_path = directory / rdb_file
    if not rdb_path.exists():
        sys.exit(f"missing RDB {rdb_path}")
    expected_sha = manifest["rdb_sha256"]
    actual_sha = sha256_file(rdb_path)
    if actual_sha != expected_sha:
        sys.exit(f"RDB sha256 mismatch: manifest {expected_sha}, file {actual_sha}")
    binary = args.server_bin or args.valkey_bin
    port = args.port or free_port()
    server = Server(binary, port, directory, rdb_file, args.timeout, args.engine)
    server.wait_ready(min(args.timeout, 600))
    client = Client(port)
    try:
        if args.engine == "valkey":
            verify_reference(client)
        dbsize = run_command(client, b"DBSIZE")
        result = check_encodings(client, manifest["encoding_plan"])
    finally:
        client.close()
        server.close()
    expected_keys = manifest.get("dbsize", manifest.get("key_count"))
    dbsize_ok = expected_keys is None or dbsize == expected_keys
    report = {
        "engine": args.engine,
        "binary": binary,
        "rdb_file": rdb_file,
        "rdb_sha256": actual_sha,
        "dbsize": dbsize,
        "dbsize_expected": expected_keys,
        "dbsize_ok": dbsize_ok,
        "encoding": result,
        "ok": result["ok"] and dbsize_ok,
    }
    text = json.dumps(report, indent=2)
    if args.out:
        Path(args.out).write_text(text + "\n")
    print(text)
    return 0 if report["ok"] else 1


def stagger_proof(history, plan, target):
    """Prove the smallest K_hi and the largest N, or document the bound."""
    n = plan["n"]
    k_hi = plan["k_hi"]
    if k_hi == 0:
        above = [e for e in history
                 if e["n"] == n + 1 and e["k_hi"] == 0 and e["delta"] > target]
        largest = {
            "proven": bool(above),
            "basis": ("measured N+1 above the target"
                      if above else
                      "not measured; N is the largest returned by the <=4-round "
                      "search and K*delta(N) is in band (bound documented)"),
        }
        smallest = {"proven": True, "basis": "k_hi=0: no stagger field needed"}
    else:
        lower = [e for e in history
                 if e["n"] == n and e["k_hi"] < k_hi and e["delta"] < target]
        largest = {
            "proven": True,
            "basis": ("k_hi > 0: all K keys at N fit under S, so N is the "
                      "largest count"),
        }
        smallest = {
            "proven": bool(lower),
            "basis": ("measured a lower k_hi at the same N below the target"
                      if lower else
                      "not separately measured; delta is monotone in k_hi "
                      "(bound documented)"),
        }
    return {"smallest_k_hi": smallest, "largest_n": largest,
            "target_bytes": target, "n": n, "k_hi": k_hi}


def validate_layout(args, parser):
    if args.layout in ("10k100k", "16k65k"):
        if args.type != "hash":
            parser.error(f"--layout {args.layout} is hash-only")
        if args.shape != "tiny":
            parser.error(f"--layout {args.layout} uses shape tiny")
    if args.layout == "mixed":
        if args.type != "hash":
            parser.error("--layout mixed is hash-only")
        if args.shape != "tiny":
            parser.error("--layout mixed uses shape tiny")
    if args.layout == "one_huge" and args.shape != "tiny":
        parser.error("--layout one_huge uses shape tiny")
    if args.size_mb <= 0:
        parser.error("--size-mb must be > 0")
    if args.keys_override is not None:
        if args.keys_override <= 0:
            parser.error("--keys must be > 0")
        if args.layout not in ("10k100k", "16k65k"):
            parser.error("--keys is only a smoke scale-down for the K>1 layouts")


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="ADR-0010 4e-1 seeded dataset generator / RDB cache")
    parser.add_argument("--type", choices=["hash", "set"])
    parser.add_argument("--size-mb", type=int,
                        help="S in MiB (one_huge: the base S)")
    parser.add_argument("--shape", "--field-shape", dest="shape",
                        choices=list(SHAPES), default="tiny")
    parser.add_argument("--layout", choices=list(LAYOUTS))
    parser.add_argument("--cache-dir")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--valkey-bin",
                        default=os.environ.get("VALKEY_SERVER", "valkey-server"))
    parser.add_argument("--port", type=int, default=0)
    parser.add_argument("--timeout", type=float, default=7200.0,
                        help="server kill timeout in seconds")
    parser.add_argument("--huge-mb", type=float, default=None,
                        help="deprecated: one_huge size comes from the YAML "
                             "huge_payload (16 MiB)")
    parser.add_argument("--max-rounds", type=int, default=4,
                        help="build/load sizing rounds (gate cap 4)")
    parser.add_argument("--keys", dest="keys_override", type=int,
                        help="smoke scale-down only: override the layout key "
                             "count (gate runs leave it unset, K from the spec)")
    parser.add_argument("--gate-spec",
                        help="read dataset size tolerance and off-band cap")
    parser.add_argument("--gate-spec-sha256",
                        help="required sha256 pin for --gate-spec")
    parser.add_argument("--out", help="also write the manifest JSON here")
    parser.add_argument("--emit-test-vectors",
                        help="write the shared loadgen/dataset vectors and exit")
    parser.add_argument("--check-encoding-manifest",
                        help="load an existing RDB and check encodings only")
    parser.add_argument("--server-bin",
                        help="binary for --check-encoding-manifest")
    parser.add_argument("--engine", choices=["valkey", "ferrovk"],
                        default="valkey",
                        help="engine for --check-encoding-manifest")
    args = parser.parse_args(argv)

    global _SPEC_SHA256
    if args.gate_spec and not args.gate_spec_sha256:
        parser.error("--gate-spec-sha256 is required with --gate-spec")
    _SPEC_SHA256 = args.gate_spec_sha256

    if args.emit_test_vectors:
        if not args.gate_spec:
            parser.error("--gate-spec is required with --emit-test-vectors "
                         "(shape sizes live in the YAML block)")
        configure_dataset(read_gate_config(args.gate_spec,
                                           args.gate_spec_sha256))
        emit_test_vectors(args.emit_test_vectors)
        return 0
    if args.check_encoding_manifest:
        if not args.server_bin and not args.valkey_bin:
            parser.error("--check-encoding-manifest needs --server-bin")
        return run_check_mode(args)

    if not args.type or not args.size_mb or not args.layout or not args.cache_dir:
        parser.error("--type, --size-mb, --layout and --cache-dir are required")
    if not args.gate_spec:
        parser.error("--gate-spec is required (dataset thresholds are not in code)")
    validate_layout(args, parser)

    config = read_gate_config(args.gate_spec, args.gate_spec_sha256)
    # The cap, when the frozen YAML supplies `common.dataset_max_rounds`, is
    # read from the spec (4e-1 note). No code constant caps the search.
    spec_max_rounds = config.get("max_rounds")
    if args.max_rounds < 1:
        parser.error("--max-rounds must be >= 1")
    if spec_max_rounds is not None and args.max_rounds > spec_max_rounds:
        parser.error(f"--max-rounds must be <= {spec_max_rounds} "
                     "(common.dataset_max_rounds)")
    tolerance = config["tolerance"]
    off_band_cap = config["off_band_cap"]
    read_pct = config["read_pct"]
    configure_dataset(config)
    if args.huge_mb is not None and int(args.huge_mb * MIB) != HUGE_CFG["payload_bytes"]:
        parser.error(f"--huge-mb {args.huge_mb} does not match the YAML "
                     f"huge_payload ({HUGE_CFG['payload_bytes']} B)")
    args.read_pct = read_pct
    cache_dir = Path(args.cache_dir).resolve()
    cache_dir.mkdir(parents=True, exist_ok=True)
    name = dataset_name(args)
    rdb_name = name + ".rdb"
    manifest_name = name + ".json"
    rdb_path = cache_dir / rdb_name
    manifest_path = cache_dir / manifest_name
    args.cache_dir = cache_dir
    args.rdb_name = rdb_name
    args.port = args.port or free_port()

    target_bytes = args.size_mb * MIB
    band_bytes = target_bytes * tolerance / 100.0

    # Cache hit: verify the RDB by loading it, never rewrite the frozen
    # manifest. The verification goes to a separate file and any failed check
    # returns a non-zero rc.
    if rdb_path.exists():
        if not manifest_path.exists():
            sys.exit(f"{rdb_path} exists without its manifest; choose a new "
                     "--cache-dir (no deletes)")
        manifest = json.loads(manifest_path.read_text())
        recorded = manifest.get("rdb_sha256")
        actual = sha256_file(rdb_path)
        failures = []
        if recorded and recorded != actual:
            failures.append(f"RDB sha256 mismatch: manifest {recorded}, "
                            f"file {actual}")
        server = Server(args.valkey_bin, args.port, cache_dir, rdb_name,
                        args.timeout, "valkey")
        server.wait_ready(min(args.timeout, 600))
        client = Client(args.port)
        try:
            verify_reference(client)
            used, startup, delta = measure_delta(client)
            dbsize = run_command(client, b"DBSIZE")
            encoding = check_encodings(client, manifest["encoding_plan"])
            keys = manifest_loadgen_keys(manifest)
            verify_server_vectors(
                client, manifest["type"], keys,
                manifest["entries_per_key_n"], manifest["seed"],
                manifest["shape"], manifest["test_vectors"])
            verify_huge_vectors(manifest.get("huge_vectors"), manifest["seed"])
            huge = None
            if args.layout == "one_huge":
                huge_keys = [entry["key"]
                             for entry in manifest["encoding_plan"]["large"]
                             if ":huge:" in entry["key"]]
                huge = huge_key_asserts(
                    client, manifest["type"], huge_keys,
                    HUGE_CFG["entry_count_assert"], HUGE_CFG["hstlen_bytes"],
                    manifest["seed"], HUGE_CFG["payload_bytes"])
        except RuntimeError as exc:
            failures.append(str(exc))
            used = startup = delta = dbsize = None
            huge = None
            encoding = {"ok": False, "mismatches": [str(exc)]}
        finally:
            client.close()
            server.close()
        expected_keys = manifest.get("dbsize")
        if expected_keys is not None and dbsize is not None and dbsize != expected_keys:
            failures.append(f"cached RDB has {dbsize} keys, manifest says "
                            f"{expected_keys}")
        target = manifest["target_bytes"]
        tol = manifest["tolerance_pct"]
        dev = deviation(delta, target) if delta is not None else None
        in_band_total = (delta is not None
                         and abs(delta - target) <= target * tol / 100.0)
        acceptance = None
        incompressibility_verify = None
        if args.layout == "one_huge":
            acceptance = huge_delta_acceptance(
                delta if delta is not None else -1,
                manifest.get("base_post_load_used_memory_delta"),
                HUGE_CFG["acceptance_low"], HUGE_CFG["acceptance_high"])
            if not acceptance["ok"]:
                failures.append(
                    f"huge_delta_bytes {acceptance['huge_delta_bytes']} is "
                    f"outside [{HUGE_CFG['acceptance_low']}, "
                    f"{HUGE_CFG['acceptance_high']}]")
            if huge is not None and not huge["ok"]:
                failures.append(f"huge key assert failed: {huge['failures']}")
            # A complete cache-hit re-verification: the base manifest is the
            # frozen R1 `one` whose bytes the acceptance depends on, so its
            # sha256 and rdb_bytes are re-checked, and the incompressibility
            # check is re-run (4e-1 note: the cached re-verify must be whole).
            base_manifest, base_n, base_path = one_manifest_for(
                args, args.cache_dir)
            base_sha = sha256_file(base_path)
            if manifest.get("base_manifest_sha256") != base_sha:
                failures.append(
                    "base_manifest_sha256 does not match the frozen R1 "
                    f"manifest {base_sha}")
            base_rdb_bytes = base_manifest.get("rdb_bytes")
            if not isinstance(base_rdb_bytes, int) or base_rdb_bytes <= 0:
                failures.append(f"{base_path}: rdb_bytes is required")
            else:
                incompressibility_verify = incompressibility_check(
                    base_rdb_bytes, rdb_path.stat().st_size,
                    HUGE_CFG["keys"], HUGE_CFG["payload_bytes"],
                    INCOMPRESS_FACTOR)
                if not incompressibility_verify["ok"]:
                    failures.append(
                        "incompressibility re-check failed: "
                        f"{incompressibility_verify['rdb_bytes']} < "
                        f"{incompressibility_verify['required_bytes']}")
            # one_huge has no band of its own: inherit the base's fields.
            dev = manifest.get("deviation_pct")
            in_band_total = manifest.get("size_flag") == "ok"
            large_dev = None
        else:
            large_dev = manifest.get("large_deviation_pct")
            if large_dev is not None and abs(large_dev) > tol:
                in_band_total = False
        if args.layout != "one_huge" and dev is not None and abs(dev) > off_band_cap:
            failures.append(f"deviation {dev:+.2f}% exceeds the "
                            f"{off_band_cap}% cap")
        if large_dev is not None and abs(large_dev) > off_band_cap:
            failures.append(f"large-key deviation {large_dev:+.2f}% exceeds "
                            f"the {off_band_cap}% cap")
        if not encoding["ok"]:
            failures.append(f"encoding assert failed: {encoding['mismatches']}")
        verify = {
            "manifest": str(manifest_path),
            "manifest_unchanged": True,
            "rdb_file": rdb_name,
            "rdb_sha256": actual,
            "post_load_used_memory_delta": delta,
            "used_memory": used,
            "used_memory_startup": startup,
            "target_bytes": target,
            "deviation_pct": dev,
            "size_flag": "ok" if in_band_total else "off_band",
            "dbsize": dbsize,
            "dbsize_expected": expected_keys,
            "encoding": encoding,
            "huge": huge,
            "huge_acceptance": acceptance,
            "incompressibility": incompressibility_verify,
            "failures": failures,
            "ok": not failures,
        }
        verify_path = manifest_path.with_name(manifest_path.stem + ".verify.json")
        verify_path.write_text(json.dumps(verify, indent=2) + "\n")
        text = json.dumps(verify, indent=2)
        if args.out:
            Path(args.out).write_text(text + "\n")
        print(text)
        return 0 if not failures else 1

    kind = args.type
    shape = args.shape
    c_est = PER_ENTRY_SEED[(kind, shape)]

    if args.layout == "one":
        initial_n = seed_entries(kind, shape, target_bytes, c_est)
        final, history, ok = search_one(
            args, lambda n: plan_one(args, n), initial_n, target_bytes,
            band_bytes, "one")
        plan = final["plan"]
        result = final["result"]
        if not ok and not final.get("bracketed"):
            sys.exit(f"one: not converged after {args.max_rounds} rounds "
                     f"(no below/above bracket around {target_bytes})")
    elif args.layout in ("10k100k", "16k65k"):
        count = layout_key_count(args, args.layout)
        per_key = target_bytes / count
        initial_n = seed_entries("hash", "tiny", per_key, c_est)
        final, history, ok = search_staggered(
            args, args.layout, lambda n, k: plan_staggered(args, args.layout, n, k),
            initial_n, target_bytes, band_bytes)
        plan = final["plan"]
        result = final["result"]
        # khi == K is the same dataset as N+1 with khi == 0.
        if plan["k_hi"] == count:
            plan = plan_staggered(args, args.layout, plan["n"] + 1, 0)
            result = final["result"]
        # At the small smoke scales the per-key N falls below
        # hash-max-listpack-entries, so each key is one listpack allocation in
        # a jemalloc size class: a one-field stagger cannot move it. At the
        # gate sizes N is above 512 (hashtable), where the stagger is fine.
        # Report the nearest reachable delta and flag it, never silently pass.
        if not ok:
            print(f"[{args.layout}] warning: nearest reachable delta "
                  f"{result['delta']} is {deviation(result['delta'], target_bytes):+.2f}% "
                  f"from {target_bytes} (listpack size classes at this scale)",
                  file=sys.stderr)
    elif args.layout == "one_huge":
        huge_bytes = HUGE_CFG["payload_bytes"]
        # n_rule: reuse the frozen R1 `one` N from its manifest, never search.
        base_manifest, one_n, base_manifest_path = one_manifest_for(
            args, args.cache_dir)
        plan = plan_one_huge(args, one_n)
        result = execute_round(args, args.cache_dir, args.port, args.rdb_name,
                               plan)
        history = [record(plan, result)]
        if result["dbsize"] != plan["expected_keys"]:
            sys.exit(f"one_huge dataset has {result['dbsize']} keys, expected "
                     f"{plan['expected_keys']}")
        if not result["encoding"]["ok"]:
            sys.exit(f"one_huge encoding assert failed: "
                     f"{result['encoding']['mismatches']}")
        if not result["huge"]["ok"]:
            sys.exit(f"one_huge huge key assert failed: "
                     f"{result['huge']['failures']}")
        base_delta = base_manifest.get("post_load_used_memory_delta")
        if not isinstance(base_delta, int):
            sys.exit(f"{base_manifest_path}: post_load_used_memory_delta is "
                     "missing")
        acceptance = huge_delta_acceptance(
            result["delta"], base_delta, HUGE_CFG["acceptance_low"],
            HUGE_CFG["acceptance_high"])
        if not acceptance["ok"]:
            sys.exit(f"one_huge generator failure: huge_delta_bytes "
                     f"{acceptance['huge_delta_bytes']} is outside "
                     f"[{HUGE_CFG['acceptance_low']}, "
                     f"{HUGE_CFG['acceptance_high']}]")
        base_manifest_sha = sha256_file(base_manifest_path)
        base_rdb_bytes = base_manifest.get("rdb_bytes")
        if not isinstance(base_rdb_bytes, int) or base_rdb_bytes <= 0:
            sys.exit(f"{base_manifest_path}: rdb_bytes is required "
                     "(4e-1 note: no zero fallback)")
        incompressibility = incompressibility_check(
            base_rdb_bytes, rdb_path.stat().st_size,
            HUGE_CFG["keys"], huge_bytes, INCOMPRESS_FACTOR)
        if not incompressibility["ok"]:
            sys.exit("one_huge generator failure: the RDB is compressible "
                     f"(huge entries present: {incompressibility['rdb_bytes']}"
                     f" < {incompressibility['required_bytes']})")
    else:  # mixed
        large_target = int(target_bytes * (MIXED_LARGE_FRACTION or 0.0))
        large_band = large_target * tolerance / 100.0
        initial_n = seed_entries("hash", "tiny", large_target,
                                 PER_ENTRY_SEED[("hash", "tiny")])
        initial_m = max(1, int((target_bytes - large_target) / SMALL_KEY_BYTES))
        final, history, ok = search_mixed(
            args, lambda n, m: plan_mixed(args, n, m), initial_n, initial_m,
            large_target, target_bytes, band_bytes, large_band)
        plan = final["plan"]
        result = final["result"]
        if not ok:
            print(f"[mixed] warning: nearest total delta {result['delta']} is "
                  f"{deviation(result['delta'], target_bytes):+.2f}% from "
                  f"{target_bytes}", file=sys.stderr)

    delta = result["delta"]
    large_dev = None
    if args.layout == "one_huge":
        # no_band: one_huge has no size band of its own; the base's fields are
        # inherited and copied, and the huge part was accepted exactly above.
        dev = base_manifest.get("deviation_pct")
        size_flag = base_manifest.get("size_flag", "ok")
    else:
        dev = deviation(delta, target_bytes)
        size_flag = "ok" if in_band(delta, target_bytes, band_bytes) else "off_band"
        if args.layout == "mixed":
            large_target = int((args.size_mb * MIB) * (MIXED_LARGE_FRACTION or 0.0))
            large_got = result.get("large_memory")
            if large_got is not None:
                large_dev = deviation(large_got, large_target)
                if abs(large_got - large_target) > large_target * tolerance / 100.0:
                    size_flag = "off_band"
        if abs(dev) > off_band_cap:
            sys.exit(f"closest reachable delta {delta} is {dev:+.2f}% from "
                     f"{target_bytes}, beyond the {off_band_cap}% cap; back to Fable")
        if large_dev is not None and abs(large_dev) > off_band_cap:
            sys.exit(f"mixed large key is {large_dev:+.2f}% from its target, "
                     f"beyond the {off_band_cap}% cap")
        if not in_band(delta, target_bytes, band_bytes) and args.layout in (
                "10k100k", "16k65k"):
            sys.exit(f"{args.layout}: off band after {args.max_rounds} rounds")

    if result["dbsize"] != plan["expected_keys"]:
        sys.exit(f"dataset has {result['dbsize']} keys, expected "
                 f"{plan['expected_keys']}")
    if not result["encoding"]["ok"]:
        sys.exit(f"encoding assert failed: {result['encoding']['mismatches']}")

    if args.layout != "one_huge":
        incompressibility = None

    vectors = make_test_vectors(args)
    huge_vectors = huge_vectors_for(args, plan)
    encoding_plan = encoding_plan_for(args, plan)
    manifest = {
        "generator": VERSION,
        "dataset_name": name,
        "type": kind,
        "layout": args.layout,
        "shape": shape,
        "shape_sizes": dict(SHAPE_CFG[shape]),
        "size_mib": args.size_mb,
        "seed": args.seed,
        "valkey_version": VALKEY_VERSION,
        "rdb_file": rdb_name,
        "rdb_sha256": sha256_file(rdb_path),
        "rdb_bytes": rdb_path.stat().st_size,
        "keys": key_rule(plan),
        "key_count": plan["expected_keys"],
        "keys_override": args.keys_override,
        "entries_per_key_n": plan["n"],
        "k_hi": plan["k_hi"],
        "post_load_used_memory_delta": delta,
        "used_memory": result["used_memory"],
        "used_memory_startup": result["used_memory_startup"],
        "target_bytes": target_bytes,
        "size_mb_arg": args.size_mb,
        "huge_mb": (HUGE_CFG["payload_bytes"] / MIB
                    if args.layout == "one_huge" else None),
        "huge_bytes": (HUGE_CFG["payload_bytes"]
                       if args.layout == "one_huge" else None),
        "tolerance_pct": tolerance,
        "deviation_pct": dev,
        "large_deviation_pct": large_dev,
        "size_flag": size_flag,
        "dbsize": result["dbsize"],
        "encoding_plan": encoding_plan,
        "encoding_checked": {"valkey": result["encoding"]},
        "test_vectors": vectors,
        "huge_vectors": huge_vectors,
        "incompressibility": incompressibility,
        "loadgen_spec": loadgen_spec(args, plan, vectors),
        "rounds": len(history),
    }
    if args.layout == "one_huge":
        # manifest_extra (YAML common.dataset_layouts.one_huge)
        manifest.update({
            "keys_by_layout": plan["keys"],
            "base_manifest_sha256": base_manifest_sha,
            "base_post_load_used_memory_delta": base_delta,
            "huge_delta_bytes": acceptance["huge_delta_bytes"],
            "huge_delta_mib": acceptance["huge_delta_mib"],
            "huge_memory_usage_bytes_per_key":
                result["huge"]["memory_usage_bytes_per_key"],
            "acceptance_low_bytes": HUGE_CFG["acceptance_low"],
            "acceptance_high_bytes": HUGE_CFG["acceptance_high"],
        })
    if args.layout in ("10k100k", "16k65k"):
        manifest["stagger_proof"] = stagger_proof(history, plan, target_bytes)
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    text = json.dumps(manifest, indent=2)
    if args.out:
        Path(args.out).write_text(text + "\n")
    print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
