#!/usr/bin/env python3
"""ADR-0010 (c) step 4e-2a r8: one engine process lifecycle (design §2.2).

Owns steps 1-7 and 13-24 of the R1 timeline for one engine process: fresh
cache-RDB copy and C4 sha, frozen argv, readiness, load verification, input
rename, per-phase dump capture, check-rdb, a fresh Valkey load, digests,
shutdown and the exit class.  Every engine and verifying Valkey is spawned
through `adr10_proc.ProcSupervisor`; evidence files are created `O_EXCL`
(`"xb"`), and the two evidence renames (`dump.rdb -> input.rdb` and
`dump.rdb -> dump.<phase>.rdb`) use `renameat2(RENAME_NOREPLACE)`, so no
capture can overwrite an existing file.

INFO captures use only the allowlisted sections the table needs (v8.5
`common.memory_sampler.info_sections`): `server`, `memory`, `persistence`,
`stats` and, only for L loads' `cmdstats_pre`, `commandstats`.  `keyspace`
(O(K)) is never requested; plain `INFO`, `INFO all` and `INFO everything` are
refused before a socket sees them.  Raw INFO text and the raw `CONFIG GET`
reply (RESP bytes, `FT-10`) are written with their sha256.  Stdlib only.
"""
import ctypes
import errno
import hashlib
import os
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import adr10_dataset as dataset  # noqa: E402
import adr10_mechanics as mechanics  # noqa: E402

MIB = 1024 * 1024
GIB = 1024 * MIB
AT_FDCWD = -100
RENAME_NOREPLACE = 1

INFO_PRE_SECTIONS = ("server", "memory", "persistence", "stats")
INFO_POST_SECTIONS = ("memory", "persistence", "stats")
ALLOWED_INFO_SECTIONS = frozenset(INFO_PRE_SECTIONS + INFO_POST_SECTIONS
                                  + ("commandstats",))
FORBIDDEN_INFO_SECTIONS = frozenset(
    ("", "all", "everything", "default", "keyspace", "clients",
     "replication", "cpu", "module_list", "modules", "errorstats", "cluster"))

SHIPPED_DEFAULT_KEYS = (
    "snapshot-slice-us", "snapshot-min-duty-pct", "snapshot-pump-cap-us",
    "snapshot-pump-max-us", "save", "appendonly", "io-threads", "dir",
    "dbfilename", "enable-debug-command",
)
HOOKS_KEY = "snapshot-test-attach-sleep-us"
PINNED_CONFIG_KEYS = SHIPPED_DEFAULT_KEYS + (HOOKS_KEY,)
DUMP_NAME = "dump.rdb"
INPUT_NAME = "input.rdb"


class EngineError(Exception):
    """A lifecycle step failed; the rep is ERROR."""


class BgsaveError(EngineError):
    """BGSAVE did not report `Background saving started` (N15)."""


sha256_file = dataset.sha256_file


def sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


def _size_scaled_timeout_s(per_gib, floor, dataset_bytes):
    """max(floor, per_gib x dataset GiB); the rig's one scale rule."""
    return max(floor, per_gib * (float(dataset_bytes) / GIB))


def digest_timeout_s(dataset_bytes):
    """The scale-aware DEBUG DIGEST socket timeout (design §1.9 mechanics)."""
    return _size_scaled_timeout_s(mechanics.digest_timeout_s_per_gib,
                                  mechanics.digest_timeout_floor_s,
                                  dataset_bytes)


def check_rdb_timeout_s(dataset_bytes):
    """valkey-check-rdb reads the whole dump, so its wait is scale-aware."""
    return _size_scaled_timeout_s(mechanics.check_rdb_timeout_s_per_gib,
                                  mechanics.check_rdb_timeout_floor_s,
                                  dataset_bytes)


def valkey_load_timeout_s(dataset_bytes):
    """A verifying Valkey loads the whole dump, so its wait is scale-aware."""
    return _size_scaled_timeout_s(mechanics.valkey_load_timeout_s_per_gib,
                                  mechanics.valkey_load_timeout_floor_s,
                                  dataset_bytes)


def _renameat2_noreplace(source, target):
    """Try the Linux no-replace rename; return False if the syscall is absent.

    A real syscall error other than EEXIST/ENOSYS/EINVAL is re-raised.
    """
    try:
        libc = ctypes.CDLL(None, use_errno=True)
    except OSError:
        return False
    func = getattr(libc, "renameat2", None)
    if func is None:
        return False
    func.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int,
                     ctypes.c_char_p, ctypes.c_uint]
    func.restype = ctypes.c_int
    rc = func(AT_FDCWD, os.fsencode(str(source)), AT_FDCWD,
              os.fsencode(str(target)), RENAME_NOREPLACE)
    if rc == 0:
        return True
    err = ctypes.get_errno()
    if err in (errno.ENOSYS, errno.EINVAL, errno.ENOTSUP):
        return False
    raise OSError(err, os.strerror(err))


def rename_noreplace(source, target):
    """Atomically rename `source` to `target` without ever replacing it.

    Linux `renameat2(RENAME_NOREPLACE)` is the only implementation that both
    refuses an existing target and leaves no source behind.  The fallback
    links and then raises: completing it would need `unlink`, and deletes are
    forbidden in this rig.
    """
    source = Path(source)
    target = Path(target)
    try:
        if _renameat2_noreplace(source, target):
            return
    except FileExistsError:
        raise EngineError(f"{target} already exists; refusing to overwrite")
    try:
        os.link(source, target)
    except FileExistsError:
        raise EngineError(f"{target} already exists; refusing to overwrite")
    except OSError as exc:
        raise EngineError(f"{source} -> {target} link fallback failed: {exc}")
    raise EngineError(
        "renameat2(RENAME_NOREPLACE) is unavailable; the link fallback "
        "cannot complete without an unlink, and deletes are forbidden")


def _tail(path, limit=4000):
    try:
        data = Path(path).read_bytes()
    except OSError:
        return ""
    return data[-limit:].decode("utf-8", errors="replace")


def _oom_kill():
    try:
        for line in Path("/proc/vmstat").read_text().splitlines():
            if line.startswith("oom_kill "):
                return int(line.split()[1])
    except (OSError, ValueError):
        return 0
    return 0


def parse_info(raw):
    """Parse `key:value` INFO lines; headers are ignored."""
    fields = {}
    if isinstance(raw, (bytes, bytearray)):
        raw = bytes(raw).decode("utf-8", errors="replace")
    for line in raw.splitlines():
        if line and not line.startswith("#") and ":" in line:
            key, value = line.split(":", 1)
            fields[key] = value
    return fields


def sections_for(*, post=False, commandstats=False):
    """The exact INFO sections this module may request."""
    sections = INFO_POST_SECTIONS if post else INFO_PRE_SECTIONS
    if commandstats:
        sections = sections + ("commandstats",)
    bad = [name for name in sections
           if name in FORBIDDEN_INFO_SECTIONS or name not in ALLOWED_INFO_SECTIONS]
    if bad:
        raise EngineError(f"forbidden INFO section request: {bad}")
    return sections


def _read_document(reader):
    """Return (raw RESP bytes, parsed value) for exactly one reply."""
    line = reader.readline()
    if not line:
        raise EngineError("connection closed by the server")
    raw = bytearray(line)
    kind, rest = line[:1], line[1:].rstrip(b"\r\n")
    if kind in (b"+", b"-", b":"):
        text = rest.decode("utf-8", errors="replace")
        if kind == b":":
            return bytes(raw), int(rest)
        return bytes(raw), (dataset.Err(rest) if kind == b"-" else rest)
    if kind == b"$":
        length = int(rest)
        if length < 0:
            return bytes(raw), None
        data = reader.read(length + 2)
        if len(data) != length + 2:
            raise EngineError("truncated bulk reply")
        raw += data
        return bytes(raw), data[:-2]
    if kind == b"*":
        count = int(rest)
        if count < 0:
            return bytes(raw), None
        items = []
        for _ in range(count):
            sub_raw, sub_value = _read_document(reader)
            raw += sub_raw
            items.append(sub_value)
        return bytes(raw), items
    raise EngineError(f"unknown RESP reply kind {kind!r}")


class RespClient:
    """Small RESP client that can return the verbatim reply bytes."""

    def __init__(self, host, port, timeout=None):
        if timeout is None:
            timeout = mechanics.socket_timeout_s
        self.sock = socket.create_connection((host, int(port)), timeout=timeout)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.reader = self.sock.makefile("rb")

    def cmd_raw(self, *args):
        self.sock.sendall(dataset.enc(*args))
        return _read_document(self.reader)

    def cmd(self, *args):
        return self.cmd_raw(*args)[1]

    def pipeline(self, commands):
        """Send already-encoded commands; return one parsed reply each."""
        self.sock.sendall(b"".join(commands))
        return [_read_document(self.reader)[1] for _ in commands]

    def close(self):
        for closer in (self.reader.close, self.sock.close):
            try:
                closer()
            except OSError:
                pass


def _pairs(value):
    """CONFIG GET's flat [name, value, ...] array -> dict."""
    if not isinstance(value, list):
        return {}
    if len(value) % 2:
        raise EngineError("CONFIG GET returned an odd array")
    return {value[i].decode("utf-8", errors="replace"):
            value[i + 1].decode("utf-8", errors="replace")
            for i in range(0, len(value), 2)}


def engine_argv(engine, binary, rep_dir, port):
    """The design §2.2 step-3 argv; FerroKV gets no snapshot flags."""
    argv = [str(binary), "--port", str(int(port)), "--dir", str(rep_dir),
            "--dbfilename", DUMP_NAME, "--save", "", "--appendonly", "no",
            "--enable-debug-command", "local"]
    if engine == "valkey":
        argv += ["--io-threads", "1"]
    return argv


def valkey_verify_argv(binary, rep_dir, dbfilename, port):
    return [str(binary), "--port", str(int(port)), "--dir", str(rep_dir),
            "--dbfilename", dbfilename, "--save", "", "--appendonly", "no",
            "--io-threads", "1", "--enable-debug-command", "local"]


class EngineSession:
    """One engine process, from the fresh input copy to the exit class."""

    def __init__(self, supervisor, *, engine, binary, rep_dir, port, affinity,
                 valkey_bin=None, check_rdb_bin=None, gate_mode=True):
        self.supervisor = supervisor
        self.engine = engine
        self.binary = Path(binary)
        self.rep_dir = Path(rep_dir).resolve()
        self.port = int(port)
        self.affinity = set(affinity)
        if not self.affinity:
            raise EngineError("the engine affinity is empty")
        self.valkey_bin = Path(valkey_bin) if valkey_bin else None
        self.check_rdb_bin = Path(check_rdb_bin) if check_rdb_bin else None
        self.gate_mode = gate_mode
        self.child = None
        self.client = None
        self.engine_argv = engine_argv(engine, self.binary, self.rep_dir,
                                       self.port)
        self.input_inode = None
        self.input_sha256 = None
        self.expected_dbsize = None
        self.t = {}
        self._oom_start = _oom_kill()

    # -- steps 1-2 -----------------------------------------------------
    def prepare_input(self, cache_rdb, expected_sha):
        """Fresh copy of the cache RDB to a brand-new rep folder, hashed (C4)."""
        try:
            self.rep_dir.mkdir(parents=True, exist_ok=False)
        except FileExistsError:
            raise EngineError(
                f"{self.rep_dir} already exists; every rep needs a fresh "
                f"folder")
        target = self.rep_dir / DUMP_NAME
        digest = hashlib.sha256()
        size = 0
        try:
            with open(cache_rdb, "rb") as source, open(target, "xb") as dest:
                for chunk in iter(lambda: source.read(1 << 20), b""):
                    digest.update(chunk)
                    dest.write(chunk)
                    size += len(chunk)
        except FileExistsError:
            raise EngineError(f"{target} appeared during the copy")
        copy_sha = digest.hexdigest()
        if copy_sha != expected_sha:
            raise EngineError(
                f"C4: copy sha256 {copy_sha} != manifest {expected_sha}")
        return {"path": str(target), "copy_sha256": copy_sha, "bytes": size}

    # -- step 3 --------------------------------------------------------
    def spawn(self):
        self.t["engine_spawn"] = time.monotonic_ns()
        self.child = self.supervisor.spawn(
            "engine", self.engine_argv, affinity=self.affinity,
            log_path=self.rep_dir / "engine.log")
        return self.child

    def _connect(self, timeout=None):
        if timeout is None:
            timeout = mechanics.connect_window_s
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            if self.child is not None and not self.child.alive():
                raise EngineError(
                    f"engine exited rc={self.child.proc.returncode} before "
                    f"it accepted a connection")
            try:
                return RespClient("127.0.0.1", self.port)
            except OSError as exc:
                last = exc
                time.sleep(0.02)
        raise EngineError(f"cannot connect to the engine: {last}")

    def connect(self):
        if self.client is None:
            self.client = self._connect()
        return self.client

    def _read_info(self, sections, path=None):
        """Read INFO; pin the raw text when `path` is given."""
        raw, value = self.connect().cmd_raw("INFO", *sections)
        if isinstance(value, dataset.Err):
            raise EngineError(f"INFO {sections} failed: {value!r}")
        if path is not None:
            self._write_new(path, value)
        return {"raw": value, "sha256": sha256_bytes(value),
                "fields": parse_info(value), "path": str(path) if path else None}

    # -- step 4 --------------------------------------------------------
    def wait_ready(self, timeout=None):
        """PING + `loading:0`; the INFO read is not pinned.

        Readiness is a control-flow gate only: `t.engine_ready` is the
        monotonic clock, so this unpinned read cannot feed a record field.
        The timeout is the design §1.9 `engine_ready_timeout_s`.
        """
        if timeout is None:
            timeout = mechanics.engine_ready_timeout_s
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                client = self.connect()
                pong = client.cmd("PING")
                if isinstance(pong, dataset.Err):
                    raise EngineError(f"PING failed: {pong!r}")
                fields = parse_info(client.cmd("INFO", "persistence"))
                if fields.get("loading") == "0":
                    self.t["engine_ready"] = time.monotonic_ns()
                    return self.t["engine_ready"]
                last = f"loading={fields.get('loading')!r}"
            except (OSError, EngineError) as exc:
                last = str(exc)
            time.sleep(0.02)
        raise EngineError(f"engine not ready within {timeout}s: {last}")

    # -- evidence captures --------------------------------------------
    def _write_new(self, path, data):
        try:
            with open(path, "xb") as handle:
                handle.write(data)
        except FileExistsError:
            raise EngineError(f"{path}: evidence file already exists")
        return str(path)

    def capture_info(self, path, *, post=False, commandstats=False):
        """Pin the raw INFO text of an allowlisted section set."""
        sections = sections_for(post=post, commandstats=commandstats)
        raw, value = self.connect().cmd_raw("INFO", *sections)
        if isinstance(value, dataset.Err):
            raise EngineError(f"INFO {sections} failed: {value!r}")
        self._write_new(path, value)
        return {"path": str(path), "sha256": sha256_bytes(value),
                "fields": parse_info(value)}

    def capture_config_get(self, path, extra_keys=()):
        """Pin the verbatim CONFIG GET reply (RESP bytes) plus its sha."""
        keys = tuple(dict.fromkeys(PINNED_CONFIG_KEYS + tuple(extra_keys)))
        raw, value = self.connect().cmd_raw("CONFIG", "GET", *keys)
        if isinstance(value, dataset.Err):
            raise EngineError(f"CONFIG GET failed: {value!r}")
        self._write_new(path, raw)
        return {"path": str(path), "sha256": sha256_bytes(raw),
                "values": _pairs(value)}

    def hooks_present(self, values):
        """Derive hooks_present from the pinned CONFIG GET pairs (design)."""
        return HOOKS_KEY in values

    # -- step 5 --------------------------------------------------------
    def verify_load(self, manifest, *, expected_config, expected_valkey_config,
                    expected_dbsize=None):
        """Verify load and CONFIG; both expected configs are mandatory.

        Omitting either keyword is a TypeError at the call site, so neither a
        gate nor a dev path can silently skip the §1.4 config checks.  The
        `INFO` read that supplies `process_id`/`loading` is pinned to
        `info_verify.txt` because `process_id` is a record field (C15).
        """
        client = self.connect()
        info = self._read_info(sections_for(),
                               self.rep_dir / "info_verify.txt")
        fields = info["fields"]
        pid = fields.get("process_id")
        if pid is None:
            raise EngineError("INFO server has no process_id")
        if int(pid) != self.child.pid:
            raise EngineError(
                f"process_id {pid} != spawned pid {self.child.pid}")
        if fields.get("loading") not in (None, "0"):
            raise EngineError(f"still loading: loading={fields.get('loading')}")
        extra = tuple((expected_config or {}).keys())
        extra += tuple((expected_valkey_config or {}).keys())
        config = self.capture_config_get(
            self.rep_dir / "config_get.resp", extra)
        hooks = self.hooks_present(config["values"])
        self.verify_config(config["values"], expected_config,
                           expected_valkey_config)
        if self.gate_mode and hooks:
            raise EngineError("hooks_present is true in gate mode")

        expected = (expected_dbsize if expected_dbsize is not None
                    else manifest.get("dbsize", manifest.get("key_count")))
        dbsize = client.cmd("DBSIZE")
        if isinstance(dbsize, dataset.Err) or dbsize != expected:
            raise EngineError(f"DBSIZE {dbsize!r} != expected {expected}")

        kind = manifest["type"]
        count_cmd = b"HLEN" if kind == "hash" else b"SCARD"
        for entry in manifest["encoding_plan"]["large"]:
            key = entry["key"].encode()
            got = client.cmd(count_cmd, key)
            want = entry["entries"]
            if isinstance(got, dataset.Err) or got not in (want, want + 1):
                raise EngineError(
                    f"{count_cmd.decode()} {entry['key']} -> {got!r}, "
                    f"want {want} or {want + 1}")

        keys = dataset.manifest_loadgen_keys(manifest)
        try:
            dataset.verify_server_vectors(
                client, kind, keys, manifest["entries_per_key_n"],
                manifest["seed"], manifest["shape"], manifest["test_vectors"])
        except RuntimeError as exc:
            raise EngineError(str(exc))
        encoding = dataset.check_encodings(client, manifest["encoding_plan"])
        if not encoding["ok"]:
            raise EngineError(
                f"encoding check failed: {encoding['mismatches'][:3]}")
        self.t["load_verified"] = time.monotonic_ns()
        self.expected_dbsize = dbsize
        return {"dbsize": dbsize, "hooks_present": hooks,
                "config": config, "encoding": encoding,
                "pid": int(pid)}
    def verify_config(self, values, expected_config, expected_valkey_config):
        if not expected_config:
            raise EngineError(
                "verify_config needs a non-empty expected_config; the "
                "shipped-default checks cannot be skipped")
        if not expected_valkey_config:
            raise EngineError(
                "verify_config needs a non-empty expected_valkey_config")
        required = {"save": "", "appendonly": "no", "dbfilename": DUMP_NAME,
                    "dir": str(self.rep_dir),
                    "enable-debug-command": "local"}
        for key, want in required.items():
            if values.get(key) != want:
                raise EngineError(
                    f"CONFIG GET {key} = {values.get(key)!r}, want {want!r}")
        if self.engine == "valkey":
            for key, want in expected_valkey_config.items():
                if values.get(key) != str(want):
                    raise EngineError(
                        f"CONFIG GET {key} = {values.get(key)!r}, "
                        f"want {want!r}")
        else:
            for key, want in expected_config.items():
                if values.get(key) != str(want):
                    raise EngineError(
                        f"CONFIG GET {key} = {values.get(key)!r}, "
                        f"want {want!r}")

    # -- step 6 --------------------------------------------------------
    def rename_input(self):
        source = self.rep_dir / DUMP_NAME
        target = self.rep_dir / INPUT_NAME
        if not source.exists():
            raise EngineError(f"{source} is absent before the rename")
        inode = source.stat().st_ino
        rename_noreplace(source, target)
        if source.exists() or not target.exists():
            raise EngineError("input rename did not move dump.rdb")
        self.input_inode = inode
        self.input_sha256 = sha256_file(target)
        self.t["input_renamed"] = time.monotonic_ns()
        return {"input_path": str(target), "input_inode": inode,
                "input_sha256": self.input_sha256}

    # -- step 13 -------------------------------------------------------
    def bgsave(self):
        send_ns = time.monotonic_ns()
        reply = self.connect().cmd("BGSAVE")
        reply_ns = time.monotonic_ns()
        if isinstance(reply, dataset.Err):
            raise BgsaveError(f"BGSAVE failed: {reply.decode(errors='replace')}")
        if reply != b"Background saving started":
            raise BgsaveError(f"BGSAVE reply {reply!r}, not started")
        return {"send_ns": send_ns, "reply_ns": reply_ns,
                "reply": reply.decode(), "rtt_ms": (reply_ns - send_ns) / 1e6}

    def rdb_saves(self, path):
        """A pinned `INFO persistence` read of `rdb_saves` (C25 input)."""
        info = self._read_info(("persistence",), path)
        value = info["fields"].get("rdb_saves")
        if value is None:
            raise EngineError("INFO persistence has no rdb_saves")
        return {"value": int(value), "path": info["path"],
                "sha256": info["sha256"], "fields": info["fields"]}

    def wait_save(self, saves_before, *, timeout=None, evidence_path=None):
        """Wait for a completed BGSAVE and validate its terminal status.

        The in-progress polls are progress-only; the read that satisfies the
        condition is pinned to `evidence_path` (when given) because its
        `rdb_last_bgsave_status`/`rdb_saves` feed C25.  A reported error, a
        vanished dump, or a timeout is a `BgsaveError` (N15).
        """
        if timeout is None:
            timeout = mechanics.engine_ready_timeout_s
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            info = self._read_info(("persistence",))
            fields = info["fields"]
            status = fields.get("rdb_last_bgsave_status")
            if status == "err":
                raise BgsaveError("rdb_last_bgsave_status:err")
            saves = fields.get("rdb_saves")
            try:
                saves = int(saves) if saves is not None else None
            except ValueError:
                saves = None
            last = (f"in_progress={fields.get('rdb_bgsave_in_progress')!r} "
                    f"status={status!r} rdb_saves={saves!r}")
            finished = (fields.get("rdb_bgsave_in_progress") == "0"
                        and status == "ok"
                        and saves is not None and saves >= saves_before + 1)
            if finished:
                if not (self.rep_dir / DUMP_NAME).exists():
                    raise BgsaveError(
                        "save finished but dump.rdb is absent")
                if evidence_path is not None:
                    self._write_new(evidence_path, info["raw"])
                return {"status": status, "rdb_saves": saves,
                        "path": str(evidence_path) if evidence_path else None,
                        "sha256": info["sha256"]}
            time.sleep(0.01)
        raise BgsaveError(f"save did not finish within {timeout}s: {last}")

    # -- steps 17, 23 --------------------------------------------------
    def capture_dump(self, phase, *, saves_before):
        source = self.rep_dir / DUMP_NAME
        target = self.rep_dir / f"dump.{phase}.rdb"
        if self.input_inode is None:
            raise EngineError("capture_dump before rename_input")
        self.wait_save(saves_before,
                       evidence_path=self.rep_dir / f"info_save_{phase}.txt")
        if not source.exists():
            raise EngineError(f"phase {phase}: no {DUMP_NAME} to capture")
        inode = source.stat().st_ino
        rename_noreplace(source, target)
        if source.exists() or not target.exists():
            raise EngineError(f"phase {phase}: dump rename failed")
        size = target.stat().st_size
        if size <= 0:
            raise EngineError(f"phase {phase}: empty dump")
        if inode == self.input_inode:
            raise EngineError(
                f"phase {phase}: dump inode {inode} == input inode")
        return {"path": str(target), "absent_before": True, "bytes": size,
                "sha256": sha256_file(target), "inode": inode,
                "input_inode": self.input_inode}

    def check_rdb(self, path):
        if self.check_rdb_bin is None:
            raise EngineError("no valkey-check-rdb binary")
        timeout = check_rdb_timeout_s(Path(path).stat().st_size)
        proc = subprocess.run([str(self.check_rdb_bin), str(path)],
                              stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, timeout=timeout)
        result = {"rc": proc.returncode,
                  "tail": proc.stdout[-4000:].decode(errors="replace")}
        if proc.returncode != 0:
            raise EngineError(
                f"valkey-check-rdb rc={proc.returncode}: {result['tail']}")
        return result

    def debug_digest(self, dataset_bytes):
        client = self.connect()
        client.sock.settimeout(digest_timeout_s(dataset_bytes))
        reply = client.cmd("DEBUG", "DIGEST")
        if isinstance(reply, dataset.Err):
            raise EngineError(f"DEBUG DIGEST failed: {reply!r}")
        return reply.decode()

    # -- step 23 -------------------------------------------------------
    def verify_dump_with_valkey(self, dump, expected_dbsize, *,
                                dataset_bytes=None, port=None, digest=False):
        """Load the dump in a fresh Valkey and check DBSIZE (and digest).

        Its `loading:0` INFO poll is not pinned: only `DBSIZE`/`DEBUG DIGEST`
        (plain commands) feed record fields, so the poll cannot.
        """
        if self.valkey_bin is None:
            raise EngineError("no reference Valkey binary")
        dump = Path(dump).resolve()
        port = int(port) if port is not None else dataset.free_port()
        log_path = dump.with_name(dump.name + ".valkey.log")
        timeout = valkey_load_timeout_s(dump.stat().st_size)
        child = self.supervisor.spawn(
            "valkey_verify",
            valkey_verify_argv(self.valkey_bin, dump.parent, dump.name, port),
            affinity=self.affinity, log_path=log_path)
        client = None
        try:
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                if not child.alive():
                    raise EngineError(
                        f"verifying Valkey exited rc={child.proc.returncode}")
                try:
                    client = RespClient("127.0.0.1", port,
                                        timeout=mechanics.connect_window_s)
                    break
                except OSError:
                    time.sleep(0.02)
            if client is None:
                raise EngineError("verifying Valkey did not open its port")
            while time.monotonic() < deadline:
                fields = parse_info(client.cmd("INFO", "persistence"))
                if fields.get("loading") == "0":
                    break
                if not child.alive():
                    raise EngineError("verifying Valkey died while loading")
                time.sleep(0.02)
            else:
                raise EngineError("verifying Valkey never finished loading")
            dbsize = client.cmd("DBSIZE")
            if isinstance(dbsize, dataset.Err) or dbsize != expected_dbsize:
                raise EngineError(
                    f"verifying Valkey DBSIZE {dbsize!r} != {expected_dbsize}")
            digest_value = None
            if digest:
                if dataset_bytes is None:
                    raise EngineError(
                        "a dump digest needs dataset_bytes for its timeout")
                client.sock.settimeout(digest_timeout_s(dataset_bytes))
                digest_value = client.cmd("DEBUG", "DIGEST")
                if isinstance(digest_value, dataset.Err):
                    raise EngineError(f"DEBUG DIGEST failed: {digest_value!r}")
                digest_value = digest_value.decode()
            client.close()
            client = None
            signalled = child.signal(signal.SIGTERM)
            if signalled["result"] not in ("signalled", "gone"):
                raise EngineError(
                    f"verifying Valkey could not be signalled: {signalled}")
            rc = child.wait(timeout=mechanics.valkey_stop_timeout_s)
            if rc != 0:
                raise EngineError(f"verifying Valkey exited rc={rc}")
            return {"rc": 0, "dbsize": dbsize, "digest": digest_value,
                    "log_tail": _tail(log_path)}
        finally:
            if client is not None:
                client.close()
            if child.alive():
                child.kill()

    def input_sha256_after(self):
        target = self.rep_dir / INPUT_NAME
        if not target.exists():
            raise EngineError("input.rdb is absent")
        return sha256_file(target)

    # -- step 22 -------------------------------------------------------
    def shutdown(self, timeout=None):
        """Stop the engine exactly as design §2.2 step 22 says.

        SIGTERM through `Child.signal` (identity re-checked), wait, then
        SIGKILL on timeout.  Both engines handle SIGTERM, so there is no
        command-based stop path.  The wait budget is
        `mechanics.engine_stop_timeout_s` unless a caller overrides it.
        """
        if timeout is None:
            timeout = mechanics.engine_stop_timeout_s
        if self.child is None:
            raise EngineError("shutdown before spawn")
        stop_ns = time.monotonic_ns()
        timed_out = False
        forced_signal = None
        client = self.client
        self.client = None
        try:
            if self.child.alive():
                signalled = self.child.signal(signal.SIGTERM)
                if signalled["result"] not in ("signalled", "gone"):
                    raise EngineError(
                        f"engine could not be signalled: {signalled}")
                try:
                    rc = self.child.wait(timeout=timeout)
                except subprocess.TimeoutExpired:
                    timed_out = True
                    self.child.kill()
                    forced_signal = int(signal.SIGKILL)
                    rc = None
            else:
                rc = self.child.proc.returncode
        finally:
            if client is not None:
                client.close()
        self.t["engine_stop"] = stop_ns
        self.t["engine_exit"] = time.monotonic_ns()
        expected = (not timed_out) and rc == 0
        if forced_signal is not None:
            return {"expected": expected, "returncode": None,
                    "signal": forced_signal, "method": "sigterm",
                    "stderr_tail": _tail(self.rep_dir / "engine.log"),
                    "oom_kill_delta": _oom_kill() - self._oom_start}
        return {"expected": expected,
                "returncode": rc if rc is not None and rc >= 0 else None,
                "signal": None if rc is None or rc >= 0 else -rc,
                "method": "sigterm",
                "stderr_tail": _tail(self.rep_dir / "engine.log"),
                "oom_kill_delta": _oom_kill() - self._oom_start}

    def abort(self):
        if self.client is not None:
            self.client.close()
            self.client = None
        if self.child is not None and self.child.alive():
            self.child.kill()

