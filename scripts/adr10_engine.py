#!/usr/bin/env python3
"""ADR-0010 (c) step 4e-2a r8: one engine process lifecycle (design §2.2).

Owns steps 1-7 and 13-24 of the R1 timeline for one engine process: fresh
cache-RDB copy and C4 sha, frozen argv, readiness, load verification, input
rename, per-phase dump capture, check-rdb, a fresh Valkey load, digests,
shutdown and the exit class.  Every engine and verifying Valkey is spawned
through `adr10_proc.ProcSupervisor`; evidence files use `O_EXCL`.

INFO captures use only the allowlisted sections the table needs (v8.5
`common.memory_sampler.info_sections`): `server`, `memory`, `persistence`,
`stats` and, only for L loads' `cmdstats_pre`, `commandstats`.  `keyspace`
(O(K)) is never requested; plain `INFO`, `INFO all` and `INFO everything` are
refused before a socket sees them.  Raw INFO text and the raw `CONFIG GET`
reply (RESP bytes, `FT-10`) are written with their sha256.  Stdlib only.
"""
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

MIB = 1024 * 1024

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
DUMP_NAME = "dump.rdb"
INPUT_NAME = "input.rdb"


class EngineError(Exception):
    """A lifecycle step failed; the rep is ERROR."""


class BgsaveError(EngineError):
    """BGSAVE did not report `Background saving started` (N15)."""


sha256_file = dataset.sha256_file


def sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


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

    def __init__(self, host, port, timeout=5.0):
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
        """Fresh copy of the cache RDB to `rep_dir/dump.rdb`, hashed (C4)."""
        self.rep_dir.mkdir(parents=True, exist_ok=True)
        target = self.rep_dir / DUMP_NAME
        if target.exists():
            raise EngineError(
                f"{target} already exists; every rep needs a fresh copy")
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

    def _connect(self, timeout=2.0):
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
            self.client = self._connect(timeout=5.0)
        return self.client

    def _info_fields(self, *, post=False, commandstats=False):
        sections = sections_for(post=post, commandstats=commandstats)
        raw, value = self.connect().cmd_raw("INFO", *sections)
        if isinstance(value, dataset.Err):
            raise EngineError(f"INFO {sections} failed: {value!r}")
        return parse_info(value)

    # -- step 4 --------------------------------------------------------
    def wait_ready(self, timeout=120.0):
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
        keys = tuple(dict.fromkeys(SHIPPED_DEFAULT_KEYS + tuple(extra_keys)))
        raw, value = self.connect().cmd_raw("CONFIG", "GET", *keys)
        if isinstance(value, dataset.Err):
            raise EngineError(f"CONFIG GET failed: {value!r}")
        self._write_new(path, raw)
        return {"path": str(path), "sha256": sha256_bytes(raw),
                "values": _pairs(value)}

    def hooks_present(self):
        value = self.connect().cmd("CONFIG", "GET", HOOKS_KEY)
        if isinstance(value, dataset.Err):
            raise EngineError(f"CONFIG GET {HOOKS_KEY} failed: {value!r}")
        return bool(value)

    # -- step 5 --------------------------------------------------------
    def verify_load(self, manifest, *, expected_dbsize=None,
                    expected_config=None, expected_valkey_config=None):
        client = self.connect()
        fields = self._info_fields()
        pid = fields.get("process_id")
        if pid is None:
            raise EngineError("INFO server has no process_id")
        if int(pid) != self.child.pid:
            raise EngineError(
                f"process_id {pid} != spawned pid {self.child.pid}")
        if fields.get("loading") not in (None, "0"):
            raise EngineError(f"still loading: loading={fields.get('loading')}")
        hooks = self.hooks_present()
        if self.gate_mode and hooks:
            raise EngineError("hooks_present is true in gate mode")
        extra = tuple((expected_config or {}).keys())
        extra += tuple((expected_valkey_config or {}).keys())
        config = self.capture_config_get(
            self.rep_dir / "config_get.resp", extra)
        self.verify_config(config["values"], expected_config,
                           expected_valkey_config)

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
    def verify_config(self, values, expected_config=None,
                      expected_valkey_config=None):
        required = {"save": "", "appendonly": "no", "dbfilename": DUMP_NAME,
                    "dir": str(self.rep_dir),
                    "enable-debug-command": "local"}
        for key, want in required.items():
            if values.get(key) != want:
                raise EngineError(
                    f"CONFIG GET {key} = {values.get(key)!r}, want {want!r}")
        if self.engine == "valkey":
            if expected_valkey_config:
                for key, want in expected_valkey_config.items():
                    if values.get(key) != str(want):
                        raise EngineError(
                            f"CONFIG GET {key} = {values.get(key)!r}, "
                            f"want {want!r}")
        elif expected_config:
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
        if target.exists():
            raise EngineError(f"{target} already exists")
        inode = source.stat().st_ino
        os.rename(source, target)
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

    def rdb_saves(self):
        fields = parse_info(self.connect().cmd("INFO", "persistence"))
        value = fields.get("rdb_saves")
        if value is None:
            raise EngineError("INFO persistence has no rdb_saves")
        return int(value)

    # -- steps 17, 23 --------------------------------------------------
    def capture_dump(self, phase):
        source = self.rep_dir / DUMP_NAME
        target = self.rep_dir / f"dump.{phase}.rdb"
        if not source.exists():
            raise EngineError(f"phase {phase}: no {DUMP_NAME} to capture")
        if target.exists():
            raise EngineError(f"{target} already exists")
        if self.input_inode is None:
            raise EngineError("capture_dump before rename_input")
        inode = source.stat().st_ino
        os.rename(source, target)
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
        proc = subprocess.run([str(self.check_rdb_bin), str(path)],
                              stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT, timeout=600)
        return {"rc": proc.returncode,
                "tail": proc.stdout[-4000:].decode(errors="replace")}

    def debug_digest(self):
        client = self.connect()
        client.sock.settimeout(120.0)
        reply = client.cmd("DEBUG", "DIGEST")
        if isinstance(reply, dataset.Err):
            raise EngineError(f"DEBUG DIGEST failed: {reply!r}")
        return reply.decode()

    # -- step 23 -------------------------------------------------------
    def verify_dump_with_valkey(self, dump, expected_dbsize, *,
                                port=None, digest=False, timeout=180.0):
        if self.valkey_bin is None:
            raise EngineError("no reference Valkey binary")
        dump = Path(dump).resolve()
        port = int(port) if port is not None else dataset.free_port()
        log_path = dump.with_name(dump.name + ".valkey.log")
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
                    client = RespClient("127.0.0.1", port, timeout=2.0)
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
                client.sock.settimeout(120.0)
                digest_value = client.cmd("DEBUG", "DIGEST")
                if isinstance(digest_value, dataset.Err):
                    raise EngineError(f"DEBUG DIGEST failed: {digest_value!r}")
                digest_value = digest_value.decode()
            client.close()
            client = None
            os.kill(child.pid, signal.SIGTERM)
            rc = child.wait(timeout=30.0)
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
    def shutdown(self, timeout=60.0):
        """Stop the engine and classify the exit.

        Design §2.2 step 22 is SIGTERM then SIGKILL on timeout.  FerroKV does
        not install a SIGTERM handler in this engine generation (a bare
        SIGTERM is a signal death, `rc=-15`), but the frozen table's C29
        (`expected => returncode == 0`) needs the engine's own clean stop:
        its `SHUTDOWN NOSAVE` command.  So a live FerroKV connection stops via
        that command, and every later path is the literal SIGTERM/SIGKILL
        escalation.  The `method` is recorded for the report.
        """
        if self.child is None:
            raise EngineError("shutdown before spawn")
        stop_ns = time.monotonic_ns()
        timed_out = False
        forced_signal = None
        method = "sigterm"
        client = self.client
        self.client = None
        try:
            if self.child.alive() and client is not None and \
                    self.engine.startswith("ferrokv"):
                method = "shutdown_command"
                try:
                    client.cmd("SHUTDOWN", "NOSAVE")
                except Exception:  # the reply may race the closed socket
                    pass
                try:
                    rc = self.child.wait(timeout=timeout)
                except subprocess.TimeoutExpired:
                    timed_out = True
                    forced_signal = self._sigterm_then_kill(timeout)
                    rc = None
            elif self.child.alive():
                method = "sigterm"
                os.kill(self.child.pid, signal.SIGTERM)
                try:
                    rc = self.child.wait(timeout=timeout)
                except subprocess.TimeoutExpired:
                    timed_out = True
                    forced_signal = self._sigterm_then_kill(timeout)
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
                    "signal": forced_signal, "method": method,
                    "stderr_tail": _tail(self.rep_dir / "engine.log"),
                    "oom_kill_delta": _oom_kill() - self._oom_start}
        return {"expected": expected,
                "returncode": rc if rc is not None and rc >= 0 else None,
                "signal": None if rc is None or rc >= 0 else -rc,
                "method": method,
                "stderr_tail": _tail(self.rep_dir / "engine.log"),
                "oom_kill_delta": _oom_kill() - self._oom_start}

    def _sigterm_then_kill(self, timeout):
        """The SIGKILL escalation; returns the signal that stopped it."""
        if self.child.alive():
            try:
                os.kill(self.child.pid, signal.SIGTERM)
                self.child.wait(timeout=min(timeout, 5.0))
            except (subprocess.TimeoutExpired, OSError):
                pass
        if self.child.alive():
            self.child.kill()
        return int(signal.SIGKILL)

    def abort(self):
        if self.client is not None:
            self.client.close()
            self.client = None
        if self.child is not None and self.child.alive():
            self.child.kill()

