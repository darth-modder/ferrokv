#!/usr/bin/env python3
"""ADR-0010 (c) step 4e-2a r9: ONE R1 rep (design §2.2).

This module owns the R1 timeline around one engine process: the fresh input
copy, the idle-probe pair sampler, the control gap probe, the void bracket,
the save poller, the per-type first-write probe, phase A then phase B, the
write-free rep, the dump/INFO/digest captures, and record assembly through the
r2b validator.  Every engine lifecycle step (spawn, readiness, load verify,
rename, dump, check-rdb, verifying Valkey, shutdown) is `adr10_engine`; every
process is spawned through `adr10_proc`; the bracket is `adr10_adapters`.

No timeout or interval is a numeric literal here: they are `adr10_mechanics`
constants (r8 source-guard pattern).  Dev entry point only; the gate CLI is
r10 (`adr10_rig.py`).  Standard library only.
"""
import argparse
import csv
import hashlib
import json
import os
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import adr10_adapters as adapters  # noqa: E402
import adr10_bincheck as bincheck  # noqa: E402
import adr10_dataset as dataset  # noqa: E402
import adr10_engine as engine  # noqa: E402
import adr10_mechanics as mechanics  # noqa: E402
import adr10_records as records  # noqa: E402
import adr10_spec as specmod  # noqa: E402

SCRIPTS = Path(__file__).resolve().parent
SAMPLER = SCRIPTS / "adr10_sampler.py"
CONTROL = SCRIPTS / "adr10_control_gap.py"
SHIM = SCRIPTS / "adr10_spawn_shim.py"
COMMON_CONFIG = ("save", "appendonly", "io-threads", "dir", "dbfilename",
                 "enable-debug-command")


class RepError(Exception):
    """A step of the R1 timeline failed; the rep is ERROR."""


# ---------------------------------------------------------------------------
# Small evidence helpers
# ---------------------------------------------------------------------------
def _sha_file(path):
    return engine.sha256_file(path)


def _sha_bytes(data):
    return hashlib.sha256(data).hexdigest()


def _now():
    return time.monotonic_ns()


def _boot_id():
    return Path("/proc/sys/kernel/random/boot_id").read_text().strip()


def _machine_id_sha256():
    return _sha_bytes(Path("/etc/machine-id").read_bytes())


def _mem_available_bytes():
    for line in Path("/proc/meminfo").read_text().splitlines():
        if line.startswith("MemAvailable:"):
            return int(line.split()[1]) * 1024
    raise RepError("/proc/meminfo has no MemAvailable")


def _clk_tck():
    return int(os.sysconf("SC_CLK_TCK"))


def _mount_info(path):
    """(major:minor, fstype) of the longest mount point covering `path`."""
    target = os.path.realpath(path).rstrip("/") + "/"
    best = None
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        head, sep, tail = line.partition(" - ")
        if not sep:
            continue
        fields = head.split()
        mount, dev = fields[4], fields[2]
        prefix = mount.rstrip("/") + "/"
        if target == mount or target.startswith(prefix):
            if best is None or len(mount) > len(best[0]):
                best = (mount, dev, tail.split()[0])
    if best is None:
        raise RepError(f"no mount point covers {path}")
    return best[1], best[2]


def _cpus(text):
    out = []
    for part in text.split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            lo, hi = part.split("-", 1)
            out.extend(range(int(lo), int(hi) + 1))
        else:
            out.append(int(part))
    return sorted(set(out))


def _observed_affinity(pid):
    observed = {}
    tasks = Path(f"/proc/{pid}/task")
    try:
        tids = sorted(tasks.iterdir(), key=lambda p: int(p.name))
    except OSError as exc:
        raise RepError(f"cannot read {tasks}: {exc}")
    for tid in tids:
        try:
            lines = (tid / "status").read_text().splitlines()
        except OSError as exc:
            raise RepError(f"cannot read {tid}/status: {exc}")
        for line in lines:
            if line.startswith("Cpus_allowed_list:"):
                observed[tid.name] = _cpus(line.split(":", 1)[1])
                break
        else:
            raise RepError(f"{tid}/status has no Cpus_allowed_list")
    if not observed:
        raise RepError(f"pid {pid} has no threads")
    return observed


def _wait_file(path, timeout, label, child=None):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if Path(path).exists():
            return
        if child is not None and not child.alive():
            raise RepError(f"{label}: child exited rc={child.proc.returncode}")
        time.sleep(mechanics.proc_poll_s)
    raise RepError(f"{label}: timed out waiting for {path}")


def _wait_log(path, token, timeout, child):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            text = Path(path).read_text(errors="replace")
        except OSError:
            text = ""
        if any(line.strip() == token for line in text.splitlines()):
            return
        if not child.alive():
            raise RepError(f"{path}: child exited rc={child.proc.returncode} "
                           f"before {token!r}:\n{text[-2000:]}")
        time.sleep(mechanics.proc_poll_s)
    raise RepError(f"{path}: timed out waiting for {token!r}")


def _write_new(path, data, binary=True):
    mode = "xb" if binary else "x"
    try:
        with open(path, mode) as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
    except FileExistsError:
        raise RepError(f"{path}: evidence file already exists")
    return str(path)


def _write_json_new(path, value):
    text = json.dumps(value, separators=(",", ":"), ensure_ascii=True,
                      allow_nan=False)
    return _write_new(path, text.encode())


def _write_flag(path):
    return _write_new(path, b"go\n")


def _write_atomic_json(path, value):
    """Publish JSON with a rename so a reader never sees the empty file."""
    path = Path(path)
    text = json.dumps(value, separators=(",", ":"), ensure_ascii=True,
                      allow_nan=False).encode()
    temp = path.with_name(f".{path.name}.{os.getpid()}.{time.time_ns()}.tmp")
    with open(temp, "xb") as handle:
        handle.write(text)
        handle.flush()
        os.fsync(handle.fileno())
    os.rename(temp, path)
    return str(path)


def _sleep_until(monotonic_ns):
    remaining = (monotonic_ns - _now()) / 1e9
    if remaining > 0:
        time.sleep(remaining)


def _numeric_info(fields):
    """The closed INFO subtree: only `INFO_COUNTERS`, converted by kind."""
    out = {}
    for name, (kind, _feeds) in records.INFO_COUNTERS.items():
        if name not in fields or fields[name] == "":
            continue
        try:
            if kind == "fill_pct":
                out[name] = float(fields[name])
            else:
                out[name] = int(fields[name])
        except ValueError:
            raise RepError(f"INFO {name} is not numeric: {fields[name]!r}")
    return out


def _capture_info(session, path, *, post=False):
    captured = session.capture_info(path, post=post)
    raw = captured["fields"]
    return {"path": captured["path"], "sha256": captured["sha256"],
            "fields": _numeric_info(raw)}, raw


# ---------------------------------------------------------------------------
# First-write probe (per type; no WRONGTYPE, ever)
# ---------------------------------------------------------------------------
def probe_command(kind, manifest, seed, shape):
    """The spec `cells.G2.first_write_probe`: HSET for hash, SREM for set."""
    keys = dataset.manifest_loadgen_keys(manifest)
    if not keys:
        raise RepError("the manifest has no loadgen key")
    key = keys[0]
    if isinstance(key, (bytes, bytearray)):
        key = key.decode()
    sizes = manifest.get("shape_sizes")
    if not sizes:
        raise RepError("the manifest has no shape_sizes for the probe")
    if kind == "hash":
        size = int(sizes["hash_value_bytes"])
        field = dataset.entry_name(b"f", 0, int(sizes["hash_field_bytes"]))
        value = (dataset.H(seed, "x", 0) + dataset.H(seed, "y", 0))[:size]
        raw = dataset.enc(b"HSET", key.encode(), field, value.encode())
        return {"cmd": "HSET", "key": key, "raw": raw, "reply": ":0"}
    if kind == "set":
        width = int(sizes["set_member_bytes"])
        if width == 8:
            member = dataset.entry_name(b"m", 0, width)
        else:
            name = b"m" + dataset.base36(0).zfill(7).encode()
            payload = dataset.H(seed, "m", 0) + dataset.H(seed, "n", 0)
            member = name + payload[:width - len(name)].encode()
        raw = dataset.enc(b"SREM", key.encode(), member)
        restore = dataset.enc(b"SADD", key.encode(), member)
        return {"cmd": "SREM", "key": key, "raw": raw, "reply": ":1",
                "restore": restore}
    raise RepError(f"no first-write probe for type {kind!r}")


def _wait_sampler_fresh(csv_path, grid_ns, timeout_s):
    """Do not start a BGSAVE while the sampler is stalled mid-grid.

    The C32 tick-count rule tolerates one boundary tick; a late measured tick
    straddling the window start plus the missed grids it overran can exceed
    that.  Waiting for a measured tick from the last two grids avoids starting
    a window inside a stall (it cannot prevent a stall after the send).
    """
    path = Path(csv_path)
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            tail = path.read_bytes()[-8192:].decode("utf-8", "replace")
        except OSError:
            tail = ""
        for line in reversed(tail.splitlines()):
            try:
                fields = next(iter(csv.reader([line])))
            except Exception:
                continue
            if len(fields) < 8 or fields[-1] == "1":
                continue
            try:
                tick = int(fields[2])
                grid = int(fields[3])
            except ValueError:
                continue
            if fields[6] != "0":
                continue
            # Reject a late measured tick: it represents a grid whose window
            # position a BGSAVE sent now would straddle.
            if tick < grid or tick - grid > grid_ns // 2:
                continue
            if 0 <= _now() - tick <= 2 * grid_ns:
                return
            break
        time.sleep(mechanics.proc_poll_s)
    raise RepError("the sampler stayed stalled before the BGSAVE")


def _run_probe(client, probe):
    send_ns = _now()
    client.sock.sendall(probe["raw"])
    raw, value = engine._read_document(client.reader)
    reply_ns = _now()
    if isinstance(value, dataset.Err):
        raise RepError(f"probe {probe['cmd']} failed: {value!r} (WRONGTYPE?)")
    reply = f":{value}"
    if reply != probe["reply"]:
        raise RepError(f"probe {probe['cmd']} reply {reply!r}, "
                       f"want {probe['reply']!r}")
    if "restore" in probe:
        client.sock.sendall(probe["restore"])
        _raw, restored = engine._read_document(client.reader)
        if isinstance(restored, dataset.Err) or restored not in (0, 1):
            raise RepError(f"probe restore failed: {restored!r}")
    latency_ms = (reply_ns - send_ns) / 1e6
    return {"cmd": probe["cmd"], "key": probe["key"], "send_ns": send_ns,
            "reply_ns": reply_ns, "reply": reply, "latency_ms": latency_ms}


# ---------------------------------------------------------------------------
# Save poller (design §2.2 step 10)
# ---------------------------------------------------------------------------
class SavePoller(threading.Thread):
    def __init__(self, port, poll_s, engine_name, stop_event):
        super().__init__(daemon=True, name="adr10-save-poller")
        self.port = port
        self.poll_s = poll_s
        self.engine_name = engine_name
        self.stop_event = stop_event
        self.cond = threading.Condition()
        self.window = None
        self.error = None
        self.client = None
        self.consecutive_errors = 0

    def run(self):
        try:
            while not self.stop_event.is_set():
                try:
                    if self.client is None:
                        self.client = engine.RespClient("127.0.0.1", self.port)
                    raw, value = self.client.cmd_raw("INFO", "persistence")
                    if isinstance(value, dataset.Err):
                        raise engine.EngineError(f"INFO persistence: {value!r}")
                    fields = engine.parse_info(value)
                except (OSError, engine.EngineError) as exc:
                    self.consecutive_errors += 1
                    if self.client is not None:
                        self.client.close()
                        self.client = None
                    if self.consecutive_errors > mechanics.poller_max_consecutive_errors:
                        with self.cond:
                            self.error = f"save poller: {exc}"
                            self.cond.notify_all()
                        break
                    self.stop_event.wait(self.poll_s)
                    continue
                self.consecutive_errors = 0
                self._observe(fields)
                self.stop_event.wait(self.poll_s)
        finally:
            if self.client is not None:
                self.client.close()

    def _observe(self, fields):
        with self.cond:
            window = self.window
            if window is None:
                return
            if window["save_done"] and (window["drain_done"]
                                        or self.engine_name == "valkey"):
                return
            now = _now()
            window["polls"] += 1
            in_progress = fields.get("rdb_bgsave_in_progress")
            status = fields.get("rdb_last_bgsave_status")
            try:
                saves = int(fields.get("rdb_saves", ""))
            except ValueError:
                saves = None
            if in_progress == "1":
                if window["first1"] is None:
                    window["first1"] = now
                window["last1"] = now
                done = fields.get("snapshot_clone_done_us")
                try:
                    done = int(done) if done not in (None, "") else 0
                except ValueError:
                    done = 0
                if (self.engine_name == "ferrovk" and done > 0
                        and window["clone_done"] is None):
                    window["clone_done"] = now
            elif (in_progress == "0" and saves is not None
                  and saves >= window["saves_before"] + 1
                  and not window["save_done"]):
                window["first0"] = now
                window["status"] = status or "ok"
                window["save_done"] = True
                if status == "err":
                    self.error = "rdb_last_bgsave_status:err"
                self.cond.notify_all()
            if (self.engine_name == "ferrovk" and window["save_done"]
                    and not window["drain_done"]):
                values = [fields.get(k) for k in
                          ("snapshot_clone_bytes", "snapshot_clone_pin_bytes",
                           "snapshot_clones_open")]
                try:
                    nums = [int(v) if v not in (None, "") else None
                            for v in values]
                except ValueError:
                    nums = [None]
                if None not in nums and all(v == 0 for v in nums):
                    window["drain_end"] = now
                    window["drain_reason"] = "drained"
                    window["drain_done"] = True
                elif now - window["first0"] > window["drain_timeout_ns"]:
                    window["drain_end"] = now
                    window["drain_reason"] = "timeout"
                    window["drain_done"] = True
                if window["drain_done"]:
                    self.cond.notify_all()

    def arm(self, send_ns, saves_before, drain_timeout_ns):
        with self.cond:
            self.window = {
                "send_ns": send_ns, "saves_before": saves_before,
                "first1": None, "last1": None, "first0": None, "status": None,
                "polls": 0, "clone_done": None, "save_done": False,
                "drain_done": False, "drain_end": None, "drain_reason": None,
                "drain_timeout_ns": drain_timeout_ns,
            }

    def wait(self, key, timeout_s):
        deadline = time.monotonic() + timeout_s
        with self.cond:
            while not self.window or not self.window.get(key):
                if self.error:
                    raise engine.BgsaveError(self.error)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise engine.BgsaveError(f"save poller timed out on {key}")
                self.cond.wait(remaining)
            return dict(self.window)

    def close(self):
        self.stop_event.set()
        self.join(mechanics.poller_join_timeout_s)


# ---------------------------------------------------------------------------
# Child producers
# ---------------------------------------------------------------------------
def _spawn_sampler(supervisor, session, spec, spec_sha256, dataset_bytes,
                   interval_ms, affinity, rep_dir, settle=False):
    stop = rep_dir / "sampler.stop"
    csv = rep_dir / "mem.csv"
    sampler_engine = "valkey" if session.engine == "valkey" else "ferrovk"
    argv = [sys.executable, "-I", str(SAMPLER),
            "--spec", str(spec.path), "--spec-sha256", spec_sha256,
            "--address", f"127.0.0.1:{session.port}",
            "--pid", str(session.child.pid), "--engine", sampler_engine,
            "--interval-ms", str(interval_ms),
            "--dataset-size-bytes", str(int(dataset_bytes)),
            "--stop-file", str(stop), "--out", str(csv)]
    child = supervisor.spawn("sampler", argv, affinity=affinity,
                             log_path=rep_dir / "sampler.log")
    _wait_log(rep_dir / "sampler.log", "READY", mechanics.engine_ready_timeout_s,
              child)
    if settle:
        time.sleep(mechanics.sampler_settle_s)
    return {"child": child, "stop": stop, "csv": csv}


def _spawn_control(supervisor, spec, rep_dir, affinity):
    stop = rep_dir / "control.stop"
    csv = rep_dir / "control.csv"
    interval_ms = spec.num("common.void.criteria.control_gap.control_sleep_ms")
    gap_ms = spec.num("common.void.criteria.control_gap.gap_ms")
    core = min(affinity)
    argv = [sys.executable, "-I", str(CONTROL), "--out", str(csv),
            "--interval-ms", str(interval_ms * 1e3),
            "--gap-ms", str(gap_ms * 1e3), "--core", str(core),
            "--stop-file", str(stop)]
    child = supervisor.spawn("control", argv, affinity=affinity,
                             log_path=rep_dir / "control.log")
    _wait_file(csv, mechanics.engine_ready_timeout_s, "control csv", child)
    deadline = time.monotonic() + mechanics.engine_ready_timeout_s
    while time.monotonic() < deadline:
        try:
            if csv.read_text().splitlines():
                break
        except OSError:
            pass
        time.sleep(mechanics.proc_poll_s)
    else:
        raise RepError("control csv stayed empty")
    return {"child": child, "stop": stop, "csv": csv}


def _loadgen_argv(*, binary, manifest_path, port, mode, clients, pipeline,
                  warmup_s, seed, window_ms, late_us, start, stop, segments,
                  exit_file, records, out):
    argv = [str(binary), "--manifest", str(manifest_path),
            "--addr", f"127.0.0.1:{port}", "--mode", mode,
            "--clients", str(clients), "--pipeline", str(pipeline),
            "--warmup", str(warmup_s), "--seed", str(seed),
            "--window-ms", str(window_ms), "--late-threshold-us", str(late_us),
            "--duration", str(mechanics.loadgen_max_duration_s),
            "--start-file", str(start), "--stop-file", str(stop),
            "--segments-file", str(segments), "--exit-file", str(exit_file),
            "--records", str(records), "--out", str(out)]
    return argv


def _spawn_loadgen(supervisor, *, phase, mode, clients, rep_dir, port,
                   manifest_path, binary, warmup_s, seed, window_ms, late_us,
                   affinity):
    base = rep_dir / f"lg.{phase}"
    item = {"phase": phase, "mode": mode, "clients": int(clients),
            "pipeline": 1, "seed": seed, "start": Path(f"{base}.start"),
            "stop": Path(f"{base}.stop"), "segments": Path(f"{base}.segments"),
            "exit": Path(f"{base}.exit"), "records": Path(f"{base}.bin"),
            "out": Path(f"{base}.summary.json")}
    argv = _loadgen_argv(
        binary=binary, manifest_path=manifest_path, port=port, mode=mode,
        clients=clients, pipeline=1, warmup_s=warmup_s, seed=seed,
        window_ms=window_ms, late_us=late_us, start=item["start"],
        stop=item["stop"], segments=item["segments"], exit_file=item["exit"],
        records=item["records"], out=item["out"])
    item["child"] = supervisor.spawn("loadgen", argv, affinity=affinity,
                                     log_path=rep_dir / f"lg.{phase}.log")
    return item


def _start_loadgen(item, rate=None):
    if rate is None:
        _write_new(item["start"], b"")
    else:
        _write_atomic_json(item["start"], {"rate": rate})


def _wait_measure_start(item, timeout_s):
    path = Path(str(item["out"]) + ".measure_start.json")
    _wait_file(path, timeout_s, f"loadgen {item['phase']} measure_start",
               item["child"])
    for _ in range(100):
        try:
            return int(json.loads(path.read_text())["measure_start_ns"])
        except (OSError, ValueError, KeyError):
            time.sleep(mechanics.proc_poll_s)
    raise RepError(f"{path}: measure_start_ns is not readable")


def _stop_loadgen(item, *, send_ns, first0_ns, drain_end_ns, reply_ns,
                  nosave_ns, over_threshold_ns, first_write):
    segments = {
        "nosave": {"start_ns": send_ns - nosave_ns, "end_ns": send_ns,
                   "rule": "nosave"},
        "save": {"start_ns": send_ns, "end_ns": first0_ns, "rule": "save"},
        "drain": {"start_ns": first0_ns, "end_ns": drain_end_ns,
                  "rule": "nosave"},
    }
    body = {"segments": segments,
            "over_threshold_ns": int(over_threshold_ns)}
    if first_write:
        body["first_write_after_ns"] = reply_ns
    _write_json_new(item["segments"], body)
    _write_flag(item["stop"])
    _wait_file(item["out"], mechanics.loadgen_summary_timeout_s,
               f"loadgen {item['phase']} summary", item["child"])
    summary = json.loads(item["out"].read_text())
    if summary.get("stop_reason") != "stop_file":
        raise RepError(f"loadgen {item['phase']} stopped by "
                       f"{summary.get('stop_reason')!r}")
    if int(summary.get("transport_errors", -1)) != 0:
        raise RepError(f"loadgen {item['phase']} transport_errors="
                       f"{summary.get('transport_errors')}")
    if int(summary.get("reply_errors", -1)) != 0:
        raise RepError(f"loadgen {item['phase']} reply_errors="
                       f"{summary.get('reply_errors')}")
    return summary


def _release_loadgen(item):
    _write_flag(item["exit"])
    rc = item["child"].wait(timeout=mechanics.loadgen_summary_timeout_s)
    if rc != 0:
        raise RepError(f"loadgen {item['phase']} exited rc={rc}")


def _loadgen_phase(item, summary, rep_dir, nosave_ns, spec):
    segments = summary["segments"]
    out = {
        "mode": ("closed" if item["mode"] == "closed" else "open"),
        "clients": int(summary["clients"]),
        "pipeline": int(summary["pipeline"]),
        "rate": (0.0 if item["mode"] == "closed"
                 else float(summary["rate"])),
        "read_pct": float(spec.raw("cells.G3.closed_loop.read_pct")),
        "seed": int(summary["seed"]),
        "start_file_ns": int(summary["start_file_ns"]),
        "measure_start_ns": int(summary["measure_start_ns"]),
        "stop_ns": int(summary["stop_ns"]),
        "stop_reason": summary["stop_reason"],
        "rc": 0,
        "requests": int(summary["requests"]),
        "reply_errors": int(summary["reply_errors"]),
        "transport_errors": int(summary["transport_errors"]),
        "error_samples": list(summary["error_samples"]),
        "records_path": str(item["records"]),
        "records_sha256": summary["records_sha256"],
        "summary_sha256": _sha_file(item["out"]),
    }
    segs = {}
    for name in ("nosave", "save", "drain"):
        seg = segments[name]
        segs[name] = {
            "start_ns": int(seg["start_ns"]), "end_ns": int(seg["end_ns"]),
            "count": int(seg["count"]),
            "throughput_ops_s": float(seg["throughput_ops_s"]),
            "p50_ms": float(seg["p50_ms"]), "p99_ms": float(seg["p99_ms"]),
            "max_ms": float(seg["max_ms"]),
            "over_threshold_count": int(seg["over_threshold_count"] or 0),
        }
    if item["mode"] == "open":
        for key in ("send_lag", "due_lag"):
            stats = summary[key]
            out[key] = {"p50_ms": float(stats["p50_ms"]),
                        "p99_ms": float(stats["p99_ms"]),
                        "max_ms": float(stats["max_ms"])}
        out["late_requests"] = int(summary["late_requests"])
    return out, segs


# ---------------------------------------------------------------------------
# One phase: warm-up, info_pre, BGSAVE, probe, polling, drain, dump
# ---------------------------------------------------------------------------
def _run_phase(*, session, poller, phase, item, nosave_ns, spec, rep_dir,
               drain_timeout_ns, grid_ns, extra_ticks, probe=None,
               timeout_s, wf=False, dataset_bytes=0, mem_csv=None):
    if item is not None:
        measure_start = _wait_measure_start(item, timeout_s)
        _sleep_until(measure_start + nosave_ns
                     + int(mechanics.phase_margin_s * 1e9))
    client = session.connect()
    info_pre, _raw_pre = _capture_info(session, rep_dir / f"info.{phase}.pre.txt")
    dbsize = client.cmd("DBSIZE")
    if isinstance(dbsize, dataset.Err):
        raise RepError(f"DBSIZE failed: {dbsize!r}")
    saves_before = session.rdb_saves(
        rep_dir / f"info.saves.{phase}.before.txt")["value"]
    digest_pre = session.debug_digest(dataset_bytes) if wf else None
    if mem_csv is not None:
        _wait_sampler_fresh(mem_csv, grid_ns, timeout_s)
    bgsave = session.bgsave()
    probe_result = _run_probe(probe["client"], probe["command"]) \
        if probe is not None else None
    poller.arm(bgsave["send_ns"], saves_before, drain_timeout_ns)
    window = poller.wait("save_done", timeout_s)
    if window["status"] != "ok":
        raise RepError(f"{phase}: save status {window['status']!r}")
    if session.engine == "valkey":
        drain_end = window["first0"] + extra_ticks * grid_ns
        _sleep_until(drain_end)
        drain_reason = "drained"
    else:
        window = poller.wait("drain_done", timeout_s)
        drain_end = window["drain_end"]
        drain_reason = window["drain_reason"]
    info_post, raw_post = _capture_info(session,
                                        rep_dir / f"info.{phase}.post.txt",
                                        post=True)
    saves_after = session.rdb_saves(
        rep_dir / f"info.saves.{phase}.after.txt")["value"]
    if saves_after != saves_before + 1:
        raise RepError(f"{phase}: rdb_saves {saves_before} -> {saves_after}")
    dump = session.capture_dump(phase, saves_before=saves_before)
    dump["expected_dbsize"] = dbsize
    record = {"name": phase, "info_pre": info_pre, "bgsave": bgsave,
              "rdb_saves_before": saves_before,
              "rdb_saves_after": saves_after, "info_post": info_post,
              "drain_end_ns": drain_end, "drain_end_reason": drain_reason,
              "dump": dump}
    clone_done = window["clone_done"] or window["first0"]
    if session.engine in ("ferrokv-default", "ferrokv-thread"):
        record["clone_done_seen_ns"] = clone_done
    save = {"poll_ms": mechanics.save_poll_s(spec) * 1e3,
            "polls": max(1, int(window["polls"])),
            "first1_ns": window["first1"], "last1_ns": window["last1"],
            "first0_ns": window["first0"],
            "end_uncertainty_ns": window["first0"]
            - max(window["last1"] or window["send_ns"], window["send_ns"]),
            "status_at_end": window["status"]}
    record["save"] = save
    if session.engine == "valkey":
        fork = raw_post.get("latest_fork_usec")
        if fork is None:
            raise RepError(f"{phase}: INFO stats has no latest_fork_usec")
        record["fork_usec"] = int(fork)
    if wf:
        record["digest_pre"] = digest_pre
    if probe_result is not None:
        per_key = [{"key_index": 0, "src": "probe",
                    "send_ns": probe_result["send_ns"],
                    "latency_ms": probe_result["latency_ms"]}]
        record["first_write"] = {
            "probe": probe_result, "per_key": per_key,
            "first_write_ms": probe_result["latency_ms"]}
    if item is not None:
        record["nosave_duration_ns"] = nosave_ns
        summary = _stop_loadgen(
            item, send_ns=bgsave["send_ns"], first0_ns=save["first0_ns"],
            drain_end_ns=drain_end, reply_ns=bgsave["reply_ns"],
            nosave_ns=nosave_ns,
            over_threshold_ns=spec.num(
                "cells.G2.over_threshold_report_ms") * 1e9,
            first_write=probe_result is not None)
        loadgen, segments = _loadgen_phase(item, summary, rep_dir,
                                           nosave_ns, spec)
        for key in ("late_requests", "send_lag", "due_lag"):
            if key in loadgen:
                record[key] = loadgen.pop(key)
        record["loadgen"] = loadgen
        record["segments"] = segments
    return record


def _post_checks(session, record, *, wf, dataset_bytes, dbsize):
    dump = record["dump"]
    check = session.check_rdb(dump["path"])
    loaded = session.verify_dump_with_valkey(
        dump["path"], dbsize, dataset_bytes=dataset_bytes, digest=wf)
    dump["check_rdb"] = check
    dump["valkey_load"] = {"rc": loaded["rc"], "dbsize": loaded["dbsize"],
                           "log_tail": loaded["log_tail"]}
    if wf:
        dump["valkey_load"]["digest"] = loaded["digest"]


# ---------------------------------------------------------------------------
# Context and record assembly
# ---------------------------------------------------------------------------
def _git_state():
    try:
        sha = subprocess.run(["git", "-C", str(SCRIPTS), "rev-parse", "HEAD"],
                             stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                             timeout=mechanics.socket_timeout_s)
        status = subprocess.run(
            ["git", "-C", str(SCRIPTS), "status", "--porcelain"],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
            timeout=mechanics.socket_timeout_s)
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise RepError(f"git state: {exc}")
    if sha.returncode != 0 or status.returncode != 0:
        raise RepError("git state is unavailable")
    return sha.stdout.decode().strip(), bool(status.stdout.strip())


def _ctx(*, spec, spec_sha256, run_plan_sha256, run_id, host_class, taskset,
         config_key, manifest, manifest_sha256, rdb_sha256, engine_sha,
         loadgen_sha, shipped):
    rig_sha, _dirty = _git_state()
    return {
        "spec_sha256": spec_sha256,
        "mechanics_sha256": mechanics.sha256(),
        "run_plan_sha256": run_plan_sha256,
        "rig_git_sha": rig_sha,
        "run_id": run_id,
        "gate_mode": False,
        "os": "linux",
        "host_class": host_class,
        "machine_id_sha256": _machine_id_sha256(),
        "ncpu": len(os.sched_getaffinity(0)),
        "boot_id": _boot_id(),
        "driver_start_ns": None, "driver_end_ns": None,
        "r9_record_id": None, "r9_record_sha256": None,
        "taskset": taskset,
        "manifests": {config_key: {
            "manifest_sha256": manifest_sha256,
            "rdb_sha256": rdb_sha256,
            "S_bytes": int(manifest["post_load_used_memory_delta"])}},
        "engine_bin_sha256": {k: v for k, v in engine_sha.items()
                              if v is not None},
        "loadgen_sha256": loadgen_sha,
        "tools_sha256": {
            "sampler": _sha_file(SAMPLER), "control": _sha_file(CONTROL),
            "shim": _sha_file(SHIM), "rig": _sha_file(Path(__file__))},
        "expected_config": dict(shipped),
    }


def _assemble(*, ident, prov, host, t, phases, memory, void, exit_class,
              spec, ctx, driver_start_ns):
    ctx["driver_start_ns"] = driver_start_ns
    ctx["driver_end_ns"] = _now()
    rec = {"id": ident, "prov": prov, "host": host, "t": t,
           "phases": phases, "memory": memory, "void": void,
           "exit": exit_class}
    records.rederive(rec, spec, ctx, mechanics)
    ok, missing, invalid = records.validate(rec, spec, ctx, mechanics)
    if not ok:
        try:
            _write_json_new(Path(prov["rep_dir"]) / "_invalid.json", rec)
        except Exception:
            pass
        raise RepError(f"record does not validate: missing={missing[:8]} "
                       f"invalid={invalid[:8]}")
    derived = records.classify_rep(rec, spec, ctx, mechanics)
    rec["class"] = derived
    ok, missing, invalid = records.validate(rec, spec, ctx, mechanics,
                                            mode="stored")
    if not ok:
        raise RepError(f"stored record does not validate: "
                       f"missing={missing[:8]} invalid={invalid[:8]}")
    return rec


def _write_record(rep_dir, rep_id, record):
    text = json.dumps(record, separators=(",", ":"), ensure_ascii=True,
                      allow_nan=False).encode()
    directory = Path(rep_dir) / "reps"
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / f"{rep_id}.json"
    temp = directory / f".{rep_id}.{os.getpid()}.{time.time_ns()}.tmp"
    with open(temp, "xb") as handle:
        handle.write(text)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temp, target)
    fd = os.open(directory, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    return target, _sha_bytes(text)


# ---------------------------------------------------------------------------
# The rep
# ---------------------------------------------------------------------------
def run_rep(supervisor, *, spec_path, spec_sha256, run_plan_path, run_id,
            config, engine_name, group_index, purpose, host_class,
            engine_binary, valkey_bin, check_rdb_bin, loadgen_bin, cache_rdb,
            manifest_path, rep_dir, taskset, argv=None, attempt_no=1,
            retry_no=0, nosave_duration_ns=None, engine_shas=None):
    driver_start_ns = _now()
    spec = specmod.load(spec_path, spec_sha256, mode="dev")
    manifest = json.loads(Path(manifest_path).read_text())
    manifest_sha256 = _sha_file(manifest_path)
    rdb_sha256 = manifest["rdb_sha256"]
    dataset_bytes = int(manifest["post_load_used_memory_delta"])
    shipped = {k: str(v) for k, v in spec.resolve("shipped_defaults").items()}
    valkey_cfg = {"io-threads": str(spec.raw(
        "common.reference.valkey_io_threads")),
        "save": spec.str("common.reference.valkey_save")}
    config_key = (f"{config['type']}/{config['layout']}/"
                  f"{config['size_mib']}/{config['shape']}")
    D = nosave_duration_ns
    if D is None:
        D = int(spec.num("cells.G3.no_save_window_min_s") * 1e9)
    if D < spec.num("cells.G3.no_save_window_min_s") * 1e9:
        raise RepError("nosave_duration_ns is below the spec floor")
    goal_grid_ms = spec.num("common.memory_sampler.interval_ms") * 1e3
    sched = sorted(os.sched_getaffinity(0))
    rep_dir = Path(rep_dir).resolve()
    session = engine.EngineSession(
        supervisor, engine=engine_name, binary=engine_binary, rep_dir=rep_dir,
        port=dataset.free_port(), affinity=set(taskset["engine"]),
        valkey_bin=valkey_bin, check_rdb_bin=check_rdb_bin, gate_mode=False)
    poller = None
    children = []
    bracket_runner = None
    bracket = None
    try:
        session.prepare_input(cache_rdb, rdb_sha256)
        session.spawn()
        children.append(session.child)
        session.wait_ready()
        verified = session.verify_load(
            manifest, expected_config=shipped,
            expected_valkey_config=valkey_cfg)
        session.rename_input()
        probe_client = engine.RespClient("127.0.0.1", session.port)
        sampler = _spawn_sampler(
            supervisor, session, spec, spec_sha256, dataset_bytes,
            goal_grid_ms, set(taskset["sampler"]), rep_dir,
            settle=purpose == "write_free")
        children.append(sampler["child"])
        t = {"engine_spawn": session.t["engine_spawn"],
             "engine_ready": session.t["engine_ready"],
             "load_verified": session.t["load_verified"],
             "input_renamed": session.t["input_renamed"],
             "sampler_ready": _now()}
        control = _spawn_control(supervisor, spec, rep_dir,
                                 set(taskset["control"]))
        children.append(control["child"])
        t["control_ready"] = _now()
        items = {}
        warmup_s = spec.num("common.loadgen_warmup_s")
        late_us = spec.num("cells.G3.late_threshold_us") * 1e6
        window_ms = goal_grid_ms
        if purpose != "write_free":
            clients_a = int(spec.raw("cells.G3.closed_loop.clients"))
            clients_b = int(spec.raw("cells.G3.closed_loop.clients"))
            items["A"] = _spawn_loadgen(
                supervisor, phase="A", mode="closed", clients=clients_a,
                rep_dir=rep_dir, port=session.port,
                manifest_path=manifest_path, binary=loadgen_bin,
                warmup_s=warmup_s, seed=1, window_ms=window_ms,
                late_us=late_us, affinity=set(taskset["loadgen"]))
            items["B"] = _spawn_loadgen(
                supervisor, phase="B", mode="open", clients=clients_b,
                rep_dir=rep_dir, port=session.port,
                manifest_path=manifest_path, binary=loadgen_bin,
                warmup_s=warmup_s, seed=2, window_ms=window_ms,
                late_us=late_us, affinity=set(taskset["loadgen"]))
            children.extend([items["A"]["child"], items["B"]["child"]])
        else:
            items["A"] = _spawn_loadgen(
                supervisor, phase="A", mode="closed", clients=1,
                rep_dir=rep_dir, port=session.port,
                manifest_path=manifest_path, binary=loadgen_bin,
                warmup_s=warmup_s, seed=1, window_ms=window_ms,
                late_us=late_us, affinity=set(taskset["loadgen"]))
            children.append(items["A"]["child"])
        roots = [session.child.pid, sampler["child"].pid,
                 control["child"].pid]
        if "A" in items:
            roots.append(items["A"]["child"].pid)
        if "B" in items:
            roots.append(items["B"]["child"].pid)
        bracket_runner = adapters.BracketRunner(
            supervisor, sampler_path=SAMPLER, roots=roots,
            rig_pid=os.getpid(), ready_file=rep_dir / "bracket.ready",
            stop_file=rep_dir / "bracket.stop", spec=spec.path,
            spec_sha256=spec_sha256, series_out=rep_dir / "bracket-series.csv",
            affinity=set(taskset["bracket"]), log_path=rep_dir / "bracket.log",
            bracket_seconds=None)
        bracket = bracket_runner.start(
            timeout=mechanics.bracket_ready_timeout_s)
        children.append(bracket)
        t["bracket_ready"] = _now()
        affinity = {
            "engine": _observed_affinity(session.child.pid),
            "loadgen": _observed_affinity(
                items["A"]["child"].pid if items else control["child"].pid),
            "control": _observed_affinity(control["child"].pid),
            "sampler": _observed_affinity(sampler["child"].pid),
            "bracket": _observed_affinity(bracket.pid),
            "rig": _observed_affinity(os.getpid()),
        }
        extra_ticks = spec.raw("common.reference.valkey_window_extra_ticks")
        grid_ns = int(round(goal_grid_ms * 1e6))
        drain_timeout_ns = int(mechanics.drain_timeout_s_per_byte(spec)
                               * dataset_bytes * 1e9)
        probe = None
        if purpose != "write_free":
            probe = {"client": probe_client,
                     "command": probe_command(config["type"], manifest,
                                              manifest["seed"],
                                              manifest["shape"])}
        poller = SavePoller(session.port, mechanics.save_poll_s(spec),
                            "valkey" if engine_name == "valkey" else "ferrovk",
                            threading.Event())
        poller.start()
        phases = []
        if purpose != "write_free":
            _start_loadgen(items["A"])
            phases.append(_run_phase(
                session=session, poller=poller, phase="A", item=items["A"],
                nosave_ns=D, spec=spec, rep_dir=rep_dir,
                drain_timeout_ns=drain_timeout_ns, grid_ns=grid_ns,
                extra_ticks=extra_ticks, probe=probe,
                timeout_s=mechanics.engine_ready_timeout_s,
                wf=False, dataset_bytes=dataset_bytes,
                mem_csv=sampler["csv"]))
            a_tput = phases[0]["segments"]["nosave"]["throughput_ops_s"]
            rate = spec.num("cells.G3.open_loop_capacity_pct") * a_tput
            _start_loadgen(items["B"], rate=rate)
            phases.append(_run_phase(
                session=session, poller=poller, phase="B", item=items["B"],
                nosave_ns=D, spec=spec, rep_dir=rep_dir,
                drain_timeout_ns=drain_timeout_ns, grid_ns=grid_ns,
                extra_ticks=extra_ticks, probe=None,
                timeout_s=mechanics.engine_ready_timeout_s,
                wf=False, dataset_bytes=dataset_bytes,
                mem_csv=sampler["csv"]))
        else:
            settle = int(mechanics.sampler_settle_s * 1e9)
            _sleep_until(_now() + settle)
            phases.append(_run_phase(
                session=session, poller=poller, phase="writefree", item=None,
                nosave_ns=0, spec=spec, rep_dir=rep_dir,
                drain_timeout_ns=drain_timeout_ns, grid_ns=grid_ns,
                extra_ticks=extra_ticks, probe=None,
                timeout_s=mechanics.engine_ready_timeout_s,
                wf=True, dataset_bytes=dataset_bytes,
                mem_csv=sampler["csv"]))
        poller.close()
        poller = None
        t["bracket_end"] = None
        result = bracket_runner.stop(timeout=mechanics.bracket_stop_timeout_s)
        t["bracket_end"] = _now()
        bracket = None
        if items and purpose == "write_free":
            items["A"]["child"].kill()
        elif items:
            _release_loadgen(items["A"])
            _release_loadgen(items["B"])
        _write_flag(control["stop"])
        if control["child"].wait(timeout=mechanics.control_stop_timeout_s):
            raise RepError("control exited non-zero")
        _write_flag(sampler["stop"])
        if sampler["child"].wait(timeout=mechanics.sampler_stop_timeout_s):
            raise RepError("sampler exited non-zero")
        exit_class = session.shutdown()
        exit_class.pop("method", None)
        if exit_class.get("signal") is None:
            exit_class.pop("signal", None)
        if exit_class.get("returncode") is None:
            exit_class.pop("returncode", None)
        t["engine_stop"] = session.t["engine_stop"]
        t["engine_exit"] = session.t["engine_exit"]
        input_after = session.input_sha256_after()
        if input_after != rdb_sha256:
            raise RepError("input.rdb changed during the rep")
        for phase in phases:
            _post_checks(session, phase,
                         wf=purpose == "write_free",
                         dataset_bytes=dataset_bytes,
                         dbsize=phase["dump"]["expected_dbsize"])
            if purpose == "write_free":
                phase["digest_dump"] = phase["dump"]["valkey_load"]["digest"]
        probe_client.close()
        # ---- record -----------------------------------------------------
        mem_rows = adapters.read_csv(rep_dir / "mem.csv")
        ctrl_rows = adapters.read_csv(rep_dir / "control.csv")
        rep_window = {
            "start_ns": min(
                (ph["segments"]["nosave"]["start_ns"]
                 if "loadgen" in ph else ph["bgsave"]["send_ns"])
                for ph in phases),
            "end_ns": max(ph["drain_end_ns"] for ph in phases)}
        bracket_path = rep_dir / "bracket.json"
        _write_json_new(bracket_path, result)
        bracket_rows = adapters.bracket_result(result)
        bracket_rows.update({"result_path": str(bracket_path),
                             "sha256": _sha_file(bracket_path),
                             "ready_ns": t["bracket_ready"],
                             "bracket_s": (bracket_rows["end_ns"]
                                           - bracket_rows["start_ns"]) / 1e9})
        mem = {"grid_ms": float(goal_grid_ms),
               "skew_max_ms": float(goal_grid_ms) / 2.0,
               "csv_path": str(sampler["csv"]),
               "csv_sha256": _sha_file(sampler["csv"]), "sampler_rc": 0,
               "phases": {ph["name"]: {} for ph in phases}}
        temp_rec = {"id": {"engine": engine_name},
                    "phases": phases, "memory": mem,
                    "void": {"rep_window": rep_window}}
        mem["phases"] = adapters.memory_windows(temp_rec, mem_rows)
        for window in mem["phases"].values():
            window["skew_error_bound_bytes"] = int(
                window["skew_error_bound_bytes"])
        mem.update(adapters.info_rtt_stats(temp_rec, mem_rows))
        temp_rec["memory"] = mem
        control_rows_out = adapters.control_gaps(temp_rec, ctrl_rows)
        memavailable = _mem_available_bytes()
        min_bytes = spec.num("common.void.criteria.memavailable.min_bytes")
        mem_void = {"bytes": memavailable, "min_bytes": min_bytes,
                    "ok": memavailable >= min_bytes}
        machine = _machine_id_sha256()
        boot = _boot_id()
        engmap = spec.resolve("run_plan.engines")
        row_order = [engmap[x] for x in spec.resolve(
            "run_plan.rows.R1.engines")]
        order = row_order[group_index % len(row_order):] + \
            row_order[:group_index % len(row_order)]
        config_block = {"type": config["type"], "layout": config["layout"],
                        "size_mib": int(config["size_mib"]),
                        "shape": config["shape"]}
        ident = {
            "schema": "adr10.rep/v1",
            "rep_id": records.rep_id_for(
                {"run_id": run_id, "row": "R1", "config_key": config_key,
                 "load": "none", "engine": engine_name,
                 "group_index": group_index, "attempt_no": attempt_no,
                 "retry_no": retry_no, "purpose": purpose}),
            "run_id": run_id, "row": "R1", "config": config_block,
            "config_key": config_key, "load": "none", "engine": engine_name,
            "os": "linux", "host_class": host_class,
            "machine_id_sha256": machine, "group_index": group_index,
            "order": order, "position": order.index(engine_name),
            "attempt_no": attempt_no, "retry_no": retry_no,
            "purpose": purpose}
        bin_result = bincheck.check(
            str(engine_binary),
            "valkey" if engine_name == "valkey" else "ferrovk")
        if not bin_result["ok"]:
            raise RepError(f"bincheck failed: {bin_result.get('reason')}")
        values = verified["config"]["values"]
        engine_config = {}
        for key in (COMMON_CONFIG if engine_name == "valkey"
                    else engine.SHIPPED_DEFAULT_KEYS):
            if key in values:
                engine_config[key] = values[key]
        if "io-threads" not in engine_config:
            # FerroKV's CONFIG surface has no io-threads key (it reports
            # `io_threads_active` in INFO); the R1 shape records the
            # Valkey-compatible default that `--io-threads 1` names.
            engine_config["io-threads"] = valkey_cfg["io-threads"]
        fstype, dev = _mount_info(rep_dir)
        prov = {
            "spec_sha256": spec_sha256,
            "run_plan_sha256": _sha_file(run_plan_path),
            "mechanics_sha256": mechanics.sha256(),
            "rig_git_sha": _git_state()[0], "rig_dirty": _git_state()[1],
            "gate_mode": False,
            "argv": list(argv if argv is not None else sys.argv),
            "overrides": {},
            "engine_bin": {
                "path": str(Path(engine_binary).resolve()),
                "sha256": _sha_file(engine_binary),
                "bincheck": {"jemalloc": True,
                             "symbols": list(bin_result.get(
                                 "required_symbols") or [])}},
            "engine_argv": list(session.engine_argv),
            "engine_config": engine_config,
            "config_get_path": verified["config"]["path"],
            "config_get_sha256": verified["config"]["sha256"],
            "hooks_present": bool(verified["hooks_present"]),
            "server_pid_info": int(verified["pid"]),
            "spawned_pid": int(session.child.pid),
            "valkey_version": (spec.str("common.reference.valkey_version")
                               if engine_name == "valkey"
                               else phases[0]["info_pre"]["fields"].get(
                                   "valkey_version", "9.1.2")),
            "mem_allocator": phases[0]["info_pre"]["fields"].get(
                "mem_allocator") or "jemalloc",
            "loadgen_sha256": _sha_file(loadgen_bin),
            "tools_sha256": {
                "sampler": _sha_file(SAMPLER),
                "control": _sha_file(CONTROL),
                "shim": _sha_file(SHIM),
                "rig": _sha_file(Path(__file__))},
            "dataset": {
                "manifest_path": str(Path(manifest_path).resolve()),
                "manifest_sha256": manifest_sha256,
                "rdb_cache_sha256": rdb_sha256,
                "copy_sha256": rdb_sha256,
                "input_sha256_after": input_after,
                "rdb_bytes": int(Path(cache_rdb).stat().st_size),
                "S_bytes": dataset_bytes,
                "K": int(manifest["key_count"]),
                "N": int(manifest["entries_per_key_n"]),
                "k_hi": int(manifest.get("k_hi", 0)),
                "size_flag": manifest["size_flag"],
                "deviation_pct": float(manifest["deviation_pct"])},
            "rep_dir": str(rep_dir), "rep_dir_fstype": fstype,
            "rep_dir_dev": dev}
        observed = {
            role: {"requested": list(taskset[role]),
                   "observed_per_tid": affinity[role]}
            for role in ("engine", "loadgen", "control", "sampler",
                         "bracket", "rig")}
        pg = {"boot_id_start": boot, "boot_id_end": boot,
              "memavailable_bytes_start": memavailable,
              "ncpu": len(sched),
              "affinity": observed,
              "clk_tck": _clk_tck()}
        void = {"memavailable": mem_void, "bracket": bracket_rows,
                "control": {"csv_path": str(control["csv"]),
                            "sha256": _sha_file(control["csv"]), "rc": 0,
                            **control_rows_out},
                "rep_window": rep_window}
        engine_shas = engine_shas or {}
        engine_shas[engine_name] = _sha_file(engine_binary)
        ctx = _ctx(spec=spec, spec_sha256=spec_sha256,
                   run_plan_sha256=prov["run_plan_sha256"], run_id=run_id,
                   host_class=host_class, taskset=taskset,
                   config_key=config_key, manifest=manifest,
                   manifest_sha256=manifest_sha256, rdb_sha256=rdb_sha256,
                   engine_sha=engine_shas,
                   loadgen_sha=_sha_file(loadgen_bin), shipped=shipped)
        raw_pre = engine.parse_info(
            Path(phases[0]["info_pre"]["path"]).read_text())
        prov["valkey_version"] = (
            spec.str("common.reference.valkey_version")
            if engine_name == "valkey"
            else raw_pre.get("valkey_version", "9.1.2"))
        prov["mem_allocator"] = raw_pre.get("mem_allocator") or "jemalloc"
        if engine_name == "valkey":
            ctx["expected_config"] = None
        rec = _assemble(ident=ident, prov=prov, host=pg, t=t, phases=phases,
                        memory=mem, void=void, exit_class=exit_class,
                        spec=spec, ctx=ctx,
                        driver_start_ns=driver_start_ns)
        target, digest = _write_record(rep_dir, ident["rep_id"], rec)
        return {"record": rec, "ctx": ctx, "path": str(target),
                "sha256": digest}
    finally:
        if poller is not None:
            try:
                poller.close()
            except Exception:
                pass
        if bracket is not None:
            try:
                bracket.kill()
            except Exception:
                pass
        for child in children:
            try:
                if child.alive():
                    child.kill()
            except Exception:
                pass
        try:
            session.abort()
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Dev entry point (the gate CLI is r10)
# ---------------------------------------------------------------------------
def _default_taskset():
    cpus = sorted(os.sched_getaffinity(0))
    if len(cpus) < 4:
        raise RepError("the dev smoke needs at least four CPUs")
    return {"engine": [cpus[0]], "loadgen": [cpus[3]],
            "control": [cpus[1]], "sampler": [cpus[2]],
            "bracket": [cpus[2]], "rig": list(cpus)}


def main(argv=None):
    import adr10_proc as proc
    parser = argparse.ArgumentParser(description="ADR-0010 r9 dev R1 rep")
    parser.add_argument("--spec", required=True)
    parser.add_argument("--spec-sha256", required=True)
    parser.add_argument("--run-plan", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--run-dir", required=True)
    parser.add_argument("--config", required=True,
                        help="<type>/<layout>/<size_mib>/<shape>")
    parser.add_argument("--engine", required=True,
                        choices=["valkey", "ferrokv-default",
                                 "ferrokv-thread"])
    parser.add_argument("--binary", required=True)
    parser.add_argument("--valkey-bin", required=True)
    parser.add_argument("--check-rdb-bin", required=True)
    parser.add_argument("--loadgen", required=True)
    parser.add_argument("--cache-rdb", required=True)
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--rep-dir", required=True)
    parser.add_argument("--purpose", default="smoke",
                        choices=["smoke", "write_free"])
    parser.add_argument("--group-index", type=int, default=0)
    parser.add_argument("--host-class", default="laptop")
    parser.add_argument("--nosave-duration-ns", type=int)
    args = parser.parse_args(argv)
    type_, layout, size, shape = args.config.split("/")
    config = {"type": type_, "layout": layout, "size_mib": int(size),
              "shape": shape}
    supervisor = proc.ProcSupervisor(Path(args.run_dir) / "supervised")
    supervisor.start()
    result = run_rep(
        supervisor, spec_path=args.spec, spec_sha256=args.spec_sha256,
        run_plan_path=args.run_plan, run_id=args.run_id, config=config,
        engine_name=args.engine, group_index=args.group_index,
        purpose=args.purpose, host_class=args.host_class,
        engine_binary=args.binary, valkey_bin=args.valkey_bin,
        check_rdb_bin=args.check_rdb_bin, loadgen_bin=args.loadgen,
        cache_rdb=args.cache_rdb, manifest_path=args.manifest,
        rep_dir=args.rep_dir, taskset=_default_taskset(),
        argv=[str(Path(__file__).name), *sys.argv[1:]],
        nosave_duration_ns=args.nosave_duration_ns)
    print(json.dumps({"path": result["path"], "sha256": result["sha256"],
                      "class": result["record"]["class"]}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
