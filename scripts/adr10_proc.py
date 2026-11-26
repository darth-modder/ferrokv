#!/usr/bin/env python3
"""ADR-0010 (c) step 4e-2a r5: process supervision (design §6).

Every engine, loadgen, sampler and control process starts through
`adr10_spawn_shim.py`: it sets `PR_SET_PDEATHSIG` to `SIGKILL`, checks its
parent, applies and verifies CPU affinity, then `execv`s.  The driver is a
`PR_SET_CHILD_SUBREAPER`, so a fork child of a dead engine becomes the
driver's and is cleaned up rather than left to init.

Killing is by identity `(pid, starttime, boot_id)`; starttime is field 22 of
`/proc/<pid>/stat`.  The identity is re-read before every kill, so a reused
pid is reported and never signalled.  The registry (`registry.jsonl`) is
replaced atomically (tmp -> fsync -> rename -> fsync dir).

Linux only.  Windows W1 is a later increment (r17); `WINDOWS_JOB` records the
§6 mechanism it will use.  Recovery only touches registry identities and its
own reparented children: the supplementary scan looks at `cwd` inside the run
dir, or a registered engine `exe` with ppid 1.
"""
import atexit
import contextlib
import json
import logging
import os
import select
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

SHIM = Path(__file__).resolve().parent / "adr10_spawn_shim.py"

PR_SET_PDEATHSIG = 1
PR_SET_CHILD_SUBREAPER = 36
SHIM_HANDSHAKE_TIMEOUT_S = 10.0
KILL_WAIT_TIMEOUT_S = 5.0
POLL_S = 0.01

# §6 names the Windows mechanism; W1 (r17) implements it.  This increment is
# Linux-only and raises rather than pretending otherwise.
WINDOWS_JOB = "JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE (design §6); deferred to W1/r17"

_LOG = logging.getLogger("adr10_proc")


class ProcError(RuntimeError):
    """Base class for every supervision fault."""


class SpawnError(ProcError):
    """The shim refused before exec, or the handshake timed out."""


class BracketSpawnError(ProcError):
    """A process was spawned while a measurement bracket was open (§6)."""


class RecoveryError(ProcError):
    """Gate-mode startup recovery found a process that survived the kill."""

    def __init__(self, survivors):
        self.survivors = survivors
        super().__init__(f"{len(survivors)} process(es) survived recovery: "
                         f"{survivors}")


# ---------------------------------------------------------------------------
# /proc identities
# ---------------------------------------------------------------------------
def boot_id():
    return Path("/proc/sys/kernel/random/boot_id").read_text().strip()


def _proc_stat(pid):
    try:
        data = Path(f"/proc/{int(pid)}/stat").read_text()
    except (FileNotFoundError, ProcessLookupError, OSError):
        return None
    right = data.rfind(")")
    if right < 0:
        return None
    fields = data[right + 2:].split()
    if len(fields) < 20:
        return None
    return {"state": fields[0], "ppid": int(fields[1]),
            "starttime": int(fields[19])}


def state(pid):
    stat = _proc_stat(pid)
    return None if stat is None else stat["state"]


def identity(pid):
    """The killable identity of a live pid, or None if it is gone."""
    stat = _proc_stat(pid)
    if stat is None:
        return None
    return {"pid": int(pid), "starttime": stat["starttime"],
            "boot_id": boot_id()}


def _key(entry):
    return (entry.get("boot_id"), int(entry["pid"]), entry.get("starttime"))


def _same_identity(entry, current):
    return (current is not None
            and entry.get("starttime") is not None
            and current["starttime"] == entry["starttime"]
            and current["boot_id"] == entry.get("boot_id"))


def _children_file(pid):
    task = Path(f"/proc/{int(pid)}/task")
    try:
        tids = [p.name for p in task.iterdir() if p.name.isdigit()]
    except OSError:
        return None
    found = None
    for tid in tids:
        path = task / tid / "children"
        if path.is_file():
            if found is None:
                found = set()
            try:
                found.update(int(tok) for tok in path.read_text().split())
            except OSError:
                continue
    return found


def children_of(pid):
    """Direct children, via task children files with a /proc ppid fallback."""
    kids = _children_file(pid)
    if kids is not None:
        return sorted(kids)
    kids = set()
    try:
        names = os.listdir("/proc")
    except OSError:
        return []
    for name in names:
        if not name.isdigit() or int(name) == int(pid):
            continue
        stat = _proc_stat(int(name))
        if stat is not None and stat["ppid"] == int(pid):
            kids.add(int(name))
    return sorted(kids)


def descendants(pid):
    """Identities of every live descendant, breadth first, cycle safe."""
    out = []
    seen = {int(pid)}
    queue = [int(pid)]
    while queue:
        current = queue.pop(0)
        for kid in children_of(current):
            if kid in seen:
                continue
            seen.add(kid)
            kid_identity = identity(kid)
            if kid_identity is not None:
                out.append(kid_identity)
                queue.append(kid)
    return out


# ---------------------------------------------------------------------------
# prctl / affinity (used by the driver; the shim is standalone)
# ---------------------------------------------------------------------------
def _prctl(option, value):
    import ctypes
    libc = ctypes.CDLL(None, use_errno=True)
    rc = libc.prctl(ctypes.c_int(option), ctypes.c_ulong(value),
                    ctypes.c_ulong(0), ctypes.c_ulong(0), ctypes.c_ulong(0))
    if rc != 0:
        err = ctypes.get_errno()
        raise OSError(err, os.strerror(err))
    return rc


def become_subreaper():
    if not sys.platform.startswith("linux"):
        raise ProcError("PR_SET_CHILD_SUBREAPER is Linux-only; "
                        f"Windows W1 uses {WINDOWS_JOB}")
    _prctl(PR_SET_CHILD_SUBREAPER, 1)


def set_pdeathsig(sig=signal.SIGKILL):
    _prctl(PR_SET_PDEATHSIG, sig)


def set_affinity(cpus):
    cpus = set(cpus)
    os.sched_setaffinity(0, cpus)
    got = set(os.sched_getaffinity(0))
    if got != cpus:
        raise ProcError(f"affinity verify failed: wanted {sorted(cpus)}, "
                        f"read back {sorted(got)}")


# ---------------------------------------------------------------------------
# Registry (atomic, keyed by identity)
# ---------------------------------------------------------------------------
class Registry:
    """The persistent `run/registry.jsonl`, replaced atomically."""

    def __init__(self, path):
        self.path = Path(path)
        self.entries = []

    def load(self):
        self.entries = []
        try:
            text = self.path.read_text()
        except FileNotFoundError:
            return self.entries
        for line in text.splitlines():
            if not line.strip():
                continue
            self.entries.append(json.loads(line))
        return self.entries

    def add(self, entry):
        self.entries.append(dict(entry))
        self.write()
        return entry

    def find(self, entry):
        key = _key(entry)
        for candidate in self.entries:
            if _key(candidate) == key:
                return candidate
        return None

    def mark(self, entry, status):
        found = self.find(entry)
        if found is None:
            return
        found["status"] = status
        self.write()

    def write(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.parent / (self.path.name + ".tmp")
        with open(tmp, "w") as handle:
            for entry in self.entries:
                handle.write(json.dumps(entry, sort_keys=True) + "\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp, self.path)
        fd = os.open(self.path.parent, os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


# ---------------------------------------------------------------------------
# Spawning
# ---------------------------------------------------------------------------
def _assert_main_thread():
    if threading.current_thread() is not threading.main_thread():
        raise ProcError("processes may only be spawned from the main thread")


def _read_handshake(fd, timeout):
    deadline = time.monotonic() + timeout
    chunks = []
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise SpawnError("spawn shim handshake timed out")
        ready, _, _ = select.select([fd], [], [], remaining)
        if not ready:
            raise SpawnError("spawn shim handshake timed out")
        chunk = os.read(fd, 4096)
        if not chunk:
            break
        chunks.append(chunk)
    return b"".join(chunks).decode(errors="replace")


class Child:
    """A spawned process and the registry identity that can kill it."""

    def __init__(self, supervisor, entry, popen, log):
        self.supervisor = supervisor
        self.entry = entry
        self.proc = popen
        self.log = log

    @property
    def pid(self):
        return self.entry["pid"]

    def alive(self):
        return self.proc.poll() is None

    def wait(self, timeout=None):
        rc = self.proc.wait(timeout=timeout)
        self.supervisor.registry.mark(self.entry, "exited")
        return rc

    def kill(self):
        result = self.supervisor.kill_identity(self.entry)
        try:
            self.proc.wait(timeout=KILL_WAIT_TIMEOUT_S)
        except subprocess.TimeoutExpired:
            pass
        if self.log is not None:
            self.log.close()
            self.log = None
        return result


class ProcSupervisor:
    """Owns every process the driver starts and kills them on every exit path."""

    def __init__(self, run_dir, gate_mode=False):
        self.run_dir = Path(run_dir).resolve()
        self.gate_mode = gate_mode
        self.registry = Registry(self.run_dir / "registry.jsonl")
        self.registry.load()
        self._bracket_depth = 0
        self._closed = False

    def start(self):
        become_subreaper()
        self.install_signal_handlers()
        atexit.register(self.kill_all)
        return self

    def install_signal_handlers(self):
        if threading.current_thread() is not threading.main_thread():
            return

        def handler(signum, _frame):
            self.kill_all()
            raise SystemExit(128 + signum)

        for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            signal.signal(sig, handler)

    @contextlib.contextmanager
    def bracket(self):
        """A measurement bracket; spawning inside it is refused (§6)."""
        self._bracket_depth += 1
        try:
            yield self
        finally:
            self._bracket_depth -= 1

    def spawn(self, role, argv, *, cell=None, rep_id=None, affinity=None,
              cwd=None, log_path=None, env=None):
        _assert_main_thread()
        if self._bracket_depth:
            raise BracketSpawnError(
                f"spawn of {role!r} refused: a measurement bracket is open")
        argv = [str(a) for a in argv]
        read_fd, write_fd = os.pipe()
        cmd = [sys.executable, "-I", str(SHIM),
               "--expect-ppid", str(os.getpid()),
               "--status-fd", str(write_fd)]
        if affinity is not None:
            cmd += ["--affinity", ",".join(str(c) for c in sorted(affinity))]
        cmd += ["--"] + argv
        log = None
        out = subprocess.DEVNULL
        if log_path is not None:
            log = open(log_path, "ab")
            out = log
        try:
            popen = subprocess.Popen(
                cmd, cwd=str(cwd) if cwd is not None else None,
                stdin=subprocess.DEVNULL, stdout=out, stderr=out,
                env=env, pass_fds=(write_fd,), start_new_session=True,
                close_fds=True)
        finally:
            os.close(write_fd)
        try:
            message = _read_handshake(read_fd, SHIM_HANDSHAKE_TIMEOUT_S)
        except SpawnError:
            popen.kill()
            popen.wait()
            if log is not None:
                log.close()
            raise
        finally:
            os.close(read_fd)
        if message:
            popen.wait(timeout=KILL_WAIT_TIMEOUT_S)
            if log is not None:
                log.close()
            raise SpawnError(f"spawn of {role!r} refused by shim: "
                             f"{message.strip()}")
        current = identity(popen.pid)
        entry = {"role": role, "pid": popen.pid,
                 "starttime": current["starttime"] if current else None,
                 "boot_id": current["boot_id"] if current else boot_id(),
                 "argv": argv, "cell": cell, "rep_id": rep_id,
                 "spawned_ns": time.monotonic_ns(), "status": "spawned"}
        self.registry.add(entry)
        return Child(self, entry, popen, log)

    # ------------------------------------------------------------------
    # Killing by identity only
    # ------------------------------------------------------------------
    def _kill_one(self, entry):
        current = identity(entry["pid"])
        if current is None:
            return "gone"
        if not _same_identity(entry, current):
            return "reused"
        try:
            os.kill(entry["pid"], signal.SIGKILL)
        except ProcessLookupError:
            return "gone"
        except PermissionError:
            return "denied"
        self._wait_gone(entry["pid"])
        try:
            os.waitpid(entry["pid"], os.WNOHANG)
        except (ChildProcessError, OSError):
            pass
        return "killed"

    @staticmethod
    def _wait_gone(pid, timeout=KILL_WAIT_TIMEOUT_S):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            current = state(pid)
            if current is None or current == "Z":
                return True
            time.sleep(POLL_S)
        return False

    def kill_identity(self, entry):
        """Kill a recorded identity and its live descendants, by identity.

        The parent is checked first: a reused pid must never lead us into
        enumerating (and then killing) the new process's children.
        """
        current = identity(entry["pid"])
        if current is None:
            return {"pid": entry["pid"], "result": "gone", "targets": []}
        if not _same_identity(entry, current):
            return {"pid": entry["pid"], "result": "reused", "targets": []}
        results = []
        for target in reversed(descendants(entry["pid"])):
            results.append(self._kill_one(target))
        results.append(self._kill_one(entry))
        result = "killed" if "killed" in results else results[-1]
        _LOG.info("kill pid=%s result=%s targets=%s",
                  entry["pid"], result, results)
        return {"pid": entry["pid"], "result": result, "targets": results}

    def reap_orphans(self):
        """Kill adopted children that are not in the registry (subreaper)."""
        known = {int(e["pid"]) for e in self.registry.entries}
        results = []
        for pid in children_of(os.getpid()):
            if pid in known:
                continue
            current = identity(pid)
            if current is None:
                continue
            result = self._kill_one(current)
            results.append({"pid": pid, "result": result})
        return results

    def kill_all(self):
        if self._closed:
            return []
        self._closed = True
        results = []
        for entry in list(self.registry.entries):
            if entry.get("status") in ("reaped", "killed", "gone", "reused"):
                continue
            result = self.kill_identity(entry)
            results.append(result)
            self.registry.mark(entry, result["result"])
        results.extend(self.reap_orphans())
        return results

    # ------------------------------------------------------------------
    # Startup recovery
    # ------------------------------------------------------------------
    def _scan_run_dir(self):
        registered = set()
        for entry in self.registry.entries:
            argv = entry.get("argv") or []
            if entry.get("role") == "engine" and argv:
                exe = os.path.realpath(argv[0])
                if exe != os.path.realpath(sys.executable):
                    registered.add(exe)
        root = str(self.run_dir)
        found = {}
        try:
            names = os.listdir("/proc")
        except OSError:
            return []
        for name in names:
            if not name.isdigit() or int(name) == os.getpid():
                continue
            pid = int(name)
            stat = _proc_stat(pid)
            if stat is None or stat["state"] == "Z":
                continue
            try:
                cwd = os.path.realpath(os.readlink(f"/proc/{pid}/cwd"))
            except OSError:
                cwd = None
            if cwd == root or (cwd and cwd.startswith(root + os.sep)):
                found[pid] = "cwd_in_run_dir"
                continue
            if stat["ppid"] == 1:
                try:
                    exe = os.path.realpath(os.readlink(f"/proc/{pid}/exe"))
                except OSError:
                    exe = None
                if exe in registered:
                    found[pid] = "registered_exe_ppid1"
        return [{"pid": pid, "why": why} for pid, why in sorted(found.items())]

    def _survivors(self):
        survivors = []
        for entry in self.registry.entries:
            current = identity(entry["pid"])
            if _same_identity(entry, current):
                survivors.append({"pid": entry["pid"], "why": "registry"})
        survivors.extend(self._scan_run_dir())
        return survivors

    def recover(self, gate_mode=None):
        """Kill matching registry identities and run-dir orphans; report the rest."""
        mode = self.gate_mode if gate_mode is None else gate_mode
        killed, gone, reused = [], [], []
        for entry in list(self.registry.entries):
            result = self.kill_identity(entry)
            item = {"pid": entry["pid"], "result": result["result"]}
            {"killed": killed, "gone": gone}.get(
                result["result"], reused).append(item)
            self.registry.mark(entry, result["result"])
        scanned = []
        for item in self._scan_run_dir():
            current = identity(item["pid"])
            if current is None:
                continue
            result = self._kill_one(current)
            scanned.append({"pid": item["pid"], "why": item["why"],
                            "result": result})
        survivors = self._survivors()
        report = {"killed": killed, "gone": gone, "reused": reused,
                  "scanned": scanned, "survivors": survivors}
        for item in scanned:
            _LOG.info("recover scan pid=%s why=%s result=%s",
                      item["pid"], item["why"], item["result"])
        if survivors:
            _LOG.warning("recover survivors: %s", survivors)
            if mode:
                raise RecoveryError(survivors)
        return report
