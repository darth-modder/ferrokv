#!/usr/bin/env python3
"""ADR-0010 (c) step 4e-2a r5: process supervision (design §6).

Every process starts through `adr10_spawn_shim.py`: it sets
`PR_SET_PDEATHSIG`, checks its parent, calls `setsid` (the process is a session
leader and its descendants share the session id), applies and verifies CPU
affinity, waits for the parent's go byte after the parent registered the
identity, then `execv`s.  The driver is a `PR_SET_CHILD_SUBREAPER`.

HARD RULE: never touch a process the rig did not spawn.  `kill_identity` only
signals a registry identity (freeze with SIGSTOP, re-check `(pid, starttime,
boot_id)`, then kill) and session-provenance members: a process whose session
id equals a registered sid, on the same boot, whose starttime is not before
the registered starttime.  `reap_orphans` only `waitpid`s zombies.  Recovery
kills those same proven identities and reports the rest; there is no cwd or
exe scan.

Linux only.  Windows W1 is a later increment (r17); `WINDOWS_JOB` records the
§6 mechanism it will use.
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
READY_BYTE = b"R"
GO_BYTE = b"G"

# §6 names the Windows mechanism; W1 (r17) implements it.  This increment is
# Linux-only and raises rather than pretending otherwise.
WINDOWS_JOB = "JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE (design §6); deferred to W1/r17"

_LOG = logging.getLogger("adr10_proc")


class ProcError(RuntimeError):
    """Base class for every supervision fault."""


class SpawnError(ProcError):
    """The shim refused before exec, or the handshake timed out/was empty."""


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
            "sid": int(fields[3]), "starttime": int(fields[19])}


def identity(pid):
    """The killable identity of a live pid, or None if it is gone."""
    stat = _proc_stat(pid)
    if stat is None:
        return None
    return {"pid": int(pid), "starttime": stat["starttime"],
            "sid": stat["sid"], "boot_id": boot_id()}


def _same_identity(entry, current):
    return (current is not None
            and entry.get("starttime") is not None
            and current["starttime"] == entry["starttime"]
            and current["boot_id"] == entry.get("boot_id"))


def _sid_of(entry):
    sid = entry.get("sid")
    return int(entry["pid"]) if sid is None else int(sid)


def _all_procs():
    """(pid, stat) for every live /proc entry, once per call."""
    out = []
    try:
        names = os.listdir("/proc")
    except OSError:
        return out
    for name in names:
        if not name.isdigit():
            continue
        stat = _proc_stat(int(name))
        if stat is not None:
            out.append((int(name), stat))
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
        key = (entry.get("boot_id"), int(entry["pid"]),
               entry.get("starttime"))
        for candidate in self.entries:
            if (candidate.get("boot_id"), int(candidate["pid"]),
                    candidate.get("starttime")) == key:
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


def _read_ready(fd, timeout):
    ready, _, _ = select.select([fd], [], [], timeout)
    if not ready:
        raise SpawnError("spawn shim handshake timed out")
    return os.read(fd, 1)


def _read_message(fd, timeout):
    """Read until EOF, which is what a successful exec does to the fd."""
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

    def signal(self, sig):
        """Send `sig` only after re-checking the registered identity.

        This is the graceful-stop primitive: it never signals a pid that has
        been reused or whose boot_id/starttime no longer matches the registry.
        """
        return self.supervisor.signal_identity(self.entry, sig)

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
        status_r, status_w = os.pipe()
        go_r, go_w = os.pipe()
        cmd = [sys.executable, "-I", str(SHIM),
               "--expect-ppid", str(os.getpid()),
               "--status-fd", str(status_w),
               "--go-fd", str(go_r)]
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
                env=env, pass_fds=(status_w, go_r), close_fds=True)
        except BaseException:
            for fd in (status_r, status_w, go_r, go_w):
                os.close(fd)
            if log is not None:
                log.close()
            raise
        os.close(status_w)
        os.close(go_r)
        entry = None
        try:
            ready = _read_ready(status_r, SHIM_HANDSHAKE_TIMEOUT_S)
            message = ""
            if ready != READY_BYTE:
                tail = _read_message(status_r, SHIM_HANDSHAKE_TIMEOUT_S)
                message = (ready + tail.encode(errors="replace")).decode(
                    errors="replace").strip()
                raise SpawnError(message or "empty or invalid handshake")
            current = identity(popen.pid)
            if current is None:
                raise SpawnError("process vanished before registration")
            entry = {"role": role, "pid": popen.pid,
                     "starttime": current["starttime"], "sid": current["sid"],
                     "boot_id": current["boot_id"], "argv": argv,
                     "cell": cell, "rep_id": rep_id,
                     "spawned_ns": time.monotonic_ns(), "status": "spawned"}
            self.registry.add(entry)
            os.write(go_w, GO_BYTE)
            os.close(go_w)
            go_w = None
            message = _read_message(status_r, SHIM_HANDSHAKE_TIMEOUT_S)
            if message:
                raise SpawnError(f"refused by shim: {message.strip()}")
        except (SpawnError, OSError) as exc:
            if entry is not None:
                self.registry.mark(entry, "exited")
            try:
                popen.kill()
                popen.wait(timeout=KILL_WAIT_TIMEOUT_S)
            except (ProcessLookupError, subprocess.TimeoutExpired):
                pass
            if log is not None:
                log.close()
            raise SpawnError(f"spawn of {role!r}: {exc}") from exc
        finally:
            os.close(status_r)
            if go_w is not None:
                os.close(go_w)
        return Child(self, entry, popen, log)

    # ------------------------------------------------------------------
    # Killing by identity and session provenance only
    # ------------------------------------------------------------------
    def _session_candidates(self, entry, boot):
        """Live-or-zombie processes provably of a registered session."""
        if entry.get("boot_id") != boot:
            return []
        registered = entry.get("starttime")
        if registered is None:
            return []
        sid = _sid_of(entry)
        found = []
        for pid, stat in _all_procs():
            if stat["sid"] != sid:
                continue
            if registered <= stat["starttime"]:
                found.append({"pid": pid, "starttime": stat["starttime"],
                              "sid": sid, "state": stat["state"]})
        return found

    @staticmethod
    def _wait_gone(pid, timeout=KILL_WAIT_TIMEOUT_S):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            stat = _proc_stat(pid)
            if stat is None or stat["state"] == "Z":
                return True
            time.sleep(POLL_S)
        return False

    def _kill_target(self, target):
        """Re-check a session candidate, then SIGKILL it."""
        stat = _proc_stat(target["pid"])
        if stat is None:
            return "gone"
        if stat["state"] == "Z":
            try:
                os.waitpid(target["pid"], os.WNOHANG)
            except OSError:
                pass
            return "gone"
        if (stat["starttime"] != target["starttime"]
                or stat["sid"] != target["sid"]):
            return "reused"
        try:
            os.kill(target["pid"], signal.SIGKILL)
        except ProcessLookupError:
            return "gone"
        except PermissionError:
            return "denied"
        self._wait_gone(target["pid"])
        try:
            os.waitpid(target["pid"], os.WNOHANG)
        except (ChildProcessError, OSError):
            pass
        return "killed"

    def signal_identity(self, entry, sig):
        """Send `sig` to a registered identity, or report why it was refused.

        Identity is `(pid, starttime, boot_id)` (plus a `sid` check when the
        registry recorded one).  A vanished or reused pid is never signalled.
        """
        stat = _proc_stat(entry["pid"])
        if stat is None or stat["state"] == "Z":
            return {"pid": entry["pid"], "result": "gone", "signal": int(sig)}
        current = {"starttime": stat["starttime"], "boot_id": boot_id()}
        if not _same_identity(entry, current):
            return {"pid": entry["pid"], "result": "reused",
                    "signal": int(sig)}
        if entry.get("sid") is not None and stat["sid"] != int(entry["sid"]):
            return {"pid": entry["pid"], "result": "reused",
                    "signal": int(sig)}
        try:
            os.kill(entry["pid"], sig)
        except ProcessLookupError:
            return {"pid": entry["pid"], "result": "gone", "signal": int(sig)}
        except PermissionError:
            return {"pid": entry["pid"], "result": "denied",
                    "signal": int(sig)}
        return {"pid": entry["pid"], "result": "signalled",
                "signal": int(sig)}

    def kill_identity(self, entry):
        """Kill a registry identity and its session-provenance descendants.

        The target is frozen with SIGSTOP after the identity check; identity
        is re-checked before anything is killed.  A failed re-check sends
        SIGCONT and returns `reused` without signalling anything else.
        """
        boot = boot_id()
        stat = _proc_stat(entry["pid"])
        if stat is None or stat["state"] == "Z":
            parent_state = "gone"
        elif not _same_identity(
                entry, {"starttime": stat["starttime"], "boot_id": boot}):
            parent_state = "reused"
        else:
            parent_state = "live"
        if parent_state == "reused":
            return {"pid": entry["pid"], "result": "reused", "targets": []}
        if parent_state == "live":
            try:
                os.kill(entry["pid"], signal.SIGSTOP)
            except ProcessLookupError:
                parent_state = "gone"
            except PermissionError:
                return {"pid": entry["pid"], "result": "denied",
                        "targets": []}
        if parent_state == "live":
            recheck = _proc_stat(entry["pid"])
            if recheck is None or recheck["state"] == "Z":
                parent_state = "gone"
            elif recheck["starttime"] != entry.get("starttime"):
                try:
                    os.kill(entry["pid"], signal.SIGCONT)
                except OSError:
                    pass
                return {"pid": entry["pid"], "result": "reused",
                        "targets": []}
        targets = self._session_candidates(entry, boot)
        results = [{"pid": target["pid"], "result": self._kill_target(target)}
                   for target in targets]
        killed = [item["pid"] for item in results
                  if item["result"] == "killed"]
        if killed:
            result = "killed"
        elif any(item["result"] == "denied" for item in results):
            result = "denied"
        else:
            result = "gone"
        _LOG.info("kill pid=%s result=%s targets=%s",
                  entry["pid"], result, results)
        return {"pid": entry["pid"], "result": result,
                "killed_pids": killed, "targets": results}

    def reap_orphans(self):
        """Reap adopted zombie children; this never signals anything."""
        known = {int(e["pid"]) for e in self.registry.entries}
        mine = os.getpid()
        results = []
        for pid, stat in _all_procs():
            if pid in known or stat["ppid"] != mine or stat["state"] != "Z":
                continue
            try:
                got, _status = os.waitpid(pid, os.WNOHANG)
            except (ChildProcessError, OSError):
                continue
            if got == pid:
                results.append({"pid": pid, "result": "reaped"})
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
    def _survivors(self):
        boot = boot_id()
        found = {}
        for entry in self.registry.entries:
            stat = _proc_stat(entry["pid"])
            if stat is not None and stat["state"] != "Z":
                current = {"pid": int(entry["pid"]),
                           "starttime": stat["starttime"], "boot_id": boot}
                if _same_identity(entry, current):
                    found[entry["pid"]] = {"pid": entry["pid"],
                                           "why": "registry"}
            for target in self._session_candidates(entry, boot):
                if target["state"] == "Z":
                    continue
                stat = _proc_stat(target["pid"])
                if stat is not None and stat["state"] != "Z":
                    found[target["pid"]] = {"pid": target["pid"],
                                            "why": "session"}
        return [found[pid] for pid in sorted(found)]

    def recover(self, gate_mode=None):
        """Kill registry identities and session-provenance members.

        Anything that cannot be proven is reported, never signalled.
        """
        mode = self.gate_mode if gate_mode is None else gate_mode
        killed, gone, reused, scanned = [], [], [], []
        for entry in list(self.registry.entries):
            result = self.kill_identity(entry)
            item = {"pid": entry["pid"], "result": result["result"]}
            if result["result"] == "killed":
                killed.append(item)
            elif result["result"] == "reused":
                reused.append(item)
            else:
                gone.append(item)
            for target in result["targets"]:
                if target["pid"] != entry["pid"]:
                    scanned.append({"pid": target["pid"],
                                    "why": "session",
                                    "result": target["result"]})
            self.registry.mark(entry, result["result"])
        survivors = self._survivors()
        report = {"killed": killed, "gone": gone, "reused": reused,
                  "scanned": scanned, "survivors": survivors}
        for item in scanned:
            _LOG.info("recover session pid=%s result=%s",
                      item["pid"], item["result"])
        if survivors:
            _LOG.warning("recover survivors: %s", survivors)
            if mode:
                raise RecoveryError(survivors)
        return report
