#!/usr/bin/env python3
"""ADR-0010 (c) step 4e-2a r5: the spawn shim (design §6).

    python3 -I adr10_spawn_shim.py --expect-ppid P --status-fd N --go-fd M \
        [--affinity 0,1] -- target argv...

Pre-exec order: prctl(PR_SET_PDEATHSIG, SIGKILL) with `c_ulong` args and rc
checked; `getppid() == P`; `os.setsid()` (session provenance for descendants);
`sched_setaffinity` plus read-back; one positive ready byte; one go byte from
the parent (which has registered the identity); `execv`.

Both fds are CLOEXEC, so a successful exec closes them and the parent reads
EOF.  A pre-exec refusal writes one line and exits 94/95/96/97/98/99, so an
empty handshake is never mistaken for success.

Standalone by design: `python3 -I` does not put this directory on `sys.path`,
so the shim imports nothing from `adr10_proc`.
"""
import argparse
import ctypes
import os
import signal
import sys

PR_SET_PDEATHSIG = 1
EXIT_GO = 94
EXIT_SESSION = 95
EXIT_PDEATHSIG = 96
EXIT_PPID = 97
EXIT_AFFINITY = 98
EXIT_EXEC = 99


def _prctl_pdeathsig(sig):
    libc = ctypes.CDLL(None, use_errno=True)
    rc = libc.prctl(ctypes.c_int(PR_SET_PDEATHSIG), ctypes.c_ulong(sig),
                    ctypes.c_ulong(0), ctypes.c_ulong(0), ctypes.c_ulong(0))
    if rc != 0:
        return ctypes.get_errno()
    return 0


def _parse_affinity(text):
    cpus = set()
    for token in text.split(","):
        token = token.strip()
        if not token:
            raise ValueError("empty affinity entry")
        cpus.add(int(token))
    if not cpus:
        raise ValueError("empty affinity mask")
    return cpus


def main(argv):
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--expect-ppid", type=int, required=True)
    parser.add_argument("--status-fd", type=int, required=True)
    parser.add_argument("--go-fd", type=int, required=True)
    parser.add_argument("--affinity")
    parser.add_argument("target", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    target = list(args.target)
    while target and target[0] == "--":
        target.pop(0)
    status_fd = args.status_fd
    go_fd = args.go_fd

    def fail(code, message):
        try:
            os.write(status_fd, (message + "\n").encode())
        except OSError:
            pass
        os._exit(code)

    try:
        os.set_inheritable(status_fd, False)
        os.set_inheritable(go_fd, False)
    except OSError as exc:
        fail(EXIT_PDEATHSIG, f"status fds: {exc}")

    err = _prctl_pdeathsig(signal.SIGKILL)
    if err:
        fail(EXIT_PDEATHSIG, f"PR_SET_PDEATHSIG: {os.strerror(err)}")

    actual_ppid = os.getppid()
    if actual_ppid != args.expect_ppid:
        fail(EXIT_PPID,
             f"parent {actual_ppid} != expected {args.expect_ppid}")

    try:
        os.setsid()
    except OSError as exc:
        fail(EXIT_SESSION, f"setsid: {exc}")

    if args.affinity is not None:
        try:
            cpus = _parse_affinity(args.affinity)
        except ValueError as exc:
            fail(EXIT_AFFINITY, f"affinity parse: {exc}")
        try:
            os.sched_setaffinity(0, cpus)
        except OSError as exc:
            fail(EXIT_AFFINITY, f"sched_setaffinity: {exc}")
        got = set(os.sched_getaffinity(0))
        if got != cpus:
            fail(EXIT_AFFINITY,
                 f"affinity read-back {sorted(got)} != {sorted(cpus)}")

    try:
        os.write(status_fd, b"R")
    except OSError as exc:
        fail(EXIT_GO, f"ready: {exc}")
    try:
        go = os.read(go_fd, 1)
    except OSError as exc:
        fail(EXIT_GO, f"go read: {exc}")
    if go != b"G":
        fail(EXIT_GO, "parent did not send go before exec")

    if not target:
        fail(EXIT_EXEC, "no target argv")
    try:
        os.execv(target[0], target)
    except OSError as exc:
        fail(EXIT_EXEC, f"execv {target[0]}: {exc}")


if __name__ == "__main__":
    main(sys.argv[1:])
