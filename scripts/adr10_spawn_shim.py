#!/usr/bin/env python3
"""ADR-0010 (c) step 4e-2a r5: the spawn shim (design §6).

The driver starts every process as

    python3 -I adr10_spawn_shim.py --expect-ppid P --status-fd N \
        [--affinity 0,1] -- target argv...

The shim runs pre-exec in this order (design §6.1-4):
  1. prctl(PR_SET_PDEATHSIG, SIGKILL), ctypes `c_ulong` args, rc checked;
  2. `getppid() == P`, else exit 97;
  3. `sched_setaffinity` then `sched_getaffinity` read-back, else exit 98;
  4. `execv` the target.

The status fd is CLOEXEC.  On success nothing is written and the exec closes
it, so the parent's read returns EOF immediately.  On a pre-exec refusal the
shim writes one line and exits 96/97/98/99, so the parent can raise instead of
mistaking a dead child for a running engine.

Standalone by design: `python3 -I` does not put this directory on `sys.path`,
so the shim imports nothing from `adr10_proc`.
"""
import argparse
import ctypes
import os
import signal
import sys

PR_SET_PDEATHSIG = 1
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
    parser.add_argument("--affinity")
    parser.add_argument("target", nargs=argparse.REMAINDER)
    args = parser.parse_args(argv)
    target = list(args.target)
    while target and target[0] == "--":
        target.pop(0)
    status_fd = args.status_fd

    def fail(code, message):
        try:
            os.write(status_fd, (message + "\n").encode())
        except OSError:
            pass
        os._exit(code)

    try:
        os.set_inheritable(status_fd, False)
    except OSError as exc:
        fail(EXIT_PDEATHSIG, f"status fd: {exc}")

    err = _prctl_pdeathsig(signal.SIGKILL)
    if err:
        fail(EXIT_PDEATHSIG, f"PR_SET_PDEATHSIG: {os.strerror(err)}")

    actual_ppid = os.getppid()
    if actual_ppid != args.expect_ppid:
        fail(EXIT_PPID,
             f"parent {actual_ppid} != expected {args.expect_ppid}")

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

    if not target:
        fail(EXIT_EXEC, "no target argv")
    try:
        os.execv(target[0], target)
    except OSError as exc:
        fail(EXIT_EXEC, f"execv {target[0]}: {exc}")


if __name__ == "__main__":
    main(sys.argv[1:])
