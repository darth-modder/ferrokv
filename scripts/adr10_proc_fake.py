#!/usr/bin/env python3
"""Test fixtures for adr10_proc (r5).  Never used by the rig.

    adr10_proc_fake.py engine --mode chain|orphan-crash|orphan-hold ...
    adr10_proc_fake.py driver --run-dir D --engine-mode ... --hold ...

`chain`              fork a grandchild that sets its own PDEATHSIG to the
                     engine, so killing the driver kills the whole chain;
`orphan-crash`       fork a grandchild with no PDEATHSIG and crash the engine;
`orphan-hold`        the same grandchild, engine stays alive (SIGINT test).

Each process writes `"<pid> <starttime>"` so a test can verify death by
identity and cannot mistake a reused pid for a survivor.  Standalone under
`-I`: the script puts its own directory on `sys.path` before importing
adr10_proc.
"""
import argparse
import ctypes
import os
import signal
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import adr10_proc  # noqa: E402

PR_SET_PDEATHSIG = 1


def _pdeathsig(sig):
    libc = ctypes.CDLL(None, use_errno=True)
    rc = libc.prctl(ctypes.c_int(PR_SET_PDEATHSIG), ctypes.c_ulong(sig),
                    ctypes.c_ulong(0), ctypes.c_ulong(0), ctypes.c_ulong(0))
    if rc != 0:
        raise OSError(ctypes.get_errno(), "PR_SET_PDEATHSIG")


def _write_identity(path):
    try:
        data = open(f"/proc/{os.getpid()}/stat").read()
        starttime = data[data.rfind(")") + 2:].split()[19]
    except OSError:
        starttime = "0"
    with open(path, "w") as handle:
        handle.write(f"{os.getpid()} {starttime}\n")


def _wait_file(path, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if os.path.exists(path):
            return True
        time.sleep(0.01)
    return False


def run_engine(args):
    pid = os.fork()
    if pid == 0:
        if args.mode == "chain":
            _pdeathsig(signal.SIGKILL)
        _write_identity(args.grandchild_pid)
        time.sleep(args.sleep)
        os._exit(0)
    _write_identity(args.engine_pid)
    if args.mode == "orphan-crash":
        _wait_file(args.grandchild_pid, 5.0)
        time.sleep(args.settle)
        os._exit(3)
    time.sleep(args.sleep)
    os._exit(0)


def run_driver(args):
    supervisor = adr10_proc.ProcSupervisor(args.run_dir).start()
    engine_pid = os.path.join(args.run_dir, "engine.pid")
    grandchild_pid = os.path.join(args.run_dir, "grandchild.pid")
    target = [sys.executable, "-I", os.path.abspath(__file__), "engine",
              "--mode", args.engine_mode,
              "--engine-pid", engine_pid,
              "--grandchild-pid", grandchild_pid,
              "--settle", str(args.settle), "--sleep", str(args.sleep)]
    child = supervisor.spawn("engine", target, cwd=args.run_dir)
    if not (_wait_file(engine_pid, 10.0) and _wait_file(grandchild_pid, 10.0)):
        return 4
    with open(args.ready, "w") as handle:
        handle.write("ready\n")
    if args.hold == "exit-after-engine":
        child.wait(timeout=30)
        return 0
    while True:
        time.sleep(0.5)


def main(argv):
    parser = argparse.ArgumentParser()
    subs = parser.add_subparsers(dest="command", required=True)
    engine = subs.add_parser("engine")
    engine.add_argument("--mode", required=True,
                        choices=("chain", "orphan-crash", "orphan-hold"))
    engine.add_argument("--engine-pid", required=True)
    engine.add_argument("--grandchild-pid", required=True)
    engine.add_argument("--settle", type=float, default=0.2)
    engine.add_argument("--sleep", type=float, default=300.0)
    driver = subs.add_parser("driver")
    driver.add_argument("--run-dir", required=True)
    driver.add_argument("--ready", required=True)
    driver.add_argument("--engine-mode", required=True,
                        choices=("chain", "orphan-crash", "orphan-hold"))
    driver.add_argument("--hold", required=True,
                        choices=("sigkill", "sigint", "exit-after-engine"))
    driver.add_argument("--settle", type=float, default=0.2)
    driver.add_argument("--sleep", type=float, default=300.0)
    args = parser.parse_args(argv)
    if args.command == "engine":
        run_engine(args)
        return 0
    return run_driver(args)


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
