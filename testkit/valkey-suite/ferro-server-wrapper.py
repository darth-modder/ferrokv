#!/usr/bin/env python3
"""Stands in for src/valkey-server in a copy of the Valkey tree so tests that call start_server
(for example integration/corrupt-dump.tcl) can run against FerroKV.

Usage (as the test helper calls it): ferro-server-wrapper.py CONFIG_FILE [--name value ...]
The FERRO_BIN environment variable names the FerroKV binary. The wrapper translates the few
config directives FerroKV takes as flags, starts it, prints the " PID: <pid> ... Server initialized" and "Ready to accept" lines
line that support/server.tcl waits for once the port accepts connections, and exits with
FerroKV's status when it stops (a refused RDB load ends the wrapper too). FerroKV's own output
goes to the same stdout, which verify_log_message reads.
"""
import ctypes, os, signal, socket, subprocess, sys, time

TAKEN = {"port", "bind", "dir", "dbfilename", "enable-debug-command", "enable-protected-configs", "loglevel",
         "save", "shutdown-on-sigint", "shutdown-on-sigterm",
         "hash-max-listpack-entries", "hash-max-ziplist-entries",
         "hash-max-listpack-value", "hash-max-ziplist-value"}


def main():
    opts = {}
    argv = sys.argv[1:]
    if argv and not argv[0].startswith("--"):
        for line in open(argv.pop(0)):
            parts = line.strip().split(None, 1)
            if len(parts) == 2 and not line.startswith("#"):
                opts[parts[0]] = parts[1].strip("'\"")
    while argv:
        name = argv.pop(0)
        if name.startswith("--") and argv:
            opts[name[2:]] = argv.pop(0)
    cmd = [os.environ["FERRO_BIN"]]
    for k in TAKEN:
        if k in opts:
            cmd += ["--" + k, opts[k]]
    port = int(opts.get("port", 6379))

    def die_with_parent():
        ctypes.CDLL("libc.so.6").prctl(1, signal.SIGKILL)  # PR_SET_PDEATHSIG

    child = subprocess.Popen(cmd, preexec_fn=die_with_parent, stderr=subprocess.STDOUT)

    def forward(sig, _frame):
        child.send_signal(sig)

    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, forward)
    deadline = time.time() + 60
    while child.poll() is None and time.time() < deadline:
        try:
            socket.create_connection(("127.0.0.1", port), 0.2).close()
            print(f"* PID: {os.getpid()} Server initialized", flush=True)
            print("* Ready to accept connections tcp", flush=True)
            break
        except OSError:
            time.sleep(0.05)
    else:
        # The child exited before accepting (for example a refused RDB load).
        # Print the PID line the harness waits for so it fails the test in
        # seconds instead of waiting out its two-minute startup budget. No
        # "Ready to accept" line: the harness must fail the connection.
        if child.poll() is not None:
            print(f"* PID: {os.getpid()} Server initialized (child exited)", flush=True)
    sys.exit(child.wait())


main()
