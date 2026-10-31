#!/usr/bin/env bash
# Step-0 driver: starts a server, captures INFO before/after (and MONITOR on
# Valkey), runs one smoke binary, saves everything under artifacts/adr-0011/step0/.
# Usage: run-smoke.sh <valkey|ferro> <80|90> <port> <outdir> <server-bin>
set -euo pipefail
KIND="$1"; PKG="$2"; PORT="$3"; OUT="$4"; BIN="$5"; CLI="${6:-$BIN}"
mkdir -p "$OUT"
HOST="127.0.0.1:$PORT"

info() {
  if [ "$KIND" = valkey ]; then
    "$CLI" -p "$PORT" info commandstats >"$OUT/info-commandstats-before.txt" 2>&1 || true
    "$CLI" -p "$PORT" info errorstats >"$OUT/info-errorstats-before.txt" 2>&1 || true
  else
    python3 - "$PORT" "$OUT/info-commandstats-before.txt" "$OUT/info-errorstats-before.txt" <<'EOF' || true
import socket,sys
port,cf,ef = int(sys.argv[1]), sys.argv[2], sys.argv[3]
def cmd(*a):
    s = socket.create_connection(("127.0.0.1", port), timeout=5)
    s.sendall(f"*{len(a)}\r\n".encode() + b"".join(f"${len(x)}\r\n{x}\r\n".encode() for x in a))
    f = s.makefile("rb"); out = b""
    while True:
        d = f.readline()
        if not d: break
        out += d
        if d.startswith(b"$"):
            n = int(d[1:])
            if n >= 0: out += f.read(n + 2)
            break
        elif d.startswith(b"*"):
            break
        else: break
    s.close(); return out
open(cf,"wb").write(cmd("INFO","commandstats"))
open(ef,"wb").write(cmd("INFO","errorstats"))
EOF
  fi
}

if [ "$KIND" = valkey ]; then
  "$BIN" --port "$PORT" --daemonize yes --save '' --appendonly no --logfile "$OUT/valkey.log"
  for i in $(seq 1 50); do
    "$CLI" -p "$PORT" ping >/dev/null 2>&1 && break
    sleep 0.2
  done
  # MONITOR capture in background.
  python3 -u - "$PORT" "$OUT/monitor.txt" <<'EOF' &
import socket,sys
port, path = int(sys.argv[1]), sys.argv[2]
s = socket.create_connection(("127.0.0.1", port), timeout=5)
s.sendall(b"*1\r\n$7\r\nMONITOR\r\n")
f = s.makefile("rb")
with open(path,"ab",buffering=0) as o:
    o.write(f.readline())
    while True:
        try: o.write(f.readline())
        except Exception: break
EOF
  MONPID=$!
  sleep 0.3
else
  RUNDIR="$OUT/ferro-run"; mkdir -p "$RUNDIR"
  "$BIN" --port "$PORT" --dir "$RUNDIR" >"$OUT/ferro.log" 2>&1 &
  SERVPID=$!
  for i in $(seq 1 100); do
    (echo -e '*1\r\n$4\r\nPING\r\n' | python3 -c "import socket,sys;s=socket.create_connection(('127.0.0.1',$PORT),timeout=2);s.sendall(sys.stdin.buffer.read());print(s.recv(100))" >/dev/null 2>&1) && break
    sleep 0.3
  done
fi

info
PROJ="smoke$PKG/smoke$PKG"
set +e
DOTNET_ROLL_FORWARD=LatestMajor systemd-run --user --scope -q -p MemoryMax=2500M -p MemorySwapMax=512M \
  env DOTNET_ROLL_FORWARD=LatestMajor dotnet run --project "testkit/dotnet-smoke/$PROJ.csproj" -- --redis "$HOST" --out "$OUT/result-$PKG.json" 2>&1 | tee "$OUT/run-$PKG.log"
echo "exit=${PIPESTATUS[0]}" > "$OUT/exit-$PKG.txt"
set -e

if [ "$KIND" = valkey ]; then
  "$CLI" -p "$PORT" info commandstats >"$OUT/info-commandstats-after.txt" 2>&1 || true
  "$CLI" -p "$PORT" info errorstats >"$OUT/info-errorstats-after.txt" 2>&1 || true
  kill "$MONPID" 2>/dev/null || true
  wait "$MONPID" 2>/dev/null || true
  "$CLI" -p "$PORT" shutdown nosave >/dev/null 2>&1 || true
  sleep 0.5
else
  python3 - "$PORT" "$OUT/info-commandstats-after.txt" "$OUT/info-errorstats-after.txt" <<'EOF' || true
import socket,sys
port,cf,ef = int(sys.argv[1]), sys.argv[2], sys.argv[3]
def cmd(*a):
    s = socket.create_connection(("127.0.0.1", port), timeout=5)
    s.sendall(f"*{len(a)}\r\n".encode() + b"".join(f"${len(x)}\r\n{x}\r\n".encode() for x in a))
    f = s.makefile("rb"); out = b""
    while True:
        d = f.readline()
        if not d: break
        out += d
        if d.startswith(b"$"):
            n = int(d[1:])
            if n >= 0: out += f.read(n + 2)
            break
        elif d.startswith(b"*"):
            break
        else: break
    s.close(); return out
open(cf,"wb").write(cmd("INFO","commandstats"))
open(ef,"wb").write(cmd("INFO","errorstats"))
EOF
  kill "$SERVPID" 2>/dev/null || true
  wait "$SERVPID" 2>/dev/null || true
fi
echo "done $KIND $PKG"
