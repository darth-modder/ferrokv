# Crash-durability harness (design §4)

Measures whether acknowledged writes survive `kill -9` under `appendfsync always`.

- `aofshim.c`: an LD_PRELOAD shim. It buffers writes to the AOF INCR file inside the process and commits them only on fdatasync or fsync, so `kill -9` loses everything that wasn't synced. It adds 2–20 ms of uniform fsync latency, and flags writev or pwrite onto the INCR file, which makes the trial invalid. Build: `cc -shared -fPIC -O2 -o aofshim.so aofshim.c -ldl`.
- `campaign.py <config> <port> <trials>`: the driver.
  - Uses 16 pipelined connections.
  - An ack counts only once the full reply has been read, and values are compared.
  - After kill and restart, it waits for PING to return PONG before verifying. A `-LOADING` reply is a harness error, never a loss.
  - Configs:
    - `ferro-always`;
    - `valkey-always`, the positive control;
    - `ferro-nobarrier`, a negative control (build the server with `--features negctl`);
    - `valkey-everysec`, a negative control.
- `selftest.py <port>`: self-tests A–D, including that a key truly missing from the AOF is still reported lost.

**Acceptance:**
- Both negative controls lose data in at least 95% of trials.
- Both `*-always` configs lose nothing.
- If a negative control shows loss in under 50% of trials, the harness isn't sensitive enough and its positive results are void.

**Last result** (2026-10-15, 100 trials each, FerroKV at ad30b31):

| Config | Trials with loss |
|---|---|
| ferro-always | 0/100 |
| valkey-always | 0/100 |
| ferro-nobarrier | 100/100 (median 3,984 lost) |
| valkey-everysec | 100/100 (median 42,280 lost) |

**History:** an earlier version counted `-LOADING` replies as lost keys. That verification race caused a false failure of the positive control.

`campaign.py` contains absolute paths and ports from the original artefact layout (`artifacts/p0-6a/crash2/`). Adjust them when running it elsewhere.
