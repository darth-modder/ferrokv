# P0-3 results: existing Windows options against the Valkey 9.1.2 suite

Run 11 (GitHub Actions run `38179413499`), raw logs in
`artifacts/p0-3/run-38179413499/`. Analysis produced by
`engine/testkit/ci/analyze-p0-3.py`; machine-readable output in
`artifacts/p0-3b/run-38179413499-analysis.{json,md}`.

Applicable sets: **2,591 tests** E-nodebug, **2,910** E-debug
(`engine/testkit/valkey-suite/valkey-9.1.2/`). The server runs natively on
`windows-2025`; the Tcl suite runs from WSL1 and connects to `127.0.0.1:<port>`.

## Summary

| Target (binary) | Profile | Applicable | Pass | Fail | Missing | Pass % |
|---|---|---:|---:|---:|---:|---:|
| Garnet v2.2.1 (win-x64 ready-to-run) | E-nodebug | 2591 | 176 | 69 | 2346 | 6.8% |
| Memurai Developer 4.1.8 | E-nodebug | 2591 | 1292 | 26 | 1273 | 49.9% |
| valkey-windows 9.1.2 | E-debug | 2910 | 921 | 10 | 1979 | 31.6% |
| valkey-windows 9.1.2 | E-nodebug | 2591 | 919 | 9 | 1663 | 35.5% |

Pass is a **lower bound**: one Tcl exception aborts the rest of a unit (see
Method & caveats), so a large share of the "missing" tests never ran rather
than failed.

## Garnet v2.2.1 (E-nodebug)

Source: `server-source.txt` — `Garnet latest release v2.2.1, asset
win-x64-based-readytorun.zip`. It never died and never timed out the harness
apart from `unit/keyspace`.

**Missing by reason:** aborted by a Tcl exception 2,298; unit timeout 48;
server died 0; never started 0; unclassified 0.

**Fail by cause:** other wrong result 63; missing command 5; persistence 1;
crash 0; timeout 0; DEBUG 0.

**Top failing units:** `unit/geo` (21), `unit/type/incr` (11), `unit/scan`
(6), `unit/introspection` (4), `unit/bitfield` (3), `unit/lazyfree` (3).

**Top missing units:** `unit/scripting` (409), `unit/type/zset` (320),
`unit/type/list` (257), `unit/hashexpire` (211), `unit/type/set` (115),
`unit/functions` (92).

**Timeouts:** `unit/keyspace`.

**Crashes:** none.

**Dominant exception texts (unit aborts):** `ERR unknown command.`
(scripting, functions, stream, stream-cgroups, hashexpire, introspection-2),
`ERR unknown subcommand 'HELP'/'PAUSE'/'TRACKING'/'REPLY'/'RESETSTAT'`,
`ERR Unknown option or number of arguments for CONFIG SET` for
`zset-max-ziplist-entries`, `set-max-intset-entries`,
`list-max-ziplist-size`, `hash-max-ziplist-value`, `repl-ping-replica-period`,
`hz`, `slowlog-max-len`, `latency-monitor-threshold`,
`commandlog-execution-slower-than`, `min-io-threads-avoid-copy-replication`,
`ERR Option 'save' is read-only...`, `ERR ACL Authenticator is disabled`,
`ERR Invalid section tls`, `ERR timeout is not a float or out of range`.

This matches Garnet's published API matrix: streams, functions, `CLIENT
TRACKING`/`PAUSE`/`REPLY`, `CONFIG HELP/RESETSTAT`, `COMMAND HELP/LIST`,
`SCRIPT KILL`, `PFDEBUG`/`PFSELFTEST`, `BGREWRITEAOF` are **not supported**
(<https://microsoft.github.io/garnet/docs/commands/api-compatibility>). The
encodings/error-string/float-format assertions that drive the `geo`, `incr`,
`scan` and `bitfield` failures show Garnet is RESP-shaped but not
Valkey-semantics-compatible.

**Persistence:** Garnet does not fork. Its `BGSAVE`/`SAVE`/`LASTSAVE` are
Tsavorite checkpoints — "fast non-blocking checkpointing"
(<https://microsoft.github.io/garnet/docs/commands/checkpoint>,
<https://github.com/microsoft/garnet#readme>); `BGREWRITEAOF` is not
implemented. `DUMP`/`RESTORE` are listed as supported
(<https://microsoft.github.io/garnet/docs/commands/api-compatibility>). The
suite aborted `unit/other` at `Coverage: HELP commands` before reaching
`SAVE`/`BGSAVE`, so there is **no log evidence** of a checkpoint here; the
only persistence failure recorded is `RESTORE can set an arbitrary expire`
(`unit/dump`, a wrong TTL value). No checkpoint lines appear in
`server.stdout.log`.

## Memurai Developer 4.1.8 (E-nodebug)

> **PRIVATE: Memurai Developer EULA §5 forbids disclosing benchmark results to
> third parties without written approval. Do not publish.** Report only
> black-box behaviour; no reverse engineering. (EULA screening:
> `vault/06 Research/Memurai Developer EULA.md`.)

Source: `server-source.txt` — `Chocolatey memurai-developer.install 4.1.8`;
`server.stdout.log` reports `version=4.1.8, API=7.2.12`.

**Missing by reason:** aborted by a Tcl exception 1,263; unit timeout 10;
server died 0; never started 0; unclassified 0.

**Fail by cause:** other wrong result 24; missing command 2; crash 0;
persistence 0; timeout 0; DEBUG 0.

**Top failing units:** `unit/geo` (7), `unit/querybuf` (2), `unit/expire` (2),
`unit/introspection` (2), `unit/type/stream-cgroups` (2).

**Top missing units:** `unit/scripting` (409), `unit/hashexpire` (211),
`unit/functions` (92), `unit/introspection` (90), `unit/type/string` (73),
`unit/tracking` (58).

**Timeouts:** `unit/pubsub`, `unit/type/list`.

**Crashes:** none — the server stayed alive for the whole run.

**Dominant exception texts:** `ERR Error registering functions: ... Script
attempted to access nonexistent global variable 'server'` (scripting,
functions, pause), `ERR unknown command 'HGETEX'/'msetex'/'hgetdel'/
'COMMANDLOG'`, and `ERR Unknown option or number of arguments for CONFIG SET`
for `primaryuser`, `import-mode`, `rdb-version-check`, `min-io-threads-...`,
`commandlog-execution-slower-than`. These are Valkey-9 additions/configs that
Memurai 4.1.8 (Redis 7.2 API) does not have, so the harness aborts those units
early.

**Persistence: works, via a fork-emulated child process.** `server.stdout.log`
shows the full cycle repeatedly during replication sync:

```
* Starting BGSAVE for SYNC with target: disk
* Background saving started by pid 820
[820] * DB saved on disk
* Background saving terminated with success
```

Memurai's docs state it "provides the same data persistence options as Redis 7
with the AOF and RDB file formats"
(<https://docs.memurai.com/en/check-aof-rdb>) and it ships the full Redis-7
`save`/`appendonly`/`appendfsync`/`auto-aof-rewrite` config surface
(<https://docs.memurai.com/en/config-file>). The `[820]` child pid is a
Windows fork emulation (a re-executed child, not a POSIX fork); it reports
success back to the parent. This is the only one of the three where
background persistence demonstrably works.

## valkey-windows 9.1.2 (E-nodebug and E-debug)

Source: `server-source.txt` — `GitHub release asset Valkey-9.1.2-win64.zip`
(SamuelMarks/valkey-windows, MSVC port). Same upstream tag as the yardstick,
so it is the most Valkey-9-faithful of the three — and the least stable.

### E-nodebug

**Missing by reason:** server died during the unit 995; aborted by a Tcl
exception 542; unit timeout 126; never started 0; unclassified 0.

**Fail by cause:** other wrong result 6; crash 3; missing command 0;
persistence 0; DEBUG 0; timeout 0.

**Top failing units:** `unit/hyperloglog` (4); `unit/functions`, `unit/fuzzer`,
`unit/info-command`, `unit/multi`, `unit/type/hash` (1 each).

**Top missing units:** `unit/scripting` (396), `unit/type/zset` (228),
`unit/hashexpire` (210), `unit/type/list` (194), `unit/type/string` (88),
`unit/type/stream` (64).

**Timeouts:** `unit/dump`, `unit/expire`, `unit/type/string`.

### E-debug

**Missing by reason:** server died during the unit 1,121; aborted by a Tcl
exception 687; unit timeout 171; never started 0; unclassified 0.

**Fail by cause:** other wrong result 7; crash 3; missing command 0;
persistence 0; DEBUG 0; timeout 0.

**Top failing units:** `unit/hyperloglog` (4); `unit/keyspace`,
`unit/commandlog`, `unit/fuzzer`, `unit/latency-monitor`,
`unit/introspection` (1 each).

**Top missing units:** `unit/scripting` (564), `unit/hashexpire` (241),
`unit/type/zset` (232), `unit/type/list` (213), `unit/type/string` (95),
`unit/introspection` (76).

**Timeouts:** `unit/dump`, `unit/expire`, `unit/multi`, `unit/type/string`.

**Crashes (both profiles).** The supervisor restarted the server **13 times**
in each profile and found it dead after **14 units** in each. Crash classes:

| Class | E-nodebug | E-debug |
|---|---:|---:|
| `Guru Meditation: aeApiPoll: epoll_wait, Bad file descriptor` (`ae_epoll.c:132`) | 13 | 13 |
| `crashed by signal: 11` (server, `:M`) | 1 | 1 |
| `crashed by signal: 11` (fork child, `:C`) | 1 | 1 |
| `Child failed reporting info to parent ... Bad file descriptor` | 2 | 8 |

Only **one** server death is a signal-11 crash (`unit/hashexpire`,
`HGETEX EX -> PERSIST`, pid `:M`); the other signal-11 line is a BGSAVE **fork
child** (pid `:C`, matching the `Background saving started by pid 8160/5244`
line immediately before it — attributed to `unit/expire` by the server-log
DEBUG context and to `unit/introspection-2` by the old `crashes.tsv`, because
the child dies asynchronously). Everything else is the `aeApiPoll`
Guru Meditation, typically triggered around client kill/disconnect tests
(`CLIENT KILL`, `QUIT`, pub/sub, scripting). Example rows from the crash table:

| Unit | Test | Class | Log |
|---|---|---|---|
| unit/hashexpire | HGETEX EX -> PERSIST | signal | server.stdout.1.log |
| unit/keyspace | RENAME where source and dest key are the same | guru-meditation | server.stdout.2.log |
| unit/protocol | Handle an empty query in pipeline | guru-meditation | server.stdout.3.log |
| unit/fuzzer | FUZZ stresser with valkey-benchmark | guru-meditation | server.stdout.6.log |
| unit/expire | All TTL ... absolute timestamp in replication stream | signal (fork child) | server.stdout.7.log |
| unit/type/hash | HGETDEL - check for syntax and type errors | guru-meditation | server.stdout.log |

Because a death aborts the current unit, these 14 deaths account for most of
the 995/1,121 "server died" missing tests.

**Persistence: background save is broken; synchronous save works.** The Windows
build has a fork emulation, but the child cannot report back:

```
* Background saving started by pid 1044
# Child failed reporting info to parent, exiting. Bad file descriptor
# Background saving error
...
* Background append only file rewriting started by pid 9152
# Background AOF rewrite terminated with error
...
# SYNC failed. BGSAVE child returned an error
```

(`server.stdout.1.log`, `server.stdout.7.log`.) Consequences:

- `SAVE` (synchronous, no fork) passes: `[ok]: SAVE - make sure there are all
  the types as values` in both profiles.
- `DUMP`/`RESTORE` pass (unit/dump).
- `BGSAVE` **reports** success — `[ok]: BGSAVE (60 ms)` in E-debug — even
  though the server logged `Background saving error` 47 ms later. The harness
  `waitForBgsave` only polls `rdb_bgsave_in_progress`, not
  `rdb_last_bgsave_status`, so the failure is **not** caught. Full-sync
  replication that needs BGSAVE does fail: `# SYNC failed. BGSAVE child
  returned an error`.
- AOF rewrite fails outright: `unit/other` aborts at `Same dataset digest if
  saving/reloading as AOF?` with `ERR Error trying to load the AOF files,
  check server logs.`

This is the fork()/COW gap that upstream Valkey maintainers called out for
Windows (see `vault/06 Research/Valkey on Windows - Upstream and Market.md`).

## Method & caveats

- **WSL1 client.** The suite runs from WSL1 on the Windows runner and talks to
  the native server on `127.0.0.1`. No TLS.
- **Per-unit supervision with restart.** `run-windows-alternative.ps1` pings the
  server before each unit; if it is dead it is restarted and the log rotated
  (`server.stdout.N.log`). `run-suite-wsl.sh` records per-unit exit code,
  abort flag, restart flag, liveness and crash signature, then scores.
- **An exception aborts the rest of a unit**, so the harness's pass count (and
  ours) is a **lower bound**. Most "missing" is abort fallout, not test
  failure. `unit/scripting` alone accounts for 396–564 missing tests per
  profile.
- **Garnet shim (disclosed).** Garnet's setup fails on `r function flush`
  (`ERR unknown command`). The CI clones Valkey 9.1.2 and wraps that one call
  in `catch {}` before running, so Garnet gets a score at all; without it
  Garnet scores **0**. Recorded in `score.txt` and implemented in
  `run-suite-wsl.sh` (`garnet_shim_used`). It touches only the harness, never
  the server.
- **One run, no repetitions.** Flaky tests were not filtered
  (`flaky.txt` is empty); treat small differences as noise.
- **Binary versions** are in each `server-source.txt` (Garnet v2.2.1, Memurai
  Developer 4.1.8 / API 7.2.12, valkey-windows 9.1.2).
- **Classifier fixes** (this task, not yet run in CI): `run-suite-wsl.sh`
  `crash_signature()` now also matches `Guru Meditation`, `ASSERTION FAILED`
  and `Child failed reporting` (most-specific first), so the 13 `aeApiPoll`
  deaths per profile are no longer invisible; the `[exception]` extraction now
  strips ANSI, so the `aborted`/`exception_line` columns are populated instead
  of always empty.
- **Analysis** is offline and stdlib-only:
  `python3 -I engine/testkit/ci/analyze-p0-3.py <run-dir>`.

### Where this run contradicts the brief

- The brief says `unit/scripting` is "entirely missing on every target" and
  "the first test raises a Tcl exception". True for **Garnet** and **Memurai**,
  but **not** for valkey-windows: it passes the first ~14 scripting tests
  before aborting with `ERR value is not an integer or out of range`, so 14
  scripting tests pass (410 applicable nodebug → 14 pass, 396 missing).
- The brief's "about 13 server deaths per profile" is close: 14 units ended
  with a dead server, 13 restarts. The brief's "only 2 have crashed by signal
  11" is right, and one of those two is the `:C` fork child, as stated.
- The brief implies Memurai's `unit/scripting` failure is the missing `server`
  Lua global — confirmed verbatim in the log.

## Closing answer: how good are the existing Windows options?

For a **Valkey-9-compatible** workload, none of them is a drop-in.

- **Memurai** is the most compatible on raw behaviour (~50% of the nodebug
  set) and is the only one with working background persistence, but it is
  **Redis 7.2-API**, proprietary, the free Developer edition is barred from
  production, and EULA §5 forbids publishing results. It cannot serve as an
  open Valkey-9 target.
- **valkey-windows** is the closest to Valkey 9 (same upstream tag) and clears
  ~35% nodebug / ~32% debug, but a broken Windows fork emulation causes ~14
  server deaths per profile, broken `BGSAVE`/AOF-rewrite/full-sync, and
  timeouts. It is a single-maintainer community port, not a supported product.
- **Garnet** clears only 6.8%: it is a high-performance cache, not a
  Valkey-compatible store — no streams, no functions, divergent configs,
  encodings, error strings and float formatting.

The gap this project targets — an **open, native, Valkey-9-compatible server
on Windows** — is real and currently unfilled by any of the three.
