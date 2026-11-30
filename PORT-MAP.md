# FerroKV Port Map

This map records, per Valkey 9.1.2 source file, what FerroKV ports, adapts or
redesigns, where the Rust lives, and whether the required citation is present.
It is decided **before** a porting brief, per
`vault/03 Decisions/ADR-0005 Port the semantics, own the engine.md`.

**Citation convention (ADR-0005):** every ported Rust `fn` starts with

```
// port of valkey-9.1.2 <file>.c:<function>
```

citing the function, never line numbers. `scripts/check-citations.py` verifies
that every command handler has a citation and that the cited symbol exists in
`reference/valkey-9.1.2/src`.

**Status key:** `port` = translated closely from Valkey; `adapt` = ported with a
deliberate structural change; `redesign` = Rust-native, Valkey is a behavioural
reference only.

**"Currently cited?"** — `yes` = the formal `// port of valkey-9.1.2 …`
citation exists; `partly` = an informal reference to the file/function exists
but not in the required form; `no` = no reference. (Baseline: no formal
citations exist yet, so no row is `yes`.)

## P0 — server, commands, expiry, AOF/RDB, codecs

| Valkey file | Functions in scope | Status | Our Rust module | Currently cited? |
|---|---|---|---|---|
| `t_string.c` | `setCommand`, `getCommand`, `getsetCommand`, `mgetCommand`, `msetGenericCommand`, `msetnxCommand`, `setnxCommand`, `setexCommand`, `psetexCommand`, `appendCommand`, `strlenCommand`, `getrangeCommand`, `setrangeCommand`, `incrDecrCommand`, `incrbyfloatCommand`, `getdelCommand`, `getexCommand`, `delifeqCommand`, `lcsCommand`, `msetexCommand` | port | `crates/server/src/commands.rs` | no |
| `db.c` | `lookupKeyRead`/`lookupKeyWrite`, `dbAdd`, `dbDelete`, `setKey`, `genericDelete`, `emptyDb`, `moveCommand`, `copyCommand`, `renameGenericCommand`, `selectCommand`, `swapdbCommand`, `dbsizeCommand`, `flushdb`/`flushallCommand`, `scanCommand`, `randomkeyCommand`, `keysCommand`, `existsCommand`, `typeCommand` | port | `crates/server/src/commands.rs`, `crates/keyspace/src/lib.rs` | no |
| `expire.c` | `expireGenericCommand`, `expire`/`pexpire`/`expireat`/`pexpireatCommand`, `ttl`/`pttlCommand`, `expiretime`/`pexpiretimeCommand`, `persistCommand`, `getExpire`, `setExpire`, `removeExpire`, `keyIsExpired`, `activeExpireCycle` | port | `crates/server/src/commands.rs`, `crates/server/src/expiry.rs`, `crates/keyspace/src/lib.rs` | no |
| `server.c` + `expire.c` (INFO keyspace) | `genValkeyInfoString` keyspace section (`server.c:6735-6751`: `kvstoreSize(db->keys)`, `kvstoreSize(db->expires)`, `kvstoreSize(db->keys_with_volatile_items)`, `db->expiry[KEYS].avg_ttl`) and the `avg_ttl` estimate the active-expire sampler maintains (`expire.c:52-53` factor table, `expire.c:270-396` sample/blend). INFO is O(1) in the key count; `avg_ttl` is read from `Db::avg_ttl`, updated only by the KEYS job. | port (INFO read) + port (sampler) | `crates/server/src/info.rs`, `crates/server/src/commands.rs`, `crates/keyspace/src/lib.rs` | yes (code comments in `info_keyspace`, `expire_cycle`, `Db::observe_avg_ttl`) |
| `object.c` | `tryObjectEncoding`, `getObjectLength`, `objectCommand`, `objectComputeSize`, `memoryCommand`, `getSharedObject` | port | `crates/server/src/commands.rs` | no |
| `util.c` | `string2ll`, `string2ull`, `string2ld`, `ll2string`, `ull2string`, `d2string`, `ld2string`, `stringmatchlen` | port | `crates/server/src/main.rs`, `crates/resp/src/lib.rs` | no |
| `networking.c` | inline/multibulk parsing rules, `processInlineBuffer`, `processMultibulkBuffer`, `addReply*`, client input/output buffer limits, `CLIENT`, `AE_BARRIER`/client flags | port rules + redesign loop | `crates/resp/src/lib.rs`, `crates/server/src/network.rs`, `crates/server/src/commands.rs` | partly |
| `server.c` | `serverCron`, `databasesCron`, `beforeSleep`, `processCommand`, `call`, `initServer` (cron/beforeSleep pieces); `setupSignalHandlers`, `sigShutdownHandler`, `prepareForShutdown`, `finishShutdown` | port pieces + redesign loop | `crates/server/src/network.rs`, `crates/server/src/commands.rs`, `crates/platform/src/signals.rs` | partly |
| `aof.c` | `feedAppendOnlyFile`, `flushAppendOnlyFile`, `loadAppendOnlyFiles`, `rewriteAppendOnlyFile`, propagated forms | adapt (port forms, redesign background rewrite/fsync) | `crates/server/src/commands.rs`, `crates/server/src/propagation.rs` | no |
| `rdb.c` | string `DUMP`/`RESTORE` encodings, `rdbSaveLen`/`rdbLoadLen`, integer/LZF encodings, CRC64 trailer, `verifyDumpPayload`; P0-6c: `rdbSaveRawString`, `rdbSaveAuxField`, `rdbSaveKeyValuePair`, `rdbSaveRio`, `bgsaveCommand`, `saveCommand` | adapt (port format, redesign background save) | `crates/server/src/main.rs`, `crates/server/src/commands.rs`, `crates/server/src/snapshot.rs`, `crates/keyspace/src/snapshot_stream.rs` | partly (P0-6c functions cited) |
| `lzf_c.c` | `lzf_compress`, `lzf_compress_core` | port (byte-exact) | `crates/server/src/main.rs` | partly |
| `lzf_d.c` | `lzf_decompress` | port (byte-exact) | `crates/server/src/main.rs` | no |
| `crc64.c` | `crc64`, `_crc64`, `crc64_init` | port | `crates/keyspace/src/snapshot_stream.rs` | partly |
| `crcspeed.c` | `crcspeed64little`, `crcspeed64little_init` | port | `crates/keyspace/src/snapshot_stream.rs` | partly |
| `hashtable.c` | `hashtableAddOrFind` (find-before-insert), `hashtableScan`, incremental rehash, `dismissRehashedBucketsIfNeeded` | port/adapt | `crates/keyspace/src/table.rs`, `crates/keyspace/src/lib.rs` | partly |
| `evict.c` | `performEvictions`, `evictionPoolPopulate`, `freeMemoryIfNeeded` | port | (not yet) | no |
| `lazyfree.c` | `lazyfreeFreeObject`, `lazyfreeFreeDatabase`, `lazyfreeGetFreeEffort`, `lazyfreeLazyExpire` | port/adapt | `crates/server/src/commands.rs` (lazy-expiry seam) | no |
| `multi.c` | `multiCommand`, `execCommand`, `discardCommand`, `queueMultiCommand` | port (P1) | (not yet) | no |

## P1 — data structures and type commands

| Valkey file | Functions in scope | Status | Our Rust module | Currently cited? |
|---|---|---|---|---|
| `t_list.c` | the list API (`listTypeTryConversion*`, push, pop, insert, replace, delete range) and every non-blocking command: LPUSH, RPUSH, LPUSHX, RPUSHX, LINSERT, LLEN, LINDEX, LSET, LPOP, RPOP, LRANGE, LTRIM, LREM, LPOS, LMOVE, RPOPLPUSH, LMPOP | port (P1-1c-2; blocking commands are P1-1c-3) | `crates/keyspace/src/list.rs` (type, conversions, read/write handles), `crates/server/src/list_cmds.rs` (commands) | yes (`check-citations.py`) |
| `t_hash.c` | `hset` family, hash type commands | port (P1) | `crates/server/src/commands.rs` (opaque fixtures now) | no |
| `t_set.c` | `sadd` family, set type commands | port (P1) | `crates/server/src/commands.rs` (opaque fixtures now) | no |
| `t_zset.c` | `zadd` family, zskiplist, zset type commands | port (P1) | (not yet) | no |
| `listpack.c` | `lpAppend`, `lpGet`, `lpNext`, `lpFirst` | port (P1) | (not yet) | no |
| `quicklist.c` | every function except the bookmarks (only `defrag.c` uses them): create, push, pop, insert, replace, `quicklistDelRange`, rotate, dup, iterators, merge/split, compress depth, PLAIN nodes, packed threshold | port (P1-1c-1; frozen read API added) | `crates/encodings/src/quicklist.rs` | yes (`check-citations.py`) |
| `lzf_c.c`, `lzf_d.c` | `lzf_compress` (zeroed hash table), `lzf_decompress` (hardened) | port (P1-1c-1; byte-exact vs C with `INIT_HTAB 1`) | `crates/encodings/src/lzf.rs` | yes |
| `intset.c` | `intsetAdd`, `intsetFind`, `intsetRemove` | port (P1) | (not yet) | no |

## Notes

- `networking.c`, `server.c`, `aof.c` and `rdb.c` mix ported semantics with
  redesigned machinery (event loop, background save/rewrite, fsync pipeline,
  keyspace ownership) exactly as ADR-0005 splits them.
- `hashtable.c` is a port of the bucket layout, find-before-insert and
  incremental rehash, on a redesigned (scheme C) ownership/versioning layer.
- The P1 rows are listed so the map doubles as the upgrade checklist for new
  Valkey releases.

## Known deviations from valkey-9.1.2

- **BGSAVE vs FLUSHDB / SWAPDB / FLUSHALL** (`crates/server/src/snapshot.rs`,
  `kill_snapshot_for`). Valkey kills a running RDB child only for FLUSHALL
  (`db.c:flushAllDataAndResetRDB`); FLUSHDB and SWAPDB let it finish with the old data and
  report `rdb_last_bgsave_status:ok`. FerroKV's traversal cannot survive either command, so
  all three abort the save and mark it killed: status, last save time and dirty count stay
  unchanged and `rdb_saves` still counts the start (`rdb.c:rdbSaveBackground`). INFO differs
  from Valkey for FLUSHDB/SWAPDB only (no `ok`, no new `rdb_last_save_time`), because no
  dump of the old data exists to report. Valkey also writes a new `dump.rdb` with the
  pre-command data in that case; FerroKV keeps the old file on disk.
  **FU-ADR10-FLUSHDB (widened kill, ADR-0010 (c) G8):** with clone attach on
  (2a-iii/2b), FLUSHDB or SWAPDB of *any* DB kills whenever clones are open,
  in either the traversal or the clone-tail phase; the kill is classified
  before the Db operation so it leaves `lastbgsave_status` unchanged. This is
  the same divergence as above, extended to the tail. Follow-up: "FLUSHDB/
  SWAPDB survive a save".
- **`io-threads`** (`config.c:standardConfig`, `crates/server/src/config.rs`,
  `crates/server/src/network.rs`). FerroKV has no I/O threads, so its real
  I/O-thread count is 1. `CONFIG GET io-threads` (and globs such as `io-*`)
  reports `1`; `CONFIG SET io-threads <anything>` is refused with Valkey's
  immutable-config text (`can't set immutable config`); the CLI accepts
  `--io-threads 1` and refuses `2..256` at startup with
  `FerroKV has no I/O threads; io-threads must be 1`. Out-of-range or
  unparseable values keep Valkey's `argument must be between 1 and 256
  inclusive` / `argument couldn't be parsed into an integer` wording. This is
  a deliberate deviation: Valkey 9.1.2 marks the entry `DEBUG_CONFIG |
  MODIFIABLE_CONFIG` with range 1-256 and can change the count at runtime;
  FerroKV treats it as immutable and accepts only the truthful value 1 rather
  than silently claiming threads it does not have.
- **`save` points** are parsed with Valkey's grammar and CONFIG SET validation
  (`config.c:setConfigSaveOption`, including `strtoll` semantics: `+900`,
  `0900` and C `isspace`'s vertical tab are valid), but FerroKV still has no
  periodic save scheduler: the points are honoured only by the signal shutdown
  path (`prepareForShutdown`); the `SHUTDOWN` command ignores them (see the
  `SHUTDOWN` deviation below, FU-SHUTDOWN-PARITY). The `--save` CLI
  follows `server.c:7594-7609` and `config.c`: a repeated `--save` accumulates,
  an empty `--save ""`, a trailing `--save`, or `--save` followed by another
  `--flag` resets to `save ""`, and `--save "900 1" "300 10"` is rejected
  because only a single value argument is re-split (each of several arguments
  is one `strtoll` token). **The default `save` stays `""`** where Valkey 9.1.2
  defaults to `3600 1 300 100 60 10000` (`config.c`/`valkey.conf`). Adopting
  Valkey's default without a scheduler would be half-parity: a default-config
  SIGTERM therefore does **not** write a dump. **FU-SAVE-SCHEDULER** implements
  `serverCron` saveparams and adopts the Valkey default together. FLUSHALL with
  save params (`db.c:814-818`) is still not ported.
- **Signal shutdown** (`crates/platform/src/signals.rs`, `crates/server/src/commands.rs`
  `shutdown_on_signal`). `SIGTERM`/`SIGINT` set `shutdown_on_sigterm`/
  `shutdown-on-sigint` flags (`default|save|nosave|now|force|safe|failover`, default
  `default`) and the event loop performs `prepareForShutdown` with
  `SHUTDOWN_NOFLAGS` semantics. The flags are settable at startup
  (`--shutdown-on-sigterm nosave now`, also through the suite wrapper's
  config-file path) and by CONFIG SET (a MULTI_ARG value is one quoted
  argument, `CONFIG SET shutdown-on-sigterm "nosave now"`, because
  `configSetCommand` rejects an odd `argc`). A second SIGINT is an immediate exit 1
  after the writer is aborted and joined (Valkey calls `exit(1)` from the
  handler; FerroKV defers to the next event-loop checkpoint so no temp file or
  writer thread is left behind). That insist path skips the AOF join and the
  lazyfree drain, as Valkey's handler does, and the writer's
  `rdb-key-save-delay` sleep is sliced (≤ 10 ms) and abort-aware in both build
  modes, so the join is bounded. **A failed final save follows Valkey**: the
  server logs "Error trying to save the DB, can't exit.", cancels the shutdown
  and keeps serving; `force` still exits 0. If the aborted BGSAVE had already
  published its dump before the cancel, the normal end block still records
  LASTSAVE and `rdb_changes_since_last_save`. A signal that arrives while the
  startup RDB or AOF load is running is checked every 1024 keys/commands, stops
  the load early and takes the `SHUTDOWN_NOSAVE` path (a second SIGINT during
  the load is the immediate exit 1). `now`/`safe`/`failover` are accepted and
  inert because FerroKV has no replicas or cluster mode.
- **`SHUTDOWN` command** (`db.c:shutdownCommand`): `SHUTDOWN` exits without a
  final save and ignores its arguments; documented deviation,
  FU-SHUTDOWN-PARITY.
- **Windows console control** (`SetConsoleCtrlHandler`): Ctrl+C/Ctrl+Break map
  to SIGINT and let the event loop exit. Close and shutdown map to SIGTERM and
  park the handler thread forever, because Windows ends the process as soon as
  the handler returns; the event loop then saves and calls `process::exit`
  inside the OS budget (a save longer than that budget is still cut short, and
  orphaned temp files/unflushed AOF bytes are possible). Logoff returns FALSE,
  keeping the default handler so a service is not stopped by a user logoff. A
  failed handler install logs a warning and does not stop startup.
- **Quicklist node and header sizes.** A FerroKV node is 32 bytes and the header 48 (`sz` is 32
  bits), where Valkey's are 40 and 40. `MEMORY USAGE` of a list still reports what
  `objectComputeSize` gives in Valkey (Valkey's struct sizes and the reference build's jemalloc
  size classes, computed from the sizes), so it is comparable; the real footprint is
  `used_memory`. Elements of 4 GiB - 1 MiB or more are refused (`proto-max-bulk-len` cannot be
  set that high, and a push of one is an error), so Valkey's `large-memory` list tests skip
  themselves.
- **RDB list types.** `RDB_TYPE_LIST`, `RDB_TYPE_LIST_QUICKLIST_2` and the ziplist-based
  `RDB_TYPE_LIST_ZIPLIST` and `RDB_TYPE_LIST_QUICKLIST` (Redis 6 and older) load. **Known
  deviation:** a type 14 ziplist node of more than 65535 entries (legal in Redis with a positive
  `list-max-ziplist-size`) is split into several listpack nodes here. Valkey 9.1.2 keeps one
  node whose 16-bit `node->count` wraps: `LLEN` of a 200000-entry type 14 node is 3392 there and
  200000 here. This is deliberate, not parity.
- **HELLO** answers `HELLO 2` only (RESP3 is refused with NOPROTO).
- **SORT** (`sort.c:sortCommand`) sorts a list or a missing key with ASC, DESC, ALPHA, LIMIT and
  STORE. `BY`, `GET`, and a set or sorted-set source are not ported yet (they need the string
  and hash lookups and the set types): they return `ERR SORT with BY or GET, or on a set or
  sorted set, is not supported yet` rather than a syntax error or WRONGTYPE. Numeric scores
  that `strtod` would flag with ERANGE (`1e400`, `1e-400`) are rejected like Valkey; the
  underflow test is "non-zero mantissa that converts to zero or a subnormal". `ALPHA` compares
  bytes where Valkey uses `strcoll`; they agree in the C locale and the difference is deferred
  to locale support.
- **Blocking and WATCH over-signalling.** `SORT ... STORE` onto an existing key of another type
  deletes and recreates it, so it signals the key as ready and can serve a blocked client, while
  Valkey's `setKey` overwrite never calls `signalKeyAsReady` and leaves the waiter blocked. The
  scan after `DEBUG RELOAD` signals every loaded key a client waits for, where Valkey's
  `dbAddRDBLoad` does not. Both only wake a client whose key now exists as a list, so they are
  benign. Zset and stream creators must call `signal_key_as_ready` themselves (there is no
  `dbAdd` hook).
- **CLIENT PAUSE** pauses client commands, expiry (active and lazy) and, in Valkey, eviction
  (`PAUSE_ACTION_EXPIRE`, `PAUSE_ACTION_EVICT`). Eviction is not implemented, so only expiry is
  paused. The replica traffic pause (`PAUSE_ACTION_REPLICA`) is not ported.
- **WATCH state** lives on the server keyed by client id (the executing client is out of the
  client table while it runs), so `touchWatchedKey` can flag it directly: `CLIENT_DIRTY_CAS` is a
  set of ids, shown as the `d` flag of CLIENT LIST. Valkey's `resetClientMultiState` on a
  touched client (freeing its queued commands) is not done; EXEC discards them anyway.
- **unit/multi** runs in the Tcl gate with `valkey-9.1.2/multi-skipfile.txt`, which skips the
  tests that need SPOP, SCRIPT, XGROUP, replication streams, maxmemory, SAVE/SHUTDOWN/
  BGREWRITEAOF inside MULTI, CLIENT REPLY or AUTH.

## FerroKV-specific configuration (ADR-0010 (c) 2b)

These options have no Valkey counterpart; they are documented here so the
operator surface is not a hidden footgun.

- **`snapshot-clone-attach`** (`yes`/`no`, default `yes`; `--snapshot-clone-attach`).
  The rollback switch for the copy-on-write clone snapshot. `no` restores the
  2a-iii attach-off path: no clones are attached at BGSAVE start and the save
  still succeeds (slower writer, no clone tail). With `yes` the widened kill for
  FLUSHDB/SWAPDB is active; see **FU-ADR10-FLUSHDB** under "Known deviations"
  above (`crates/server/src/snapshot.rs`, `kill_snapshot_for`).
- **`snapshot-pump-cap-us`** (integer, default `500`; no CLI flag). The per-tick
  cap on the clone pump budget, independent of `MAX_SLICES_PER_TICK`. The tick
  runs `max(snapshot-slice-us, deficit)` µs capped by the effective cap
  `max(snapshot-pump-cap-us, snapshot-slice-us)` (computed at use, so a cap below
  the slice cannot starve the duty floor and CONFIG GET reports the value as
  set). An idle tick stays at 200 µs (also capped). A tick longer than
  `effective cap / snapshot-min-duty-pct` cannot reach the duty floor: with the
  defaults (500 µs, 5 %) that limit is 10 ms.
- **`snapshot-pump-max-us`** (integer, default `1500`; no CLI flag). ADR §2.5(a)
  Q1(b) (4c-A O3) hard ceiling on the head-remainder budget:
  `budget = max(slice, min(deficit, max(cap, min(ceiling, k*T_last))))` µs with
  `k = snapshot-min-duty-pct/(100 - pct)` and `T_last` the pump-exclusive
  previous iteration (`snapshot_t_last_work_us`). Stored as set and reported
  verbatim by CONFIG GET. A ceiling below `snapshot-pump-cap-us` is inert
  (`max(cap, ·)` wins); `snapshot-min-duty-pct = 100` makes the ceiling bind.
  FerroKV-specific; Valkey has no such option.
- **`snapshot_l1_capture_max_entries`** (INFO persistence, integer, 0 when no
  capture). ADR-0010 (c) 4c-B (F3): the max over the run of the entries one
  synchronous command captured, including targets; a resumed partial counts one
  entry. Per command like `snapshot_l1_capture_max_bytes`; reset at BGSAVE start
  and by `CONFIG RESETSTAT`. FerroKV-specific.
- **`snapshot_copy_step_max_pump_wall_us`, `snapshot_copy_step_max_pump_cpu_us`,
  `snapshot_copy_step_max_pump_nvcsw`, `snapshot_copy_step_max_pump_nivcsw`,
  `snapshot_copy_step_max_unpreempted_us`** (INFO persistence, integers, 0 when
  no sample). ADR-0010 (c) 4c-B B5 (`thread_preempt`): the wall µs, thread-CPU
  µs, voluntary (`ru_nvcsw`) and involuntary (`ru_nivcsw`) switch deltas of the
  pump call that set `snapshot_copy_step_max_us`; the last is the max over calls
  whose involuntary-switch delta was 0 of that call's largest step. Linux only
  (`CLOCK_MONOTONIC`, `CLOCK_THREAD_CPUTIME_ID`, `getrusage(RUSAGE_THREAD)`);
  other targets and Miri report 0. Reset at BGSAVE start and by `CONFIG
  RESETSTAT`. FerroKV-specific.
- **`CONFIG RESETSTAT` and the snapshot counters.** RESETSTAT calls
  `reset_snapshot_metrics()` (L1 capture/stall counters, copy/pump maxima, the
  `thread_preempt` latch) and zeroes the server-side per-run event-loop stats
  (`snapshot_iter_pump_capture_max_us`, `snapshot_iter_hist`,
  `snapshot_eventloop_iter_max_us`, `snapshot_eventloop_iters_over_10ms`). It
  never touches the `snapshot_last_*` fields or `snapshot_t_last_work_us`; a
  mid-save RESETSTAT therefore invalidates that run's per-run counters while
  `CloneState.touched` survives (4c-B, FQ-12).
