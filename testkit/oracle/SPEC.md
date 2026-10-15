# Independent P0-6a oracle specification

Source of syntax: pinned Valkey 9.1.2 `src/commands/*.json`. The fixed surface is design §5 and the server command table. The JSON tree, not this readable appendix, is the executable grammar. Each case records generator hash, seed mode, ordinal, connection, DB, arguments, reply, and model deadline. No decision depends on a FerroKV reply.

## Grammar, generation, and coverage

A grammar node is a JSON argument path, literal `token`, or `oneof` branch. Render a parent `token` before its child alternatives; recursively test that each rendered literal is in that command JSON. This specifically covers CLIENT LIST `TYPE`, `SKIPME`, and `NOT-TYPE`. Include CLIENT SETNAME/GETNAME; they create and verify LIST NAME/NOT-NAME fixtures. Exercise every §5 command at minimum arity, maximal supported options, each alternative, repetition, mixed case, missing argument, duplicate/conflicting option, unknown token, WRONGTYPE, malformed integer/float and overflow. Integer edge forms include `01`, `+1`, leading space, `1.0`, i64 bounds, `EXPIRE` ×1000 overflow and now+ms overflow.

Report coverage for every required grammar node × valid/invalid × DB 0–15 × size bucket (0, 1–110, 111–4096, 4097–32769, 32770–65537). An uncovered required cell fails the run. Record unsupported/destructive nodes as skipped with a specific reason, not covered. Cover each DB with writes and reads. Use 64 binary keys per DB, including NUL, spaces, glob characters and long keys. Use existing and missing keys, with same names in different DBs. Fixtures: strings, lists, sets, hashes, volatile/persistent keys, missing keys and WRONGTYPE destinations. LCS operands are capped at 4096 B, with one cap case.

| Sampling choice | Probability after deterministic coverage prelude |
|---|---:|
| String / keyspace / expiry / introspection / collections / admin and protocol families | 30 / 18 / 18 / 14 / 15 / 5% |
| Batch sizes 1 / 4 / 16 / 64 | 50 / 25 / 20 / 5% |
| Existing / missing key; hot 8 / other 56 keys | 70 / 30%; 60 / 40% |
| DB 0 / remaining DBs | 25 / 75% (remaining uniform) |
| Value size 0–110 / 111–4096 / 4097–32769 / 32770–65537 | 55 / 20 / 15 / 10% |
| TTL 1–10 ms / 100–1000 ms / 60 s / days | 5 / 15 / 40 / 40% |
| Invalid case | 10%, floor 5% |
| FLUSHDB / FLUSHALL / SWAPDB / real SHUTDOWN during workload | 0.02 / 0.005 / 0.02 / 0% |

Value lengths include 0, 1, 20, 21, 22, 47, 64, 110, 255, 256, 4095, 4096, 16384, 32767, 32768, 32769, 65535, 65536, 65537 B. For each key length and volatile/persistent state, derive the embstr transition from `shouldEmbedStringObject`: the robj, key SDS, optional 8-byte expire and value SDS8 must total ≤128 B. Probe boundary−1, boundary and boundary+1. Probe LZF break-even with `a`×21, `ab`×11, 47 B and 64 B; compressed and incompressible values. Probe shared integers −1, 0, 9999, 10000 and integer/float edge strings, including signed zero, leading zero, i64 edges/overflow, exponents, hex, NaN, infinities, malformed exponents and underflow.

Open 16 DB-pinned connections and one cross-DB connection per endpoint. Only one connection may have unanswered requests at a time; write/drain its whole pipeline before switching. A pipeline never straddles SELECT. Both endpoints receive the same total order. Dedicated connections handle QUIT, SYNC, PSYNC, protocol framing and final SHUTDOWN. Protocol cases include inline input, invalid bulk length, byte-split frame, >16 KiB query buffer and QUIT +OK then close. Real SHUTDOWN runs only after capture and snapshot; mid-run cases are invalid syntax or ABORT.

CONFIG SET uses only these parameter/value pairs: `lazyfree-lazy-expire yes|no`, `notify-keyspace-events ""|Ex`, `hz 10|20`. Never set dir, dbfilename, save, appendonly, maxmemory*, port, or requirepass. CONFIG GET glob results are parsed as pairs and sorted by parameter; duplicate names fail.

RESTORE uses valid DUMP from Valkey, then hostile payloads with recalculated CRC64: changed LZF clen/len, integer encoding and length, valid-CRC trailing bytes, int8 with trailing bytes, and zero-length LZF. Also test bad version and CRC. Bound payload creation so the generator itself cannot allocate unbounded memory.

## Clock and comparison contract

Maintain a deadline model per (DB,key). Absolute input arguments give deadlines directly; read Valkey PEXPIRETIME after relative expiry, GETEX, COPY, RESTORE, rename/move and TTL-preserving writes. FerroKV is never the deadline source. For each endpoint, bracket the relative write with host `t_start` and `t_reply_end`; the accepted absolute deadline must lie within [start+ttl, end+ttl]. TTL/PTTL/EXPIRETIME responses are checked against that endpoint's own query-time bracket and the model, never against the other server's elapsed TTL. Missing −2 and persistent −1 are exact. Absolute PEXPIRETIME is exact. No read or write that depends on a key's existence starts within ±250 ms of its deadline. If a deadline is close, wait through it and touch that key on both endpoints before continuing. Relative GT/LT/NX/XX only runs with |new−old| ≥2 s; equality and same-ms cases use EXPIREAT/PEXPIREAT with absolute times. Before DBSIZE, KEYS, SCAN, RANDOMKEY, INFO keyspace or a snapshot, touch every passed deadline in that DB. Snapshot only when no deadline falls in the full snapshot window; restart after quiescing if necessary. Any remaining `snapshot_race` fails the run. No timing-race exemption exists.

Compare exact RESP values and exact error text unless a rule below applies. Errors, malformed RESP, disconnects and timeouts never qualify. MEMORY USAGE, DUMP, OBJECT ENCODING/REFCOUNT and all deterministic replies are exact. The one pre-registered exception is the P1-deferred register below. OBJECT IDLETIME is queried immediately after a touch; OBJECT FREQ is sampled only on an untouched key with LFU disabled. For strings and lists, compare complete values. FerroKV has no SMEMBERS/HGETALL and DUMP is strings-only: check set/hash fixture model against Valkey, and TYPE/EXISTS/WRONGTYPE on FerroKV; report this scope limit. At a quiescent snapshot enumerate each DB's keys, type, string/list values and PEXPIRETIME. The model records collection writes and their Valkey validation.

## Checkable exemption and expected-failure register

Let N be input commands and w the family probability above. A family expected count is [max(1, floor(0.5wN)), ceil(1.5wN)+32], unless a deterministic prelude count is specified; an exemption count is bounded by the number of generated eligible commands, with a floor of one eligible case per seed. Report eligible and actual counts. A/A must have zero differences outside these exact rules. Errors are always exact.

| Rule | Reason | Expected eligible count |
|---|---|---|
| SCAN page/cursor may differ only if shape, duplicate-free page, page ⊆ filter-matching keys, TYPE of every page key correct, and quiescent full traversal sets equal; nonzero cursor must also pass page checks | table iteration | ≥1/seed, ≤generated SCAN |
| KEYS order canonicalized after array/uniqueness check | table iteration | ≥1/seed, ≤generated KEYS |
| RANDOMKEY may choose any member of the same quiescent DB set | randomness | ≥1/seed, ≤generated RANDOMKEY |
| TIME must have two numeric elements within each endpoint's host-clock query bracket | clock | ≥1/seed, ≤generated TIME |
| CLIENT ID maps to that endpoint's LIST id, is stable per connection, and relative order across connections matches; translate LIST ID/NOT-ID arguments by map | connection history | ≥1/seed, ≤generated CLIENT ID |
| CLIENT LIST compare name, db, flags, cmd, resp, multi, sub, psub, user, ssub, watch, capa, events, redir, lib-name, lib-ver; ignore only id, addr, laddr, fd, age, idle, qbuf, qbuf-free, argv-mem, multi-mem, rbs, rbp, obl, oll, omem, tot-mem, tot-net-in/out, tot-cmds; reject unregistered fields; filters still exact after ID translation | process-local metadata | ≥1/seed, ≤generated CLIENT LIST |
| INFO parse sections; exact all fields except server: pid, uptime_in_seconds/days, process_id, run_id, config_file, tcp_port, listener0, server_time_usec, lru_clock, clients_hz (lags CONFIG SET hz by one cron tick; CONFIG GET hz is exact) and monotonic_clock calibration; replication: master_replid, master_replid2, repl_backlog_active, repl_backlog_size (per-instance identity / SYNC-history); persistence: rdb_last_save_time, rdb_last_bgsave_time_sec, rdb_last_cow_size, rdb_changes_since_last_save, rdb_saves, rdb_last_bgsave_status (save history, differs between a fresh and a used server); clients: client_recent_max_input/output_buffer; stats: expired_keys, eventloop_cycles, eventloop_duration_sum/cmd_sum, expire_cycle_cpu_milliseconds, reply_buffer_shrinks/expands, total_reads/writes_processed, total_net_input/output_bytes, expired_stale_perc and instantaneous_* are process-local, while keyspace_hits/misses and total_commands_processed remain exact; keyspace: keys/expires/keys_with_volatile_items exact, avg_ttl bounded by bracket; commandstats: calls exact, usec/usec_per_call process-local; memory: used_memory*, mem_fragmentation*, allocator_*, rss_overhead*, mem_clients*, mem_replication_backlog, mem_total_replication_buffers, mem_not_counted_for_evict and mem_overhead_db_hashtable_rehashing process-local; replication: master_replid*, repl_backlog_histlen, repl_backlog_first_byte_offset and master_repl_offset process-local; cpu: used_cpu_*/used_active_time_* process-local; unknown section exactly empty | process telemetry | ≥1/seed, ≤generated INFO |

**Identity register** (separate from exemptions and from the volatile list). FerroKV reports its own build identity in INFO; Valkey cannot match it. These fields are excluded from the INFO exact comparison *and* from the key-set check, and are instead counted per field in the `identity` section of `differential-summary.json` (a field counts once per INFO reply when its value differs or it exists on one side only): `server.server_name`, `ferrokv_version`, `rustc_version`, `redis_git_sha1`, `redis_git_dirty`, `redis_build_id`, `gcc_version`, `executable`, `memory.mem_allocator`, plus any `server` field prefixed `ferrokv_`, `rustc_`, `valkey_git_` or `valkey_build_`. `redis_version` and `valkey_version` are compatibility-level values and stay hard comparisons, as does every other INFO field. In an A/A run the counts are expected to be near zero (only `executable` could differ); a nonzero count is reported, never hidden.

**Symmetric TYPE probe.** After a mismatching `DUMP`, `MEMORY` or `OBJECT` reply the oracle needs Valkey's TYPE of the key (P1-deferred register). The probe is the identical `TYPE key` sent to both endpoints on the same connection immediately after the batch has been compared-and-drained, via `type_probe`; only Valkey's reply is used. Chosen over a separate control connection because that would still bump the global INFO counters (`total_commands_processed`, `keyspace_hits/misses`, `cmdstat_type`) on one side only, and a stats-neutral path does not exist in a server we must treat as a black box. Sending to both keeps every INFO counter and every CLIENT LIST `cmd=` field (both connections now read `type`) exactly comparable. It is the same pattern as the OBJECT IDLETIME touch probe. If the key's state genuinely differs, the extra hit/miss differs too, which is a real difference rather than oracle noise. The self-test `type_probe` asserts identical commands in identical order to both sides.

Expected failures, **separate from exemptions**: bare COMMAND, COMMAND DOCS, COMMAND INFO, COMMAND COUNT and FUNCTION LIST. Each generated stub case is counted exactly and its mismatching reply retained. They never make the A/A control pass by exemption.

**P1-deferred register** (architect decision, ADR-0005: exact data-structure ports are P1 work). Replies to `MEMORY USAGE key [..]`, `OBJECT ENCODING key` and `DUMP key` (payload bytes) are counted in the separate `p1_deferred` section of `differential-summary.json` (key `<COMMAND>:<type>`, e.g. `MEMORY USAGE:list`) when the key's type is list, hash, set, zset or stream. The type is `TYPE` on the **Valkey** side, queried right after the command (these commands run as single-command batches); FerroKV's type is never consulted. Each hit is counted, logged in `differential.jsonl` with `p1_deferred`, and up to 3 examples per label are kept in `p1_deferred_examples` (suppressed in hidden mode, counts remain). It is not an exemption: it never enters `buckets`, the count is reported next to `expected_stubs`, and it does not make the A/A control pass by hiding anything (A/A must give 0). Everything else about non-string keys (other command replies, TYPE, TTLs, LPUSH/HSET/SADD returns, LRANGE contents, snapshot) stays a hard difference. Replay never compares these replies, so its summary records the register as not applicable.

## Replication stream and replay

Attach SYNC before writes, only to an empty source. Valkey's preamble must be an empty RDB; FerroKV's must be `$0`. Mid-run attach is outside P0. Use pre-PSYNC SYNC to avoid repl-timeout. Close capture before any snapshot read, since lazy expiry can append UNLINK. Strip PING/REPLCONF and canonicalize each stream to (DB, argv) units, preserving SELECT and MULTI/EXEC transaction grouping. Compare propagation form as well as final state: DEL of missing key, expiration UNLINK outside MULTI, and past EXAT/PXAT are mandatory sentinels. Absolute PXAT/PEXPIREAT arguments compare exactly; relative conversions compare against the model bracket. The expiry UNLINK sentinel runs only with active expiry disabled on both primaries. Valkey has `DEBUG SET-ACTIVE-EXPIRE 0`; FerroKV needs the equivalent `DEBUG SET-ACTIVE-EXPIRE 0|1` server change. FerroKV implements it. At start-up `replay.py` sends `DEBUG SET-ACTIVE-EXPIRE 0` to both primaries and the three replay targets. If every server replies +OK the slice runs: short-TTL `PEXPIRE`/`PSETEX` (1-999 ms) commands are executed, the deadline model touches the keys after their deadline, and the lazily generated UNLINK/DEL is compared in both streams; active expiry is switched back on at the end. If any server rejects the command, only that slice is skipped (the short-TTL commands are filtered out), `active_expiry_slice` in the summary and every event names the rejecting server, and the other stream checks continue. Do not edit the server here.

Replay V-stream into clean Valkey and FerroKV, F-stream into clean Valkey. Replay as replicas or with active expiry disabled on targets, so targets cannot self-expire. Compare matrix: V(Vstream)≡live V, V(Fstream)≡live V, F(Vstream)≡live V, plus live F snapshot. Keep originals alive and snapshot all at one quiescent instant, or wait past every horizon deadline first. Use Valkey DEBUG DIGEST when available and full per-DB snapshots with deadlines. A stream-form mismatch fails even when snapshots agree. For every replay bucket (stream_form, replay_rejected_*, the four snapshot comparisons, digest, snapshot_race, replay_error, minimization_failure, ferro_crash) `replay-buckets.md` keeps up to 3 examples with the input command window (commands naming the differing key), both canonical stream fragments, and the snapshot difference; hidden mode writes counts only.

For a failure, rebuild the prefix from empty servers and replay the candidate input window after its necessary fixture prefix. Binary-search first failing prefix, then delete chunks until no smaller contiguous causal window fails. Record exact prefix, window, stream bytes and snapshots. The minimized case must reproduce 3/3 times and be clean in a Valkey→Valkey control.

## Independence and controls

`--hidden-seed ENV` reads the secret base from ENV; `--hidden-salt ENV` renames keys and regenerates value bytes with a secret salt. Never print either, or derived key/value bytes, in hidden mode. Every JSON and Markdown report pins SHA-256 of generator source and records mode. The measured worker must not edit `testkit/oracle/` during a run. Controls before current build: Valkey vs Valkey yields zero nonexempt differences and reports every exemption count; build aeb4dc8 in a temporary worktree and require recall of phase-2b M1, H1 (INCR/APPEND TTL, COPY DB, missing SELECT), H5, and L2; run injected one-byte and TTL mutations through every semantic comparator. Failed control blocks current-build measurement.

## Review response

| Item | Change | Section |
|---:|---|---|
| 1 | Parent oneof tokens, JSON token test, SETNAME/GETNAME | Grammar; appendix |
| 2 | 128-byte embstr formula and all size/LZF/integer boundaries | Grammar |
| 3 | Weights and node × validity × DB × size coverage | Grammar |
| 4 | Single in-flight connection and ordered pipelines | Grammar |
| 5 | Deadline model, quiescence and fatal snapshot race | Clock |
| 6 | Endpoint brackets; deterministic OBJECT probes | Clock |
| 7 | Exact INFO/CLIENT/SCAN rules and proportional counts | Register |
| 8 | CONFIG allowlist, canonical GET, delayed SHUTDOWN | Grammar |
| 9 | Set/hash model and stated scope limit | Clock |
| 10 | CRC-correct hostile RESTORE corpus | Grammar |
| 11 | Stream-form comparison and probed active-expiry slice | Replay |
| 12 | Matrix, empty SYNC, capture close, replay timing, 3/3 window | Replay |
| 13 | Salted hidden seeds and generator hash | Independence |
| 14 | A/A, old-build recall and mutation controls | Independence |

## Valkey JSON grammar appendix

The following table is generated directly from the pinned command JSON. `[]` means optional, `{}` means one choice, `...` means repetition. P0 nested commands include `OBJECT {ENCODING, IDLETIME, FREQ, REFCOUNT, HELP}`, `MEMORY {USAGE, DOCTOR, HELP}`, `CLIENT {ID, LIST, SETNAME, GETNAME, HELP}`, `CONFIG {GET, SET, RESETSTAT, HELP}`, `COMMAND {COUNT, DOCS, INFO}`, and `FUNCTION {FLUSH, LIST}`. The JSON grammar is authoritative when the table is abbreviated.

| Command | Arity | Full argument grammar |
|---|---:|---|
| `PING` | -1 | [<message:string>] |
| `ECHO` | 2 | <message:string> |
| `QUIT` | -1 | (no arguments) |
| `SHUTDOWN` | -1 | [{([{NOSAVE \\\| SAVE}] [NOW] [FORCE] [SAFE] [FAILOVER]) \| ABORT}] |
| `SYNC` | 1 | (no arguments) |
| `PSYNC` | -3 | <replicationid:string> <offset:integer> |
| `SELECT` | 2 | <index:integer> |
| `SET` | -3 | <key:key> <value:string> [{NX \| XX \| IFEQ <comparison-value:string>}] [GET] [{EX <seconds:integer> \| PX <milliseconds:integer> \| EXAT <unix-time-seconds:unix-time> \| PXAT <unix-time-milliseconds:unix-time> \| KEEPTTL}] |
| `SETBIT` | 4 | <key:key> <offset:integer> <value:integer> |
| `GETBIT` | 3 | <key:key> <offset:integer> |
| `GET` | 2 | <key:key> |
| `GETSET` | 3 | <key:key> <value:string> |
| `MGET` | -2 | <key:key> ... |
| `MSET` | -3 | (<key:key> <value:string>) ... |
| `MSETNX` | -3 | (<key:key> <value:string>) ... |
| `MSETEX` | -4 | <numkeys:integer> (<key:key> <value:string>) ... [{NX \| XX}] [{EX <seconds:integer> \| PX <milliseconds:integer> \| EXAT <unix-time-seconds:unix-time> \| PXAT <unix-time-milliseconds:unix-time> \| KEEPTTL}] |
| `SETNX` | 3 | <key:key> <value:string> |
| `SETEX` | 4 | <key:key> <seconds:integer> <value:string> |
| `PSETEX` | 4 | <key:key> <milliseconds:integer> <value:string> |
| `APPEND` | 3 | <key:key> <value:string> |
| `STRLEN` | 2 | <key:key> |
| `GETRANGE` | 4 | <key:key> <start:integer> <end:integer> |
| `SUBSTR` | 4 | <key:key> <start:integer> <end:integer> |
| `SETRANGE` | 4 | <key:key> <offset:integer> <value:string> |
| `INCR` | 2 | <key:key> |
| `DECR` | 2 | <key:key> |
| `INCRBY` | 3 | <key:key> <increment:integer> |
| `DECRBY` | 3 | <key:key> <decrement:integer> |
| `INCRBYFLOAT` | 3 | <key:key> <increment:double> |
| `GETDEL` | 2 | <key:key> |
| `GETEX` | -2 | <key:key> [{EX <seconds:integer> \| PX <milliseconds:integer> \| EXAT <unix-time-seconds:unix-time> \| PXAT <unix-time-milliseconds:unix-time> \| PERSIST}] |
| `DELIFEQ` | 3 | <key:key> <value:string> |
| `LCS` | -3 | <key1:key> <key2:key> [LEN] [IDX] [MINMATCHLEN <min-match-len:integer>] [WITHMATCHLEN] |
| `DEL` | -2 | <key:key> ... |
| `UNLINK` | -2 | <key:key> ... |
| `EXISTS` | -2 | <key:key> ... |
| `TYPE` | 2 | <key:key> |
| `DBSIZE` | 1 | (no arguments) |
| `FLUSHDB` | -1 | [{ASYNC \| SYNC}] |
| `FLUSHALL` | -1 | [{ASYNC \| SYNC}] |
| `RENAME` | 3 | <key:key> <newkey:key> |
| `RENAMENX` | 3 | <key:key> <newkey:key> |
| `COPY` | -3 | <source:key> <destination:key> [DB <destination-db:integer>] [REPLACE] |
| `MOVE` | 3 | <key:key> <db:integer> |
| `SWAPDB` | 3 | <index1:integer> <index2:integer> |
| `EXPIRE` | -3 | <key:key> <seconds:integer> [{NX \| XX \| GT \| LT}] |
| `PEXPIRE` | -3 | <key:key> <milliseconds:integer> [{NX \| XX \| GT \| LT}] |
| `EXPIREAT` | -3 | <key:key> <unix-time-seconds:unix-time> [{NX \| XX \| GT \| LT}] |
| `PEXPIREAT` | -3 | <key:key> <unix-time-milliseconds:unix-time> [{NX \| XX \| GT \| LT}] |
| `EXPIRETIME` | 2 | <key:key> |
| `PEXPIRETIME` | 2 | <key:key> |
| `TTL` | 2 | <key:key> |
| `PTTL` | 2 | <key:key> |
| `PERSIST` | 2 | <key:key> |
| `KEYS` | 2 | <pattern:pattern> |
| `RANDOMKEY` | 1 | (no arguments) |
| `SCAN` | -2 | <cursor:integer> [MATCH <pattern:pattern>] [COUNT <count:integer>] [TYPE <type:string>] |
| `OBJECT` | -2 | (no arguments) |
| `OBJECT ENCODING` | 3 | <key:key> |
| `OBJECT IDLETIME` | 3 | <key:key> |
| `OBJECT FREQ` | 3 | <key:key> |
| `OBJECT REFCOUNT` | 3 | <key:key> |
| `OBJECT HELP` | 2 | (no arguments) |
| `MEMORY` | -2 | (no arguments) |
| `MEMORY USAGE` | -3 | <key:key> [SAMPLES <count:integer>] |
| `MEMORY DOCTOR` | 2 | (no arguments) |
| `MEMORY HELP` | 2 | (no arguments) |
| `DUMP` | 2 | <key:key> |
| `RESTORE` | -4 | <key:key> <ttl:integer> <serialized-value:string> [REPLACE] [ABSTTL] [IDLETIME <seconds:integer>] [FREQ <frequency:integer>] |
| `TIME` | 1 | (no arguments) |
| `CLIENT` | -2 | (no arguments) |
| `CLIENT ID` | 2 | (no arguments) |
| `CLIENT LIST` | -2 | [TYPE {normal \| master \| replica \| pubsub}] [ID <client-id:integer> ...] [USER <username:string>] [ADDR <addr:string>] [LADDR <laddr:string>] [SKIPME {YES \| NO}] [MAXAGE <maxage:integer>] [NAME <name:string>] [IDLE <idle:integer>] [FLAGS <flags:string>] [LIB-NAME <lib-name:string>] [LIB-VER <lib-ver:string>] [DB <db:integer>] [CAPA <capa:string>] [IP <ip:string>] [NOT-TYPE {normal \| master \| replica \| pubsub}] [NOT-ID <not-client-id:integer> ...] [NOT-USER <not-username:string>] [NOT-ADDR <not-addr:string>] [NOT-LADDR <not-laddr:string>] [NOT-NAME <not-name:string>] [NOT-FLAGS <not-flags:string>] [NOT-LIB-NAME <not-lib-name:string>] [NOT-LIB-VER <not-lib-ver:string>] [NOT-DB <not-db:integer>] [NOT-CAPA <not-capa:string>] [NOT-IP <not-ip:string>] |
| `CLIENT SETNAME` | 3 | <connection-name:string> |
| `CLIENT GETNAME` | 2 | (no arguments) |
| `CLIENT HELP` | 2 | (no arguments) |
| `CONFIG` | -2 | (no arguments) |
| `CONFIG GET` | -3 | <parameter:string> ... |
| `CONFIG SET` | -4 | (<parameter:string> <value:string>) ... |
| `CONFIG RESETSTAT` | 2 | (no arguments) |
| `CONFIG HELP` | 2 | (no arguments) |
| `INFO` | -1 | [<section:string> ...] |
| `COMMAND` | -1 | (no arguments) |
| `COMMAND COUNT` | 2 | (no arguments) |
| `COMMAND DOCS` | -2 | [<command-name:string> ...] |
| `COMMAND INFO` | -2 | [<command-name:string> ...] |
| `FUNCTION` | -2 | (no arguments) |
| `FUNCTION FLUSH` | -2 | [{ASYNC \| SYNC}] |
| `FUNCTION LIST` | -2 | [LIBRARYNAME <library-name-pattern:string>] [WITHCODE] |
| `SADD` | -3 | <key:key> <member:string> ... |
| `LPUSH` | -3 | <key:key> <element:string> ... |
| `RPUSH` | -3 | <key:key> <element:string> ... |
| `RPOP` | -2 | <key:key> [<count:integer>] |
| `LRANGE` | 4 | <key:key> <start:integer> <stop:integer> |
| `HSET` | -4 | <key:key> (<field:string> <value:string>) ... |
