# Valkey 9.1.2 external unit results

Source: copied Valkey tree `artifacts/p0-2/valkey-tree/` (commit `7f1dffe`). The selected set is the 58 non-cluster `unit/*` entries in `artifacts/p0-2/unit-files.txt`; integration, cluster, sentinel, and module suites were excluded.

Counts below are individual test result records. The Tcl harness also emits unnamed skip notices when it rejects a whole server block before running its tests; the parser records those separately as `scope=block`. Repeated identical test names are kept as repeated rows because the harness executes them as separate instances under different modes/iterations.

## Run totals

| Profile | Repetition | Individual tests seen | Pass | Fail (`err` + `exception`) | Individual skip | Harness block skip | Timeout | Wall time | Exit |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| e-nodebug | 1 | 2781 | 2591 | 0 | 190 | 143 | 0 | 384s | 0 |
| e-nodebug | 2 | 2781 | 2591 | 0 | 190 | 143 | 0 | 365s | 0 |
| e-debug | 1 | 2965 | 2910 | 0 | 55 | 128 | 0 | 423s | 0 |
| e-debug | 2 | 2965 | 2910 | 0 | 55 | 128 | 0 | 421s | 0 |

## Arithmetic and applicability

- E-nodebug, each repetition: `2781 individual = 2591 pass + 190 individual skip + 0 fail + 0 timeout`; plus `143` harness block skips gives `2924 total result records` (`2591 + 333 + 0 + 0 = 2924`). `applicable-nodebug.txt` has `2591` lines; each passed in both repetitions.
- E-debug, each repetition: `2965 individual = 2910 pass + 55 individual skip + 0 fail + 0 timeout`; plus `128` harness block skips gives `3093 total result records` (`2910 + 183 + 0 + 0 = 3093`). `applicable-debug.txt` has `2910` lines; each passed in both repetitions.
- Stable DEBUG unlock: `319` additional passing test instances across `178` distinct `unit-file + test-name` labels. The E-nodebug stable pass multiset is a subset of E-debug.
- Flaky individual test instances: `0`. `flaky.txt` is empty.
- No external `err`, `exception`, or timeout result occurred in either profile. No test failed against real Valkey externally.

Skip reasons are harness decisions, not Valkey failures. E-nodebug: `needs:debug` denied (162 records, including 22 block notices), unsupported on external server (161 records, including 111 block notices), and large-memory flag not provided (10 block notices). E-debug: unsupported on external server (173 records, including 118 block notices) and large-memory flag not provided (10 block notices).

## Native baseline

- Normal mode, same 58 `--single` unit-file inputs, `--clients 2`, wrapped in `timeout 2h`; exit 0 after `1138s` (18m 58s).
- Runner result: `3694 passed, 0 failed`; `failures.json` contains 0 failures.
- The runner emitted 64 completion entries because it schedules `run_solo` and large-memory helper entries in addition to the 58 selected unit files.

## Per-unit-file counts

Each cell is `pass / individual skip / harness-block skip / fail / timeout`, from repetition 1; repetition 2 matched the individual outcomes exactly.

| Unit file | E-nodebug | E-debug |
|---|---:|---:|
| `unit/hashexpire` | 211 / 33 / 13 / 0 / 0 | 244 / 0 / 13 / 0 / 0 |
| `unit/bitops` | 50 / 0 / 1 / 0 / 0 | 50 / 0 / 1 / 0 / 0 |
| `unit/replybufsize` | 0 / 1 / 0 / 0 / 0 | 1 / 0 / 0 / 0 / 0 |
| `unit/obuf-limits` | 0 / 0 / 1 / 0 / 0 | 0 / 0 / 1 / 0 / 0 |
| `unit/other` | 22 / 5 / 7 / 0 / 0 | 27 / 0 / 7 / 0 / 0 |
| `unit/keyspace` | 59 / 1 / 1 / 0 / 0 | 60 / 0 / 1 / 0 / 0 |
| `unit/pause` | 20 / 0 / 2 / 0 / 0 | 20 / 0 / 2 / 0 / 0 |
| `unit/acl-v2` | 0 / 0 / 3 / 0 / 0 | 0 / 0 / 3 / 0 / 0 |
| `unit/sort` | 54 / 1 / 1 / 0 / 0 | 55 / 0 / 1 / 0 / 0 |
| `unit/wait` | 0 / 0 / 4 / 0 / 0 | 0 / 0 / 4 / 0 / 0 |
| `unit/hyperloglog` | 26 / 0 / 1 / 0 / 0 | 26 / 0 / 1 / 0 / 0 |
| `unit/protocol` | 29 / 6 / 0 / 0 / 0 | 35 / 0 / 0 / 0 / 0 |
| `unit/tracking` | 59 / 3 / 0 / 0 / 0 | 62 / 0 / 0 / 0 / 0 |
| `unit/mptcp` | 0 / 0 / 1 / 0 / 0 | 0 / 0 / 1 / 0 / 0 |
| `unit/oom-score-adj` | 0 / 0 / 1 / 0 / 0 | 0 / 0 / 1 / 0 / 0 |
| `unit/networking` | 0 / 3 / 2 / 0 / 0 | 0 / 3 / 2 / 0 / 0 |
| `unit/shutdown` | 0 / 0 / 4 / 0 / 0 | 0 / 0 / 4 / 0 / 0 |
| `unit/functions` | 93 / 6 / 1 / 0 / 0 | 97 / 2 / 1 / 0 / 0 |
| `unit/violations` | 1 / 0 / 6 / 0 / 0 | 1 / 0 / 6 / 0 / 0 |
| `unit/bitfield` | 18 / 0 / 1 / 0 / 0 | 18 / 0 / 1 / 0 / 0 |
| `unit/slowlog` | 15 / 5 / 0 / 0 / 0 | 20 / 0 / 0 / 0 / 0 |
| `unit/pubsub` | 36 / 0 / 0 / 0 / 0 | 36 / 0 / 0 / 0 / 0 |
| `unit/quit` | 3 / 0 / 0 / 0 / 0 | 3 / 0 / 0 / 0 / 0 |
| `unit/info` | 0 / 0 / 2 / 0 / 0 | 0 / 0 / 2 / 0 / 0 |
| `unit/maxmemory` | 0 / 0 / 10 / 0 / 0 | 0 / 0 / 10 / 0 / 0 |
| `unit/scripting` | 410 / 15 / 30 / 0 / 0 | 578 / 15 / 26 / 0 / 0 |
| `unit/io-threads` | 0 / 0 / 2 / 0 / 0 | 0 / 0 / 2 / 0 / 0 |
| `unit/scan` | 21 / 3 / 1 / 0 / 0 | 24 / 0 / 1 / 0 / 0 |
| `unit/commandlog` | 18 / 5 / 0 / 0 / 0 | 23 / 0 / 0 / 0 / 0 |
| `unit/fuzzer` | 1 / 0 / 0 / 0 / 0 | 1 / 0 / 0 / 0 / 0 |
| `unit/querybuf` | 2 / 1 / 0 / 0 / 0 | 3 / 0 / 0 / 0 / 0 |
| `unit/latency-monitor` | 12 / 0 / 2 / 0 / 0 | 16 / 0 / 1 / 0 / 0 |
| `unit/geo` | 73 / 0 / 0 / 0 / 0 | 73 / 0 / 0 / 0 / 0 |
| `unit/expire` | 69 / 9 / 4 / 0 / 0 | 78 / 0 / 4 / 0 / 0 |
| `unit/limits` | 0 / 0 / 1 / 0 / 0 | 0 / 0 / 1 / 0 / 0 |
| `unit/pubsubshard` | 0 / 0 / 2 / 0 / 0 | 0 / 0 / 2 / 0 / 0 |
| `unit/acl` | 1 / 0 / 10 / 0 / 0 | 1 / 0 / 10 / 0 / 0 |
| `unit/memefficiency` | 0 / 0 / 2 / 0 / 0 | 0 / 0 / 2 / 0 / 0 |
| `unit/client-eviction` | 0 / 0 / 1 / 0 / 0 | 0 / 0 / 1 / 0 / 0 |
| `unit/tls` | 1 / 0 / 0 / 0 / 0 | 1 / 0 / 0 / 0 / 0 |
| `unit/dump` | 14 / 17 / 0 / 0 / 0 | 17 / 14 / 0 / 0 / 0 |
| `unit/auth` | 0 / 0 / 4 / 0 / 0 | 0 / 0 / 4 / 0 / 0 |
| `unit/aofrw` | 0 / 0 / 2 / 0 / 0 | 0 / 0 / 2 / 0 / 0 |
| `unit/introspection-2` | 50 / 1 / 0 / 0 / 0 | 51 / 0 / 0 / 0 / 0 |
| `unit/lazyfree` | 4 / 0 / 0 / 0 / 0 | 4 / 0 / 0 / 0 / 0 |
| `unit/info-command` | 5 / 0 / 0 / 0 / 0 | 5 / 0 / 0 / 0 / 0 |
| `unit/multi` | 59 / 9 / 3 / 0 / 0 | 66 / 2 / 3 / 0 / 0 |
| `unit/introspection` | 94 / 20 / 2 / 0 / 0 | 95 / 19 / 2 / 0 / 0 |
| `unit/type/incr` | 31 / 1 / 0 / 0 / 0 | 32 / 0 / 0 / 0 / 0 |
| `unit/type/set` | 115 / 3 / 1 / 0 / 0 | 118 / 0 / 1 / 0 / 0 |
| `unit/type/zset` | 320 / 4 / 1 / 0 / 0 | 324 / 0 / 1 / 0 / 0 |
| `unit/type/list` | 257 / 30 / 1 / 0 / 0 | 287 / 0 / 1 / 0 / 0 |
| `unit/type/stream-cgroups` | 59 / 0 / 4 / 0 / 0 | 62 / 0 / 2 / 0 / 0 |
| `unit/type/stream` | 73 / 0 / 8 / 0 / 0 | 82 / 0 / 0 / 0 / 0 |
| `unit/type/list-3` | 11 / 0 / 0 / 0 / 0 | 11 / 0 / 0 / 0 / 0 |
| `unit/type/list-2` | 2 / 0 / 0 / 0 / 0 | 2 / 0 / 0 / 0 / 0 |
| `unit/type/string` | 109 / 7 / 0 / 0 / 0 | 116 / 0 / 0 / 0 / 0 |
| `unit/type/hash` | 84 / 1 / 0 / 0 / 0 | 85 / 0 / 0 / 0 / 0 |

## Exact runner commands

All external repetitions used the selected unit array and these invocation shapes from the project root:

```sh
mapfile -t UNITS < artifacts/p0-2/unit-files.txt
ARGS=(); for unit in "${UNITS[@]}"; do ARGS+=(--single "$unit"); done
RUN_TIMEOUT=2h engine/testkit/valkey-suite/run-external.sh 127.0.0.1 16400 artifacts/p0-2/runs/e-nodebug-1 "${ARGS[@]}" --clients 2 --tags -needs:debug
RUN_TIMEOUT=2h engine/testkit/valkey-suite/run-external.sh 127.0.0.1 16400 artifacts/p0-2/runs/e-nodebug-2 "${ARGS[@]}" --clients 2 --tags -needs:debug
RUN_TIMEOUT=2h engine/testkit/valkey-suite/run-external.sh 127.0.0.1 16400 artifacts/p0-2/runs/e-debug-1 "${ARGS[@]}" --clients 2
RUN_TIMEOUT=2h engine/testkit/valkey-suite/run-external.sh 127.0.0.1 16400 artifacts/p0-2/runs/e-debug-2 "${ARGS[@]}" --clients 2
```

The copied Valkey server was restarted between repetitions. E-nodebug used only `--tags -needs:debug`; E-debug used no deny tags. No additional deny tags were used. The single-unit reproduction command is in `README.md`.

## Native path attempts / deviations

- Reused the existing `artifacts/p0-2/valkey-tree` copy from the prior attempt; it is Valkey 9.1.2 at `7f1dffe`.
- The copied tree’s default native Unix socket pathname exceeded Valkey’s 108-character limit. Three incomplete attempts are retained under `artifacts/p0-2/runs/native-baseline-path-*`: the first and third had paths over the socket limit; the second used a shorter path but failed `unit/other` because it did not preserve the expected `/tests/tmp/` suffix. The successful run redirected the copied tree’s generated `tests/tmp` directory to the project-root `t/tests/tmp` path, whose longest observed socket path was 96 characters and retained the expected suffix.
- No Valkey source or test file was changed. `/tmp` was not used for task output.
