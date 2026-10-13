# P0-6a phase 2 results

## Scope scores

| Run | Passed | Failed | Missing | Registered scope | Scope plus exclusions |
|---|---:|---:|---:|---:|---:|
| 1 | 248 | 1 | 1 | 248/250 | 248/268 |
| 2 | 248 | 1 | 1 | 248/250 | 248/268 |

The Valkey 9.1.2 external runner ran `unit/type/string`, `unit/type/incr`, `unit/expire`, and `unit/keyspace` with `--tags -needs:debug`. The 18 pre-registered excluded tests were passed through `--skipfile` and are included only in the 268 denominator. Raw logs, parsed scores, and failure JSON are in `artifacts/p0-6a/run-{1,2}/`.

## Failure classification

| Status | Test | Classification | One-line cause |
|---|---|---|---|
| Failed in both runs | `MOVE basic usage` | Behavioral difference | After moving `mykey`, FerroKV reports source DB size 0 while Valkey's test sequence expects 3 pre-existing keys to remain in that DB. |
| Missing in both runs | `trim on SET with big value` | Missing feature / environment-gated | The Valkey test is guarded by a jemalloc allocator check; this non-jemalloc run does not emit the test. |

## Implementation and checks

- Inline mio server, 16 DBs, offset-tagged reply release, no-op durability stage, fast/slow active expiry, and phase-3 propagation hook are in place; no AOF files were added.
- Live Valkey 9.1.2 captures contain 35 exchanges. Final FerroKV captures exactly match all 32 stable replies; PEXPIRETIME, INFO stats, and TIME contain dynamic values. Capture files are under `artifacts/p0-6a/live-valkey/`.
- `cargo fmt --all --check`: pass.
- `cargo clippy --workspace --all-targets -- -D warnings`: pass.
- `cargo nextest run --workspace`: 72 passed, 0 skipped.
- `git diff --check`: pass.
