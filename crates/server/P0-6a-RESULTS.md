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

## Phase 2b architect-method follow-up

- Scoring uses the same pre-registered 18-exclusion skipfile for FerroKV and Valkey 9.1.2, over `unit/type/string`, `unit/type/incr`, `unit/expire`, and `unit/keyspace`; all exclusions remain not passed in the strict 250-row scope score. Valkey control repetitions: 249/250 each. Exact final-source FerroKV repetitions: 248/250 each. Logs are under `/home/gomputer-server/workspace/general/git/valkey-rust-project/artifacts/p0-6a/phase2b/{control-skip-1,control-skip-2,ferro-skip-final-5,ferro-skip-final-6}/`.
- `MOVE basic usage` fails on both implementations with the same skipfile-induced leftover DB 9 data; it is labelled a harness artifact but remains not passed. FerroKV also has one missing scoped result, `trim on SET with big value`, gated by the upstream jemalloc check; it remains not passed.
- Differential harness: final run log is `artifacts/p0-6a/phase2b/differential-final-8.log`; corpus 98 plus 100,020 generated commands over 20 seeds. It found 125 unexplained command mismatches and 3 snapshot differences; 4,765 SCAN page/cursor differences and one KEYS order difference were treated as allowed nondeterminism. See `phase2b/diff-triage.md` for buckets.
- Active expiry comparison (200k persistent + 1k expiring keys) reclaimed all 1,000 volatile keys on both servers. The 12k × 12k LCS allocation probe returned Valkey's transient-memory limit error on both servers. Artifacts are `active-expiry-200k.log` and `lcs-allocation-probe.log`.
- `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`, and `cargo nextest run --workspace` pass on the extracted command/network modules; latest nextest run: 88/88. `git diff --check` passes.
- Phase 2b remains incomplete: zero unexplained differential differences, per-command expiry tests, propagation coverage for every write, query/output buffer caps, all item-10 error strings, and complete fixture semantics/counts are not verified. No phase 3 claim is made.
