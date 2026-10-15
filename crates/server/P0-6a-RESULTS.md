# P0-6a Results

## Current state (2026-10-15, branch p0-6a; full acceptance on ad30b31, final tree 7c3a52f)

Method: ADR-0005 (port the semantics, own the engine). All 76 command handlers cite the Valkey 9.1.2 C function they port (`scripts/check-citations.py`, 76/76). The independent oracles (`testkit/oracle/`, generator ba87ba3e) were written by workers other than those measured, and their controls were run: Valkey vs Valkey gives 0 buckets, and the old build aeb4dc8 recalls 7/7 known bugs.

| Gate | Result | Evidence |
|---|---|---|
| Strict Tcl, 4 units, pre-registered scope (gate ≥ 245/250) | **248/250**, 3 runs, one with `appendonly yes`. The Valkey control scores 249/250. MOVE is a skip-file harness artifact; the jemalloc-gated trim test is missing because FerroKV truthfully reports `mem_allocator:libc` | `artifacts/p0-6a/merge/tcl-strict-*`, `main-merge/tcl-strict-one` |
| Differential vs live Valkey (architect run, hidden seed, 300k commands) | **1,160 differences.** 1,157 are INFO `total_error_replies`, a cascade from the P1-deferred non-string DUMP (FerroKV replies WRONGTYPE). DBSIZE 2 and PTTL 1 are **unexplained singles**. 0 uncovered grammar nodes. The identity fields (FerroKV's own name, build and allocator) are counted separately | `artifacts/p0-6a/merge-accept/accept/differential/` |
| Replay oracle, two-way stream plus replay (architect run, hidden seed, 300k commands) | One seed event across 5 buckets. It includes Valkey replaying its own stream (`V(Vstream)_liveV`), so it is most likely an oracle timing artifact, but it is **unconfirmed**: the hidden seed can't be re-run. Non-hidden runs (60×5000 and 10×5000) show 0 buckets | `merge-accept/accept/replay/`, `merge/replay/`, `main-merge/replay/` |
| AOF cross-load, both ways (cited port of aof.c) | **8/8 seeds.** Valkey loading the FerroKV AOF gives an equal dump and an identical DEBUG DIGEST; FerroKV loading the Valkey AOF gives an equal dump. This holds immediately and after TTLs expire, and for self-reload | `artifacts/p0-6a/aof/`, `merge/crossload2-result-*.json` |
| Crash durability (design §4; `testkit/crash/`, 100 trials each) | **ferro-always 0/100 lost.** valkey-always 0/100; negative controls ferro-nobarrier and valkey-everysec both 100/100 | `artifacts/p0-6a/crash2/` |
| check.sh (fmt, clippy -D warnings ×3 allocators, nextest 208/208, Miri on keyspace) | ALL PASSED on 330893b | `artifacts/p0-6a/main-merge/check.log` |
| Perf smoke vs Valkey (valkey-benchmark, -r 1M, pinned; host loaded) | 0.83–1.11× on most rows. **GET P1 under appendfsync everysec 0.76×: fails the ≥0.8× phase smoke**, pending a quiet-host rerun (the first P0-6b cell) | `artifacts/p0-6a/merge/perf-smoke.log`, `port3/perf/` |

**Known gaps and deferred items**
- P1-deferred: exact MEMORY USAGE, OBJECT ENCODING and DUMP for list/hash/set (the oracle's `p1_deferred` register); COMMAND/COMMAND DOCS/INFO and FUNCTION LIST are stubs.
- **Windows:** the server crate uses Unix-only APIs (`UnixStream::pair` in aof/loader.rs, `AsRawFd` for CLIENT LIST, `PermissionsExt`, directory fsync) and has never been compiled on Windows. Windows CI on main has been red since 2026-10-11 (`tests/snapshot_stream.rs` cap-trip test: "Access is denied"). This is the first P0-6b/P0-7 port item.
- BGREWRITEAOF and an RDB-preamble AOF base are out of P0. `CONFIG SET appendonly` is immutable.
- `negctl` is a cargo feature used only for the negative-control build. Perf and gate binaries are built without it.

---

## History (superseded; kept for the record)

The sections below are earlier phase reports. **Some of their claims were later shown false by the independent oracle**, for example "0 unexplained reply or snapshot differences" (phase 2b). The current state above replaces them.


## Scope scores

The strict score uses all 250 rows in `p0-6-scope.txt`; every one of the 18 pre-registered exclusions remains unpassed in that denominator. Runs use the same skipfile and `--tags -needs:debug` on FerroKV and Valkey 9.1.2.

| Target | Run 1 | Run 2 | Shared result |
|---|---:|---:|---|
| FerroKV | 248/250 | 248/250 | 248 pass, MOVE fails, `trim on SET with big value` missing |
| Valkey 9.1.2 control | 249/250 | — | MOVE fails |

`MOVE basic usage` fails identically on the control because skipped COPY stream-cgroups tests leave DB 9 keys; classify it as a harness artifact but count it not passed. The missing trim test is guarded by the upstream jemalloc check and remains not passed. Full logs, failures, and parsed strict scores are in `/home/gomputer-server/workspace/general/git/valkey-rust-project/artifacts/p0-6a/phase2b/` (`ferro-final2-1c`, `ferro-final2-2`, and `control-final2`).

## Differential and probes

- Final differential: 98 corpus commands and 100,020 random commands over 20 seeds; 0 unexplained reply or snapshot differences. SCAN page/cursor and KEYS ordering vary as allowed; MEMORY USAGE differs by documented allocator size classes. See `artifacts/p0-6a/phase2b/diff-triage.md`.
- INCRBYFLOAT: 10,000 targeted live operations across huge, tiny, negative and exponent values; 0 mismatches. Safe Rust x87 extended arithmetic uses `rustc_apfloat` (Apache-2.0 WITH LLVM-exception) and `num-bigint` (MIT OR Apache-2.0).
- DUMP/RESTORE uses RDB string/integer/LZF encodings, version and CRC64; tested against live Valkey bytes and compressed round-trip. EXPIRE conditions, integer parsing, lazy expiry, propagation forms, buffer bounds, error strings and fixture counts have regression coverage.
- Active expiry removed all 1,000 expiring keys among 200,000 persistent keys on both servers. The 12k × 12k LCS allocation probe returned the transient-memory limit error on both.

## Verification

- `cargo fmt --all --check`: pass.
- `cargo clippy --workspace --all-targets -- -D warnings`: pass.
- `cargo nextest run --workspace`: 104 passed, 0 skipped.
- `git diff --check`: pass.

No commit was made.

## Phase 2c follow-up (2026-10-13)

The phase 2c worktree includes additional fixes for hostile RESTORE allocation,
active expiry scheduling, propagation forms, close-path reply flushing, fixture
type metadata, INCRBYFLOAT parsing, DUMP LZF parity, MEMORY command handling,
and read-all / durability / write-all network ordering. Evidence and logs are
under `artifacts/p0-6a/phase2c/`.

- Reviewer probes p1, p2, p3, p4, and p7: 0 exact reply differences on the
  rerun. p5: 2 differences (INFO server and CLIENT LIST). p6: 2 differences
  (MEMORY DOCTOR and unimplemented MEMORY STATS). DUMP/RESTORE hostile-length
  probe, QUIT/protocol-error close probe, and 100k-command/50 MB pipeline probe
  passed. `exp_probe.py` timed out because it sends 300k requests before
  reading replies; it does not exercise a concurrent reader.
- INCRBYFLOAT golden corpus: 10,000 random and mutated strings, 0 reply
  differences. RESTORE fuzz: 85,124 random/mutated payloads over 65 seconds,
  peak RSS 4,404 KiB, with no panic or abort.
- Workspace clippy and nextest pass on phase 2c after the final DEL propagation fix (124 tests); server tests pass
  50/50. `cargo fmt --all` was run.
- Current benchmark results are in the phase 2c report. FerroKV meets the
  0.8× target on all rows except SET with pipeline 1 (0.774×). `perf` sampling
  is blocked by `perf_event_paranoid=4`; a successful profile and root cause
  are still outstanding.
- Not accepted: the new 300k / 60-seed differential and replication-stream
  replay differential have not been completed. The old 300,060-command phase
  2b run is not valid for this gate because its exclusions were too broad.
  Current strict score was not rerun; phase 2b scores are historical only.
  Exact full MEMORY USAGE parity, MEMORY DOCTOR/STATS parity, full reviewer
  probe pass, and all other open items are listed in the phase 2c report.

- Live H1 probe follow-up: fixed mixed `DEL existing missing` to propagate its
  original arguments when at least one key is removed; all-missing DEL still
  emits no stream operation. The targeted regression passes. A deterministic
  29-command stream probe showed only heartbeat PING window differences after
  this fix; the randomized replay differential remains open.

No phase 2c acceptance claim is made.
