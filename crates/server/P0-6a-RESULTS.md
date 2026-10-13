# P0-6a Results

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
