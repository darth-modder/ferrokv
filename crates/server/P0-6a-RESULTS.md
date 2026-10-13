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
