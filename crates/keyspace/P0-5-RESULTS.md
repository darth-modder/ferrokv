# P0-5 results (in progress)

Protocol: `vault/02 Architecture/Benchmark Protocol.md` v1. Base engine commit: `0a65db2`. Snapshot stream implemented in `snapshot_stream.rs`: length-prefixed `SELECTDB` and string records, CRC64/Jones, dedicated writer thread, queued-byte backpressure, and abort-on-flush cleanup. Compression is omitted (optional in brief). The stream is an internal spike format, not Valkey RDB.

## Stage 1: writer, loader, verifier

`timeout 600 cargo test -p keyspace --test snapshot_stream --release`: 3 tests passed. The three-snapshot test loads each file, verifies CRC64, checks duplicate keys, and compares every key/value/expire against the state captured at T (10,000 keys per run; random-index writes interleaved with traversal). A separate test checks FLUSH abort and partial-file removal. CRC64/Jones test vector `123456789` = `e9c6d914c4b8d9ca`.

The resumed Stage 1 focused run passed again (`timeout 600 cargo test -p keyspace --test snapshot_stream --release`, 3/3). The prior `engine/scripts/check.sh` run ended `ALL PASSED` at 19:47 UTC (`artifacts/p0-5/check.log`); a final rerun is pending.

The 100,000-key harness smoke run completed both max-rate and fixed-rate snapshots with stream verification (`artifacts/p0-5/smoke.csv`). It is a harness check, not a gate cell.

## Stage 2: 1 GB Rust, 200 µs traversal budget

8,620,690 keys × (16-B key + 100-B value) = 1,000,000,040 B of logical payload. One dataset was loaded. Three repetitions per mode, each with a 3-second baseline and a full snapshot window; all six streams passed the T-state, exactly-once verifier. Raw data and machine observations: `artifacts/p0-5/dataset1-rust.csv`, `dataset1-rust.log`, `dataset1-rust/environment.txt`. The benchmark command was `timeout 3600 engine/target/release/p0_5_snapshot 8620690 3 200 artifacts/p0-5/dataset1-rust dataset1`.

| Load | Baseline p99 ns (3 reps) | Snapshot p99 ns (3 reps) | Median p99 ratio | Median throughput ratio | Snapshot duration median | Peak queued buffer median | Gate |
|---|---:|---:|---:|---:|---:|---:|---|
| Max | 1,556 / 1,705 / 1,533 | 2,059 / 2,081 / 1,970 | 1.29× | 0.83× | 34.78 s | 8.39 MB | Pass |
| Fixed 70% of calibrated max | 44,191 / 42,175 / 44,287 | 13,737,983 / 16,261,119 / 62,324,735 | 385.56× | 1.00× | 35.05 s | 5.38 MB | **Fail: p99** |

The fixed-rate source uses scheduled arrivals and records latency from each due time, including backlog. Its exact target rate masks overload in throughput but exposes it in p99. The listed buffer peak is queued bytes; temporary record construction is outside this category.

Median absolute measurements across the same three repetitions (latencies in µs; the ratios above use paired repetitions):

| Load / phase | ops/s | p50 | p99 | p99.9 | max |
|---|---:|---:|---:|---:|---:|
| Max / baseline | 1,287,575 | 0.554 | 1.556 | 8.095 | 149.503 |
| Max / snapshot | 1,057,568 | 0.585 | 2.059 | 13.543 | 701.439 |
| Fixed 70% / baseline | 900,901 | 0.615 | 44.191 | 72.703 | 112.063 |
| Fixed 70% / snapshot | 900,899 | 52.927 | 16,261.119 | 46,333.951 | 48,758.783 |

### Valkey 9.1.2 reference, same 1 GB payload

`artifacts/p0-5/run_valkey_dataset1.sh` ran the 16-B `key:__rand_int__` / 100-B value workload on port 6395, with server and fork child pinned to CPU 0 and the two benchmark processes pinned to CPU 1. Preload `DBSIZE` was 8,620,690. Each phase had 9 GET clients and 1 SET client, with the SET process capped at 4,500 requests/s to keep the observed write share close to 10% (baseline 9.4–12.9%, BGSAVE 12.4–12.6%). Three paired 8-second benchmark windows were taken; BGSAVE began 0.2 seconds into each snapshot window and ran 28–29 seconds, so the benchmark windows sampled its opening 8 seconds. The complete BGSAVE duration and peak RSS were monitored. Raw files, `uptime`, and MHz are in `artifacts/p0-5/dataset1-valkey/`; the uncapped 9:1-client pilot (25% writes at baseline) and 2,400-RPS-cap pilot are retained there separately and excluded from ratios. Server was stopped by port with `SHUTDOWN NOSAVE`; the port refused a subsequent connection.

| Rep | Baseline total ops/s | BGSAVE total ops/s | Throughput ratio | GET p99 base / BGSAVE ms | GET p99 ratio | SET p99 base / BGSAVE ms | Latest fork µs | Peak RSS parent / parent+child MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 47,993 | 20,822 | 0.434× | 0.391 / 3.327 | 8.51× | 0.671 / 3.367 | 46,774 | 1,402 / 2,802 |
| 2 | 35,192 | 18,447 | 0.524× | 0.591 / 3.359 | 5.68× | 0.999 / 3.455 | 52,462 | 1,402 / 2,802 |
| 3 | 34,866 | 18,486 | 0.530× | 0.543 / 3.367 | 6.20× | 0.719 / 3.463 | 52,191 | 1,402 / 2,802 |

Median ratios: throughput **0.524×**, GET p99 **6.20×**, SET p99 **4.82×**. The 8-second BGSAVE windows fail the same ratio thresholds. Parent+child RSS sums process RSS and double-counts shared pages; it is a process-footprint upper bound, not physical unique memory. Valkey uses network clients and Rust uses an in-process generator; **compare ratios, not absolute throughput or latency**. Valkey measurements cover only the opening 8 seconds of each BGSAVE, whereas Rust windows cover the full stream, so the ratios are not identical-duration experiments.

## Stage 3: worst-case write stall with four large strings

`timeout 1800 engine/target/release/p0_5_snapshot --stall 8620690 3 artifacts/p0-5/stall-dataset3` loaded the 1 GB small-key dataset plus one 16, 64, 128, and 256 MiB string. On each active snapshot, SET of an as-yet-unserialised large value synchronously wrote its T-state record. That is the scheme-C write-path worst case. The intentionally aborted stall probes leave no partial files and are not complete snapshots. Raw rows, `uptime`, and MHz: `artifacts/p0-5/stall-dataset3.csv`, `stall-dataset3/environment.txt`.

| Value | SET stall ms (3 reps) | Median stall ms | Effective serialisation MiB/s (median) | Peak queued buffer MiB |
|---:|---:|---:|---:|---:|
| 16 MiB | 67.907 / 71.221 / 68.137 | 68.137 | 234.8 | 16.000 |
| 64 MiB | 403.315 / 411.562 / 413.581 | 411.562 | 155.5 | 64.000 |
| 128 MiB | 835.706 / 838.374 / 848.764 | 838.374 | 152.7 | 128.000 |
| 256 MiB | 1,751.572 / 1,736.121 / 1,728.791 | 1,736.121 | 147.5 | 256.000 |

The effective rate divides value size by the entire SET duration, including copies and entry replacement. These large records exceed the 8 MiB traversal backpressure limit because pre-write serialisation must append unconditionally, as specified.

## Stage 4: 2 GB Rust, 200 µs traversal budget

17,241,380 keys × 116 B = 2,000,000,080 B of logical payload. `timeout 3600 engine/target/release/p0_5_snapshot 17241380 3 200 artifacts/p0-5/dataset2-rust dataset2` completed three repetitions per mode; all six full snapshot streams passed the T-state, exactly-once verifier. Raw data and machine observations: `artifacts/p0-5/dataset2-rust.csv`, `dataset2-rust.log`, `dataset2-rust/environment.txt`. Available memory stayed above 1 GB.

| Load | Baseline p99 ns (3 reps) | Snapshot p99 ns (3 reps) | Median paired p99 ratio | Median paired throughput ratio | Snapshot duration median | Peak queued buffer median | Gate |
|---|---:|---:|---:|---:|---:|---:|---|
| Max | 1,655 / 1,956 / 1,837 | 2,011 / 2,087 / 2,091 | 1.14× | 0.89× | 69.03 s | 8.72 MB | Pass |
| Fixed 70% | 45,791 / 47,487 / 43,935 | 19,742,719 / 4,263,935 / 987,647 | 89.79× | 1.00× | 69.36 s | 8.85 MB | **Fail: p99** |

Median absolute values across the three repetitions (latencies in µs):

| Load / phase | ops/s | p50 | p99 | p99.9 | max |
|---|---:|---:|---:|---:|---:|
| Max / baseline | 1,107,665 | 0.659 | 1.837 | 9.183 | 184.063 |
| Max / snapshot | 981,052 | 0.639 | 2.087 | 15.583 | 2,404.351 |
| Fixed 70% / baseline | 775,194 | 0.663 | 45.791 | 158.463 | 275.711 |
| Fixed 70% / snapshot | 775,194 | 15.175 | 4,263.935 | 19,857.407 | 31,801.343 |

The spike adds no `unsafe` outside `keyspace`. The base `alloc-acct` crate at commit `0a65db2` already contains `unsafe` for the allocator implementation, so the literal acceptance wording “no unsafe outside the keyspace crate” is not satisfied by the inherited workspace. This work does not change that crate.

### Valkey 9.1.2 reference, 2 GB

The same script ran with `17241380` keys and port 6396. Preload `DBSIZE` matched. Three 9:1-client GET/SET pairs used the 4,500-RPS SET cap (observed writes 12.9–13.4% at baseline and 12.4–13.3% during BGSAVE). Each benchmark window was 8 seconds at the start of a 53–54 second BGSAVE. Raw files, `uptime`, and MHz: `artifacts/p0-5/dataset2-valkey/`. The server was stopped by port, and the port refused a subsequent connection.

| Rep | Baseline total ops/s | BGSAVE total ops/s | Throughput ratio | GET p99 base / BGSAVE ms | GET p99 ratio | SET p99 base / BGSAVE ms | Latest fork µs | Peak RSS parent / parent+child MiB |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 34,776 | 17,969 | 0.517× | 0.607 / 3.367 | 5.55× | 1.143 / 3.463 | 105,363 | 2,836 / 5,669 |
| 2 | 34,779 | 17,895 | 0.515× | 0.567 / 3.375 | 5.95× | 0.727 / 3.439 | 106,286 | 2,836 / 5,669 |
| 3 | 33,633 | 18,232 | 0.542× | 0.583 / 3.367 | 5.78× | 0.983 / 3.455 | 103,373 | 2,836 / 5,669 |

Median ratios: throughput **0.517×**, GET p99 **5.78×**, SET p99 **3.51×**. The reference fails the ratio thresholds in its opening 8-second BGSAVE windows. Minimum observed `MemAvailable` was 2,517 MiB, so no cell was aborted. As with 1 GB, compare **ratios only** to Rust because Valkey uses network clients, and remember these windows cover only the start of BGSAVE.

### Traversal budget sweep: 1 GB, 50 µs

`timeout 3600 engine/target/release/p0_5_snapshot 8620690 3 50 artifacts/p0-5/dataset1-b50 dataset1` completed all six verified streams. Raw data and machine observations: `artifacts/p0-5/dataset1-b50/measurements.csv`, `run.log`, `environment.txt`.

| Load | Paired p99 ratios (3 reps) | Median p99 ratio | Median throughput ratio | Median snapshot s | Median peak queued buffer MB | Gate |
|---|---:|---:|---:|---:|---:|---|
| Max | 1.119 / 1.274 / 1.204 | 1.20× | 0.95× | 84.78 | 2.36 | Pass |
| Fixed 70% | 0.575 / 948.338 / 2.727 | 2.73× | 1.00× | 88.50 | 2.82 | **Fail: p99** |

Median absolute values (ops/s; latency p50/p99/p99.9/max in µs): max baseline 1,288,244; 0.558/1.487/7.431/127.615, max snapshot 1,203,695; 0.588/1.849/13.823/3,026.943. Fixed baseline 901,713; 0.606/44.831/72.575/112.383, fixed snapshot 901,713; 0.742/122.239/1,695.743/4,444.159. The fixed-rate p99 ratio varies sharply by repetition, so the 2.73× median should not be read as precise.

### Traversal budget sweep: 1 GB, 1000 µs

`timeout 3600 engine/target/release/p0_5_snapshot 8620690 3 1000 artifacts/p0-5/dataset1-b1000 dataset1` completed all six verified streams. Raw data and machine observations: `artifacts/p0-5/dataset1-b1000/measurements.csv`, `run.log`, `environment.txt`.

| Load | Paired p99 ratios (3 reps) | Median p99 ratio | Median throughput ratio | Median snapshot s | Median peak queued buffer MB | Gate |
|---|---:|---:|---:|---:|---:|---|
| Max | 1.319 / 1.067 / 1.340 | 1.32× | 0.50× | 15.08 | 10.42 | **Fail: throughput** |
| Fixed 70% | 77,741 / 72,722 / 8,885 | 72,722× | 0.76× | 14.47 | 9.05 | **Fail: p99** |

Median absolute values (ops/s; latency p50/p99/p99.9/max in µs): max baseline 1,249,886; 0.570/1.753/8.991/680.959, max snapshot 635,718; 0.642/2.137/14.351/3,176.447. Fixed baseline 874,891; 0.642/50.495/1,033.215/1,157.119, fixed snapshot 662,180; 2,629,828.607/3,672,113.151/3,680,501.759/3,682,598.911. The scheduled fixed-rate stream fell behind by seconds when traversal consumed most executor time.

The first attempt at 2 GB / 1000 µs was interrupted before its first snapshot completed because output stalled near 650 MB amid 23–25% host I/O wait. Its partial file was removed, and its incomplete measurements are excluded (`artifacts/p0-5/dataset2-b1000/ABORTED.txt`). A quiet-machine retry is pending.

## Gate verdict

Pending benchmark measurements. No pass is claimed.

## P0-5b-1: correctness and robustness

Tests and writer hardening only; scheme C, the traversal budget and the `set()` value path are
unchanged. Gate: `engine/scripts/check.sh` ends `ALL PASSED` (fmt; clippy default/jemalloc/
mimalloc; nextest 29/29 workspace and 28/28 jemalloc; Miri 9/9 snapshot tests plus the two
property tests). Log: `artifacts/p0-5b/check.log`.

### Changes per item
1. **Exactly-once under structural change.** New `tests/snapshot_stream.rs::structural_change_exactly_once`
   (file writer → `load` → `verify_exact`) and `proptest_exactly_once_structural` (1,000 seeded
   cases; 8 under Miri; in-memory sink). Both build a chained single-bucket table, then force
   expand, shrink and child-bucket compaction while the snapshot is live and interleave
   traversal, forced rehash, overwrite, delete and expire changes. They assert
   `db.table_capacity()` grew and later shrank and that `db.child_buckets()` fell. Test-only
   hooks added: `Db::table_capacity/child_buckets/rehash_cursor/force_rehash_step`
   (`lib.rs`; `force_rehash_step` advances both `keys` and `expires`) and
   `HashTable::active_capacity/child_buckets` (`table.rs`).
2. **Writer error propagation.** `SnapshotSink::failed` (`lib.rs`), implemented by
   `StreamSink::failed` and exposed as `StreamHandle::failed` (`snapshot_stream.rs`). The
   writer sets `Shared::failed` on any write/fsync/rename error or panic; the executor checks
   it in `record_before_write`, `snapshot_step_budget` and `finish_snapshot` and aborts,
   freeing queued chunks. All mutex locks tolerate poisoning (`Shared::lock_queue/fail/take_error`);
   a writer panic is caught (`catch_unwind`) and never panics the executor.
3. **Temp file + rename.** `writer` writes `<path>.tmp-<pid>`, `write_loop_inner` fsyncs the
   temp, then `rename`s and fsyncs the directory (`temp_path_for`, `fsync_dir`). A failure
   removes only the temp file; an existing dump at `<path>` is untouched. Directory fsync is
   skipped under Miri (unsupported).
4. **CRC64 slicing-by-8.** `crc64` is now the Valkey `crcspeed64little` slice-by-8 loop over
   the nested 8×256 tables (`crc_tables`); `crc64_bytewise` is the reference.
   `crc_slicing8_matches_bytewise` compares them on random buffers up to 4 KiB with nonzero
   incoming CRCs and chained updates. The `123456789 → e9c6d914c4b8d9ca` vector is kept.
5. **Writer accounting.** The writer thread calls `set_thread_slot(WRITER_SLOT)` before any
   work; `snapshot_buffer_accounting_returns_to_baseline` checks `SnapshotBuffer` returns to
   its baseline after a complete snapshot and after an abort.
6. **Harness hygiene** (`benches/p0_5_snapshot.rs`). `/proc/meminfo` moved to a 1 Hz
   `mem-watch` thread that sets `MEM_LOW`; the pacing loop and preload check that flag only. A
   `sample-log` thread prints MHz/load/MemAvailable every 5 s. `--pin <executor>[,<writer>]`
   pins the executor and (by TID lookup) the `snapshot-writer` with `sched_setaffinity`
   (Linux only). Pacing logic is unchanged.
7. **Backpressure deadlock fix.** `StreamSink::append` now flushes `pending` when it reaches
   the backpressure `limit`, not only at the 64 KiB `CHUNK`. Previously, with `limit < CHUNK`
   and a total output smaller than `CHUNK`, `backpressured()` (queued + pending ≥ limit) was
   true forever while `pending` was never flushed, so `snapshot_step_budget` stopped advancing
   and the writer waited on an empty queue — a hang on the abort/error path (found by
   `rename_failure_keeps_existing_dump_and_removes_temp`).

### Results
All nine `tests/snapshot_stream.rs` tests pass under nextest (default and jemalloc) and under
Miri. No exactly-once case failed, so there is no seed/op-sequence finding: scheme C held its
T-state exactly once under forced expand, shrink, compaction and table swap. One design note
for the architect: the item-7 flush is technically a sink-buffer change, adjacent to the P0-5b-2
pacing work; it was required to make any failure path terminate. The `--pin` writer pinning uses
a `/proc` TID lookup because the library does not expose per-writer affinity.
