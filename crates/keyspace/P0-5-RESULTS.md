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

## P0-5b-2: pacing and measurements

Protocol: `vault/02 Architecture/Benchmark Protocol.md` v1. Base engine commit `a9c3c1e`.
Stage 1 started: adding a bounded bucket-step API and replacing the harness's 1 ms cadence
with idle-first slices and a parameterized progress floor. All data for this stage will be
written under `artifacts/p0-5b/`; no benchmark result is claimed yet.

Stage 2 implementation in progress: `ValueRef` sends borrowed bytes directly to stream
framing; an overwritten or deleted Raw SDS is detached and handed to the writer. A moved
record flushes earlier pending bytes before its own header and SDS. Its allocation size is
charged to `SnapshotBuffer` until the writer frees it; abort drains the queue. A separate
hard cap fails the sink and makes the executor abort. Focused tests and Miri remain pending.

The first focused release suite passed 11/11, including moved-SDS abort accounting and cap
abort cleanup. A later small integer-framing test and the burst-arrival hygiene changes
require the final full rerun. The first `check.sh` pass reached Miri property tests after fmt,
Clippy and nextest passed; its final result is still pending at this stage.

Stage 3 harness implementation: Poisson batch arrivals of 64–256 operations replace the
constant-gap source. `snapshot_step_slice` visits at most three bucket batches within a
parameterized slice (10/20/50 µs); idle slack is used first and a parameterized floor (at
least 5%) provides progress under saturation. Pre-repetition logs include load, swap, MHz,
and MemAvailable; the harness waits for load <0.5, and discards a frequency-drop or
swap-growth-disturbed repetition. CSV now includes traversal duty and full
snapshot duration. Measurements remain pending.

`check-pre-final.log` ended `check.sh: ALL PASSED`: Miri's two property tests and all
12 snapshot-stream tests passed (including hard cap, moved abort, and integer framing).
The harness received further quiet-machine and paired-baseline edits during that run, so a
final full rerun is required before benchmark measurements.

Machine note (01:02 UTC): `free -h` showed 7.2 GiB RAM, 5.4 GiB available, and 962 MiB
swap already used before any benchmark. The brief permits recording nonzero swap when it
cannot be cleared. The harness now records starting swap and rejects a rep if it grows by
more than 64 MiB; it still requires load <0.5 and at least 1 GB available. This change
landed during the second check and requires one more final `check.sh` run.
The harness now also treats a failed executor or writer affinity call as an error and waits
briefly for the writer TID to appear, so a requested pinned cell cannot silently run unpinned.

The final `engine/scripts/check.sh` rerun ended `check.sh: ALL PASSED` in
`artifacts/p0-5b/check-final.log` before any long measurement. It included 13/13 snapshot
stream tests under Miri and all release nextest suites. No code changed afterward.

### Stage 4: 1 GB, 20 µs slices (completed)

`artifacts/p0-5b/dataset1-s20-w2/` contains the CSV, machine observations, run log and
summary. Command: `timeout 7500 bash artifacts/p0-5b/run_rust_group.sh dataset1 8620690 20`.
All 12 streams passed the T-state exactly-once verifier; no repetition was discarded. The
executor was pinned to CPU 0, writer to its SMT sibling CPU 2. The configured progress floor
was 5%; reported duty is traversal time divided by the full snapshot window, including writer
completion. The dataset is 1,000,000,040 logical bytes. Values below are medians of three
paired repetitions; latencies are p50/p99/p99.9/max in µs and peak buffer uses decimal MB.

| Load | Baseline p50/p99/p99.9/max | Snapshot p50/p99/p99.9/max | Paired p99 ratio | Throughput ratio | Baseline/snapshot ops/s | Duty % | Snapshot s | Peak buffer MB | Original gate | Restated gate |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---|
| 50% | 102.911/3901.439/8429.567/9150.463 | 148.991/1323.007/2715.647/5685.247 | 0.34× | 1.01× | 522,699/519,912 | 18.73 | 28.21 | 9.11 | PASS | PASS |
| 70% | 124.031/635.903/1329.151/1907.711 | 1055916.031/1788870.655/1795162.111/1798307.839 | 2831.36× | 0.99× | 727,777/720,426 | 6.83 | 76.02 | 5.03 | FAIL | FAIL |
| 90% | 413.183/15081.471/17432.575/18022.399 | 13295943.679/15216934.911/15225323.519/15225323.519 | 958.92× | 0.89× | 926,713/826,061 | 4.82 | 113.90 | 3.98 | FAIL | FAIL |
| Max | 0.676/1.803/8.879/240.511 | 0.801/6.335/18.719/563.711 | 3.52× | 0.76× | 1,102,803/824,853 | 4.94 | 110.05 | 2.31 | FAIL | PASS |

The 70% and 90% open-loop sources accumulated seconds of backlog, while 50% stayed below
its own baseline p99. The max-rate original gate fails p99, but the +100 µs restatement
passes. The machine began this group with 894 MiB swap already in use; it rose by about
22 MiB during the group, below the 64 MiB per-repetition discard threshold. Available
memory remained above 4.2 GB in the sampled run log. No Valkey comparison or 16 GB
projection is inferred from this single group.

The stopped `artifacts/p0-5b/dataset1-s10-w2/` run has **rep 1 only** and is
partial. Its 3 s baselines and CPU 2 writer placement share the confounds
diagnosed below; it is retained as raw data and excluded from final medians.

### Addendum diagnostics (2026-10-12)

**D1, long max-rate baseline.** With 8,620,690 keys on CPU 0, the first 3.001 s
delivered 1,312,963 ops/s; the full 110.000 s delivered 1,467,422 ops/s
(161,416,411 operations). CPU 0's `scaling_cur_freq`, sampled every 5 s,
stayed at about 2.0–2.1 GHz, and successive 5 s rates after warmup were
1.44–1.50 million ops/s. This run shows no sustained thermal decline; the
short baseline actually understated the long-run rate by 10.5%. The earlier
3 s baselines are still incomparable to full snapshot windows. Raw timeline:
`artifacts/p0-5b/diagnostics/d1/run.log`.

**D2, writer placement (one max-rate snapshot each, 1 GB, 20 µs).** Every
on-disk stream passed exactly-once verification. CPU 0 was pinned for all runs;
"unpinned" below refers to the writer. The 5 s rates and CPU 0 frequencies are
in each run's `run.log` under `artifacts/p0-5b/diagnostics/`.

| Writer | Ops/s | Snapshot s | p99 µs | Duty % | Median 5 s CPU 0 MHz | Peak buffer MB |
|---|---:|---:|---:|---:|---:|---:|
| CPU 1 (other core) | 1,180,113 | 83.44 | 4.295 | 4.65 | 2,350 | 0.22 |
| CPU 2 (SMT sibling) | 915,421 | 105.78 | 6.419 | 4.84 | 2,400 | 8.37 |
| Unpinned | 891,853 | 81.52 | 12.015 | 4.76 | 2,400 | 1.51 |

CPU 1 improved snapshot-mode throughput by 29% over CPU 2 despite a slightly
lower sampled CPU 0 clock. Select CPU 1 for the corrected matrix. The duration
of the unpinned run was shorter despite its lower ops/s, so duration alone does
not identify capacity in these independently mutated datasets.

**D3, discarding in-memory sink.** With no writer thread or stream I/O, the
same max-rate traversal finished in 44.45 s at 1,395,652 ops/s, p99 3.095 µs,
5.00% traversal duty, and median 5 s CPU 0 frequency 2,100 MHz. This is 95%
of D1's long baseline capacity and 18% faster than D2's CPU 1 writer run;
the executor-side hook, version checks and traversal alone do not explain the
CPU 2 loss. This sink drops moved values on the executor, so it is a diagnostic
ablation, not a durability measurement. Raw timeline:
`artifacts/p0-5b/diagnostics/d3/run.log`.

### Corrected reduced matrix: 1 GB, 20 µs

`check-final2.log` ended `check.sh: ALL PASSED` after the diagnostic and
paired-window harness edits. The writer was pinned to CPU 1. Each of these
12 on-disk snapshots passed the T-state exactly-once verifier. Baseline and
snapshot windows were matched within 1 µs for each pair; no repetition was
discarded. Numbers are medians of three paired repetitions, with latency in
µs, peak `SnapshotBuffer` in decimal MB, and ratios computed pairwise.
Five-second CPU 0 MHz and ops/s timelines, pre-run hygiene, and throttle flags
are in `artifacts/p0-5b/dataset1-s20-w1/run.log` and the CSV.

| Load | Baseline p50/p99/p99.9/max | Snapshot p50/p99/p99.9/max | p99 ratio | Throughput ratio | Base/snap ops/s | Duty % | Snapshot s | Peak MB | Original | Restated |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---|
| 50% | 100.991/468.479/790.527/2791.423 | 115.711/673.279/1184.767/2648.063 | 1.38× | 1.00× | 553,762/553,761 | 18.17 | 27.36 | 8.44 | PASS | PASS |
| 70% | 127.743/785.407/8052.735/13418.495 | 179.455/3446.783/19726.335/24264.703 | 3.13× | 1.00× | 778,209/778,209 | 15.29 | 31.10 | 9.59 | FAIL | FAIL |
| 90% | 229.887/12984.319/25477.119/27639.807 | 1129.471/262668.287/272105.471/275513.343 | 5.60× | 1.00× | 989,841/989,841 | 8.02 | 53.76 | 8.44 | FAIL | FAIL |
| Max | 0.658/1.504/8.119/439.039 | 0.677/5.551/11.463/357.631 | 3.69× | 0.92× | 1,158,241/1,062,355 | 4.91 | 89.54 | 2.24 | FAIL | PASS |

The 70% p99 was variable: one repetition reached 78 ms despite a matched
baseline, while the other two were much lower. The 90% source built backlog
in two repetitions; in the third its p99 was 263 ms. The paired windows and
CPU 1 writer remove the diagnosed confounds but do not make the 70% gate pass.

At 1 GB / 70% / 10 µs, the three valid pairs (including a separately retried
third pair) had median baseline p99 696.831 µs, snapshot p99 1577.983 µs,
pairwise p99 ratio 2.26×, throughput ratio 1.00×, duty 13.03%, duration
28.47 s, and peak buffer 8.65 MB: both gate readings FAIL. The original
third repetition stopped after ten minutes without load <0.5; a first retry
was discarded when swap grew >64 MiB. The retained combined CSV is
`artifacts/p0-5b/dataset1-s10-w1/measurements-combined.csv`; the stopped and
discarded logs remain in their original directories.

At 1 GB / 70% / 50 µs, three verified pairs gave median baseline p99
685.055 µs, snapshot p99 5476.351 µs, pairwise p99 ratio 7.99×,
throughput ratio 1.00×, duty 12.48%, duration 28.63 s and peak buffer
8.69 MB: both gate readings FAIL. Raw data is in
`artifacts/p0-5b/dataset1-s50-w1/`.

### Corrected reduced matrix: 2 GB, 20 µs

All nine retained on-disk snapshots passed the T-state exactly-once verifier.
The first max-rate attempt was discarded for >64 MiB swap growth; the next
three cells of repetition 1 were valid. The initial group then timed out
waiting for load <0.5 before repetition 2. Two valid repetitions were run in
`dataset2-s20-w1-retry/` and renumbered into
`artifacts/p0-5b/dataset2-s20-w1/measurements-combined.csv`. Every retained
baseline matched its snapshot window. Latencies below are µs, buffer peaks
are decimal MB, and figures are medians of three paired repetitions.

| Load | Baseline p50/p99/p99.9/max | Snapshot p50/p99/p99.9/max | p99 ratio | Throughput ratio | Base/snap ops/s | Duty % | Snapshot s | Peak MB | Original | Restated |
|---|---|---|---:|---:|---:|---:|---:|---:|---|---|
| 50% | 102.655/491.007/839.679/2738.175 | 137.087/994.815/167116.799/179306.495 | 1.57× | 1.00× | 531,355/531,354 | 25.60 | 49.04 | 9.26 | PASS | PASS |
| 70% | 136.575/751.615/1857.535/6123.519 | 243.711/2275.327/22298.623/40075.263 | 3.03× | 1.00× | 745,553/745,552 | 17.57 | 52.69 | 9.22 | FAIL | FAIL |
| Max | 0.682/1.586/8.255/458.239 | 0.717/5.919/12.031/447.231 | 3.73× | 0.90× | 1,120,045/1,011,419 | 4.94 | 186.37 | 5.24 | FAIL | PASS |

The first valid 50% baseline had a 5.29 s p99 and the first valid 70%
snapshot had a 2.69 s p99; the medians reflect the other two repetitions.
These tails are retained in raw data as evidence of run-to-run variability.

### Large-value SET stall (1 GB base, writer CPU 1)

Three repetitions per size in `artifacts/p0-5b/stall-w1/`; medians below.
The hook moved the old Raw SDS to the writer and was far below the 10 ms
required limit at 256 MiB. `replace_ms` still includes allocation and copying
the new value on the executor.

| Value MiB | Hook ms | Replace ms | Whole SET ms | Peak buffer MiB |
|---:|---:|---:|---:|---:|
| 16 | 0.007 | 16.821 | 16.828 | 16.00 |
| 64 | 0.009 | 69.781 | 69.790 | 64.00 |
| 128 | 0.010 | 140.859 | 140.870 | 128.00 |
| 256 | 0.010 | 276.313 | 276.327 | 256.00 |

### Fair Valkey reference

**Informational only: the gate is against our own in-process baseline, not against
Valkey.** Collected with `artifacts/p0-5b/run_valkey_fair.sh` on
`reference/valkey-9.1.2/src/valkey-server`, 9 GET + 1 capped-SET client, 90 s windows,
BGSAVE started 0.2 s in, three paired repetitions. For the first three cells the
server is pinned to CPU 0, BGSAVE (`--bgsave-cpulist`) to CPU 2 — the executor's SMT
sibling — and the benchmark to CPUs 1 and 3; the fourth (`-w1`) puts BGSAVE on CPU 1
and the benchmark on CPU 3 only, the other-core ablation that matches the Rust writer
on CPU 1. Medians of three reps; numbers were re-checked against the raw
`*-bgsave-start/end.txt`, `*-stats.txt`, `*-persistence.txt` and `*-rss-kb.tsv`.
`valkey-dataset1-default` is discarded: rep 1 tripped the MHz/swap discard and its
snapshot window ended before BGSAVE finished; `valkey-dataset1-default2` aborted
during its first snapshot (no `bgsave-end`, a server process briefly left behind) —
both excluded.

| Cell (keys, compression) | Reps | GET p99 base→BGSAVE ms (ratio) | SET p99 ratio | Throughput base→BGSAVE ops/s (ratio) | BGSAVE s | latest_fork_usec | rdb_last_cow_size MiB | Peak RSS parent / parent+child MiB |
|---|---:|---|---:|---|---:|---:|---:|---:|
| dataset1-default3 (8,620,690, yes) | 3 | 0.439→0.623 (1.42×) | 1.30× | 39,210→29,779 (0.76×) | 43.5 | 53,106 | 746.7 | 1,422 / 2,842 |
| dataset1-nocompress (8,620,690, no) | 3 | 0.447→0.575 (1.25×) | 1.16× | 39,119→32,250 (0.82×) | 24.0 | 52,355 | 516.7 | 1,422 / 2,841 |
| dataset2-default (17,241,379, yes) | 3 | 0.455→0.615 (1.33×) | 1.20× | 37,320→29,575 (0.79×) | 87.3 | 119,333 | 1,497.8 | 2,836 / 5,669 |
| dataset1-w1 (8,620,690, yes; bgsave CPU 1) | 3 | 0.415→0.679 (1.64×) | 1.25× | 44,313→32,008 (0.72×) | 48.3 | 57,832 | 898.3 | 1,422 / 2,842 |

Two differences must be stated with any comparison. (1) **Valkey fsyncs the dump every
4 MB** (`REDIS_AUTOSYNC_BYTES = 1024*1024*4`, `server.h:218`, applied by
`rioSetAutoSync` in `rdb.c`), so its BGSAVE pays periodic disk flushes; our Rust stream
writes to the `/tmp` RAM disk. (2) **Write rates and servers differ**: the Valkey SET
client is capped at 3,500 rps (observed 8–11% of ops) while the Rust fixed-rate cells
offer 10% SET as Poisson batches, and Valkey serves network clients. The parent+child
RSS sums process RSS and double-counts shared pages, so it is a footprint upper bound,
not unique physical memory. The `-w1` benchmark runs on one logical CPU, so its absolute
throughput is not comparable to the two-CPU cells; only ratios carry across. All four
snapshot windows ran at a lower CPU 0 clock than their baselines (1,763–1,806 vs
1,895–2,021 MHz sampled), each within the script's 15% discard. Valkey's own BGSAVE
halved throughput and raised p99 several-fold in these windows; **that is not a
justification for our gate failures** — the Rust gate is our own baseline.

## P0-5b-2 verdict

The pre-registered **original gate** is p99 ≤ 2× baseline **and** throughput ≥ 0.6×.
The proposed **restatement** is p99 ≤ max(2× baseline, baseline + 100 µs) **and**
throughput ≥ 0.6×. Both readings are given below, side by side, with no choice made
between them. All Rust cells are 20 µs slices unless noted, writer on CPU 1, from the
corrected reduced matrices (1 GB `dataset1-s20-w1`, 2 GB `dataset2-s20-w1`).

| Rust cell | Baseline p99 µs | Snapshot p99 µs | p99 ratio | Throughput ratio | Original gate | Restated gate |
|---|---:|---:|---:|---:|---|---|
| 1 GB, 50% | 468.479 | 673.279 | 1.38× | 1.00× | PASS | PASS |
| 1 GB, 70% | 785.407 | 3,446.783 | 3.13× | 1.00× | **FAIL (p99)** | **FAIL (p99)** |
| 1 GB, 90% | 12,984.319 | 262,668.287 | 5.60× | 1.00× | **FAIL (p99)** | **FAIL (p99)** |
| 1 GB, max | 1.504 | 5.551 | 3.69× | 0.92× | **FAIL (p99)** | PASS |
| 1 GB, 70%, 10 µs | 696.831 | 1,577.983 | 2.26× | 1.00× | **FAIL (p99)** | **FAIL (p99)** |
| 1 GB, 70%, 50 µs | 685.055 | 5,476.351 | 7.99× | 1.00× | **FAIL (p99)** | **FAIL (p99)** |
| 2 GB, 50% | 491.007 | 994.815 | 1.57× | 1.00× | PASS | PASS |
| 2 GB, 70% | 751.615 | 2,275.327 | 3.03× | 1.00× | **FAIL (p99)** | **FAIL (p99)** |
| 2 GB, max | 1.586 | 5.919 | 3.73× | 0.90× | **FAIL (p99)** | PASS |

The restatement only changes the **max-rate** cells, because `baseline + 100 µs` exceeds
`2× baseline` only when the baseline p99 is sub-100 µs (1.5 µs → bound 101.5 µs vs 3 µs).
The fixed-load cells have baseline p99 of hundreds of µs to ms, so the two readings
agree: **50% passes at both sizes; 70% and 90% fail both.** Throughput passes everywhere
(the open-loop source targets a fixed rate; its ~1.00× is by construction — see caveats).

### Fable's CONDITIONAL conditions

1. **Pass at 50% and 70% load with slices ≤ 20 µs — NOT met.** 50% passes at 1 GB
   (1.38×) and 2 GB (1.57×), but 70% fails both (3.13× and 3.03×), as does 90% (5.60×).
2. **Duration ≤ 3× the max-rate duration and ≤ ~2× Valkey's fair BGSAVE — met at 70%.**
   1 GB 70% ran 31.10 s vs max-rate 89.54 s = 0.35× (≤ 3×) and vs Valkey 1 GB fair
   BGSAVE 43.5 s = 0.71× (≤ 2×). 2 GB 70% ran 52.69 s vs max-rate 186.37 s = 0.28× and
   vs Valkey 2 GB 87.3 s = 0.60×. (At max rate itself, 1 GB takes 89.54 s, 1.03× the
   2×Valkey bound — marginally over.)
3. **Hook ≤ 10 ms at 256 MiB — met.** `stall-w1` median hook = **0.010 ms** at 256 MiB
   (16/64/128/256 MiB: 0.007/0.009/0.010/0.010 ms).
4. **Cap + abort in place — implemented, with an open review defect.** The hard buffer
   cap fails the sink and the executor aborts (`SnapshotSink::failed`; `snapshot_step_budget`
   / `finish_snapshot` check it). But the Opus review CRITICAL 1 (architect-verified) found
   that a cap trip does not stop `finish_snapshot → finish(true)` from committing the
   incomplete dump with a valid trailer. The mechanism exists; the commit path is wrong.

### Capacity arithmetic at 70%

From the max-rate snapshot cell (1 GB, writer CPU 1): snapshot-mode throughput
**1,062,355 ops/s at 4.91% duty**; the long no-snapshot baseline (D1) is 1,467,422 ops/s.
The 70% source offers **778,209 ops/s** (= 73% of the max-rate snapshot capacity) and
runs at **15.29% duty**. Reserving nothing else, the capacity available at that duty is
about `1,062,355 × (1−0.1529)/(1−0.0491) = 946,300 ops/s`, so the offered load is only
**~82%** of snapshot-mode capacity. Even subtracting the 5% progress floor, offered load
fits. **The 70% gate failure is therefore a tail-latency effect, not aggregate
saturation**: the closed-loop rate is met on average (~1.00×) while p99 accumulates
slice and writer-induced stalls (one 1 GB / 70% rep reached 78 ms).

### D2 finding: a writer on another core still costs throughput at max rate

Moving the writer off the executor's SMT sibling onto CPU 1 (another physical core)
helped (D2: 1,180,113 ops/s on CPU 1 vs 915,421 on CPU 2, +29%) but did **not** restore
full throughput. Against the same traversal into a **discarding in-memory sink with no
writer** (D3: 1,395,652 ops/s), the CPU 1 writer still costs **15.4%**; against the D1
no-snapshot baseline (1,467,422 ops/s) it costs **19.6%**. So "another core" removes the
SMT penalty but leaves a real snapshot-mode throughput cost, consistent with the 0.90–0.92×
max-rate throughput ratios in the matrix.

### 16 GB duration projection

Max-rate snapshot durations scale near-linearly with dataset size: 1 GB = 89.54 s,
2 GB = 186.37 s (2.08× for 2× data). Projecting 16 GB: `16 × 89.54 s = 1,433 s ≈ 23.9 min`
or `8 × 186.37 s = 1,491 s ≈ 24.9 min`, i.e. **~24–25 min at max rate**, the binding case
because duty is lowest there. Effective rate is `1000 MB / 89.54 s = 11.2 MB/s`, or
**2.27 MB/s per executor-%** at the 4.91% max-rate duty. At 70% duty is higher, so
`8 × 52.69 s ≈ 422 s ≈ 7.0 min` — not binding. The projection assumes linearity and no
thermal decline (D1 saw none over 110 s, but 25 min is untested).

### Measurement caveats (Opus review MEDIUM/LOW; fixed in P0-5b-3 for future runs)

- **Open-loop windows end at writer completion (MEDIUM 3).** Due-but-unserved ops are
  never recorded, so the snapshot p99 is **understated** and open-loop throughput is
  **≈1.00× by construction**. The 50/70/90% p99 ratios are lower bounds on the true delay.
- **Baseline always ran after the snapshot (MEDIUM 4).** No quiet check precedes the
  baseline, and the MHz discard is one-sided: the `quiet_before` MHz is ignored and only
  a baseline→snapshot fall is rejected, so a systematically warmer baseline cannot be
  caught. Possible bias toward passing.
- **Slices bound batches, not bytes (MEDIUM 5).** A 256 MiB value visited by the traversal
  makes one nominal "20 µs" slice cost ~100 ms+; the matrix never exercises this.
- **max_rate calibrated from a 3 s burst (LOW 6).** It understates sustained capacity by
  ~10.5% (D1), so the "70%" cells really offer ~63% of sustained max.

### Risks

- **16 GB duration**: ~25 min at max rate on this 4.5 W, 2-core machine; linear
  extrapolation, untested at that size.
- **Container-size stalls**: `HSET` on a large, not-yet-visited hash must copy the whole
  hash, so a single write can stall the executor well beyond the slice/J hook budget.
- **Slow replica → unbounded hook output**: the record hook can outrun the writer; the
  hard cap must trip and the snapshot abort (the commit-path defect above makes that
  abort unsafe today).
- **Replace time at 256 MiB = 276 ms** on the executor (`stall-w1`): the hook is 0.010 ms,
  but allocation + copy of the new value is on the client write path.

## P0-5b-3: review fixes

Fixes for the Opus/DeepSeek reviews of the P0-5b-2 diff. Gate (round 1):
`engine/scripts/check.sh` ends `ALL PASSED` including Miri
(`artifacts/p0-5b3/check.log`). Round 2 (Opus re-review): gate re-run at
`artifacts/p0-5b3/check-round2.log`.

| # | Finding | Change (file:function) | Test |
|---|---------|------------------------|------|
| 1 | CRITICAL: a hard-cap trip during the final drain still reaches `finish(true)` → the writer writes the trailer and renames over a good dump | `src/lib.rs:Db::finish_snapshot` re-checks `failed()` after the drain and aborts; `src/snapshot_stream.rs:write_loop_inner` refuses to write the trailer/rename when `!success \|\| shared.is_failed()` and removes the temp file | `tests/snapshot_stream.rs:failed_snapshot_never_replaces_good_dump` |
| 2 | HIGH: writer failure leaves queued chunks charged (incl. moved SDS) forever | `src/snapshot_stream.rs:Shared::drain_remaining` (idempotent, under the queue lock), called from `write_loop` on error, `StreamHandle::wait` and `StreamHandle::drop`; test hook `test_hold_writer`/`test_fail_writer` | `tests/snapshot_stream.rs:writer_failure_leaves_no_queued_accounting` |
| 3 | LOW: `value_ref`'s SAFETY comment is false for a detached Raw entry (null word read as `Integer(0)`); missing SAFETY at the raw read; unbounded output lifetimes | `src/entry.rs:EntryPtr::value_ref` now matches on encoding and on a detached Raw entry does `debug_assert!` + `panic!` (never misread); SAFETY comment added on the `read_sds` call; `value_bytes`/`value_ref` are now `unsafe fn` with a `# Safety` contract and callers carry SAFETY comments (`lib.rs:get_ref`, `record_before_write`, `snapshot_step`; `entry.rs:allocation_bytes`) | `src/entry.rs:value_bytes_none_on_detached_raw`, `value_ref_panics_on_detached_raw` |
| 4a | Test gap: no on-disk order check | `tests/snapshot_stream.rs` parses the stream and asserts `SELECTDB → pending records → moved record` | `moved_record_follows_selectdb_and_pending_records_in_order` |
| 4b | Test gap: multi-DB moved record | db 0 is hard-coded (`KvStore::db` returns `None` for 1+) — skipped and documented | `only_db_zero_is_addressable` |
| 4c | Test gap: moved path not exercised under structural change | `run_random_case` values are >252 B Raw for 1 in 4 keys, so overwrite/delete take the moved path during expand/shrink | `proptest_exactly_once_structural` |
| 4d | Test gap: sink/handle dropped without finish/abort | `StreamHandle::drop` never joins a blocked writer (detaches) and drains queued chunks when failed | `drop_without_finish_or_abort_is_clean` |
| 4e | Test gap: `entry_bytes` not checked exactly | deletes all Raw values during a snapshot and asserts `memory().entry == baseline` exactly | `entry_bytes_returns_exactly_to_baseline` |
| 5a | MEDIUM: open-loop windows end when the writer finishes, dropping due-but-unserved ops | `benches/p0_5_snapshot.rs:run` records `window_end` and keeps serving until the batch due past it; baseline symmetric | smoke run (`artifacts/p0-5b3/smoke.log`) |
| 5b | MEDIUM: baseline always second, no quiet check before it, one-sided MHz discard, `quiet_before` MHz ignored | `run_bench` alternates pair order by rep, calls `quiet_before` before *each* run, and discards two-sided via `mhz_skewed` on the pre-run MHz | smoke run log (`paired,...,throttled=true` → `discard`) |
| 5c | LOW: `max_rate` calibrated from a 3 s burst | `CALIBRATION_SECS = 30`, logged as `calibration,...` | smoke run log (`calibration,seconds=30.000`) |

### Round 2 (Opus re-review of the P0-5b-3 change)

| # | Finding | Change (file:function) | Test |
|---|---------|------------------------|------|
| 1 | HIGH: base-first pairs compared a fixed 3 s baseline with an N-second snapshot | `benches/p0_5_snapshot.rs:run_bench` now gives the baseline the same window: the snapshot's own duration in snap-first order, and this mode's previous valid snapshot duration (or a throwaway snapshot) in base-first order; logs `snap_window_s`/`baseline_window_s`/`window_ratio` and discards the pair at `window_ratio > 5%` | 2-rep smoke, `smoke-r2p.log`: `rep=1 order=snap_first window_ratio=0.000`, `rep=2 order=base_first window_ratio=0.005` |
| 2 | MEDIUM: in-run throttling no longer detected | `run_bench` applies `mhz_skewed` to `snap.cpu0_mhz_median` vs `baseline.cpu0_mhz_median` as well as the pre-run idle readings | smoke log shows the two-sided rule firing then a valid pair |
| 3 | MEDIUM: `drop_without_finish_or_abort_is_clean` was vacuous (nothing queued) | test now holds the writer, queues moved chunks, asserts `queued_bytes() > 0`, drops the handle and db, and polls a bounded timeout back to baseline | `tests/snapshot_stream.rs:drop_without_finish_or_abort_is_clean` |
| 4 | MEDIUM: writer-side commit guard untested | cap trips inside `finish(true)`'s final `flush_pending` (~27 KiB pending, limit 1 MiB, hard cap 16 KiB), after the Db re-check | `cap_trip_in_finish_flush_keeps_good_dump` (RED with the writer failure checks disabled: the truncated dump replaced the good one) |
| 5 | MEDIUM: constant temp name → a detached writer could corrupt the next dump | `snapshot_stream.rs:temp_path_for` appends a process-wide counter; `writer_with_cap` opens with `create_new` | `concurrent_snapshots_same_path_do_not_interfere` |
| 6 | LOW: residual leak after a writer failure | `Shared::complete` drains when `!success \|\| is_failed()`; `StreamSink::record_raw` returns early once `completed` | covered by the cap-trip and writer-failure tests |
| 7 | LOW: incomplete `# Safety` contracts; safe `value()` on a detached Raw was UB | `entry.rs` docs now state the Raw value must not be detached/freed while the slice lives; `value()` panics on a detached Raw like `value_ref`; redundant `debug_assert!` removed | `entry.rs:value_panics_on_detached_raw` (RED without the check: SIGSEGV) |
| 8 | LOW: test hooks were `pub` (harmful in production) | `test_hold_writer`/`test_fail_writer` gated behind the `test-hooks` cargo feature, enabled only via the crate's self dev-dependency | hook-using tests still compile/pass; production build has no hooks |
| 9 | LOW: structural proptest never proved a move happened | `run_random_case` counts `ValueRef::Moved` via the sink's `record_raw` and asserts `> 0`; a deterministic Raw overwrite before the first scan makes it happen | `proptest_exactly_once_structural` (RED with the assertion: "got 0 moves", revealing the gap) |


### Known limitations

- **Slice overrun on huge values or long chains (Opus MEDIUM 5, out of scope).** A slice
  bounds the number of scan batches, not bytes: a 256 MiB value visited by the traversal
  makes one nominal "20 µs" slice cost ~100 ms+, and one `collect_bucket` walks the whole
  child-bucket chain. Not measured in the matrix; not fixed here.
- **Multi-DB moved records are untested** because the store is single-database (`Db`
  hard-codes db 0 in `record_raw`).
- **Detached writer on `StreamHandle::drop`.** `Drop` deliberately does not join a writer
  that is still waiting for the sink to finish (avoiding a hang); the sink owner is
  expected to finish/abort. The smoke harness shows the temp file is removed once the
  (detached) writer wakes.

### P0-5b-3 smoke runs

Round 1 (one short smoke, per the brief): 1,000,000 keys (~139 MB entry), 1 rep, mode
`max`, 20 µs slice, floor 0.05. Log: `artifacts/p0-5b3/smoke.log`.

Round 2 (2 reps, both pair orders): same dataset, `--pin 0,1` so `cpu0_mhz` reflects the
pinned executor. rep 1 (snap-first) matched windows exactly (`window_ratio=0.000`); rep 2
(base-first) first drifted past the 5% window guard (discarded) and then passed with
`window_ratio=0.005`. Log: `artifacts/p0-5b3/smoke-r2p.log`.



## P0-5b-4: bench harness v2 and snapshot loose ends

Round 1 (commit `2e16bf7`) fixed the original review
(`artifacts/p0-5b3/opus-review-round2.md`): per-interval (250 ms) pair matching, pinned-CPU
MHz, throwaway-path deletion, temp-file sweep/EEXIST retry, the structural proptest and the
drop test. Round 2 fixes the follow-up review `artifacts/p0-5b4/opus-review.md`.

Gate: `engine/scripts/check.sh` ends `ALL PASSED` including Miri
(`artifacts/p0-5b4/check-round2.log`; nextest 47/47 + 46/46, Miri 17 + 2 + 24). The host was
shared with a heavily loaded peer, so Miri ran with `MIRI_TIMEOUT=7200` (default 3600) and
the smoke with `P0_5_QUIET_LOAD=25` (default 0.5); both are opt-in, logged overrides.

| # | Finding | Change (file:function) | Test / evidence |
|---|---------|------------------------|-----------------|
| M1 | Ops due before the window cut were dropped, biasing the snapshot | `benches/p0_5_snapshot.rs:run` attributes each op to the interval of its due time (`op_start`) and keeps recording every op due before `window_end`; only tail *time* leaves `secs` | smoke fixed90: baseline and snapshot each serve all 18,597,619 (rep1) / 20,073,005 (rep2) due ops |
| M2 | MHz compared mismatched windows; NaN passed silently | MHz samples are timestamped; `Stats::mhz_window` medians them over the matched window; fewer than 3 samples or non-finite → `discard,...,reason=mhz_unverified` | smoke paired lines: 14-160 samples/run, e.g. `mhz_ratio=1.000` |
| M3 | ~221 KiB per 250 ms interval (~0.9 MB/s) | `HIST_SIGFIG=2` and a reset/reuse pool (`take_hist`/`recycle_hist`, `into_windowed`, `Stats::recycle`) | smoke `hist_mem`: 221,184 B/hist (884,736 B/s) → 30,720 B/hist (122,880 B/s) |
| L4/5 | sweep deleted other processes' temps; EEXIST test never reached the retry | `writer()` sweeps only our pid; `sweep_impl` matches only `<stem>.tmp-<digits>-<digits>`; full sweep kept in `sweep_stale_temp_files`; the retry factor `create_temp_exclusive` is tested directly via `test_create_temp_exclusive` | `eexist_is_removed_and_retried`, `writer_sweeps_its_own_stale_temp`, `full_sweep_removes_only_our_temp_scheme` |
| L6 | a base-first `window_mismatch` re-discarded forever | `prev_snap_secs` is recorded before any discard | `run_bench` |
| L7 | CSV reported the matched window as the snapshot duration; duty used a different window | emit `snapshot_seconds` (real) and `window_seconds` (matched); `duty` uses the matched window's traversal | smoke snapshot row: real 15.119 vs window 15.000 |
| L9 | pinned-CPU read failure fell back to cpu0 silently | `cpu_scaling_mhz` returns `None` and logs once when pinned; the pair is discarded as `mhz_unverified` | smoke `pinned executor_cpu=2`; `cpu2=1700021` |

### P0-5b-4 round-2 smoke

`P0_5_QUIET_LOAD=25 P0_5_MODES=max,fixed90`, 1,000,000 keys, 2 reps, 20 µs, floor 0.05,
`--pin 2,3`: both pair orders and both modes produced a verified pair (fixed90 exercises the
open-loop backlog). The host was saturated (`pre_rep` load1 5-9, swap pressure), so several
pairs were discarded (throttling/swap) and the absolute rates are not meaningful; the
mechanism and matching are what the log shows. Log: `artifacts/p0-5b4/smoke-round2.log`.
