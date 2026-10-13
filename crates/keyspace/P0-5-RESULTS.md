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
