# P0-4 results

Protocol: Benchmark Protocol v1. Valkey: 9.1.2, jemalloc 5.3.0. Rust jemalloc: tikv-jemalloc 5.3.0 with `LG_QUANTUM=3` and cache oblivious disabled. Rust mimalloc: libmimalloc-sys 0.1.49.

## Memory

| Case | Keys (M) | Rust allocator | Entry B/key | Table B/key | Expires B/key | Version B/key | Rust used B/key | Rust RSS MiB | Valkey used B/key | Valkey LUT B/key | Valkey RSS MiB | Ratio | Gate |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|
| a | 1 | jemalloc | 48.00 | 17.46 | 0.00 | 0.00 | 65.46 | 74.8 | 65.58 | 17.46 | 74.0 | 0.998 | pass |
| a | 1 | mimalloc | 48.00 | 17.46 | 0.00 | 0.00 | 65.46 | 92.6 | 65.58 | 17.46 | 74.0 | 0.998 | pass |
| a | 2 | jemalloc | 48.00 | 17.46 | 0.00 | 0.00 | 65.46 | 134.6 | 65.53 | 17.46 | 139.7 | 0.999 | pass |
| a | 2 | mimalloc | 48.00 | 17.47 | 0.00 | 0.00 | 65.47 | 174.6 | 65.53 | 17.46 | 139.7 | 0.999 | pass |
| a | 5 | jemalloc | 48.00 | 14.91 | 0.00 | 0.00 | 62.91 | 312.4 | 62.93 | 14.91 | 317.6 | 1.000 | pass |
| a | 5 | mimalloc | 48.00 | 14.91 | 0.00 | 0.00 | 62.91 | 382.6 | 62.93 | 14.91 | 317.6 | 1.000 | pass |
| a | 7.3 | jemalloc | 48.00 | 12.94 | 0.00 | 0.00 | 60.94 | 432.3 | 60.96 | 12.95 | 437.7 | 1.000 | pass |
| a | 7.3 | mimalloc | 48.00 | 12.94 | 0.00 | 0.00 | 60.94 | 542.6 | 60.96 | 12.95 | 437.7 | 1.000 | pass |
| a | 7.5 | jemalloc | 48.00 | 18.43 | 0.00 | 0.00 | 66.43 | 506.0 | 66.44 | 18.43 | 511.3 | 1.000 | pass |
| a | 7.5 | mimalloc | 48.00 | 18.43 | 0.00 | 0.00 | 66.43 | 672.5 | 66.44 | 18.43 | 511.3 | 1.000 | pass |
| a | 10 | jemalloc | 48.00 | 14.91 | 0.00 | 0.00 | 62.91 | 621.9 | 62.92 | 14.91 | 626.9 | 1.000 | pass |
| a | 10 | mimalloc | 48.00 | 14.91 | 0.00 | 0.00 | 62.91 | 758.6 | 62.92 | 14.91 | 626.9 | 1.000 | pass |
| b | 1 | jemalloc | 52.00 | 17.47 | 8.73 | 0.00 | 78.20 | 90.2 | 78.32 | 26.20 | 87.4 | 0.998 | pass |
| b | 1 | mimalloc | 56.00 | 17.47 | 8.74 | 0.00 | 82.21 | 104.6 | 78.32 | 26.20 | 87.4 | 1.050 | pass |
| b | 2 | jemalloc | 52.00 | 17.46 | 8.73 | 0.00 | 78.20 | 165.4 | 78.26 | 26.20 | 166.8 | 0.999 | pass |
| b | 2 | mimalloc | 56.00 | 17.47 | 8.73 | 0.00 | 82.20 | 202.6 | 78.26 | 26.20 | 166.8 | 1.050 | pass |
| b | 5 | jemalloc | 52.00 | 14.91 | 7.45 | 0.00 | 74.36 | 369.8 | 74.38 | 22.36 | 374.9 | 1.000 | pass |
| b | 5 | mimalloc | 56.00 | 14.91 | 7.45 | 0.00 | 78.36 | 418.6 | 74.38 | 22.36 | 374.9 | 1.054 | pass |
| b | 7.3 | jemalloc | 52.00 | 12.94 | 6.47 | 0.00 | 71.41 | 504.9 | 71.43 | 19.41 | 510.1 | 1.000 | pass |
| b | 7.3 | mimalloc | 56.00 | 12.95 | 6.47 | 0.00 | 75.42 | 586.6 | 71.43 | 19.41 | 510.1 | 1.056 | pass |
| b | 7.5 | jemalloc | 52.00 | 18.43 | 9.21 | 0.00 | 79.64 | 611.4 | 79.66 | 27.65 | 616.7 | 1.000 | pass |
| b | 7.5 | mimalloc | 56.00 | 18.43 | 9.21 | 0.00 | 83.65 | 782.6 | 79.66 | 27.65 | 616.7 | 1.050 | pass |
| b | 10 | jemalloc | 52.00 | 14.91 | 7.45 | 0.00 | 74.36 | 736.6 | 74.38 | 22.37 | 741.7 | 1.000 | pass |
| b | 10 | mimalloc | 56.00 | 14.91 | 7.45 | 0.00 | 78.36 | 829.2 | 74.38 | 22.37 | 741.7 | 1.054 | pass |
| a_num | 1 | jemalloc | 40.00 | 17.47 | 0.00 | 0.00 | 57.47 | 64.9 | 57.59 | 17.47 | 66.2 | 0.998 | pass |
| a_num | 1 | mimalloc | 48.00 | 17.47 | 0.00 | 0.00 | 65.47 | 85.7 | 57.59 | 17.47 | 66.2 | 1.137 | pass |
| a_num | 2 | jemalloc | 40.00 | 17.47 | 0.00 | 0.00 | 57.47 | 118.8 | 57.53 | 17.47 | 124.1 | 0.999 | pass |
| a_num | 2 | mimalloc | 48.00 | 17.47 | 0.00 | 0.00 | 65.47 | 174.6 | 57.53 | 17.47 | 124.1 | 1.138 | pass |
| a_num | 5 | jemalloc | 40.00 | 14.91 | 0.00 | 0.00 | 54.91 | 273.1 | 54.93 | 14.91 | 278.4 | 1.000 | pass |
| a_num | 5 | mimalloc | 48.00 | 14.90 | 0.00 | 0.00 | 62.90 | 382.6 | 54.93 | 14.91 | 278.4 | 1.145 | pass |
| a_num | 7.3 | jemalloc | 40.00 | 12.95 | 0.00 | 0.00 | 52.95 | 374.8 | 52.97 | 12.95 | 380.1 | 1.000 | pass |
| a_num | 7.3 | mimalloc | 48.00 | 12.94 | 0.00 | 0.00 | 60.94 | 542.6 | 52.97 | 12.95 | 380.1 | 1.151 | pass |
| a_num | 7.5 | jemalloc | 40.00 | 18.43 | 0.00 | 0.00 | 58.43 | 446.9 | 58.44 | 18.43 | 452.1 | 1.000 | pass |
| a_num | 7.5 | mimalloc | 48.00 | 18.43 | 0.00 | 0.00 | 66.43 | 672.5 | 58.44 | 18.43 | 452.1 | 1.137 | pass |
| a_num | 10 | jemalloc | 40.00 | 14.90 | 0.00 | 0.00 | 54.90 | 543.0 | 54.92 | 14.91 | 548.4 | 1.000 | pass |
| a_num | 10 | mimalloc | 48.00 | 14.91 | 0.00 | 0.00 | 62.91 | 758.1 | 54.92 | 14.91 | 548.4 | 1.146 | pass |
| c | 1 | jemalloc | 152.00 | 17.46 | 0.00 | 0.00 | 169.46 | 174.4 | 169.60 | 17.47 | 173.5 | 0.999 | pass |
| c | 1 | mimalloc | 160.00 | 17.47 | 0.00 | 0.00 | 177.47 | 194.6 | 169.60 | 17.47 | 173.5 | 1.046 | pass |
| c | 2 | jemalloc | 152.00 | 17.47 | 0.00 | 0.00 | 169.47 | 337.8 | 169.52 | 17.46 | 338.8 | 1.000 | pass |
| c | 2 | mimalloc | 160.00 | 17.46 | 0.00 | 0.00 | 177.46 | 378.6 | 169.52 | 17.46 | 338.8 | 1.047 | pass |

## Arithmetic

- Case (a), 10 M, Rust jemalloc: (629101352 − 872) / 10,000,000 = 62.9100 B/key; entry 480000000/10,000,000 + table 149100480/10,000,000 + expires 0/10,000,000 + version 0/10,000,000.
- Case (a), 10 M, Rust mimalloc: (629117608 − 872) / 10,000,000 = 62.9117 B/key; entry 480000000/10,000,000 + table 149116736/10,000,000 + expires 0/10,000,000 + version 0/10,000,000.
- Case (a), 10 M, Valkey: (630173240 − 969704) / 10,000,000 = 62.9204 B/key.

## Expected-value checks

- a, 10,000,000: Valkey 62.92 vs ≈63 (-0.1%); Rust jemalloc 62.91 vs ≈63.5 (-0.9%).
- b, 10,000,000: Valkey 74.38 vs ≈74 (+0.5%); Rust jemalloc 74.36 vs ≈75 (-0.9%).
- c, 1,000,000: Valkey 169.60 vs ≈170 (-0.2%); Rust jemalloc 169.46 vs ≈170 (-0.3%).

## Missing measurements

None.

## Resize latency (P0-4b)

Changes: (1) `BucketArray::dismiss_rehashed` in `table.rs` ports Valkey `dismissRehashedBucketsIfNeeded`: every 1024 rehashed buckets (16 pages) the latest range is `madvise(MADV_DONTNEED)`-ed (Linux, not Miri; `// TODO(windows)`). An all-zero `Bucket` is an empty bucket (tests `zero_bucket_is_empty`, `dismiss_during_rehash_keeps_data`); lookup, remove, scan skip buckets below `rehash_idx`, and `for_each`/`Drop` read zero buckets as empty. (2) The `jemalloc` feature now enables `tikv-jemalloc-sys/background_threads` (`background_thread:true`); runtime evidence is the bench line `jemalloc_background_thread=Some(true)` from `mallctl("background_thread")` (`Some(false)` in the `jemalloc-nobg` ablation build). Ablation features: `jemalloc-nobg`, `no-dismiss`.

Setup: 10 M keys, `format!("{i:016x}")` keys, 16-byte values, `taskset -c 0`, Benchmark Protocol v1 (load < 0.5 before each run, mid-run MHz check). Raw data: `artifacts/p0-4b/latency/` (Rust, `*.txt`, `*-attempt*.bin` per-op ns), `artifacts/p0-4b/valkey/rep{1,2,3}/` (Valkey). "before" = `artifacts/p0-4/latency/{growth,snapshot}-rep{1,2,3}.txt`. Rows with 3 reps show the median for percentiles and the worst rep for max columns; fix1-only and fix2-only are 1 rep.

| Variant (phase) | p50 ns | p99 ns | p99.9 ns | max (worst rep) | resize-op max | cron max |
|---|---|---|---|---|---|---|
| before, growth | 400 | 4494 | 11484 | 5.81 ms | 5.81 ms | 7.03 ms |
| fix1 only (dismiss), growth | 401 | 4617 | 12139 | 0.29 ms | 0.04 ms | 1.44 ms |
| fix2 only (bg thread), growth | 404 | 4517 | 11715 | 1.01 ms | 1.01 ms | 8.36 ms |
| both, growth | 400 | 4592 | 11982 | 0.40 ms | 0.09 ms | 1.67 ms |
| before, mass delete | 419 | 1473 | 8804 | 6.17 ms | 3.33 ms | 13.4 ms |
| fix1 only, mass delete | 417 | 1464 | 9492 | 6.03 ms | 0.31 ms | 1.23 ms |
| fix2 only, mass delete | 419 | 1465 | 8743 | 4.01 ms | 0.02 ms | 15.2 ms |
| both, mass delete | 419 | 1481 | 9648 | 3.91 ms | 0.20 ms | 4.13 ms |
| before, snapshot growth / delete | 728 / 421 | 11980 / 1479 | 19904 / 8982 | 1.99 ms / 12.8 ms | 1.99 / 12.8 ms | 17 us / 13.9 ms |
| both, snapshot growth / delete | 730 / 419 | 12001 / 1480 | 19805 / 9418 | 0.31 ms / 3.09 ms | 0.31 / 0.29 ms | 6 us / 3.34 ms |
| hashbrown, growth | 212 | 2242 | 6598 | 1.80 s (rep1 > 4.29 s, u32 clamp) | 1.80 s (23 resizes) | n/a |
| Valkey 9.1.2, SET (3 reps) | histogram: 99.99% <= 132 us | | | SLOWLOG 0 / 0 / 2 entries; max 3.03 ms (rep3) | not separable | not observable (see below) |
| Valkey 9.1.2, DEL (3 reps) | | | | SLOWLOG 17 / 21 / 10 entries; max 4.02 / 4.05 / 3.02 ms | not separable | not observable |

Valkey procedure: `valkey-server` pinned to CPU 0 with the flags from the brief plus `--io-threads 1`, client on CPU 1, SET then DEL of 10 M keys via `valkey-cli --pipe`, wait for rehash to finish between phases. `jemalloc-bg-thread yes` confirmed with CONFIG GET. `LATENCY LATEST` shows only the `command` event, matching the SLOWLOG entries (DEL: 3-4 ms max per second bucket; SET: no event in reps 1-2). Valkey cron rehash is not observable from SLOWLOG or the latency monitor; the only sampled cron signals are `INFO debug` `eventloop_duration_cron_sum` (about 0.08-0.10 s total per phase) and `eventloop_duration_max` (4.2-5.2 ms during SET, 8.1-15.8 ms during DEL), which cover a whole event-loop iteration, not just cron.

Memory anchor (case a, 10 M, jemalloc, final code, `artifacts/p0-4b/mem-anchor.txt`): used 62.909 and 62.912 B/key (entry 48.00, table 14.91), RSS 652,070,912 B (621.9 MiB), unchanged from P0-4 (621.9 MiB). Dismissing does not change `used` because jemalloc accounting is by allocation.

Root causes: (a) growth-insert stall (3-5.8 ms) was freeing the whole old table at once when rehash completed (page release); fixed by fix 1 (resize-op max 91 us worst, no op over 0.5 ms in 30 M growth ops across 3 reps). fix 2 alone leaves a 1.0 ms resize op and 8 ms cron. (b) cron stall (up to 13-15 ms) is the same final free; fix 1 reduces it to the budget (1 ms + up to 128 steps overshoot: the budget is only checked every 128 steps exactly as in Valkey `hashtableRehashMicroseconds`, so a single call can overrun by about 0.3-0.7 ms; observed 1.2-1.7 ms in growth). (c) delete-phase stalls of 1-4 ms (about 20 ops over 1 ms per run, from 34 before) are not resize operations (resize-op max 0.04-0.3 ms). They come from jemalloc purging freed entry pages: the extra background thread shares CPU 0 with the main thread under the pinning protocol, so each purge preempts it (Valkey, pinned the same way, shows the same: 10-21 DEL commands over 1 ms, max 4 ms). Control run `taskset -c 0,1` with the final binary (`both-cpu01-exp.txt`): mass delete max 0.53 ms with only 2 ops over 0.5 ms and cron max 1.1 ms, which confirms the CPU-sharing cause.

Verdict against "no op stall > 1 ms" (single CPU, pinned): growth inserts PASS (max 0.40 ms; was 5.8 ms). Mass delete FAIL on one shared core (max 3.9 ms, about 20 ops over 1 ms; was 6.2 ms and 34 ops), but PASS when the background thread has its own core (0.53 ms). Cron rehash: 1.3-1.7 ms in growth and 1.8-4.1 ms in delete on one core, just over the 1 ms target from budget overshoot plus preemption; 1.1-1.3 ms on two cores. Snapshot-active growth PASS (0.31 ms); snapshot delete fails like plain delete (3.1 ms). Relative to Valkey: parity for SET (Valkey SLOWLOG max 3.0 ms in one rep, none in two; ours 0.40 ms max) and parity for DEL (Valkey 3.0-4.05 ms with 10-21 slow commands; ours 3.55-3.91 ms with about 20). hashbrown shows the stop-the-world cost avoided: 1.8 s for the last of 23 resizes.

## Unsafe review fixes (P0-4c)

1. `expires` membership (critical): `normalize_expire` (entry.rs) maps every negative expire to `None`; `Db::set`, `Db::set_expire`, `EntryPtr::new` and `set_expire_in_place` all apply it, so an entry is in `expires` iff `expire().is_some()` (one rule; the -1 sentinel can no longer be stored as `Some`). `Db::debug_check_expires` asserts `expires.len()` equals the count of entries with an expire (debug builds, databases of 256 keys or fewer, since it walks the keyspace). Test `negative_expire_regression` (Miri clean).
2. SDS lengths over 4 GiB: `sds_hdr` has the sdshdr64 class (17 byte header, type 4); `write_hdr`/`read_hdr` split out so the header round trip is tested without allocating 4 GiB (`hdr_class_boundaries`, `hdr_roundtrip_all_classes`, `key_and_value_length_boundaries` for 31/32/252/253/255/256/65535/65536).
3. `EntryPtr`, `HashTable`, `FindRef` are `pub(crate)`. `HashTable::scan` passes `&Self` to the callback; `Db::scan` passes only the entry (no `&mut Db`), so a batch cannot be freed mid-visit. Public `Db` API unchanged and safe.
4. Child-bucket leak: `free_chains` (shared with `Drop`) runs in `finish_rehash` when the old table still has chains. Test `finish_rehash_of_empty_paused_table_frees_chains` (leak-checked by Miri); `drop_while_rehashing_with_chains`.
5. `alloc-acct` `realloc` uses `Layout::from_size_align_unchecked` with a SAFETY comment; no panic path.
6. alloc-acct tests use per-test accounting slots instead of the global total.

Other tests: `set_expire_realloc_while_rehashing`, `set_expire_realloc_during_snapshot`, `snapshot_epoch_wraparound`, `raw_value_roundtrip`, `raw_value_roundtrip_jemalloc_accounting` (feature jemalloc), `dismiss_keeps_every_entry_for_each`. The proptests use 12 cases under Miri (`cfg(miri)`), 10,000 otherwise. `engine/scripts/check.sh` runs fmt, clippy (default/jemalloc/mimalloc), nextest (default and jemalloc), Miri; log in `artifacts/p0-4c/check.log` (Miri about 25 min).

Memory anchor (case a, 10 M, jemalloc, `artifacts/p0-4c/mem-anchor.txt`): delta 629,108,800 B = 62.911 B/key (entry 48.00, table 14.91), RSS 652,095,488 B; unchanged from P0-4 (62.909).
