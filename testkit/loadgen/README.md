# loadgen

ADR-0010 (c) step 4e measurement load generator. Standard library only: no
crates.io dependency.

## Build

```
cargo build -p loadgen --release
```

## Modes

- **Closed loop** (`--mode closed`): `--clients C` connections, each with
  pipeline depth `--pipeline P`, issuing the workload as fast as the server
  allows. Latency is measured from the batch write to each reply.
- **Open loop** (`--mode open`): a fixed aggregate `--rate` requests/second.
  Every request has a scheduled due time (`start + i / rate`); latency is
  `completion - due`, so a stalled server cannot hide queueing behind a
  completion-relative timer (no coordinated omission). When a client falls
  behind it sends the overdue requests immediately and records their
  accumulated due-time latency. The G15(c) probe is this mode with one client,
  pipeline 1 and `rate_ops_s` from the spec.
- **HSCAN loop** (`--mode hscan`): one `HSCAN <key> <cursor> MATCH z* COUNT c`
  command after another on one connection (`cells.G15.L_T_definition`). The
  next command uses the cursor the previous reply returned; a returned `0`
  restarts the pass. `--hscan-count c` is required.

Both closed and open modes record a logarithmic latency histogram (1.01 bucket
ratio, max error 1%) per `--window-ms` window and overall, and print a JSON
summary. Windows are contiguous (zero-count windows included), closed-loop
samples are binned by send time and open-loop samples by due time, and every
request due inside the measurement window is recorded even if it completes
after the window ends. Open-loop summaries carry `send_lag`
(`send - max(due, previous completion on the connection)`) and the old
due-based `due_lag` (`send - due`) beside it. `--require-no-errors` turns any
reply/transport error into exit code 3.

## Clock and files (rig-design §2.0/§2.1)

Every measurement instant is integer nanoseconds of CLOCK_MONOTONIC, anchored
at start (`anchor_mono_ns`) and paired with the kernel boot id (`boot_id`). The
summary keeps the epoch `start_unix_ms` for humans only.

- `--start-file F`: spawn, then wait for `F`; an optional JSON `{"rate": r}`
  overrides the open-loop rate before connecting.
- `--stop-file F`: stop issuing requests when `F` appears (`stop_reason` is
  `stop_file`).
- `--segments-file F`: the driver writes
  `{segments: {name: [start_ns, end_ns]}, first_write_after_ns,
  expected_missing_after_ns, over_threshold_ns}` before the stop file. The
  loadgen classifies every measured request into the segments at the stop
  (closed loop by send time, open loop by due time) and reports the first
  write per key with send >= `first_write_after_ns`.
- `--exit-file F`: after writing the records and summary, the process sleeps
  until `F` appears, so the bracket's root never exits early.
- `--records FILE`: per-request binary log, 16-byte entries:
  `offset_ns u64 LE`, `latency_us u32 LE`, `key_index u24 LE`, `flags u8`
  (`write`, `reply_error`, `expected_missing`, `new_key`).

`expected_missing_after_ns` makes HGET nil and HSET-recreate (a `:1` on an
existing key) expected rather than reply errors after that instant (the L3
adopt). Before it they are errors.

`loadgen aggregate --records F --segments G --anchor-mono-ns N --mode
closed|open` re-derives the same segment statistics offline from those files;
it uses the same pure classifier as the live run. `max_overlap_ms` is the G2
`max_window_rule` max (reply inside the segment while sent before its end;
closed loop only).

## A reply is validated against the workload

HGET must return a bulk of the shape's value size (a nil is a missing field and
therefore an error unless expected missing), SISMEMBER `:1`, SREM `:1`, SADD
of an existing member `:0`, the SADD half of the set write `:1`, HSET an
overwrite `:0`, a new-key HSET `:1`, and HSCAN a cursor plus an empty array.
A RESP error reply (for example WRONGTYPE) is a `reply_errors` entry; a
socket/connect failure is a `transport_errors` entry.

## Workload ops (gate-spec v7)

- hash: HGET/HSET on random existing fields. Writes use `V'(i)`, the shape
  value under tag `'x'` (`cells.G2.hash_write_op`).
- set: SISMEMBER, and the write is `SREM m(i)` immediately followed by
  `SADD m(i)` on the same connection; both are writes
  (`cells.G2.set_write_op`). A plain SADD of an existing member is a no-op and
  is never generated as the write.
- L8: `--new-keys-pct PCT --new-key-prefix P --rep N` makes PCT% of the ops
  `HSET P<N>:<i> f v` with `i` strictly increasing across the run (never-used
  keys).
- R8w: `--r8w prep|op --r8w-key K --r8w-rep N --r8w-field-mib M` sends one
  2-field HSET with `Hb` binary payloads of exactly `M * 1 MiB` each
  (`cells.G2b.over_the_wire`); `prep` expects `:2`, `op` expects `:0`.

## Usage

```
loadgen --spec workload.json --addr 127.0.0.1:6379 \
        --mode closed --clients 50 --pipeline 1 \
        --duration 10 --warmup 1 --seed 1 --window-ms 100 \
        --late-threshold-us 1000
```

`--clients`, `--window-ms` and `--late-threshold-us` are required for a run:
the gate's C, window and late threshold live in the pre-registered spec, not as
tool defaults. When `ops` is absent the workload spec must carry `read_pct`;
`entries_per_key` and `hget_value_bytes` are always required.

```
loadgen --spec workload.json --addr 127.0.0.1:6379 \
        --mode open --rate 50000 --duration 10 --warmup 1 \
        --late-threshold-us 1000
```

```
loadgen --spec workload.json --addr 127.0.0.1:6379 --mode hscan \
        --hscan-count 64 --clients 1 --window-ms 100 \
        --late-threshold-us 1000
```

HSCAN COUNT calibration (R9, per build and T) bisects integer COUNT values to
the target mean latency and prints `{count, mean_us, target_us, trials}`:

```
loadgen --addr 127.0.0.1:6379 --hscan-calibrate-us 1000 \
        --hscan-max-count 4096 --hscan-calibrate-requests 32 --hscan-key KEY
```

`--manifest FILE` reads the dataset manifest's `loadgen_spec` object and
verifies its test vectors before the first request (refusing to run on a
mismatch). `--check-attach` runs one dry BGSAVE and reports
`snapshot_last_clones_attached` against the key count K; the engine may omit
that counter, in which case the report says `field_present: false` and the
peak `snapshot_clones_open` is shown beside it.

Exit codes: `0` ran, `2` bad usage, `1` no requests or request errors (or a
confirmed attach-count mismatch), `3` request errors when `--require-no-errors`
is set. The JSON summary is still printed for exits 1 and 3.

## Workload spec

`scripts/adr10_dataset.py` writes a matching spec next to each cached RDB.

```json
{
  "type": "hash",
  "keys": ["adr10:hash:one"],
  "entries_per_key": 503312,
  "seed": 1,
  "shape": "tiny",
  "read_pct": 90,
  "hget_value_bytes": 8,
  "test_vectors": [
    {"key_index": 0, "entry_index": 0,
     "field_hex": "6630303030303030", "value_hex": "..."}
  ]
}
```

- `keys` are the loadgen-addressed dataset keys; `entries_per_key` is N, the
  count of fields (hash) or members (set) per key. Commands address indices
  `< N` only, so a staggered layout's extra entry `N` (keys `0..k_hi-1`) is
  never touched and an SADD never grows a set.
- `seed` and `shape` (`tiny` / `100b`) select the shared payload functions:
  `H(tag,i) = sha256hex(f"{seed}:{tag}:{i}")`; field names are
  `f` + zero-padded base 36, set members are `m` + base 36 (or 100 B of
  index-derived hex). Set members are never integers.
- `test_vectors` are the manifest's first three entries of key 0, as hex;
  `--manifest` (and `run()`) recompute and verify them before any request.
- `ops` is optional; without it the mix is derived from `type` and
  `read_pct`: HGET/HSET for `hash`, SISMEMBER + SREM/SADD for `set`. The
  supported ops are HGET, HSET, SISMEMBER, SADD, SREM and SETREWRITE (the
  SREM+SADD pair).

## Summary JSON

```
{
  "mode": "open", "clients": 1, "pipeline": 1, "rate": 50000.0, "seed": 1,
  "duration_s": 10.0, "elapsed_s": 9.98, "requests": 499321,
  "errors": 0, "reply_errors": 0, "transport_errors": 0,
  "expected_missing": 0, "late_requests": 0, "throughput_ops_s": 50032.1,
  "window_ms": 100.0, "start_unix_ms": 1760000000000,
  "anchor_mono_ns": 123456789, "start_file_ns": 123456789,
  "measure_start_ns": 1123456789, "stop_ns": 2123456789,
  "boot_id": "...", "stop_reason": "stop_file",
  "records_path": "/run/rep/records.bin", "records_sha256": "...",
  "overall": {"count": 499321, "p50_ms": 0.08, "p99_ms": 0.4,
              "p999_ms": 1.2, "max_ms": 3.1},
  "send_lag": {"count": 499321, "p50_ms": 0.003, ...},
  "due_lag": {"count": 499321, "p50_ms": 0.003, ...},
  "windows": [{"t_ms": 0.0, "count": 5001, "p50_ms": 0.08, ...}],
  "segments": {"nosave": {"start_ns": ..., "end_ns": ..., "count": ...,
                          "throughput_ops_s": ..., "p50_ms": ...,
                          "p99_ms": ..., "max_ms": ...,
                          "max_overlap_ms": ..., "over_threshold_count": ...}},
  "first_write": {"per_key": [{"key_index": 0, "src": "loadgen",
                               "send_ns": ..., "latency_ms": ...}],
                  "first_write_ms": 0.5},
  "hscan_count": null,
  "error_samples": []
}
```

Percentiles are nearest-rank over the merged per-window histograms; `max` is
exact. The `t_ms` of a window is its start relative to the end of warmup.

## Tests

`cargo test -p loadgen --release` covers the histogram error bound, RESP parsing
and pipelined replies, the spec parser, the anchor, records and aggregate, the
HSCAN cursor/calibration, the R8w payloads, and synthetic-server scenarios:
closed-loop throughput, due-time latency growth when the server cannot keep
up, an explicit proof that a stalled responder is not coordinated omission, and
the r6 acceptance set (`tests/rig_r6.rs`): segment exactness, offline ==
online, first write per key, WRONGTYPE -> reply_errors, SREM/SADD `:1`/`:1`,
cursor-following HSCAN and calibration, and expected_missing.
