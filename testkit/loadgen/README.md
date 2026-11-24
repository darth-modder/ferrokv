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
  accumulated due-time latency.

Both modes record a logarithmic latency histogram (1.01 bucket ratio, max
error 1%) per `--window-ms` window and overall, and print a JSON summary on
stdout. Windows are contiguous (zero-count windows included), closed-loop
samples are binned by send time and open-loop samples by due time, and every
request due inside the measurement window is recorded even if it completes
after the window ends. Open-loop summaries carry `send_lag`
(`send - max(due, previous completion on the connection)`) and the old
due-based `due_lag` (`send - due`) beside it. `--require-no-errors` turns any
reply/transport error into exit code 3.
A reply is checked against the workload: HGET must return a bulk of the shape's
value size, SISMEMBER `:1`, and HSET/SADD `:0` (an overwrite). A nil HGET or a
wrong integer is an error.

## Usage

```
loadgen --spec workload.json --addr 127.0.0.1:6379 \
        --mode closed --clients 50 --pipeline 1 \
        --duration 10 --warmup 1 --seed 1 --window-ms 100 \
        --late-threshold-us 1000
```

`--clients`, `--window-ms` and `--late-threshold-us` are required: the gate's
C, window and late threshold live in the pre-registered spec, not as tool
defaults. When `ops` is absent the workload spec must carry `read_pct`;
`entries_per_key` and `hget_value_bytes` are always required.

```
loadgen --spec workload.json --addr 127.0.0.1:6379 \
        --mode open --rate 50000 --duration 10 --warmup 1 \
        --late-threshold-us 1000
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
  `read_pct`: HGET/HSET for `hash`, SISMEMBER/SADD for `set`. Supported
  commands are HGET, HSET, SISMEMBER and SADD.

## Summary JSON

```
{
  "mode": "open", "clients": 1, "pipeline": 1, "rate": 50000.0, "seed": 1,
  "duration_s": 10.0, "elapsed_s": 9.98, "requests": 499321, "errors": 0,
  "throughput_ops_s": 50032.1, "window_ms": 100.0,
  "overall": {"count": 499321, "p50_ms": 0.08, "p99_ms": 0.4,
              "p999_ms": 1.2, "max_ms": 3.1},
  "send_lag": {"count": 499321, "p50_ms": 0.003, ...},
  "due_lag": {"count": 499321, "p50_ms": 0.003, ...},
  "windows": [{"t_ms": 0.0, "count": 5001, "p50_ms": 0.08, ...}],
  "error_samples": []
}
```

Percentiles are nearest-rank over the merged per-window histograms; `max` is
exact. The `t_ms` of a window is its start relative to the end of warmup.

## Tests

`cargo test -p loadgen` covers the histogram error bound, RESP parsing and
pipelined replies, the spec parser, and three synthetic-server scenarios:
closed-loop throughput, due-time latency growth when the server cannot keep
up, and an explicit proof that a stalled responder is not coordinated
omission (the stalled window's median reflects queue time rather than 1 ms of
service).
