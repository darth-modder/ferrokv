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
stdout.

## Usage

```
loadgen --spec workload.json --addr 127.0.0.1:6379 \
        --mode closed --clients 50 --pipeline 1 \
        --duration 10 --warmup 1 --seed 1 --window-ms 100
```

```
loadgen --spec workload.json --addr 127.0.0.1:6379 \
        --mode open --rate 50000 --duration 10 --warmup 1
```

Exit codes: `0` ran, `2` bad usage, `1` no requests or request errors. The JSON
summary is still printed for exit 1.

## Workload spec

`scripts/adr10_dataset.py` writes a matching spec next to each cached RDB.

```json
{
  "type": "hash",
  "keys": ["adr10:hash:0"],
  "entries_per_key": 1000000,
  "field_bytes": 8,
  "value_bytes": 8,
  "read_pct": 90,
  "ops": [{"cmd": "HGET", "weight": 90}, {"cmd": "HSET", "weight": 10}]
}
```

- `keys` are the dataset keys; `entries_per_key` is the uniform number of
  fields (hash) or members (set) in each.
- `field_bytes` is the exact encoded name size. Names are `f` + zero-padded
  base 36 for hash fields, `m` + zero-padded base 36 for set members, so they
  are never integers (no intset).
- `value_bytes` is the size of the value written by HSET.
- `ops` is optional; without it the mix is derived from `type` and
  `read_pct`: HGET/HSET for `hash`, SISMEMBER/SADD for `set`. Supported
  commands are HGET, HSET, SISMEMBER and SADD.
- Set writes are SADD of an existing member (no growth), mirroring the
  hash write of an existing field.

## Summary JSON

```
{
  "mode": "open", "clients": 1, "pipeline": 1, "rate": 50000.0, "seed": 1,
  "duration_s": 10.0, "elapsed_s": 9.98, "requests": 499321, "errors": 0,
  "throughput_ops_s": 50032.1, "window_ms": 100.0,
  "overall": {"count": 499321, "p50_ms": 0.08, "p99_ms": 0.4,
              "p999_ms": 1.2, "max_ms": 3.1},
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
