# Perf-gate cells

`cells.json` holds the throughput cells measured by `scripts/perf_gate.py`
through `scripts/perf-gate.sh`, plus `bgsave_cells` measured by
`scripts/bgsave_gate.py`. A new type adds its cells here in the same style
as the list cells.

## Throughput cell fields

- `name`: `<op>-<policy>-p<P>`, e.g. `hset-off-p1`.
- `bench`: valkey-benchmark command and args after the options.
  `__rand_int__` spreads keys over `--keyspace`, `__data__` is a
  `--datasize` random value. Both are valkey-benchmark's own placeholders.
- `preload` (optional): same form, run once with `--sequential` and
  `-n preload_n` before the timed run, so reads hit real keys.
- `P`: pipeline depth. `policy`: `off` or `everysec` (appendfsync).
- `n`: requests per run; the pilot resizes it so a rep takes about
  `--target-secs` whatever the throughput (`--no-pilot` uses `n` verbatim).
- `tags`: selected with `--tags` (`string`, `list`, `hash`, `set`, `core`).
- `preload_n` (optional): overrides `defaults.preload_n`. Destructive
  commands need more preloaded elements than timed requests (list pops use
  2M/12.5M): random members accumulate over repeated preload passes, so
  pops stay real. `hdel` stays single-field on purpose: repeated preloads
  would overwrite the same field, so its mix (first delete real, repeats
  miss) is identical on both engines by construction.

The list cells are valkey-benchmark's own list tests spelled as explicit
commands, because the gate reads the first `requests per second` line and
the built-in `-t` form prints a preparatory LPUSH first.

## Hash and set cells

- Hashes: `hset`, `hget`, `hincrby`, `hgetall` (small 1-field hash), `hdel`
  (10 fields) on `myhash:__rand_int__`. `hdel` preloads fields `f1`..`f10`
  and deletes all ten, so first touches are real deletes on both engines
  by construction.
- Sets: `sadd`, `sismember`, `smembers` (small 1-member set), `spop`,
  `srandmember` (counts +10/-10 over a 20-member set) on
  `myset:__rand_int__`. The `srandmember` cells preload members
  `m01`..`m20` and bench `SRANDMEMBER key 10` (unique sample) and
  `SRANDMEMBER key -10` (with replacement), exercising the O(count)
  draw paths including the listpack `lpRandomEntries` case; the old
  single-draw cells only measured the already-O(1) draw.
  `sismember`/`smembers` preload the fixed member `member` so probes hit;
  `sadd`/`spop` use `__data__` so inserts/pops stay real, with boosted
  `preload_n` for `spop` like the list pops.
- Every command ships at P1/P16 x off/everysec. Reads' everysec cells are
  the AOF-noise control, as with string GET.

## BGSAVE cells (`bgsave_cells`, measured by `bgsave_gate.py`)

One entry per type: a 1 GB dataset (4000 keys x ~256KB: 16 x 16KB
fields/members) with `write_fraction` (0.10) of the keys rewritten during
the save. Two saves keep the signals clean: save 1 carries the write storm
(write throughput vs idle baseline, gate >= 0.8x, plus the first-write
stall), save 2 the read storm (read p99 vs baseline, gate <= 2x). The
stall sub-cell is WAIVED per type until ADR-0010 merges and is reported as
WAIVED, never PASS. `BGSAVE_TARGET_MB` shrinks the dataset for smoke
tests; the gate always runs the full 1024.
