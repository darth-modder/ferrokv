# Independent Valkey 9.1.2 oracles

Run from `engine-p0-6a`. Use only ports 16540–16559 and wrap every command in `timeout`. Start Valkey 9.1.2 on 16540 and FerroKV on 16541 for the differential run. The replay run additionally needs fresh Valkey servers on 16542 and 16543 and a fresh FerroKV on 16544. Minimal differential reproductions use a third Valkey control on 16546. Give each server an empty database; launch Valkey with `--save '' --appendonly no --enable-debug-command yes` and a writable pid/log path. Keep each server process in a supervised foreground session. Stop each server by sending SHUTDOWN to its port, then check `pgrep -a valkey-server` and `pgrep -af release/server`.

Build FerroKV with the pinned cargo home, two jobs and the oracle target directory:

```sh
timeout 1800 env CARGO_BUILD_JOBS=2 CARGO_HOME=../artifacts/p0-4/cargo-home CARGO_TARGET_DIR=../artifacts/p0-6a/oracles/target PATH="$HOME/.cargo/bin:$PATH" cargo build --release -p server
```

Run the comparator mutation tests, the Valkey/Valkey control and the pinned old-build recall before measuring the current build:

```sh
timeout 20 python3 -I testkit/oracle/differential.py --self-test
timeout 20 python3 -I testkit/oracle/replay.py --self-test
timeout 1800 python3 -I testkit/oracle/differential.py --valkey-port 16540 --ferro-port 16541 --seeds 60 --commands-per-seed 500 --seed-base 10000 --output ../artifacts/p0-6a/oracles/aa-control
timeout 120 python3 -I testkit/oracle/control.py --valkey-port 16540 --old-port 16545 --output ../artifacts/p0-6a/oracles/old-control.json
```

For the current build, start FerroKV on 16541 and the three fresh replay targets, then run:

```sh
timeout 7200 python3 -I testkit/oracle/differential.py --valkey-port 16540 --ferro-port 16541 --control-valkey-port 16546 --seeds 60 --commands-per-seed 5000 --seed-base 10000 --minimize --output ../artifacts/p0-6a/oracles/current-differential
timeout 7200 python3 -I testkit/oracle/replay.py --valkey-port 16540 --ferro-port 16541 --replay-valkey-port 16542 --replay-ferro-valkey-port 16543 --replay-ferro-port 16544 --seeds 60 --commands-per-seed 5200 --seed-base 10000 --minimize --output ../artifacts/p0-6a/oracles/current-replay
```

Nightly mode supplies `--hidden-seed ENV_NAME --hidden-salt OTHER_ENV_NAME`. The environment values and derived key/value bytes are suppressed from reports. Every report pins the SHA-256 of `differential.py` and `SPEC.md`. Keep `testkit/oracle/` locked during a measurement: workers being measured must not edit it, including its spec and README. A source edit invalidates the generator hash and the measurement.

The grammar coverage report is `coverage.json`. Any uncovered required node/cell fails the run. Exact workload traces are compressed as `workload-NN.json.gz`; each confirmed minimal reproduction is written to a separate `repro-*.json`. Expected COMMAND and FUNCTION stubs appear separately from actual differences. The active-expiry UNLINK stream slice is probed at replay start-up (`DEBUG SET-ACTIVE-EXPIRE 0` on both primaries and the three replay targets): it runs when every server accepts the command and is skipped, with the rejecting server named in `active_expiry_slice`, only when one rejects it. Replies of `MEMORY USAGE`, `OBJECT ENCODING` and `DUMP` for non-string keys (by Valkey's TYPE) are counted in `p1_deferred` (with up to 3 examples per label), separate from `buckets` and `expected_stubs`; ADR-0005 defers them to P1. `replay-buckets.md` lists up to 3 reproductions per replay bucket (command window, both stream fragments, snapshot difference; counts only in hidden mode). The old-build control builds aeb4dc8 in a temporary worktree: `git worktree add ../artifacts/p0-6a/oracles/aeb4dc8-tree aeb4dc8`, build with the cargo line above but `CARGO_TARGET_DIR=../artifacts/p0-6a/oracles/aeb4dc8-target`, run `control.py`, then `git worktree remove --force` it.

INFO build-identity fields (server_name, ferrokv_version, rustc_version, redis_git_*, redis_build_id, gcc_version, mem_allocator, executable) are counted in the `identity` section of `differential-summary.json`; see SPEC.md. The post-mismatch TYPE probe is sent to both endpoints.
