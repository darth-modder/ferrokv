# Independent Valkey 9.1.2 oracles

Run from `engine-p0-6a`. Use only ports 16500–16519 and wrap every command in `timeout`. Start Valkey 9.1.2 on 16500 and FerroKV on 16501 for the differential run. The replay run additionally needs fresh Valkey servers on 16502 and 16503 and a fresh FerroKV on 16504. Minimal differential reproductions use a third Valkey control on 16506. Give each server an empty database; launch Valkey with `--save '' --appendonly no --enable-debug-command yes` and a writable pid/log path. Keep each server process in a supervised foreground session. Stop each server by sending SHUTDOWN to its port, then check `pgrep -a valkey-server` and `pgrep -af release/server`.

Build FerroKV with the pinned cargo home, two jobs and the oracle target directory:

```sh
timeout 1800 env CARGO_BUILD_JOBS=2 CARGO_HOME=../artifacts/p0-4/cargo-home CARGO_TARGET_DIR=../artifacts/p0-6a/oracles/target PATH="$HOME/.cargo/bin:$PATH" cargo build --release -p server
```

Run the comparator mutation tests, the Valkey/Valkey control and the pinned old-build recall before measuring the current build:

```sh
timeout 20 python3 -I testkit/oracle/differential.py --self-test
timeout 20 python3 -I testkit/oracle/replay.py --self-test
timeout 1800 python3 -I testkit/oracle/differential.py --valkey-port 16500 --ferro-port 16501 --seeds 60 --commands-per-seed 500 --seed-base 10000 --output ../artifacts/p0-6a/oracles/aa-control
timeout 120 python3 -I testkit/oracle/control.py --valkey-port 16500 --old-port 16505 --output ../artifacts/p0-6a/oracles/old-control.json
```

For the current build, start FerroKV on 16501 and the three fresh replay targets, then run:

```sh
timeout 7200 python3 -I testkit/oracle/differential.py --valkey-port 16500 --ferro-port 16501 --control-valkey-port 16506 --seeds 60 --commands-per-seed 5000 --seed-base 10000 --minimize --output ../artifacts/p0-6a/oracles/current-differential
timeout 7200 python3 -I testkit/oracle/replay.py --valkey-port 16500 --ferro-port 16501 --replay-valkey-port 16502 --replay-ferro-valkey-port 16503 --replay-ferro-port 16504 --seeds 60 --commands-per-seed 5200 --seed-base 10000 --minimize --output ../artifacts/p0-6a/oracles/current-replay
```

Nightly mode supplies `--hidden-seed ENV_NAME --hidden-salt OTHER_ENV_NAME`. The environment values and derived key/value bytes are suppressed from reports. Every report pins the SHA-256 of `differential.py` and `SPEC.md`. Keep `testkit/oracle/` locked during a measurement: workers being measured must not edit it, including its spec and README. A source edit invalidates the generator hash and the measurement.

The grammar coverage report is `coverage.json`. Any uncovered required node/cell fails the run. Exact workload traces are compressed as `workload-NN.json.gz`; each confirmed minimal reproduction is written to a separate `repro-*.json`. Expected COMMAND and FUNCTION stubs appear separately from actual differences. The active-expiry UNLINK stream slice is skipped until FerroKV implements `DEBUG SET-ACTIVE-EXPIRE 0|1`; the rest of replay remains active. Replay generates extra commands so the executed count remains above 300,000 after that slice is skipped.
