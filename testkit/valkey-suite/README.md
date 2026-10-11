# Valkey 9.1.2 external unit suite

`run-external.sh HOST PORT OUTPUT_DIR [runtest arguments...]` runs the copied
Valkey Tcl runner against an already-running RESP server. It writes
`raw.log`, `failures.json`, `exit-code.txt`, and `wall-seconds.txt` in
`OUTPUT_DIR`. Every invocation uses GNU `timeout` (default `2h`; override with
`RUN_TIMEOUT`). `VALKEY_TREE` can select another compatible Valkey source/build
tree; otherwise the script uses `artifacts/p0-2/valkey-tree` relative to this
project. The script does not start or stop the external server, so it can be
reused unchanged against another RESP implementation.

## Reproduce one unit

Start the copied Valkey server with DEBUG enabled:

```sh
mkdir -p artifacts/p0-2/valkey-tree/runstate
./artifacts/p0-2/valkey-tree/src/valkey-server \
  --bind 127.0.0.1 --port 16400 --save '' \
  --appendonly no --enable-debug-command yes --daemonize yes \
  --pidfile "$PWD/artifacts/p0-2/valkey-tree/runstate/server.pid" \
  --logfile "$PWD/artifacts/p0-2/valkey-tree/runstate/server.log" \
  --dir "$PWD/artifacts/p0-2/valkey-tree/runstate"
```

Then reproduce the E-nodebug result for `unit/type/string` with one command:

```sh
engine/testkit/valkey-suite/run-external.sh 127.0.0.1 16400 \
  artifacts/p0-2/runs/reproduce-unit-type-string \
  --single unit/type/string --clients 2 --tags -needs:debug
```

For E-debug, omit `--tags -needs:debug`. Restart the server between full
profile repetitions. Use `./runtest --list-tests`, keep `unit/*`, and omit
`unit/cluster/*` to obtain the selected unit files. The recorded suite used the
58 entries in `artifacts/p0-2/unit-files.txt` as repeated `--single UNIT`
arguments. This keeps the run within `tests/unit/**` and excludes cluster,
integration, sentinel, and module tests.

Parse one log as tab separated records:

```sh
python3 engine/testkit/valkey-suite/parse-results.py \
  artifacts/p0-2/runs/e-nodebug-1/raw.log \
  --exit-code artifacts/p0-2/runs/e-nodebug-1/exit-code.txt
```

Add `--json` to retain each complete detail string, skip reason, and tag.
If Valkey prints an unnamed skip while rejecting a whole server block, the
parser marks it as `scope=block` with a synthetic block label. It keeps these
notices separate from named individual test outcomes.

## Tags and baseline

E-nodebug uses the required deny tag `--tags -needs:debug`; it excludes tests
tagged `needs:debug` so the remaining pass list measures the non-DEBUG subset.
E-debug has no deny tag. No other deny tags were used. The external harness
itself reports `external:skip` tests as unsupported, and automatically skips
`needs:other-server` tests when no `--other-server-path` is provided. Both are
preserved as skips in the parsed results.

The native baseline runs the same 58 selected units without `--host` or
`--port`. In this workspace, the copy's default Unix socket path was 119
characters, over Valkey's 108-character limit. For the native run only,
`tests/tmp` in the copied tree was redirected to `artifacts/t/tests/tmp`, making
resolved socket paths at most 96 characters while preserving the `/tests/tmp/`
suffix expected by Valkey's `unit/other` test. Keeping this workspace under
`artifacts/` avoids leaving a temporary `t/` directory at the project root;
the `artifacts/p0-2/valkey-tree/tests/tmp` symlink points to it. The source tree
remains untouched. Three incomplete native attempts are retained in
`artifacts/p0-2/runs/native-baseline-path-*`: two hit the Unix socket path
limit, and one shorter path failed `unit/other` because it removed the
expected `/tests/tmp/` suffix.

The successful native run used this temporary-workspace setup from the project
root before invoking `runtest`:

```sh
mv artifacts/p0-2/valkey-tree/tests/tmp artifacts/p0-2/valkey-tree/tests-tmp-original
mkdir -p artifacts/t/tests/tmp
ln -s ../../../t/tests/tmp artifacts/p0-2/valkey-tree/tests/tmp
```

The output directory for native `runtest` was
`artifacts/p0-2/runs/native-baseline/`; the command was wrapped in
`timeout --signal=TERM --kill-after=30s 2h`.

See `valkey-9.1.2/summary.md` for the measured outcomes, stable applicability
lists, flaky list, per-unit counts, and arithmetic checks.
