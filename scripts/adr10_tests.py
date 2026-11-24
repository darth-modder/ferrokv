#!/usr/bin/env python3
"""Pytest-free tests for the ADR-0010 4e-1 Python tools.

Run: python3 -I scripts/adr10_tests.py
These are the Python RED/GREEN probes from the 4e-1 Opus review:
bincheck false PASS, cache-hit manifest rewrite, K=1 one-sided crash,
fork-child CPU void, plus the required spec parameters and YAML scoping.
"""
import contextlib
import importlib.util
import io
import json
import os
import subprocess
import sys
import time
import types
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCRIPTS = ROOT / "scripts"
SCRATCH = Path(os.environ.get(
    "ADR10_TEST_SCRATCH",
    "/home/gomputer-server/workspace/general/git/valkey-rust-project/"
    "artifacts/adr-0010/c/step4/4e1/scratch-fix2",
))
VALKEY = os.environ.get(
    "VALKEY_SERVER",
    "/home/gomputer-server/workspace/general/git/valkey-rust-project/"
    "reference/valkey-9.1.2/src/valkey-server",
)


def load(name):
    path = SCRIPTS / f"{name}.py"
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


ds = load("adr10_dataset")
sampler = load("adr10_sampler")
bincheck = load("adr10_bincheck")


def scratch(name):
    base = SCRATCH / f"pytest-{name}-{os.getpid()}-{time.time_ns()}"
    base.mkdir(parents=True, exist_ok=True)
    return base


GATE_YAML = """\
common:
  dataset_size_tolerance_pct: 2
  dataset_off_band_cap_pct: 15
  read_pct: 90
  void:
    criteria:
      host_load_sample:
        include_softirq: false
  reference:
    valkey_child_memory: private_dirty
"""


def write_gate_spec(directory, text=None, name="gate.md"):
    path = directory / name
    path.write_text("```yaml\n" + (text or GATE_YAML) + "```\n")
    return path


def busy_child(seconds):
    return subprocess.Popen([
        sys.executable, "-c",
        "import time\n"
        "t=time.time()+%f\n"
        "x=0\n"
        "while time.time()<t: x+=1\n" % seconds,
    ])


# --------------------------------------------------------------------------
# H1: a libc build with jemalloc strings must not PASS.
# --------------------------------------------------------------------------
def test_bincheck_rejects_libc_strings():
    directory = scratch("bincheck")
    fake = directory / "libc-build.bin"
    fake.write_bytes(
        b"\x7fELF set_jemalloc_bg_thread jemalloc mallctl je_malloc")
    result = bincheck.check(str(fake), "auto")
    assert not result["ok"], result
    assert result.get("matched_set") is None
    assert "defined" in result.get("reason", "") or "symbol" in result.get("reason", "")


def test_bincheck_accepts_reference_valkey():
    result = bincheck.check(VALKEY, "valkey")
    assert result["ok"], result
    assert result["matched_set"] == "valkey"
    assert "malloc=jemalloc-" in (result.get("version") or "")


# --------------------------------------------------------------------------
# H6: a cache hit is read-only and returns non-zero on a failed check.
# --------------------------------------------------------------------------
def prepare_cached_rdb(directory):
    name = "valkey-9.1.2_hash_S1MiB_tiny_one_seed1"
    rdb = name + ".rdb"
    port = ds.free_port()
    server = ds.Server(VALKEY, port, directory, rdb, 60, "valkey")
    server.wait_ready(30)
    client = ds.Client(port)
    try:
        ds.run_command(client, b"FLUSHALL")
        ds.run_command(client, b"HSET", b"k", b"f0000000", b"abcdefgh")
        ds.run_command(client, b"SAVE")
    finally:
        client.close()
        server.close()
    manifest = {
        "generator": ds.VERSION,
        "dataset_name": name,
        "type": "hash",
        "layout": "one",
        "shape": "tiny",
        "size_mib": 1,
        "seed": 1,
        "valkey_version": ds.VALKEY_VERSION,
        "rdb_file": rdb,
        "rdb_sha256": ds.sha256_file(directory / rdb),
        "keys": {"rules": [], "literals": ["k"], "count": 1},
        "key_count": 1,
        "entries_per_key_n": 1,
        "k_hi": 0,
        "post_load_used_memory_delta": 1,
        "target_bytes": 1,
        "tolerance_pct": 2,
        "deviation_pct": 0.0,
        "large_deviation_pct": None,
        "size_flag": "ok",
        "dbsize": 1,
        "encoding_plan": {"type": "hash", "large": [], "small": None},
        "encoding_checked": {"valkey": {"ok": True, "mismatches": []}},
        "test_vectors": [],
        "loadgen_spec": {"type": "hash", "keys": ["k"], "entries_per_key": 1,
                         "seed": 1, "shape": "tiny", "read_pct": 90},
    }
    manifest_path = directory / (name + ".json")
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")
    return manifest_path


def test_cache_hit_is_read_only_and_nonzero_on_failure():
    directory = scratch("cache-hit")
    manifest_path = prepare_cached_rdb(directory)
    before = manifest_path.read_bytes()
    spec = write_gate_spec(directory)
    with contextlib.redirect_stdout(io.StringIO()):
        rc = ds.main([
            "--type", "hash", "--size-mb", "1", "--layout", "one",
            "--shape", "tiny", "--seed", "1",
            "--cache-dir", str(directory), "--gate-spec", str(spec),
            "--valkey-bin", VALKEY,
        ])
    after = manifest_path.read_bytes()
    assert after == before, "cache hit rewrote the frozen manifest"
    assert rc != 0, "cache hit returned rc 0 despite failing checks"
    verify = json.loads(
        manifest_path.with_name(manifest_path.stem + ".verify.json").read_text())
    assert verify["ok"] is False
    assert any("cap" in failure for failure in verify["failures"]), verify


# --------------------------------------------------------------------------
# M3: a one-sided K=1 history must not crash and is "not converged".
# --------------------------------------------------------------------------
def test_k1_one_sided_history_does_not_crash():
    def fake_round(args, cache_dir, port, rdb_name, plan):
        delta = int(18.0 * plan["n"] + ds.table_bytes(plan["n"]) + 100)
        return {"used_memory": delta, "used_memory_startup": 0,
                "delta": delta, "dbsize": 1, "large_memory": None,
                "encoding": {"ok": True, "mismatches": []}}

    original = ds.execute_round
    ds.execute_round = fake_round
    try:
        args = types.SimpleNamespace(
            type="hash", shape="tiny", max_rounds=4, cache_dir=None,
            port=0, rdb_name="x", seed=1)
        final, history, ok = ds.search_one(
            args, lambda n: {"n": n, "k_hi": 0}, 100, 10 ** 12, 1, "sim")
    finally:
        ds.execute_round = original
    assert ok is False
    assert final.get("bracketed") is False


# --------------------------------------------------------------------------
# H2: the CPU sampler includes live children and reaped cutime/cstime.
# --------------------------------------------------------------------------
def test_fork_child_cpu_is_in_the_excluded_tree():
    assert hasattr(sampler, "proc_tree_jiffies"), "no process-tree CPU sampler"
    pid = os.getpid()
    before = sampler.proc_tree_jiffies(pid)
    child = busy_child(0.5)
    try:
        time.sleep(0.15)
        during = sampler.proc_tree_jiffies(pid)
        child.wait(timeout=10)
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()
    after = sampler.proc_tree_jiffies(pid)
    before_total = ds_total(before)
    during_total = ds_total(during)
    after_total = ds_total(after)
    assert during_total > before_total, (before, during)
    assert after_total >= during_total, (during, after)


def ds_total(tree):
    return sum(tree.get(k, 0) for k in ("user", "system"))


# --------------------------------------------------------------------------
# M8/M9: the Fable parameters are required; a missing key is an error.
# --------------------------------------------------------------------------
def test_sampler_requires_include_softirq():
    directory = scratch("softirq")
    spec = write_gate_spec(directory, """\
common:
  dataset_size_tolerance_pct: 2
  dataset_off_band_cap_pct: 15
  read_pct: 90
""")
    with contextlib.redirect_stderr(io.StringIO()) as err:
        try:
            sampler.main(["--pid", "1", "--out", str(directory / "s.csv"),
                          "--spec", str(spec), "--address", "127.0.0.1:1"])
        except SystemExit as exc:
            assert exc.code != 0
            assert "include_softirq" in str(exc), exc
        else:
            raise AssertionError("missing include_softirq was accepted")


def test_sampler_requires_valkey_child_memory():
    directory = scratch("childmem")
    spec = write_gate_spec(directory, """\
common:
  dataset_size_tolerance_pct: 2
  dataset_off_band_cap_pct: 15
  void:
    criteria:
      host_load_sample:
        include_softirq: true
""")
    with contextlib.redirect_stderr(io.StringIO()) as err:
        try:
            sampler.main(["--pid", "1", "--out", str(directory / "s.csv"),
                          "--spec", str(spec), "--address", "127.0.0.1:1"])
        except SystemExit as exc:
            assert exc.code != 0
            assert "valkey_child_memory" in str(exc), exc
        else:
            raise AssertionError("missing valkey_child_memory was accepted")


def test_sampler_validates_pid_against_info():
    assert hasattr(sampler, "validate_pid")
    assert sampler.validate_pid({"process_id": "123"}, 123) is None
    error = sampler.validate_pid({"process_id": "123"}, 999)
    assert error and "999" in error and "123" in error
    assert sampler.validate_pid({}, 1)


# --------------------------------------------------------------------------
# M2: the server-side preflight catches a nil HGET.
# --------------------------------------------------------------------------
class FakeClient:
    def __init__(self, kind, n, hget_value):
        self.kind = kind
        self.n = n
        self.hget_value = hget_value

    def pipeline(self, commands):
        return [1 for _ in commands]

    def cmd(self, *args):
        name = args[0]
        if name == b"HLEN" or name == b"SCARD":
            return self.n
        if name == b"HGET":
            return self.hget_value
        if name == b"SISMEMBER":
            return 1
        if name == b"EXISTS":
            return 1
        return b""


def test_server_vector_preflight_detects_nil_hget():
    vectors = [{"key_index": 0, "entry_index": 0, "field_hex": "",
                "value_hex": ""}]
    good = ds.hash_value(1, "tiny", 0)
    ds.verify_server_vectors(
        FakeClient("hash", 1000, good), "hash", [b"k"], 1000, 1, "tiny", vectors)
    try:
        ds.verify_server_vectors(
            FakeClient("hash", 1000, None), "hash", [b"k"], 1000, 1, "tiny",
            vectors)
    except RuntimeError as exc:
        assert "HGET" in str(exc)
    else:
        raise AssertionError("a nil HGET passed the preflight")


# --------------------------------------------------------------------------
# M7: the reference version and allocator are verified.
# --------------------------------------------------------------------------
class InfoClient:
    def __init__(self, version, allocator):
        self.version = version
        self.allocator = allocator

    def cmd(self, *args):
        if args[0] in ("INFO", b"INFO") and len(args) > 1 and args[1] in ("server", b"server"):
            return f"# Server\r\nvalkey_version:{self.version}\r\n".encode()
        if args[0] in ("INFO", b"INFO") and len(args) > 1 and args[1] in ("memory", b"memory"):
            return f"# Memory\r\nmem_allocator:{self.allocator}\r\n".encode()
        return b""


def test_reference_version_and_allocator_are_checked():
    ds.verify_reference(InfoClient("9.1.2", "jemalloc-5.3.0"))
    for client in (InfoClient("9.0.0", "jemalloc-5.3.0"),
                   InfoClient("9.1.2", "libc")):
        try:
            ds.verify_reference(client)
        except RuntimeError:
            pass
        else:
            raise AssertionError("bad reference accepted")


# --------------------------------------------------------------------------
# M6: the huge payload is binary digests; the shared vectors match.
# --------------------------------------------------------------------------
def test_huge_payload_is_binary_digests():
    import hashlib
    want = b"".join(hashlib.sha256(f"1:huge0:{j}".encode()).digest()
                    for j in range(3))[:80]
    assert ds.huge_payload(1, 0, 80) == want
    assert any(b > 0x7f for b in ds.huge_payload(1, 0, 64))


def test_shared_vectors_regenerate_byte_identical():
    directory = scratch("vectors")
    out = directory / "vectors.json"
    ds.emit_test_vectors(out)
    committed = ROOT / "testkit/loadgen/testdata/vectors.json"
    assert out.read_bytes() == committed.read_bytes()


# --------------------------------------------------------------------------
# LOW: gate thresholds only from the YAML block; max-rounds capped.
# --------------------------------------------------------------------------
def test_read_gate_spec_parses_only_the_yaml_block():
    directory = scratch("yaml-scope")
    path = directory / "gate.md"
    path.write_text(
        "```yaml\n"
        "common:\n"
        "  dataset_size_tolerance_pct: 2\n"
        "  dataset_off_band_cap_pct: 15\n"
        "  read_pct: 90\n"
        "```\n"
        "# prose after the block must not be read\n"
        "dataset_size_tolerance_pct: 99\n"
        "dataset_off_band_cap_pct: 99\n"
        "read_pct: 1\n")
    tolerance, cap, read_pct = ds.read_gate_spec(path)
    assert (tolerance, cap, read_pct) == (2.0, 15.0, 90.0), (tolerance, cap, read_pct)


def test_max_rounds_is_capped_at_four():
    directory = scratch("max-rounds")
    spec = write_gate_spec(directory)
    with contextlib.redirect_stderr(io.StringIO()):
        try:
            ds.main([
                "--type", "hash", "--size-mb", "1", "--layout", "one",
                "--cache-dir", str(directory), "--gate-spec", str(spec),
                "--max-rounds", "5", "--valkey-bin", "/bin/false",
            ])
        except SystemExit as exc:
            assert exc.code == 2, exc.code
        else:
            raise AssertionError("--max-rounds 5 was accepted")


def test_mixed_large_key_cap_is_enforced():
    directory = scratch("mixed-cap")
    spec = write_gate_spec(directory)
    target = 1 * ds.MIB
    plan = ds.plan_mixed(types.SimpleNamespace(
        type="hash", seed=1, shape="tiny", huge_mb=0), 10, 10)
    result = {
        "used_memory": target, "used_memory_startup": 0, "delta": target,
        "dbsize": plan["expected_keys"], "large_memory": target // 2,
        "encoding": {"ok": True, "mismatches": []},
    }
    fake_final = {"plan": plan, "result": result, "target": target}
    original = ds.search_mixed
    ds.search_mixed = lambda *a, **k: (fake_final, [fake_final], True)
    err = io.StringIO()
    try:
        with contextlib.redirect_stderr(err):
            try:
                ds.main([
                    "--type", "hash", "--size-mb", "1", "--layout", "mixed",
                    "--cache-dir", str(directory), "--gate-spec", str(spec),
                    "--valkey-bin", "/bin/false",
                ])
            except SystemExit as exc:
                assert exc.code != 0
                assert "cap" in str(exc), exc
            else:
                raise AssertionError("a 50% mixed large-key deviation passed")
    finally:
        ds.search_mixed = original


def test_control_gap_parameters_are_required():
    directory = scratch("control-gap")
    proc = subprocess.run([
        sys.executable, "-I", str(SCRIPTS / "adr10_control_gap.py"),
        "--out", str(directory / "gaps.csv"), "--duration", "0.2",
    ], stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=10)
    assert proc.returncode == 2, (proc.returncode, proc.stderr)


def main():
    tests = [(name, value) for name, value in sorted(globals().items())
             if name.startswith("test_") and callable(value)]
    failures = 0
    for name, test in tests:
        start = time.time()
        try:
            test()
        except Exception as exc:  # noqa: BLE001 - a test runner reports all
            failures += 1
            print(f"FAIL {name}: {type(exc).__name__}: {exc}")
        else:
            print(f"PASS {name} ({time.time() - start:.2f}s)")
    print(f"{len(tests) - failures}/{len(tests)} Python tests passed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
