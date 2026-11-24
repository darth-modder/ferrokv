#!/usr/bin/env python3
"""Pytest-free tests for the ADR-0010 4e-1 Python tools.

Run with the host paths supplied by the environment:

    ADR10_TEST_SCRATCH=/path/to/scratch \
    VALKEY_SERVER=/path/to/valkey-server \
    python3 -I scripts/adr10_tests.py

These cover the Opus probes (K=1 nearest/adjacent search, reaped-root void,
negative foreign delta) plus the gate-spec v4 addendum: shape length asserts,
the one_huge incompressibility and both-way deviation, pair memory (parent
VmRSS + live-child Private_Dirty, one smaps_rollup read per child), the
cumulative void CPU arithmetic, the idle-calibration mode and the L-cell-only
cmdstat_keys requirement.
"""
import contextlib
import importlib.util
import io
import json
import os
import signal
import subprocess
import sys
import time
import types
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCRIPTS = ROOT / "scripts"


def required_env(name):
    value = os.environ.get(name)
    if not value:
        sys.exit(f"adr10_tests: required environment variable {name} is not set")
    return value


SCRATCH = Path(required_env("ADR10_TEST_SCRATCH"))
VALKEY = required_env("VALKEY_SERVER")
MIB = 1024 * 1024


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


# The gate-spec v4 keys the tools read. Nothing here is a code default: the
# test fixture mirrors the YAML block the gate uses.
GATE_YAML = """\
common:
  dataset_size_tolerance_pct: 2
  dataset_off_band_cap_pct: 15
  read_pct: 90
  dataset_shapes:
    tiny:  {hash_field_bytes: 8, hash_value_bytes: 8, hash_value: "H('v',i)[:8]", set_member_bytes: 8}
    100b:  {hash_field_bytes: 8, hash_value_bytes: 100, hash_value: "x", set_member_bytes: 100, set_member: "x"}
    length_assert: "generator and loadgen assert every emitted length"
    test_vectors_in_manifest: 3
  dataset_layouts:
    mixed: {large: "one tiny hash, 768 MiB +/- 2% (K=1 rule), key adr10:hash:mixed", small: "adr10:hash:small:<i>, 16 fields, listpack", total_mib: 1024, rows: ["G15 mixed_dataset_S"]}
    one_huge: {base: "the R1 100 MiB tiny one", n_rule: "N is read from the frozen R1 one manifest and asserted", huge_keys: "adr10:<type>:huge:<0..3>; k = 0..3; each holds 1024 tiny entries (name_rule, i < 1024) + one 16 MiB binary entry (16 MiB + 1 B)", huge_payload: "concat(Hb('huge' + str(k), j) for j in 0..524287); 524288 x 32 B = 16,777,216 B exactly, no truncation", huge_vectors_in_manifest: "digest and first 32 B", incompressibility_check: "Valkey RDB file size >= base RDB file size + 0.99 x 4 x 16 MiB", huge_key_asserts: "HLEN or SCARD == 1025; hash: HSTRLEN <key> huge == 16777216; set: SISMEMBER <key> b'M'+huge_payload(k) == 1; MEMORY USAGE <key> SAMPLES 0 recorded per key", acceptance: "accept iff 67108864 <= huge_delta_bytes <= 100663296", no_band: "one_huge has no size band", manifest_extra: [base_manifest_sha256, base_post_load_used_memory_delta, huge_delta_bytes, huge_delta_mib, huge_memory_usage_bytes_per_key], rows: [R4], types: [hash, set]}
  reference:
    valkey_version: "9.1.2"
  memory_sampler:
    interval_ms: 100
    skew_max_ms: 50
    skew_fail_pct: 5
    skew_error_bound: "skew_error_bound_bytes = max over window ticks of [span_ms(t) / interval_ms * max(0, sumPD(t) - sumPD(t_prev))]; a Valkey rep with skew_error_bound_bytes > max(16 MiB, 1% of S) is invalid"
  void:
    idle_calibration:
      runs: 3
      duration_s: 60
      statistic: median
      records: [idle_other_pct_of_core, idle_irq_pct_of_core, idle_softirq_pct_of_core, idle_kthread_pct_of_core, idle_steal_pct_of_core]
      host_fit_max_other_pct_of_core: 2
    criteria:
      host_load_sample:
        bracket: "[rep_start, rep_end]; a bracket shorter than 2 s is extended at the end to 2 s"
        series_interval_ms: 250
        other_process_cpu_max_pct_of_core: 5
"""


def write_gate_spec(directory, text=None, name="gate.md"):
    path = directory / name
    path.write_text("```yaml\n" + (text or GATE_YAML) + "```\n")
    return path


def configure_dataset(directory=None):
    directory = directory or scratch("dataset-config-global")
    spec = write_gate_spec(directory)
    ds.configure_dataset(ds.read_gate_config(spec))
    return spec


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
        "valkey_version": "9.1.2",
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


def _k1_args(rounds):
    return types.SimpleNamespace(
        type="hash", shape="tiny", max_rounds=rounds, cache_dir=None,
        port=0, rdb_name="x", seed=1)


def _k1_fake_round(cost):
    def fake_round(args, cache_dir, port, rdb_name, plan):
        delta = int(cost * plan["n"] + ds.table_bytes(plan["n"]) + 100)
        return {"used_memory": delta, "used_memory_startup": 0,
                "delta": delta, "dbsize": 1, "large_memory": None,
                "encoding": {"ok": True, "mismatches": []}}

    return fake_round


def test_k1_nearest_r4_probe_is_the_nearest_adjacent_n():
    original = ds.execute_round
    bad = 0
    total = 0
    try:
        for cost in [x / 2 for x in range(16, 140)]:
            for size in (20, 50, 100, 600, 1024):
                ds.execute_round = _k1_fake_round(cost)
                args = _k1_args(4)
                target = size * MIB
                final, history, ok = ds.search_one(
                    args, lambda n: ds.plan_one(args, n),
                    ds.seed_entries("hash", "tiny", target, 25.0),
                    target, target * 0.02, "sim")
                if ok or not final.get("bracketed"):
                    continue
                total += 1
                below, above = ds.bracketed(history, target)
                lo = max(below, key=lambda entry: entry["n"])
                hi = min(above, key=lambda entry: entry["n"])
                want = lo if (target - lo["delta"]) <= (hi["delta"] - target) \
                    else hi
                if final["n"] != want["n"] or hi["n"] != lo["n"] + 1:
                    bad += 1
    finally:
        ds.execute_round = original
    assert total > 0
    assert bad == 0, f"{bad}/{total} off_band results were not the nearest"


def test_k1_nonadjacent_probe_is_never_accepted():
    original = ds.execute_round
    violations = 0
    accepted = 0
    try:
        for rounds in (2, 3, 4):
            for cost in (12, 18, 33, 45, 70, 90):
                for size in (20, 50, 100, 600):
                    ds.execute_round = _k1_fake_round(cost)
                    args = _k1_args(rounds)
                    target = size * MIB
                    final, history, ok = ds.search_one(
                        args, lambda n: ds.plan_one(args, n),
                        ds.seed_entries("hash", "tiny", target, 25.0),
                        target, target * 0.02, "sim")
                    if ok or not final.get("bracketed"):
                        continue
                    accepted += 1
                    below, above = ds.bracketed(history, target)
                    lo = max(entry["n"] for entry in below)
                    hi = min(entry["n"] for entry in above)
                    if hi != lo + 1:
                        violations += 1
                    else:
                        for n in range(lo, hi + 1):
                            delta = int(cost * n + ds.table_bytes(n) + 100)
                            if abs(delta - target) <= target * 0.02:
                                violations += 1
                                break
    finally:
        ds.execute_round = original
    assert violations == 0, f"{violations}/{accepted} non-adjacent accepted"


# --------------------------------------------------------------------------
# v4 item 1: every emitted name and payload is length-asserted.
# --------------------------------------------------------------------------
def test_length_assert_rejects_a_wrong_shape_formula():
    configure_dataset()
    assert len(ds.hash_field(12345)) == 8
    assert len(ds.hash_value(1, "tiny", 0)) == 8
    assert len(ds.hash_value(1, "100b", 0)) == 100
    assert len(ds.set_member(1, "tiny", 0)) == 8
    assert len(ds.set_member(1, "100b", 0)) == 100

    original = dict(ds.SHAPE_CFG["tiny"])
    try:
        ds.SHAPE_CFG["tiny"]["hash_value_bytes"] = 9
        try:
            ds.hash_value(1, "tiny", 0)
        except RuntimeError as exc:
            assert "hash_value/tiny" in str(exc), exc
        else:
            raise AssertionError("a wrong 8 B value passed the length assert")
    finally:
        ds.SHAPE_CFG["tiny"] = original

    try:
        ds.assert_length(b"short", 100, "probe")
    except RuntimeError:
        pass
    else:
        raise AssertionError("assert_length accepted a wrong length")


def test_huge_payload_is_exactly_v4_binary_digests():
    configure_dataset()
    payload = ds.huge_payload(1, 0, 524288 * 32)
    assert len(payload) == 524288 * 32
    import hashlib
    want = hashlib.sha256(b"1:huge0:0").digest()
    assert payload[:32] == want
    assert any(b > 0x7f for b in payload[:64]), "payload is hex text, not bytes"


def test_incompressibility_check_rejects_hex_payload():
    huge = 16 * MIB
    base = 1_000_000
    ok = ds.incompressibility_check(
        base, base + int(0.99 * 4 * huge) + 1, 4, huge, 0.99)
    assert ok["ok"], ok
    hex_rdb = base + int(0.757 * 4 * huge)
    bad = ds.incompressibility_check(base, hex_rdb, 4, huge, 0.99)
    assert not bad["ok"], bad
    assert bad["required_bytes"] > hex_rdb


def test_huge_vector_length_check_can_fail():
    configure_dataset()
    vectors = ds.huge_payload_vectors(1, ["a"])
    ds.verify_huge_vectors(vectors, 1)
    vectors[0]["bytes"] = ds.HUGE_CFG["payload_bytes"] - 1
    try:
        ds.verify_huge_vectors(vectors, 1)
    except RuntimeError as exc:
        assert "huge_vector/0" in str(exc), exc
    else:
        raise AssertionError("a wrong huge-vector length was accepted")


def test_one_huge_delta_bracket_edges():
    directory = scratch("one-huge-edges")
    ds.configure_dataset(ds.read_gate_config(write_gate_spec(directory)))
    low = ds.HUGE_CFG["acceptance_low"]
    high = ds.HUGE_CFG["acceptance_high"]
    base_delta = 100 * MIB
    # 3 x 16 MiB = 48 MiB is below the lower edge (4 x 16 MiB).
    three = ds.huge_delta_acceptance(base_delta + 3 * 16 * MIB, base_delta,
                                     low, high)
    assert three["ok"] is False, three
    assert three["huge_delta_bytes"] < low, three
    # 4 x 20 MiB = 80 MiB (the 16 MiB sds lands in the 20 MiB class) passes.
    four = ds.huge_delta_acceptance(base_delta + 4 * 20 * MIB, base_delta,
                                    low, high)
    assert four["ok"] is True, four
    # 5 x 20 MiB = 100 MiB is above the upper edge (4 x 24 MiB).
    five = ds.huge_delta_acceptance(base_delta + 5 * 20 * MIB, base_delta,
                                    low, high)
    assert five["ok"] is False, five
    assert five["huge_delta_bytes"] > high, five


def test_one_huge_generation_writes_the_v5_manifest_extras():
    directory = scratch("one-huge-gen")
    spec = write_gate_spec(directory)
    ds.configure_dataset(ds.read_gate_config(spec))
    base_name = "valkey-9.1.2_hash_S1MiB_tiny_one_seed1"
    base_delta = 100 * MIB
    base = {
        "type": "hash", "layout": "one", "shape": "tiny", "size_mib": 1,
        "seed": 1, "valkey_version": "9.1.2", "target_bytes": MIB,
        "entries_per_key_n": 4242, "post_load_used_memory_delta": base_delta,
        "deviation_pct": -0.5, "size_flag": "ok", "rdb_bytes": 1000,
    }
    (directory / (base_name + ".json")).write_text(json.dumps(base))
    seen = {}

    def fake_round(args, cache_dir, port, rdb_name, plan):
        (Path(cache_dir) / rdb_name).write_bytes(b"dummy-rdb")
        seen["plan"] = plan
        return {
            "used_memory": base_delta + 80 * MIB, "used_memory_startup": 0,
            "delta": base_delta + 80 * MIB, "dbsize": plan["expected_keys"],
            "large_memory": None,
            "encoding": {"ok": True, "mismatches": []},
            "huge": {"ok": True, "failures": [],
                     "memory_usage_bytes_per_key": {"hk0": 20971712}},
        }

    def fake_incompressible(*_args, **_kwargs):
        return {"ok": True, "rdb_bytes": 1, "required_bytes": 1}

    original_round = ds.execute_round
    original_incompress = ds.incompressibility_check
    ds.execute_round = fake_round
    ds.incompressibility_check = fake_incompressible
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            rc = ds.main([
                "--type", "hash", "--size-mb", "1", "--layout", "one_huge",
                "--shape", "tiny", "--seed", "1",
                "--cache-dir", str(directory), "--gate-spec", str(spec),
                "--valkey-bin", "/bin/false",
            ])
    finally:
        ds.execute_round = original_round
        ds.incompressibility_check = original_incompress
    assert rc == 0, rc
    assert seen["plan"]["n"] == 4242, seen
    manifest = json.loads(
        (directory / "valkey-9.1.2_hash_S1MiB_tiny_one_huge_seed1.json").read_text())
    assert manifest["layout"] == "one_huge"
    assert manifest["entries_per_key_n"] == 4242
    assert manifest["base_post_load_used_memory_delta"] == base_delta
    assert manifest["huge_delta_bytes"] == 80 * MIB, manifest
    assert manifest["huge_delta_mib"] == 80, manifest
    assert manifest["base_manifest_sha256"] == ds.sha256_file(
        directory / (base_name + ".json"))
    assert manifest["huge_memory_usage_bytes_per_key"] == {"hk0": 20971712}
    # no_band: the base's fields are inherited, not re-derived.
    assert manifest["deviation_pct"] == -0.5, manifest
    assert manifest["size_flag"] == "ok", manifest
    assert "keys_by_layout" in manifest and len(manifest["keys_by_layout"]) == 5



class HugeClient:
    def __init__(self, count=1025, hstlen=16777216, member=1, usage=20971712):
        self.count = count
        self.hstlen = hstlen
        self.member = member
        self.usage = usage

    def cmd(self, *args):
        name = args[0]
        if name in (b"HLEN", b"SCARD"):
            return self.count
        if name == b"HSTRLEN":
            return self.hstlen
        if name == b"SISMEMBER":
            return self.member
        if name == b"MEMORY":
            return self.usage
        return b""


def test_one_huge_key_asserts():
    good_hash = ds.huge_key_asserts(
        HugeClient(), "hash", ["hk"], 1025, 16777216, 1, 64)
    assert good_hash["ok"] is True, good_hash
    assert good_hash["memory_usage_bytes_per_key"] == {"hk": 20971712}, good_hash
    for client, kind in ((HugeClient(count=1024), "hash"),
                         (HugeClient(hstlen=16777215), "hash"),
                         (HugeClient(member=0), "set"),
                         (HugeClient(count=1026), "set")):
        result = ds.huge_key_asserts(client, kind, ["hk"], 1025, 16777216, 1, 64)
        assert result["ok"] is False, (kind, result)


def test_one_huge_reads_n_from_the_frozen_one_manifest():
    directory = scratch("one-huge-n")
    spec = write_gate_spec(directory)
    ds.configure_dataset(ds.read_gate_config(spec))
    name = "valkey-9.1.2_hash_S1MiB_tiny_one_seed1"
    manifest = {
        "type": "hash", "layout": "one", "shape": "tiny", "size_mib": 1,
        "seed": 1, "valkey_version": "9.1.2", "target_bytes": MIB,
        "entries_per_key_n": 4242,
    }
    (directory / (name + ".json")).write_text(json.dumps(manifest))
    args = types.SimpleNamespace(type="hash", shape="tiny", size_mb=1, seed=1)
    one_manifest, n, path = ds.one_manifest_for(args, directory)
    assert n == 4242, n
    assert path == directory / (name + ".json"), path
    assert one_manifest["layout"] == "one"


# --------------------------------------------------------------------------
# v4 item 3: pair memory = parent VmRSS + live child Private_Dirty.
# --------------------------------------------------------------------------
def test_pair_memory_probe_private_dirty_not_double_counted():
    read_fd, write_fd = os.pipe()
    pid = os.fork()
    if pid == 0:  # child dirties N MiB after the fork
        try:
            os.close(read_fd)
            n = 8 * MIB
            buf = bytearray(n)
            for offset in range(0, n, 4096):
                buf[offset] = 1
            os.write(write_fd, b"1")
            time.sleep(5)
        finally:
            os._exit(0)
    os.close(write_fd)
    try:
        assert os.read(read_fd, 1) == b"1"
        deadline = time.time() + 5
        dirty = 0
        while time.time() < deadline:
            dirty = sampler.proc_private_dirty(pid) or 0
            if dirty >= 6 * MIB:
                break
            time.sleep(0.02)
        sample = sampler.pair_sample(os.getpid())
        assert dirty >= 6 * MIB, dirty
        assert pid in sample["children"], sample["children"]
        assert sample["private_dirty"] >= 6 * MIB, sample
        assert sample["pair_bytes"] >= sample["rss"] + 6 * MIB, sample
        # RSS + RSS double counts the copy-on-write pages the child inherits.
        assert sample["child_rss"] > sample["private_dirty"] + MIB, sample
        assert sample["rss"] + sample["child_rss"] > sample["pair_bytes"], sample
    finally:
        os.close(read_fd)
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        os.waitpid(pid, 0)


# --------------------------------------------------------------------------
# v4 item 4: cumulative void CPU arithmetic.
# --------------------------------------------------------------------------
def cpu_stat(utime=0, stime=0, cutime=0, cstime=0, ppid=1, flags=0,
             starttime=1):
    return {"state": "R", "ppid": ppid, "flags": flags, "utime": utime,
            "stime": stime, "cutime": cutime, "cstime": cstime,
            "starttime": starttime}


def system_stats(**kwargs):
    out = {"user": 0, "nice": 0, "system": 0, "idle": 0, "iowait": 0,
           "irq": 0, "softirq": 0, "steal": 0}
    out.update(kwargs)
    return out


def snap(time_ns, procs, system=None, children=None):
    out = {"time_ns": time_ns,
           "system": system if system is not None else system_stats(),
           "procs": procs}
    if children is not None:
        out["children"] = children
    return out


def test_foreign_process_cpu_is_counted():
    start = sampler.snapshot_cpu()
    child = busy_child(0.8)
    try:
        child.wait(timeout=10)
    finally:
        if child.poll() is None:
            child.kill()
            child.wait()
    end = sampler.snapshot_cpu()
    result = sampler.void_share(start, end, roots=[], rig_pid=None,
                                threshold_pct=5)
    assert result["other_cpu_jiffies"] > 0, result
    assert result["other_pct_of_core"] > 0, result
    assert result["void"] is True, result


def test_reaped_allowlisted_child_is_not_counted():
    code = (
        "import subprocess, sys, time\n"
        "child = subprocess.Popen([sys.executable, '-c', "
        "'import time\\nt=time.time()+0.8\\nwhile time.time()<t: pass'])\n"
        "child.wait()\n"
        "time.sleep(4)\n"
    )
    root = subprocess.Popen([sys.executable, "-c", code])
    try:
        time.sleep(0.2)
        start = sampler.snapshot_cpu(collect_children=True)
        time.sleep(1.0)
        end = sampler.snapshot_cpu(collect_children=True)
        result = sampler.void_share(start, end, roots=[root.pid],
                                    rig_pid=os.getpid(), threshold_pct=5)
    finally:
        root.kill()
        root.wait()
    assert result["errors"] == [], result
    assert result["excluded_cpu_jiffies"] > 0, result
    assert result["other_cpu_jiffies"] < result["excluded_cpu_jiffies"], result


def test_void_bracket_refuses_a_missing_root_at_end():
    start = snap(0, {10: cpu_stat(ppid=os.getpid())})
    end = snap(1_000_000_000, {})
    result = sampler.void_share(start, end, roots=[10], rig_pid=os.getpid(),
                                threshold_pct=5)
    assert result["refused"] is True, result
    assert result["void"] is False, result
    assert any("missing at the bracket end" in e
               for e in result["errors"]), result


def test_void_bracket_refuses_a_zombie_root_at_end():
    start = snap(0, {10: cpu_stat(ppid=os.getpid())})
    zombie = cpu_stat(ppid=os.getpid())
    zombie["state"] = "Z"
    end = snap(1_000_000_000, {10: zombie})
    result = sampler.void_share(start, end, roots=[10], rig_pid=os.getpid(),
                                threshold_pct=5)
    assert result["refused"] is True, result
    assert result["void"] is False, result
    assert any("zombie at the bracket end" in e
               for e in result["errors"]), result


def test_pid_reuse_does_not_forge_a_foreign_delta():
    # Same pid, new starttime: the old identity exits (no CPU delta) and the
    # new identity's pre-bracket CPU must not be counted.
    start = snap(0, {
        500: cpu_stat(utime=0, ppid=900, starttime=100),
        900: cpu_stat(utime=0, ppid=1, starttime=1),
    })
    end = snap(1_000_000_000, {
        500: cpu_stat(utime=50, ppid=900, starttime=999),
        900: cpu_stat(utime=0, ppid=1, starttime=1),
    })
    result = sampler.void_share(start, end, roots=[], rig_pid=None,
                                threshold_pct=5)
    assert result["other_cpu_jiffies"] == 0, result
    assert result["inconclusive"] is False, result
    assert result["outcome"] == "pass", result


def test_foreign_short_lived_child_is_counted_by_parent_reap():
    # Born and reaped between the two samples: the parent's cutime delta is
    # the whole child CPU. ~25% of a 1 s bracket at CLK_TCK.
    hz = os.sysconf("SC_CLK_TCK")
    child_jiffies = int(0.25 * hz)
    start = snap(0, {200: cpu_stat(ppid=1)})
    end = snap(1_000_000_000, {200: cpu_stat(cutime=child_jiffies, ppid=1)})
    result = sampler.void_share(start, end, roots=[], rig_pid=None,
                                threshold_pct=5)
    assert abs(result["other_pct_of_core"] - 25.0) < 1.0, result
    assert result["inconclusive"] is False, result
    assert result["outcome"] == "void", result


def test_foreign_autoreap_is_void_and_inconclusive():
    # The child burns 1 s inside the bracket and exits; its parent ignores
    # SIGCHLD, so the parent's cutime never covers it: reap(parent) < 0.
    hz = os.sysconf("SC_CLK_TCK")
    start = snap(0, {
        200: cpu_stat(ppid=1, cutime=0, starttime=1),
        201: cpu_stat(utime=3 * hz, ppid=200, starttime=2),
    })
    middle = snap(2_000_000_000, {
        200: cpu_stat(ppid=1, cutime=0, starttime=1),
        201: cpu_stat(utime=4 * hz, ppid=200, starttime=2),
    })
    end = snap(4_000_000_000, {200: cpu_stat(ppid=1, cutime=0, starttime=1)})
    result = sampler.void_share(start, end, roots=[], rig_pid=None,
                                threshold_pct=5, series=[middle])
    assert result["inconclusive"] is True, result
    assert result["void"] is True, result
    assert result["outcome"] == "void", result
    assert abs(result["other_pct_of_core"] - 25.0) < 1.0, result
    assert result["negative_reap_identities"], result


def test_inconclusive_below_threshold_is_invalid_rerun_and_third_is_host_unfit():
    start = snap(0, {
        200: cpu_stat(ppid=1, cutime=0, starttime=1),
        201: cpu_stat(utime=0, ppid=200, starttime=2),
    })
    middle = snap(40_000_000_000, {
        200: cpu_stat(ppid=1, cutime=0, starttime=1),
        201: cpu_stat(utime=100, ppid=200, starttime=2),
    })
    end = snap(80_000_000_000, {200: cpu_stat(ppid=1, cutime=0,
                                              starttime=1)})
    result = sampler.void_share(start, end, roots=[], rig_pid=None,
                                threshold_pct=5, series=[middle])
    assert result["inconclusive"] is True, result
    assert result["other_pct_of_core"] <= 5, result
    assert result["outcome"] == "invalid_rerun", result
    assert result["void"] is False, result
    third = sampler.void_share(start, end, roots=[], rig_pid=None,
                               threshold_pct=5, series=[middle],
                               prior_inconclusive=2)
    assert third["inconclusive_count"] == 3, third
    assert third["host_unfit"] is True, third
    assert third["outcome"] == "host_unfit", third


def test_rig_own_cpu_is_excluded_but_its_reaped_child_is_counted():
    hz = os.sysconf("SC_CLK_TCK")
    rig = 1000
    child_jiffies = int(0.25 * hz)
    # The rig burns 20% of a core itself (excluded) and reaps one foreign
    # child that burned 25% (revealed by the rig's cutime).
    start = snap(0, {rig: cpu_stat(ppid=1, utime=0, cutime=0)})
    end = snap(1_000_000_000, {
        rig: cpu_stat(ppid=1, utime=int(0.2 * hz), cutime=child_jiffies)})
    result = sampler.void_share(start, end, roots=[], rig_pid=rig,
                                threshold_pct=5)
    assert abs(result["other_pct_of_core"] - 25.0) < 1.0, result
    rig_row = [row for row in result["per_identity"] if row["rig"]]
    assert rig_row and rig_row[0]["own_jiffies"] == int(0.2 * hz), result


def test_root_reaped_by_rig_is_a_refused_bracket():
    # An allowlisted root that is gone at the end snapshot is a rig error.
    start = snap(0, {300: cpu_stat(ppid=os.getpid(), utime=0)})
    end = snap(4_000_000_000, {})
    result = sampler.void_share(start, end, roots=[300], rig_pid=os.getpid(),
                                threshold_pct=5)
    assert result["refused"] is True, result
    assert result["void"] is False, result
    assert result["outcome"] == "refused", result
    assert any("missing at the bracket end" in e
               for e in result["errors"]), result


def test_valkey_fork_child_is_allowlisted_and_idle():
    # The engine is a root; its fork child is in the tree, and the reaped
    # child's CPU arrives through the engine's cutime.
    hz = os.sysconf("SC_CLK_TCK")
    start = snap(0, {
        400: cpu_stat(ppid=os.getpid(), utime=0, cutime=0),
        900: cpu_stat(ppid=1, utime=0),
    })
    middle = snap(2_000_000_000, {
        400: cpu_stat(ppid=os.getpid(), utime=1, cutime=0),
        401: cpu_stat(ppid=400, utime=3 * hz, starttime=7),
        900: cpu_stat(ppid=1, utime=0),
    })
    end = snap(4_000_000_000, {
        400: cpu_stat(ppid=os.getpid(), utime=2, cutime=3 * hz),
        900: cpu_stat(ppid=1, utime=0),
    })
    result = sampler.void_share(start, end, roots=[400],
                                rig_pid=os.getpid(), threshold_pct=5,
                                series=[middle])
    assert result["errors"] == [], result
    assert result["other_pct_of_core"] < 5, result
    assert result["excluded_cpu_jiffies"] > 0, result
    assert result["outcome"] == "pass", result


def test_kernel_thread_is_excluded():
    start = snap(0, {
        2: cpu_stat(utime=10, ppid=0, flags=sampler.KTHREAD_FLAG),
        100: cpu_stat(utime=0, ppid=1),
    })
    end = snap(1_000_000_000, {
        2: cpu_stat(utime=510, ppid=0, flags=sampler.KTHREAD_FLAG),
        100: cpu_stat(utime=0, ppid=1),
    })
    result = sampler.void_share(start, end, roots=[], rig_pid=None,
                                threshold_pct=5)
    assert result["kthread_cpu_jiffies"] == 500, result
    assert result["other_cpu_jiffies"] == 0, result
    assert result["errors"] == [], result


def test_void_share_includes_steal_and_reports_irq():
    start = snap(0, {100: cpu_stat()}, system_stats(irq=10, steal=5))
    end = snap(1_000_000_000, {100: cpu_stat()},
               system_stats(irq=20, steal=15))
    result = sampler.void_share(start, end, roots=[], rig_pid=None,
                                threshold_pct=5)
    assert result["steal_jiffies"] == 10, result
    assert result["other_cpu_jiffies"] == 10, result
    assert result["irq_pct_of_core"] > 0, result
    assert result["irq_jiffies"] == 10, result


# --------------------------------------------------------------------------
# v4 item 5: idle calibration (3 x 60 s in the gate; synthetic here).
# --------------------------------------------------------------------------
def test_idle_calibration_median_and_host_fit():
    # Each run: one user process consumes 1, 2, then 3 jiffies over 1 s.
    pairs = []
    for jiffies in (1, 2, 3):
        pairs.append((
            snap(0, {100: cpu_stat()}),
            snap(1_000_000_000, {100: cpu_stat(utime=jiffies)}),
        ))
    sequence = [item for pair in pairs for item in pair]
    config = {
        "runs": 3,
        "duration_s": 1,
        "statistic": "median",
        "records": [
            "idle_other_pct_of_core", "idle_irq_pct_of_core",
            "idle_softirq_pct_of_core", "idle_kthread_pct_of_core",
            "idle_steal_pct_of_core",
        ],
        "host_fit_max": 2,
        "threshold_pct": 5,
    }
    report = sampler.idle_calibration(
        config, roots=[], rig_pid=None,
        snapshot_fn=lambda: sequence.pop(0), sleep_fn=lambda _s: None)
    assert report["runs"] == 3
    assert len(report["records"]) == 3
    # CLK_TCK is 100 or 250; in both cases the median share is 2 or 0.8 %.
    assert report["idle_other_pct_of_core"] <= 2, report
    assert report["host_fit"] is True, report
    assert report["ok"] is True, report


def test_idle_calibration_flags_an_unfit_host():
    pairs = []
    for _ in range(3):
        pairs.append((
            snap(0, {100: cpu_stat()}),
            snap(1_000_000_000, {100: cpu_stat(utime=50)}),
        ))
    sequence = [item for pair in pairs for item in pair]
    config = {
        "runs": 3, "duration_s": 1, "statistic": "median",
        "records": ["idle_other_pct_of_core"],
        "host_fit_max": 2, "threshold_pct": 5,
    }
    report = sampler.idle_calibration(
        config, roots=[], rig_pid=None,
        snapshot_fn=lambda: sequence.pop(0), sleep_fn=lambda _s: None)
    assert report["idle_other_pct_of_core"] > 2, report
    assert report["host_fit"] is False
    assert report["ok"] is False


# --------------------------------------------------------------------------
# v4 item 6: the sampler reads its cadence and skew limits from the YAML.
# --------------------------------------------------------------------------
def test_sampler_requires_memory_sampler_keys():
    directory = scratch("memkeys")
    spec = write_gate_spec(directory, """\
common:
  dataset_size_tolerance_pct: 2
  dataset_off_band_cap_pct: 15
  read_pct: 90
  dataset_shapes:
    tiny:  {hash_field_bytes: 8, hash_value_bytes: 8, set_member_bytes: 8}
    100b:  {hash_field_bytes: 8, hash_value_bytes: 100, set_member_bytes: 100}
  dataset_layouts:
    one_huge: {huge_keys: "huge:<0..3>", huge_payload: "524288 x 32 B", huge_vectors_in_manifest: "x", incompressibility_check: "0.99 x 4 x 16 MiB", base: "x", band: "x", rows: [R4], types: [hash]}
  memory_sampler:
    skew_max_ms: 10
    skew_fail_pct: 5
""")
    with contextlib.redirect_stderr(io.StringIO()):
        try:
            sampler.main(["--pid", "1", "--out", str(directory / "s.csv"),
                          "--spec", str(spec), "--address", "127.0.0.1:1"])
        except SystemExit as exc:
            assert exc.code != 0
            assert "interval_ms" in str(exc), exc
        else:
            raise AssertionError("missing interval_ms was accepted")


def test_sampler_validates_pid_against_info():
    assert hasattr(sampler, "validate_pid")
    assert sampler.validate_pid({"process_id": "123"}, 123) is None
    error = sampler.validate_pid({"process_id": "123"}, 999)
    assert error and "999" in error and "123" in error
    assert sampler.validate_pid({}, 1)


def test_sampler_cmdstat_keys_is_required_only_for_l_cells():
    assert "cmdstat_keys" not in sampler.required_fields("valkey", False)
    assert "cmdstat_keys" not in sampler.required_fields("ferrovk", False)
    assert "cmdstat_keys" in sampler.required_fields("valkey", True)
    assert "cmdstat_keys" in sampler.required_fields("ferrovk", True)


def test_tick_span_stats_p50_p99_max():
    stats = sampler.tick_span_stats([1.0, 2.0, 3.0, 4.0, 100.0])
    assert stats["p50"] == 3.0, stats
    assert stats["p99"] == 100.0, stats
    assert stats["max"] == 100.0, stats
    assert sampler.tick_span_stats([]) == {"p50": 0.0, "p99": 0.0,
                                           "max": 0.0}


def test_pair_sample_reads_smaps_rollup_once_per_child():
    child = busy_child(1.0)
    calls = []
    original = sampler.proc_smaps

    def counting(pid):
        calls.append(pid)
        return original(pid)

    try:
        deadline = time.time() + 5
        while time.time() < deadline:
            if child.pid in sampler.proc_children(os.getpid()):
                break
            time.sleep(0.01)
        sampler.proc_smaps = counting
        try:
            sample = sampler.pair_sample(os.getpid())
        finally:
            sampler.proc_smaps = original
        assert child.pid in sample["children"], sample
        assert calls.count(child.pid) == 1, calls
    finally:
        if child.poll() is None:
            child.kill()
        child.wait()


def test_pair_sampler_reads_children_before_parent():
    order = []
    state = {"dirty": 5 * MIB}

    def children(pid):
        return [4242]

    def smaps(pid):
        order.append(("smaps", pid))
        # The synthetic child dirties another MiB while the tick is in span.
        state["dirty"] += MIB
        return state["dirty"] - MIB, 0

    def rss(pid):
        order.append(("rss", pid))
        return 100 * MIB

    original = (sampler.proc_children, sampler.proc_smaps, sampler.proc_rss)
    sampler.proc_children, sampler.proc_smaps, sampler.proc_rss = (
        children, smaps, rss)
    try:
        sample = sampler.pair_sample(777)
    finally:
        sampler.proc_children, sampler.proc_smaps, sampler.proc_rss = original
    # The child is read first; the parent's VmRSS is the last read.
    assert order[-1] == ("rss", 777), order
    assert order.count(("smaps", 4242)) == 1, order
    assert order.index(("smaps", 4242)) < order.index(("rss", 777)), order
    # pair_bytes used the Private_Dirty before the extra MiB landed, so it is
    # <= the true pair value at t_tick (skew can only lower the reference).
    assert sample["pair_bytes"] <= 100 * MIB + state["dirty"], sample
    assert sample["tick_ns"] > 0


def test_skew_error_bound_matches_the_formula():
    ticks = [(10.0, 100 * MIB), (20.0, 106 * MIB), (50.0, 100 * MIB),
             (5.0, 110 * MIB)]
    want = 20.0 / 100.0 * (6 * MIB)
    got = sampler.skew_error_bound_bytes(ticks, 100)
    assert abs(got - want) < 1, (got, want)


def test_tick_is_missed_when_previous_reads_overrun_the_grid():
    assert sampler.tick_missed(None, 100) is False
    assert sampler.tick_missed(99, 100) is False
    assert sampler.tick_missed(101, 100) is True


def test_skew_bound_limit_uses_floor_and_percent_of_s():
    config = {"skew_bound_min_bytes": 16 * MIB,
              "skew_bound_pct_of_S": 1.0}
    assert sampler.skew_bound_limit(config, 100 * MIB) == 16 * MIB
    assert sampler.skew_bound_limit(
        config, 10 * 1024 * MIB) == int(0.01 * 10 * 1024 * MIB)
    assert sampler.skew_bound_limit(config, None) is None



    start = snap(0, {10: cpu_stat(ppid=20), 20: cpu_stat(ppid=1)})
    assert sampler.preflight_roots(start, [10], 20) == []
    errors = sampler.preflight_roots(start, [10], 99)
    assert errors and "outside the allowlist" in errors[0], errors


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
    configure_dataset()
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
# M6: binary huge payload; the shared vectors match.
# --------------------------------------------------------------------------
def test_huge_payload_is_binary_digests():
    import hashlib
    want = b"".join(hashlib.sha256(f"1:huge0:{j}".encode()).digest()
                    for j in range(3))[:80]
    assert ds.huge_payload(1, 0, 80) == want
    assert any(b > 0x7f for b in ds.huge_payload(1, 0, 64))


def test_huge_vectors_are_digest_and_prefix():
    configure_dataset()
    vectors = ds.huge_payload_vectors(1, ["a", "b"])
    assert len(vectors) == 2
    for vector in vectors:
        assert vector["bytes"] == 524288 * 32
        assert len(vector["first32_hex"]) == 64
        assert len(vector["digest_hex"]) == 64
    ds.verify_huge_vectors(vectors, 1)
    bad = [dict(vectors[0])]
    bad[0]["digest_hex"] = "0" * 64
    try:
        ds.verify_huge_vectors(bad, 1)
    except RuntimeError:
        pass
    else:
        raise AssertionError("a bad huge digest was accepted")


def test_shared_vectors_regenerate_byte_identical():
    directory = scratch("vectors")
    configure_dataset(directory)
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
        "```yaml\n" + GATE_YAML + "```\n"
        "# prose after the block must not be read\n"
        "dataset_size_tolerance_pct: 99\n"
        "dataset_off_band_cap_pct: 99\n"
        "read_pct: 1\n")
    tolerance, cap, read_pct = ds.read_gate_spec(path)
    assert (tolerance, cap, read_pct) == (2.0, 15.0, 90.0), (tolerance, cap, read_pct)


def test_dataset_config_is_read_from_the_yaml():
    directory = scratch("dataset-config")
    spec = write_gate_spec(directory)
    config = ds.read_gate_config(spec)
    assert config["shapes"]["tiny"]["hash_value_bytes"] == 8
    assert config["shapes"]["100b"]["set_member_bytes"] == 100
    assert config["huge"]["payload_bytes"] == 524288 * 32
    assert config["huge"]["keys"] == 4
    assert config["incompressibility_factor"] == 0.99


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
