#!/usr/bin/env python3
"""ADR-0010 (c) step 4e-2a r1 tests: the strict spec loader, mechanics, plan.

Pytest-free, like adr10_tests.py:

    python3 -I scripts/adr10_rig_tests.py

The prose/consistency/plan tests build their fixtures in memory; the real
gate-spec is used when it is reachable (ADR10_GATE_SPEC, else the sibling
artifacts tree).  The r3 cell-state tests write only under
`ADR10_TEST_SCRATCH` (or the r3 scratch tree), never /tmp.
"""
import copy
import importlib.util
import io
import json
import math
import os
import signal
import subprocess
import sys
import tempfile
import time
import tokenize
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCRIPTS = ROOT / "scripts"
V7_SHA256 = "01fb3caf9d708976b7aa53bc0df9a9c2015394cd96e8bc54c7db5cfef1c878c6"


def load(name):
    path = SCRIPTS / f"{name}.py"
    module_spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(module_spec)
    module_spec.loader.exec_module(module)
    return module


spec = load("adr10_spec")
mechanics = load("adr10_mechanics")
records = load("adr10_records")
cellstate = load("adr10_cellstate")
sampler = load("adr10_sampler")
proc = load("adr10_proc")


def gate_spec_path():
    value = os.environ.get("ADR10_GATE_SPEC")
    candidates = [Path(value)] if value else []
    base = ROOT.parent / "artifacts" / "adr-0010" / "c" / "step4"
    candidates.extend([
        base / "gate-spec.md",
        base / "history" / "gate-spec.pre-fable-v8-20261125.md",
    ])
    for candidate in candidates:
        if candidate.is_file() and spec.sha256_file(candidate) == V7_SHA256:
            return candidate
    return None


def real_spec():
    path = gate_spec_path()
    if path is None:
        raise AssertionError(
            "the real v7 gate-spec is not reachable; pinned sha "
            f"{V7_SHA256}; set ADR10_GATE_SPEC")
    return spec.load(str(path), V7_SHA256)


def scratch_dir(name):
    base = os.environ.get("ADR10_TEST_SCRATCH")
    if base:
        root = Path(base) / "cellstate"
    else:
        root = (ROOT.parent / "artifacts" / "adr-0010" / "c" / "step4"
                / "rig" / "r3" / "scratch" / "rig-tests")
    root.mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix=f"{name}-", dir=str(root)))


def set_path(doc, path, value):
    current = doc
    keys = path.split(".")
    for key in keys[:-1]:
        current = current.setdefault(key, {})
    current[keys[-1]] = value


def drop_path(doc, path):
    current = doc
    keys = path.split(".")
    for key in keys[:-1]:
        current = current[key]
    del current[keys[-1]]


def prose_fixture():
    doc = {}
    pieces = {}
    for _ident, path, substring, _value in spec.PROSE_TABLE:
        if substring is None:
            set_path(doc, path, "ungated")
        else:
            pieces.setdefault(path, []).append(substring)
    for path, substrings in pieces.items():
        set_path(doc, path, "prefix " + " and ".join(substrings) + " suffix")
    return doc


def consistency_fixture():
    return {
        "cells": {
            "G2": {"void_gap_ms": 2, "control_sleep_ms": 1, "void_cap": 2},
            "G10": {"ceiling_us": 1500},
            "G15": {
                "ceiling_us": 1500,
                "S_M_L10_L25": {"clone_time_factor": 1.5},
                "L50_L100": {"duty_slack_pct": 0.5,
                             "clone_time_factor": 1.5},
            },
        },
        "variables": {
            "ceiling_us": {"value": 1500},
            "min_duty_pct": {"value": 5},
            "duty_slack_pct": {"value": 0.5},
        },
        "shipped_defaults": {
            "snapshot-pump-max-us": 1500,
            "snapshot-min-duty-pct": 5,
        },
        "common": {
            "dataset_size_units": "MiB",
            "void": {
                "max_per_cell": 2,
                "criteria": {"control_gap": {"gap_ms": 2,
                                             "control_sleep_ms": 1}},
            },
        },
        "formulas": {
            "clone_time_S_M_L10_L25_ms": {
                "expr": "cells.G15.S_M_L10_L25.clone_time_factor * C_ms / "
                        "(min_duty_pct / 100)"},
            "clone_time_L50_L100_ms": {
                "expr": "cells.G15.L50_L100.clone_time_factor * C_ms / "
                        "(d_pred_pct / 100)"},
        },
    }


def numeric_literals(source):
    found = []
    for token in tokenize.generate_tokens(io.StringIO(source).readline):
        if token.type == tokenize.NUMBER:
            found.append(float(token.string))
    return found


ALLOWED_LITERALS = {0.0, 1.0, 100.0, 1000.0, 1e6, 1e9}


def raises_spec_error(fn):
    try:
        fn()
    except spec.SpecError:
        return True
    return False


def test_missing_key_raises_spec_error():
    tiny = spec.Spec("tiny", "0" * 64, {"number_s": 1, "text": "x",
                                         "flag": True})
    assert tiny.num("number_s") == 1
    assert tiny.raw("number_s") == 1
    assert tiny.str("text") == "x"
    assert tiny.bool("flag") is True
    assert raises_spec_error(lambda: tiny.num("missing"))
    assert raises_spec_error(lambda: tiny.raw("missing"))
    assert raises_spec_error(lambda: tiny.str("missing"))
    assert raises_spec_error(lambda: tiny.bool("missing"))
    assert raises_spec_error(lambda: tiny.threshold("P.nope"))


def test_wrong_type_raises_spec_error():
    tiny = spec.Spec("tiny", "0" * 64, {"number": 1, "text": "x",
                                         "flag": True})
    assert raises_spec_error(lambda: tiny.num("text"))
    assert raises_spec_error(lambda: tiny.num("flag"))
    assert raises_spec_error(lambda: tiny.raw("text"))
    assert raises_spec_error(lambda: tiny.str("number"))
    assert raises_spec_error(lambda: tiny.bool("number"))


def test_required_keys_check():
    assert spec.check_required({"required_keys": {"common": ["a"]},
                                "common": {"a": 1}}) is None
    assert spec.check_required({"required_keys": {"run_plan": ["rows"]},
                                "run_plan": {"rows": {}}}) is None
    assert raises_spec_error(lambda: spec.check_required(
        {"required_keys": {"common": ["a", "b"]}, "common": {"a": 1}}))
    assert raises_spec_error(lambda: spec.check_required(
        {"required_keys": {"G1": ["pass"]}, "cells": {"G1": {}}}))
    assert raises_spec_error(lambda: spec.check_required(
        {"required_keys": {"run_plan": ["rows"]}, "run_plan": {}}))


def test_sha_is_required_and_wrong_sha_refuses():
    assert raises_spec_error(lambda: spec.load("does-not-exist.md"))
    assert raises_spec_error(lambda: spec.load("does-not-exist.md", ""))
    assert not hasattr(spec, "SPEC_SHA256")
    path = real_spec().path
    assert raises_spec_error(lambda: spec.load(str(path), "0" * 64))
    loaded = spec.load(str(path), V7_SHA256)
    assert loaded.sha256 == V7_SHA256


def test_each_prose_entry_is_found_and_a_mutation_fails():
    doc = prose_fixture()
    values = spec.check_prose(doc, spec.PROSE_SHA256)
    assert len(values) == len(spec.PROSE_TABLE)
    for ident, path, substring, value in spec.PROSE_TABLE:
        assert values[ident] == value
        mutated = copy.deepcopy(doc)
        current = spec._resolve(mutated, path)
        if substring is None:
            drop_path(mutated, path)
        else:
            assert substring in current
            set_path(mutated, path, current.replace(substring, "MUTATED"))
        assert raises_spec_error(
            lambda m=mutated: spec.check_prose(m, spec.PROSE_SHA256)), ident
    assert raises_spec_error(lambda: spec.check_prose(doc, "0" * 64))


def test_gate_mode_refuses_prose_and_dev_accepts_it():
    path = real_spec().path
    assert raises_spec_error(
        lambda: spec.load(str(path), V7_SHA256, mode="gate", prose=True))
    dev = spec.load(str(path), V7_SHA256, mode="dev", prose=True)
    assert len(dev.prose) == len(spec.PROSE_TABLE)
    gate = spec.load(str(path), V7_SHA256)
    assert gate.prose == {}
    assert raises_spec_error(
        lambda: spec.load(str(path), V7_SHA256, mode="bogus"))


def test_consistency_mismatch_fails():
    doc = consistency_fixture()
    assert spec.check_consistency(doc) is None
    mutations = [
        ("cells.G10.ceiling_us", 1501),
        ("cells.G15.ceiling_us", 1499),
        ("variables.ceiling_us.value", 1501),
        ("shipped_defaults.snapshot-pump-max-us", 1499),
        ("variables.min_duty_pct.value", 6),
        ("cells.G2.void_gap_ms", 3),
        ("cells.G2.control_sleep_ms", 2),
        ("cells.G2.void_cap", 3),
        ("variables.duty_slack_pct.value", 0.6),
        ("formulas.clone_time_S_M_L10_L25_ms.expr",
         "1.6 * C_ms / (min_duty_pct / 100)"),
        ("formulas.clone_time_L50_L100_ms.expr",
         "cells.G15.S_M_L10_L25.clone_time_factor * C_ms / (d_pred_pct / 100)"),
    ]
    for path, value in mutations:
        mutated = copy.deepcopy(doc)
        set_path(mutated, path, value)
        assert raises_spec_error(
            lambda m=mutated: spec.check_consistency(m)), path


def test_evaluator_literal_grep():
    assert numeric_literals("x = 42\n") == [42.0]
    assert numeric_literals("x = 0 + 1\n") == [0.0, 1.0]
    paths = sorted(SCRIPTS.glob("adr10_eval*.py"))
    paths += sorted(SCRIPTS.glob("adr10_records.py"))
    paths += sorted(SCRIPTS.glob("adr10_rig.py"))
    evaluator_paths = [path for path in paths
                       if path.name.startswith("adr10_eval")
                       or path.name == "adr10_rig.py"]
    if not evaluator_paths:
        print("evaluator-literal grep: skipped (no adr10_eval*.py or "
              "adr10_rig.py yet)")
    for path in paths:
        stray = [number for number in numeric_literals(path.read_text())
                 if number not in ALLOWED_LITERALS]
        assert not stray, (path.name, stray)
    if (SCRIPTS / "adr10_eval.py").exists():
        assert evaluator_paths, "r4 exists but no evaluator file was scanned"


def test_mechanics_values_and_sha():
    assert (mechanics.heartbeat_s, mechanics.engine_ready_timeout_s,
            mechanics.loadgen_max_duration_s) == (5, 600, 3600)
    assert len(mechanics.sha256()) == 64
    assert all(callable(value) for value in mechanics.MECHANICS.values())
    loaded = real_spec()
    assert mechanics.drain_timeout_s_per_byte(loaded) == 30 / 2 ** 30
    # Boundary: seconds per byte times one GiB is the YAML's 30 s.
    assert abs(mechanics.drain_timeout_s_per_byte(loaded) * 2 ** 30 - 30) < 1e-9
    assert mechanics.save_poll_s(loaded) == 0.01
    assert mechanics.r1_warmup_s(loaded) == 5
    for name, reader in mechanics.MECHANICS.items():
        if name in ("heartbeat_s", "engine_ready_timeout_s",
                    "loadgen_max_duration_s"):
            assert reader(loaded) == getattr(mechanics, name)
    assert mechanics.MECHANICS["save_poll_s"](loaded) == 0.01
    assert mechanics.MECHANICS["r1_warmup_s"](loaded) == 5
    assert mechanics.MECHANICS["drain_timeout_s_per_byte"](loaded) \
        == 30 / 2 ** 30


def test_strict_fallback_parses_the_real_spec():
    path = real_spec().path
    try:
        import yaml
    except ImportError:
        return
    text = spec.yaml_text(path)
    assert spec._strict_yaml(text) == yaml.safe_load(text)


def test_unit_conversion_by_key_suffix():
    loaded = real_spec()
    assert loaded.num("cells.G10.ceiling_us") == 0.0015
    assert loaded.num("common.memory_sampler.interval_ms") == 0.1
    assert loaded.num("cells.G3.no_save_window_min_s") == 1
    assert loaded.num("cells.G4.l2_fixed_mib") == 2 * 1024 * 1024
    assert loaded.num("cells.G4.l2_per_touched_clone_kib") == 64 * 1024
    assert loaded.num("common.dataset_size_tolerance_pct") == 0.02
    assert loaded.num("common.memory_sampler.skew_error_bound_mib") == \
        16 * 1024 * 1024
    assert loaded.num("cells.G15.R5p_pre_4c_pump_us") == 0.00025
    assert loaded.num("cells.G4.slack_mb") == 16 * 1024 * 1024
    assert loaded.num("common.void.criteria.memavailable.min_gb") == \
        5 * 1024 * 1024 * 1024
    assert loaded.num("variables.ceiling_us.value") == 0.0015
    assert loaded.num("variables.min_duty_pct.value") == 0.05
    assert loaded.num("variables.duty_slack_pct.value") == 0.005
    assert loaded.num("cells.G15.duty_floor_pct_minus") == 0.01
    assert loaded.raw("cells.L3.drain_s_per_gb") == 30
    assert loaded.num("cells.L3.drain_s_per_gb") == 30 / 2 ** 30
    assert loaded.raw("cells.G9.pump_probe_bytes_s") == 1048576
    assert loaded.num("cells.G9.pump_probe_bytes_s") == 1048576
    assert loaded.num(
        "common.memory_sampler.skew_error_bound_pct_of_s") == 0.01
    assert loaded.num(
        "common.void.criteria.host_load_sample."
        "other_process_cpu_max_pct_of_core") == 0.05
    assert loaded.num(
        "common.void.idle_calibration.host_fit_max_other_pct_of_core") == 0.02


def test_shipped_default_accessor_converts_hyphen_keys():
    loaded = real_spec()
    assert abs(loaded.shipped_default("snapshot-slice-us") - 20e-6) < 1e-12
    assert abs(loaded.shipped_default("snapshot-pump-cap-us") - 500e-6) < 1e-12
    assert loaded.shipped_default("snapshot-pump-max-us") == 0.0015
    assert loaded.shipped_default("snapshot-min-duty-pct") == 0.05
    assert raises_spec_error(
        lambda: loaded.shipped_default("snapshot-no-such-key"))
    for name in ("snapshot-slice-us", "snapshot-pump-cap-us",
                 "snapshot-pump-max-us", "snapshot-min-duty-pct"):
        assert raises_spec_error(
            lambda n=name: loaded.num(f"shipped_defaults.{n}")), name


def suffix_value(name, raw):
    return spec.Spec("units", "0" * 64, {f"k_{name}": raw}).num(f"k_{name}")


def test_unit_suffix_us():
    assert suffix_value("us", 1500) == 1500 * 1e-6


def test_unit_suffix_ms():
    assert suffix_value("ms", 2) == 2e-3


def test_unit_suffix_s():
    assert suffix_value("s", 3) == 3


def test_unit_suffix_pct():
    assert suffix_value("pct", 5) == 0.05


def test_unit_suffix_pct_minus():
    assert suffix_value("pct_minus", 1) == 0.01


def test_unit_suffix_pct_of_s():
    assert suffix_value("pct_of_s", 1) == 0.01


def test_unit_suffix_pct_of_core_overrides():
    doc = {
        "other_process_cpu_max_pct_of_core": 5,
        "host_fit_max_other_pct_of_core": 2,
        "mystery_pct_of_core": 5,
    }
    tiny = spec.Spec("pct-core", "0" * 64, doc)
    assert tiny.num("other_process_cpu_max_pct_of_core") == 0.05
    assert tiny.num("host_fit_max_other_pct_of_core") == 0.02
    assert raises_spec_error(lambda: tiny.num("mystery_pct_of_core"))


def test_unit_suffix_kib():
    assert suffix_value("kib", 2) == 2 * 1024


def test_unit_suffix_mib():
    assert suffix_value("mib", 3) == 3 * 1024 ** 2


def test_unit_suffix_mb_is_mib():
    assert suffix_value("mb", 4) == 4 * 1024 ** 2


def test_unit_suffix_gb_is_gib():
    assert suffix_value("gb", 5) == 5 * 1024 ** 3


def test_unit_suffix_bytes():
    assert suffix_value("bytes", 6) == 6


def test_unit_suffix_bytes_s():
    assert suffix_value("bytes_s", 7) == 7


def test_unit_suffix_s_per_gb():
    assert suffix_value("s_per_gb", 8) == 8 / 1024 ** 3


def test_unit_suffix_ms_per_mb():
    assert suffix_value("ms_per_mb", 9) == 9 * 1e-3 / 1024 ** 2


def test_unit_suffix_ops_s():
    assert suffix_value("ops_s", 10) == 10


def test_unit_suffix_factor():
    assert suffix_value("factor", 11) == 11


def test_unit_suffix_ratio():
    assert suffix_value("ratio", 12) == 12


def test_unit_suffix_min():
    assert suffix_value("min", 13) == 13


def test_unit_suffix_max():
    assert suffix_value("max", 14) == 14


def test_unit_suffix_lo():
    assert suffix_value("lo", 15) == 15


def test_unit_suffix_hi():
    assert suffix_value("hi", 16) == 16


def test_unit_suffix_share():
    assert suffix_value("share", 17) == 17


def test_compound_suffixes_beat_their_components():
    doc = {
        "pump_probe_bytes_s": 1048576,
        "rate_ops_s": 1000,
        "drain_s_per_gb": 30,
        "rate_ms_per_mb": 4,
        "duty_floor_pct_minus": 1,
        "duty_slack_pct": 0.5,
        "skew_error_bound_pct_of_s": 1,
    }
    tiny = spec.Spec("compound", "0" * 64, doc)
    assert tiny.num("pump_probe_bytes_s") == 1048576
    assert tiny.num("rate_ops_s") == 1000
    assert tiny.num("drain_s_per_gb") == 30 / 1024 ** 3
    assert tiny.num("rate_ms_per_mb") == 4 * 1e-3 / 1024 ** 2
    assert tiny.num("duty_floor_pct_minus") == 0.01
    assert tiny.num("duty_slack_pct") == 0.005
    assert tiny.num("skew_error_bound_pct_of_s") == 0.01


def test_unknown_suffix_is_a_specific_error_and_raw_works():
    tiny = spec.Spec("unknown", "0" * 64, {"mystery": 42,
                                           "value_leaf": {"units": "us",
                                                          "value": 1500}})
    try:
        tiny.num("mystery")
    except spec.SpecError as exc:
        assert "mystery" in str(exc)
    else:
        raise AssertionError("an unknown suffix was accepted")
    assert tiny.raw("mystery") == 42
    bad = spec.Spec("bad-units", "0" * 64,
                    {"x": {"units": "furlongs", "value": 1}})
    assert raises_spec_error(lambda: bad.num("x.value"))
    no_units = spec.Spec("no-units", "0" * 64,
                         {"x": {"value": 1}})
    assert raises_spec_error(lambda: no_units.num("x.value"))


def test_sha256_file_errors_are_spec_errors():
    assert raises_spec_error(
        lambda: spec.sha256_file(SCRIPTS / "does-not-exist-r1fix"))


def test_superseded_modules_raise_on_import():
    for name in ("adr10_gate", "adr10_windows_runner",
                 "adr10_gate_selftest"):
        try:
            load(name)
        except ImportError as exc:
            assert "superseded by adr10_rig.py" in str(exc), (name, exc)
        else:
            raise AssertionError(f"{name} was importable; it is superseded")


def numeric_leaf_paths(node, prefix=""):
    """Every numeric leaf, mapping or list (list items use their index)."""
    if isinstance(node, dict):
        for key, value in node.items():
            path = f"{prefix}.{key}" if prefix else str(key)
            yield from numeric_leaf_paths(value, path)
        return
    if isinstance(node, list):
        for index, value in enumerate(node):
            path = f"{prefix}.{index}" if prefix else str(index)
            yield from numeric_leaf_paths(value, path)
        return
    if isinstance(node, bool) or not isinstance(node, (int, float)):
        return
    yield prefix


# The complete v7 raw-only list over EVERY numeric leaf (mapping keys and
# list indices).  `test_every_numeric_leaf_is_canonical_or_raw` derives it by
# calling `num()` on every leaf; the report copies this list.  A suffix or
# override addition (e.g. the L2 `fill_pct_hard`, `ceiling_min_us_for_red`)
# shrinks it; adding a list leaf that has no unit-bearing parent key grows it.
RAW_ONLY_NUMERIC_LEAVES = {
    "cells.G1.negproof_attach_sleep.factor_over_bar",
    "cells.G1.reps",
    "cells.G1.retest_trigger_ms_over_valkey_median_fork",
    "cells.G1.threshold_ms_over_fork",
    "cells.G10.reps",
    "cells.G10.wire_ops.hash.0.k",
    "cells.G10.wire_ops.hash.1.k",
    "cells.G10.wire_ops.hash.2.k",
    "cells.G10.wire_ops.hash.3.k",
    "cells.G10.wire_ops.set.0.k",
    "cells.G10.wire_ops.set.1.k",
    "cells.G10.wire_ops.threshold_ms_over_valkey",
    "cells.G11.reps",
    "cells.G12.reps",
    "cells.G13.cells_default",
    "cells.G13.cells_default_if_dirty",
    "cells.G13.cells_thread",
    "cells.G13.reps",
    "cells.G14.reps",
    "cells.G15.g2_g3_under_S_M.probe.clients",
    "cells.G15.g2_g3_under_S_M.probe.pipeline",
    "cells.G15.idle_calibration_median",
    "cells.G15.load_calibration_max_per_cell",
    "cells.G15.loads.L10.extra.clients",
    "cells.G15.loads.L10.extra.pipeline",
    "cells.G15.loads.L100.extra.clients",
    "cells.G15.loads.L100.extra.pipeline",
    "cells.G15.loads.L25.extra.clients",
    "cells.G15.loads.L25.extra.pipeline",
    "cells.G15.loads.L50.extra.clients",
    "cells.G15.loads.L50.extra.pipeline",
    "cells.G15.loads.M.clients",
    "cells.G15.loads.M.pipeline",
    "cells.G15.loads.S.clients",
    "cells.G15.loads.S.pipeline",
    "cells.G15.reps",
    "cells.G1b.attach_ms_target",
    "cells.G1b.expected_open_clones",
    "cells.G1b.fork_ms_range.0",
    "cells.G1b.fork_ms_range.1",
    "cells.G1b.reps",
    "cells.G1b.threshold_ms_over_fork",
    "cells.G2.explanation_trigger_ratio_vs_valkey",
    "cells.G2.first_write_threshold_ms_over_fork",
    "cells.G2.reps",
    "cells.G2.threshold_ms_over_valkey",
    "cells.G2.void_cap",
    "cells.G2.windows_threshold_ms_over_no_save_fork",
    "cells.G2b.over_the_wire.fields",
    "cells.G2b.over_the_wire.reps",
    "cells.G2b.reps",
    "cells.G3.closed_loop.clients",
    "cells.G3.closed_loop.pipeline",
    "cells.G3.reps",
    "cells.G4.l2_bits_per_bucket",
    "cells.G4.reps",
    "cells.G5.seeds",
    "cells.G6.reps",
    "cells.G7.reps",
    "cells.G8.reps",
    "cells.G9.reps",
    "cells.L3.reps",
    "cells.L3.storm_pipeline",
    "cells.L8.reps",
    "common.dataset_layouts.10k100k.keys",
    "common.dataset_layouts.16k65k.keys",
    "common.dataset_layouts.mixed.small_fields",
    "common.dataset_layouts.one.keys",
    "common.dataset_layouts.one_huge.huge_digests",
    "common.dataset_layouts.one_huge.huge_keys",
    "common.dataset_layouts.one_huge.huge_tiny_entries",
    "common.dataset_max_rounds",
    "common.dataset_shapes.test_vectors_in_manifest",
    "common.memory_sampler.interval_selection_min_ticks",
    "common.memory_sampler.interval_selection_p99_ms_max_for_100",
    "common.memory_sampler.interval_selection_p99_ms_max_for_250",
    "common.memory_sampler.interval_selection_p99_ms_max_for_500",
    "common.memory_sampler.invalid_reps_max_per_cell",
    "common.reference.valkey_io_threads",
    "common.reference.valkey_window_extra_ticks",
    "common.retest.max_cells",
    "common.retest.max_retests",
    "common.retest.reps_multiplier",
    "common.void.criteria.host_load_sample.inconclusive_max_per_cell",
    "common.void.idle_calibration.runs",
    "common.void.interruption_max_per_run",
    "common.void.max_per_cell",
    "run_plan.rows.R1.reps",
    "run_plan.rows.R2.reps",
    "run_plan.rows.R3.reps",
    "run_plan.rows.R4.reps",
    "run_plan.rows.R5.reps",
    "run_plan.rows.R5mixed.reps",
    "run_plan.rows.R5p.reps",
    "run_plan.rows.R6.reps",
    "run_plan.rows.R7.reps",
    "run_plan.rows.R8w.reps",
    "run_plan.rows.W1.reps",
    "shipped_defaults.snapshot-min-duty-pct",
    "shipped_defaults.snapshot-pump-cap-us",
    "shipped_defaults.snapshot-pump-max-us",
    "shipped_defaults.snapshot-slice-us",
}


def test_every_numeric_leaf_is_canonical_or_raw():
    loaded = real_spec()
    raw_only = set()
    for path in numeric_leaf_paths(loaded.doc):
        try:
            loaded.num(path)
        except spec.SpecError:
            raw_only.add(path)
    assert raw_only == RAW_ONLY_NUMERIC_LEAVES, (
        sorted(raw_only - RAW_ONLY_NUMERIC_LEAVES),
        sorted(RAW_ONLY_NUMERIC_LEAVES - raw_only))


def test_list_leaves_take_the_parent_key_suffix():
    loaded = real_spec()
    # sizes_mib.0 -> MiB, sweep_mb.0 -> MiB (both list elements).
    assert loaded.num("common.dataset_layouts.one.sizes_mib.0") == 100 * 2 ** 20
    assert loaded.num("common.dataset_layouts.one.sizes_mib.2") == 1024 * 2 ** 20
    assert loaded.num("cells.G2b.sweep_mb.0") == 1 * 2 ** 20
    assert loaded.num("cells.G2b.sweep_mb.5") == 32 * 2 ** 20
    assert loaded.raw("cells.G2b.sweep_mb.5") == 32
    # A list element with no unit-bearing parent key stays raw.
    assert loaded.raw("cells.G1b.fork_ms_range.0") == 10
    assert raises_spec_error(
        lambda: loaded.num("cells.G1b.fork_ms_range.0"))
    # Index errors and non-index segments on a list are SpecErrors.
    assert raises_spec_error(
        lambda: loaded.num("cells.G2b.sweep_mb.99"))
    assert raises_spec_error(
        lambda: loaded.resolve("cells.G2b.sweep_mb.first"))


def test_l2_override_keys_are_canonical():
    loaded = real_spec()
    assert loaded.num("cells.G2b.fill_pct_hard") == 5.0
    assert abs(loaded.num("cells.G10.ceiling_min_us_for_red") - 0.00144) < 1e-12


def test_percent_vs_fraction_contract():
    loaded = real_spec()
    low = {"outcome": "inconclusive", "other_pct_of_core": 3.0,
           "unseen_bound_pct_of_core": 0.0}
    kind, reason, by_bound = records.classify_bracket(low, loaded)
    assert (kind, reason, by_bound) == ("VALID", None, True)
    high = dict(low, other_pct_of_core=6.0)
    kind, reason, by_bound = records.classify_bracket(high, loaded)
    assert (kind, reason) == ("VOID", "host_load_sample")


def test_reference_loads_derive_from_the_dataset_pairs():
    row = {"engines": ["V"], "gates": ["G10"], "phases": ["A"],
           "datasets": {"hash/one/100/tiny": ["S"]}}
    assert spec._row_reference("Rx", row, ["V"]) == ("valkey", ["S"])
    assert raises_spec_error(
        lambda: spec._row_reference_loads("Rx", {"datasets": {}}))


def test_default_os_must_be_linux_or_windows():
    row = {"datasets": ["hash/one/100/tiny"], "load": "none",
           "engines": ["D"], "gates": ["G10"], "reps": 1}
    for bad in ("banana", "", "Linux"):
        doc = {"run_plan": {"default_os": bad,
                            "rows": {"R1": dict(row)}, "external": ["G5"]}}
        assert raises_spec_error(
            lambda d=doc: spec.expected_matrix(spec.Spec("plan", "0" * 64, d)))
    # A Windows-only gate needs an explicit row os even with a default.
    windows = {"datasets": ["hash/one/100/tiny"], "load": "none",
               "engines": ["D"], "gates": ["G2_windows"], "reps": 1}
    doc = {"run_plan": {"default_os": "linux",
                        "rows": {"W1": windows}, "external": ["G5"]}}
    assert raises_spec_error(
        lambda: spec.expected_matrix(spec.Spec("plan", "0" * 64, doc)))
    # Gate detection is case-insensitive, and an explicit linux on a
    # Windows-only gate is a SpecError (carry-over r3).
    for gate in ("G2_WINDOWS", "g2_windows", "TIMER_PROBE"):
        mixed = dict(windows, gates=[gate])
        doc = {"run_plan": {"default_os": "linux",
                            "rows": {"W1": mixed}, "external": ["G5"]}}
        assert raises_spec_error(
            lambda d=doc: spec.expected_matrix(
                spec.Spec("plan", "0" * 64, d))), gate
        linux = dict(windows, gates=[gate], os="linux")
        doc = {"run_plan": {"default_os": "linux",
                            "rows": {"W1": linux}, "external": ["G5"]}}
        assert raises_spec_error(
            lambda d=doc: spec.expected_matrix(
                spec.Spec("plan", "0" * 64, d))), gate
        okay = dict(windows, gates=[gate], os="windows")
        doc = {"run_plan": {"default_os": "linux",
                            "rows": {"W1": okay}, "external": ["G5"]}}
        spec.expected_matrix(spec.Spec("plan", "0" * 64, doc))


def test_derived_cells_carry_write_free_and_binary():
    loaded = real_spec()
    doc = copy.deepcopy(loaded.doc)
    doc["run_plan"]["default_os"] = "linux"
    matrix = spec.expected_matrix(spec.Spec(loaded.path, loaded.sha256, doc))
    r1 = [c for c in matrix["cells"] if c["row"] == "R1"]
    assert r1 and all(c["write_free_rep_per_dataset_engine"] is True
                      for c in r1)
    assert all("binary" not in c for c in r1)
    r5p = [c for c in matrix["cells"] if c["row"] == "R5p"]
    expected = loaded.resolve("r5_prime_binary")
    assert r5p and all(c["binary"] == expected for c in r5p)
    # A stated binary that names no top-level key is a SpecError.
    broken = copy.deepcopy(loaded.doc)
    broken["run_plan"]["default_os"] = "linux"
    broken["run_plan"]["rows"]["R5p"]["binary"] = "no_such_binary_key"
    assert raises_spec_error(
        lambda: spec.expected_matrix(
            spec.Spec(loaded.path, loaded.sha256, broken)))


def test_threshold_ids_have_v7_numeric_keys():
    loaded = real_spec()
    expected = {
        "P.g15_warm_s": 5,
        "P.t_band_lo": 0.9,
        "P.t_band_hi": 1.25,
        "P.busy_min": 0.8,
        "P.calib_max": 2,
        "P.r5p_lo": 0.5,
        "P.r5p_hi": 2.0,
        "P.r5p_us": 0.00025,
        "P.nosave_min_s": 1,
        "P.valkey_extra_ticks": 10,
        "P.skew_16mib": 16 * 1024 * 1024,
        "P.skew_1pct": 0.01,
        "P.third_invalid": 2,
        "P.third_inconclusive": 2,
        "P.bracket_min_s": 2,
        "P.l2_fixed": 2 * 1024 * 1024,
        "P.l2_clone": 64 * 1024,
        "P.l2_bits": 1,
        "P.over_thr_ms": 0.002,
    }
    assert set(expected) == set(spec.THRESHOLDS)
    for ident, value in expected.items():
        assert loaded.threshold(ident) == value, ident
        if ident in spec.DIMENSIONLESS_THRESHOLDS:
            assert loaded.raw(loaded.threshold_path(ident)) == value, ident
        else:
            assert loaded.num(loaded.threshold_path(ident)) == value, ident


def matrix_key(cell):
    return (cell["row"], cell["gate"], cell["build"], cell["os"],
            cell.get("config_key"), cell.get("load"))


def test_run_plan_matrix_is_derived_from_the_spec():
    plan_doc = {
        "run_plan": {
            "engines": {"V": "valkey", "D": "ferrokv-default",
                        "T": "ferrokv-thread"},
            "default_os": "linux",
            "rows": {
                "R1": {"datasets": ["hash/one/100/tiny"],
                       "engines": ["V", "D", "T"], "phases": ["A", "B"],
                       "gates": ["G1", "G2"], "reps": 5},
                "R6": {"datasets": {"hash/one/600/tiny": ["S", "M"]},
                       "engines": ["V", "D", "T"],
                       "gates": ["L3"], "reps": 3},
                "R9": {"calibration": True},
                "W1": {"os": "windows", "engines": ["D", "T"],
                       "gates": ["G10"], "reps": 3},
            },
            "external": ["G2b_bench"],
        }
    }
    matrix = spec.expected_matrix(spec.Spec("plan", "0" * 64, plan_doc))
    cells = matrix["cells"]
    assert len([c for c in cells if c["row"] == "R1"]) == 1 * 2 * 2
    assert len([c for c in cells if c["row"] == "R6"]) == 2 * 2 * 1
    assert len([c for c in cells if c["row"] == "R9"]) == 0
    windows = [c for c in cells if c["os"] == "windows"]
    assert len(windows) == 2 * 1
    assert all(c["status"] == "NOT_IMPLEMENTED" for c in windows)
    assert all("config_key" not in c for c in windows)
    assert all("datasets is missing" in c["reason"] for c in windows)
    keys = {matrix_key(c) for c in cells}
    assert len(keys) == len(cells)
    r1 = [c for c in cells if c["row"] == "R1"]
    assert all(c["valkey_engine"] == "valkey" for c in r1)
    assert all(c["valkey_loads"] == ["none"] for c in r1)
    assert all(c["has_valkey_reference"] for c in r1)
    r6 = [c for c in cells if c["row"] == "R6"]
    assert all(c["valkey_loads"] == ["S", "M"] for c in r6)
    assert {c["has_valkey_reference"] for c in r6} == {True}
    assert matrix["external"] == [{"gate": "G2b_bench", "status": "EXTERNAL"}]


def test_matrix_missing_fields_are_errors_not_defaults():
    base = {"datasets": ["hash/one/100/tiny"], "phases": ["A"],
            "engines": ["D"], "gates": ["G10"], "reps": 1}
    missing_load = dict(base)
    missing_load.pop("phases")
    bad = {"run_plan": {"rows": {"R9x": missing_load},
                        "external": ["G5"]}}
    assert raises_spec_error(
        lambda: spec.expected_matrix(spec.Spec("plan", "0" * 64, bad)))
    missing_datasets = {"phases": ["A"], "engines": ["D"],
                        "gates": ["G10"], "reps": 1}
    bad = {"run_plan": {"rows": {"R2": missing_datasets},
                        "external": ["G5"]}}
    assert raises_spec_error(
        lambda: spec.expected_matrix(spec.Spec("plan", "0" * 64, bad)))
    windows_no_os = {"datasets": ["hash/one/100/tiny"],
                     "engines": ["D"], "gates": ["G2_windows"], "reps": 1}
    bad = {"run_plan": {"rows": {"W1": windows_no_os},
                        "external": ["G5"]}}
    assert raises_spec_error(
        lambda: spec.expected_matrix(spec.Spec("plan", "0" * 64, bad)))
    linux_no_os = {"datasets": ["hash/one/100/tiny"], "load": "none",
                   "engines": ["D"], "gates": ["G10"], "reps": 1}
    bad = {"run_plan": {"rows": {"R9x": linux_no_os},
                        "external": ["G5"]}}
    assert raises_spec_error(
        lambda: spec.expected_matrix(spec.Spec("plan", "0" * 64, bad)))
    default_os = {"run_plan": {"default_os": "linux",
                               "rows": {"R9x": linux_no_os},
                               "external": ["G5"]}}
    matrix = spec.expected_matrix(spec.Spec("plan", "0" * 64, default_os))
    assert [cell["os"] for cell in matrix["cells"]] == ["linux"]


def test_valkey_reference_loads_come_only_from_row_statement():
    row = {"engines": ["V"], "gates": ["G10"],
           "datasets": ["hash/one/100/tiny"]}
    assert raises_spec_error(
        lambda: spec._row_reference("Rx", row, ["V"]))
    assert spec._row_reference("Rx", {"loads": ["S"]}, ["V"]) == \
        ("valkey", ["S"])
    assert spec._row_reference("Rx", {"load": "none"}, ["V"]) == \
        ("valkey", ["none"])
    assert spec._row_reference("Rx", {"phases": ["A"]}, ["V"]) == \
        ("valkey", ["none"])


def test_real_run_plan_matrix():
    loaded = real_spec()
    # v7 states neither a row `os` (outside W1) nor run_plan.default_os.
    assert raises_spec_error(lambda: spec.expected_matrix(loaded))
    doc = copy.deepcopy(loaded.doc)
    doc["run_plan"]["default_os"] = "linux"
    matrix = spec.expected_matrix(spec.Spec(loaded.path, loaded.sha256, doc))
    cells = matrix["cells"]
    keys = {matrix_key(c) for c in cells}
    assert len(keys) == len(cells)
    assert len([c for c in cells if c["row"] == "R1"]) == 8 * 2 * 6
    assert all(isinstance(c["reps"], int) and c["reps"] > 0 for c in cells)
    assert all(c["build"] in {"default", "thread"} for c in cells)
    assert not any(c["build"] == "valkey" for c in cells)
    assert {e["gate"] for e in matrix["external"]} >= {"G2b_bench", "G13"}
    assert {c["os"] for c in cells} == {"linux", "windows"}
    r5 = [c for c in cells if c["row"] == "R5"]
    assert all(c["valkey_engine"] == "valkey" for c in r5)
    assert all(c["valkey_loads"] == ["S", "M"] for c in r5)
    assert {c["load"] for c in r5} == {"S", "M", "L10", "L25", "L50", "L100"}
    assert all(c["has_valkey_reference"] == (c["load"] in {"S", "M"})
               for c in r5)
    w1 = [c for c in cells if c["row"] == "W1"]
    assert w1 and all(c["status"] == "NOT_IMPLEMENTED" for c in w1)
    assert all("config_key" not in c for c in w1)
    assert all("datasets is missing" in c["reason"] for c in w1)


RECORD_COUNTERS = {
    "snapshot_last_start_us": 1, "snapshot_last_clones_attached": 1,
    "snapshot_last_attach_us": 1, "snapshot_l1_capture_max_bytes": 1,
    "snapshot_l1_stalls": 0, "snapshot_l1_stall_max_us": 0,
    "snapshot_clone_bytes_peak": 1, "snapshot_clone_pin_bytes_peak": 1,
    "snapshot_retired_peak_bytes": 1, "db_large_index_bytes": 1,
    "snapshot_copy_step_max_us": 1, "snapshot_pump_call_max_us": 1,
    "snapshot_clone_done_us": 1, "snapshot_pump_us_at_clone_done": 1,
    "snapshot_pump_calls": 1, "snapshot_pump_ahead_gated": 0,
    "snapshot_pump_wait_calls": 0, "snapshot_hard_expand_kills": 0,
    "snapshot_traversal_us": 1, "snapshot_traversal_done_us": 1,
    "snapshot_hard_expand_kill_fill_pct": 0,
}


def record_spec():
    doc = {
        "shipped_defaults": {
            "snapshot-slice-us": 20, "snapshot-min-duty-pct": 5,
            "snapshot-pump-cap-us": 500, "snapshot-pump-max-us": 1500,
        },
        "common": {
            "reference": {"valkey_io_threads": 1, "valkey_save": ""},
            "void": {
                "max_per_cell": 2,
                "criteria": {
                    "control_gap": {"gap_ms": 2, "control_sleep_ms": 1},
                    "host_load_sample": {
                        "other_process_cpu_max_pct_of_core": 5},
                    "memavailable": {"min_gb": 5},
                    "power_event": {},
                },
            },
            "memory_sampler": {
                "skew_fail_pct": 5, "skew_error_bound_mib": 16,
                "skew_error_bound_pct_of_s": 1,
            },
        },
        "cells": {"G15": {
            "loads": {
                "L10": {"long_cmd": "HSCAN", "T_ms": 10},
                "L25": {"long_cmd": "HSCAN", "T_ms": 25},
                "L50": {"long_cmd": "HSCAN", "T_ms": 50},
                "L100": {"long_cmd": "HSCAN", "T_ms": 100},
            },
            "T_band_lo": 0.9, "T_band_hi": 1.25, "busy_share_min": 0.8,
        }},
    }
    return spec.Spec("records-fixture", "0" * 64, doc)


def run_ctx():
    return {
        "spec_sha256": "a" * 64, "mechanics_sha256": mechanics.sha256(),
        "gate_mode": True, "driver_start_ns": 0, "driver_end_ns": 10 ** 9,
        "manifest_rdb_sha256": "c" * 64,
    }


def sample_node(schema):
    if isinstance(schema, records.ENUM):
        return sorted(schema.values)[0]
    if isinstance(schema, tuple):
        kind, inner = schema
        if kind == "nullable":
            return None
        if kind == "nonnull":
            return sample_node(inner)
        if kind == "signed_int":
            return 1
        if kind == "signed_num":
            return 1.0
        return [sample_node(inner)] if isinstance(inner, dict) else []
    if isinstance(schema, dict):
        return {name.lstrip("?"): sample_node(sub) for name, sub in
                schema.items() if not name.startswith("?")}
    if schema == records.STR:
        return "x"
    if schema == records.INT:
        return 1
    if schema == records.NUM:
        return 1.0
    if schema == records.BOOL:
        return True
    return {}


def segment(start, end, count=1):
    duration_s = (end - start) / 1e9
    throughput = count / duration_s if duration_s > 0 else 0.0
    return {"start_ns": start, "end_ns": end, "count": count,
            "throughput_ops_s": throughput, "p50_ms": 1.0, "p99_ms": 1.0,
            "max_ms": 1.0, "over_threshold_count": 0}


SEND_NS = 100_000_000
FIRST0_NS = 200_000_000
DRAIN_END_NS = 300_000_000
BRACKET_END_NS = 400_000_000
ENGINE_STOP_NS = 450_000_000


def record_fixture():
    rec = sample_node(records.REP_SCHEMA_DOC)
    ctx, sp = run_ctx(), record_spec()
    rec["id"].update(schema=records.REP_SCHEMA, run_id="run-1", row="R1",
                     config_key="hash/one/100/tiny", load="none",
                     engine="ferrokv-default", os="linux",
                     host_class="pc-wsl", purpose="gate")
    rec["id"]["config"] = {"type": "hash", "layout": "one",
                           "size_mib": 100, "shape": "tiny"}
    engine_config = dict(sp.resolve("shipped_defaults"))
    engine_config.update({"save": "", "appendonly": "no", "io-threads": 1,
                          "dir": ".", "dbfilename": "dump.rdb",
                          "enable-debug-command": "local"})
    rec["prov"].update(spec_sha256=ctx["spec_sha256"],
                       mechanics_sha256=ctx["mechanics_sha256"],
                       gate_mode=True, hooks_present=False,
                       engine_config=engine_config)
    rec["prov"]["engine_bin"]["bincheck"] = {"jemalloc": True, "symbols": []}
    rec["prov"]["dataset"].update(
        manifest_sha256="d" * 64, rdb_cache_sha256="c" * 64,
        copy_sha256="c" * 64, input_sha256_after="c" * 64,
        S_bytes=100 * 1024 * 1024, K=1, N=1, k_hi=1)
    rec["host"].update(
        boot_id_start="boot", boot_id_end="boot", r9_record_id="r9",
        idle_other_pct_of_core=0.1, idle_irq_pct_of_core=0.0,
        idle_softirq_pct_of_core=0.0, idle_kthread_pct_of_core=0.0,
        idle_steal_pct_of_core=0.0)
    phase = rec["phases"][0]
    phase.update(name="A", clone_done_seen_ns=1)
    phase["bgsave"] = {"send_ns": SEND_NS, "reply_ns": SEND_NS,
                       "reply": "Background saving started", "rtt_ms": 0.0}
    phase["rdb_saves_before"], phase["rdb_saves_after"] = 0, 1
    phase["save"] = {"poll_ms": 10.0, "polls": 1, "first1_ns": None,
                     "last1_ns": None, "first0_ns": FIRST0_NS,
                     "end_uncertainty_ns": FIRST0_NS - SEND_NS,
                     "status_at_end": "ok"}
    phase["drain_end_ns"], phase["drain_end_reason"] = DRAIN_END_NS, "drained"
    phase["dump"] = {
        "path": "dump.A.rdb", "absent_before": True, "bytes": 100,
        "sha256": "c" * 64, "inode": 2, "input_inode": 1,
        "check_rdb": {"rc": 0, "tail": ""},
        "valkey_load": {"rc": 0, "dbsize": 1, "digest": None, "log_tail": ""},
        "expected_dbsize": 1,
    }
    phase["info_pre"] = {"path": "info.pre", "sha256": "e" * 64,
                         "fields": {}}
    phase["info_post"] = {"path": "info.post", "sha256": "e" * 64,
                          "fields": dict(RECORD_COUNTERS)}
    phase["segments"] = {"nosave": segment(0, SEND_NS),
                         "save": segment(SEND_NS, FIRST0_NS),
                         "drain": segment(FIRST0_NS, DRAIN_END_NS, count=0)}
    phase["first_write"] = {
        "probe": {"cmd": "HSET", "key": "k", "send_ns": SEND_NS,
                  "reply_ns": SEND_NS, "reply": ":0", "latency_ms": 0.1},
        "per_key": [{"key_index": 0, "src": "probe", "send_ns": SEND_NS,
                     "latency_ms": 0.1}],
        "first_write_ms": 0.1,
    }
    rec["t"] = {"engine_spawn": 0, "engine_ready": 1, "load_verified": 1,
                "input_renamed": 1, "sampler_ready": 1, "control_ready": 1,
                "bracket_ready": 0, "bracket_end": BRACKET_END_NS,
                "engine_stop": ENGINE_STOP_NS,
                "engine_exit": ENGINE_STOP_NS}
    rec["memory"].update(grid_ms=100.0, csv_path="m.csv",
                         csv_sha256="f" * 64, sampler_rc=0,
                         phases={"A": sample_node(records.MEMWIN)})
    rec["void"]["memavailable"] = {"bytes": 6 * 1024 ** 3,
                                   "min_bytes": 5 * 1024 ** 3, "ok": True}
    rec["void"]["bracket"] = {
        "result_path": "bracket.json", "sha256": "f" * 64,
        "start_ns": 1, "ready_ns": 1, "end_ns": 1, "bracket_s": 1.0,
        "outcome": "pass", "other_pct_of_core": 1.0,
        "unseen_bound_pct_of_core": 0.0, "inconclusive": False,
        "U": {}, "H": {}, "kthread_pct_of_core": 0.0,
        "irq_pct_of_core": 0.0, "softirq_pct_of_core": 0.0,
        "steal_pct_of_core": 0.0,
    }
    rec["void"]["control"] = {"csv_path": "c.csv", "sha256": "f" * 64,
                              "rc": 0, "gaps_in_rep_window": [],
                              "max_gap_ms": 0.0}
    rec["void"]["rep_window"] = {"start_ns": 0, "end_ns": DRAIN_END_NS}
    rec["exit"] = {"expected": True, "returncode": 0, "stderr_tail": "",
                   "oom_kill_delta": 0}
    return rec


def valid_loadgen():
    loadgen = sample_node(records.LOADGEN)
    loadgen.update({"rc": 0, "stop_reason": "stop_file",
                    "transport_errors": 0, "requests": 1,
                    "stop_ns": DRAIN_END_NS})
    return loadgen


def stored(rec, sp=None, ctx=None):
    sp = sp if sp is not None else record_spec()
    ctx = ctx if ctx is not None else run_ctx()
    out = copy.deepcopy(rec)
    out["class"] = records.classify_rep(out, sp, mechanics, ctx)
    return out


def valkey_memwin():
    window = sample_node(records.MEMWIN)
    window["skewed_or_missed_pct"] = 0.0
    window["skew_error_bound_bytes"] = 1
    window["valkey_sampling_miss_bound_bytes"] = 1
    return window


def valkey_fixture():
    rec = record_fixture()
    rec["id"].update(engine="valkey", row="R1", load="none")
    rec["prov"]["engine_config"] = {"io-threads": 1, "save": ""}
    rec["phases"][0]["fork_usec"] = 1000
    rec["phases"][0].pop("clone_done_seen_ns", None)
    rec["memory"]["phases"] = {"A": valkey_memwin()}
    return rec


def load_fixture(row, phase, load, engine="ferrokv-thread"):
    rec = record_fixture()
    rec["id"].update(row=row, load=load, engine=engine,
                     config_key="hash/one/1024/tiny")
    rec["phases"][0].update(name=phase)
    if load != "none":
        rec["phases"][0]["loadgen"] = valid_loadgen()
    if engine == "valkey":
        rec["prov"]["engine_config"] = {"io-threads": 1, "save": ""}
        rec["phases"][0]["fork_usec"] = 1000
        rec["phases"][0].pop("clone_done_seen_ns", None)
        rec["memory"]["phases"] = {phase: valkey_memwin()}
    else:
        rec["memory"]["phases"] = {phase: sample_node(records.MEMWIN)}
    return rec


def l8_fixture():
    rec = load_fixture("R7", "L8", "none")
    rec["phases"][0].pop("loadgen", None)
    return rec


def shift_instants(node, base):
    if isinstance(node, dict):
        for key, value in node.items():
            if isinstance(value, (dict, list)):
                shift_instants(value, base)
            elif (type(value) is int and str(key).endswith("_ns")
                  and key != "end_uncertainty_ns"):
                node[key] = value + base
    elif isinstance(node, list):
        for item in node:
            shift_instants(item, base)


def test_t_timeline_instants_are_in_the_clock_domain():
    for key in ("engine_spawn", "load_verified", "bracket_end",
                "engine_exit"):
        rec = record_fixture()
        rec["t"][key] = 1_700_000_000_000_000_000
        ok, _missing, invalid = records.validate_rep(
            rec, record_spec(), mechanics, run_ctx())
        assert not ok, key
        assert any(f"t.{key}" in reason for reason in invalid), (key, invalid)


def test_end_uncertainty_is_a_duration_not_an_instant():
    base = 10 ** 15
    rec = record_fixture()
    shift_instants(rec, base)
    for key in rec["t"]:
        rec["t"][key] += base
    ctx = run_ctx()
    ctx["driver_start_ns"] = base
    ctx["driver_end_ns"] = base + 10 ** 9
    ok, missing, invalid = records.validate_rep(
        rec, record_spec(), mechanics, ctx)
    assert ok, (missing, invalid)

    rec = record_fixture()
    rec["phases"][0]["save"]["end_uncertainty_ns"] = -5
    ok, _missing, invalid = records.validate_rep(
        rec, record_spec(), mechanics, run_ctx())
    assert not ok
    assert any("end_uncertainty_ns" in reason and "negative" in reason
               for reason in invalid), invalid


def test_enum_and_affinity_wrong_types_are_errors_not_crashes():
    rec = record_fixture()
    rec["id"]["engine"] = ["valkey"]
    classified = records.classify_rep(
        rec, record_spec(), mechanics, run_ctx())
    assert classified["outcome"] == "ERROR"
    assert any("id.engine" in reason for reason in classified["reasons"])

    rec = record_fixture()
    rec["host"]["affinity"]["engine"]["observed_per_tid"] = {"7": 5}
    classified = records.classify_rep(
        rec, record_spec(), mechanics, run_ctx())
    assert classified["outcome"] == "ERROR"
    assert any("observed_per_tid" in reason
               for reason in classified["reasons"]), classified


def test_nan_and_inf_are_rejected_for_numeric_fields():
    rec = record_fixture()
    rec["phases"][0]["segments"]["save"]["max_ms"] = float("nan")
    ok, _missing, invalid = records.validate_rep(
        rec, record_spec(), mechanics, run_ctx())
    assert not ok
    assert any("max_ms" in reason for reason in invalid), invalid

    rec = record_fixture()
    rec["phases"][0]["bgsave"]["rtt_ms"] = float("inf")
    ok, _missing, invalid = records.validate_rep(
        rec, record_spec(), mechanics, run_ctx())
    assert not ok
    assert any("rtt_ms" in reason for reason in invalid), invalid


def test_negative_durations_are_rejected():
    for setter in (
            lambda r: r["phases"][0]["bgsave"].__setitem__("rtt_ms", -1.0),
            lambda r: r["phases"][0]["first_write"]["probe"].__setitem__(
                "latency_ms", -1.0),
            lambda r: r["phases"][0]["save"].__setitem__(
                "end_uncertainty_ns", -5)):
        rec = record_fixture()
        setter(rec)
        ok, _missing, invalid = records.validate_rep(
            rec, record_spec(), mechanics, run_ctx())
        assert not ok, invalid
        assert any("non-negative" in reason or "negative" in reason
                   for reason in invalid), invalid


def test_signed_deviation_pct_is_allowed():
    rec = record_fixture()
    rec["prov"]["dataset"]["deviation_pct"] = -0.5
    ok, missing, invalid = records.validate_rep(
        rec, record_spec(), mechanics, run_ctx())
    assert ok, (missing, invalid)


def test_conditional_required_section_1_2_c_fields():
    rec = record_fixture()
    rec["id"]["load"] = "S"
    rec["phases"][0].pop("loadgen", None)
    ok, missing, _invalid = records.validate_rep(
        rec, record_spec(), mechanics, run_ctx())
    assert not ok
    assert any(name.endswith("phases[A].loadgen") for name in missing), missing

    rec = record_fixture()
    rec["id"]["load"] = "S"
    rec["phases"][0]["loadgen"] = valid_loadgen()
    rec["phases"][0].pop("segments")
    ok, missing, _invalid = records.validate_rep(
        rec, record_spec(), mechanics, run_ctx())
    assert not ok
    assert any("phases[A].segments" in name for name in missing), missing

    rec = record_fixture()
    rec["phases"][0].pop("first_write")
    ok, missing, _invalid = records.validate_rep(
        rec, record_spec(), mechanics, run_ctx())
    assert not ok
    assert any("phases[A].first_write" in name for name in missing), missing

    rec = record_fixture()
    rec["phases"][0]["name"] = "B"
    ok, missing, _invalid = records.validate_rep(
        rec, record_spec(), mechanics, run_ctx())
    assert not ok
    assert any("phases[B].late_requests" in name for name in missing), missing

    valkey = record_fixture()
    valkey["id"]["engine"] = "valkey"
    valkey["prov"]["engine_config"] = {"io-threads": 1, "save": ""}
    valkey["phases"][0]["fork_usec"] = 1000
    ok, missing, _invalid = records.validate_rep(
        valkey, record_spec(), mechanics, run_ctx())
    assert not ok
    assert any("valkey_sampling_miss_bound_bytes" in name
               for name in missing), missing


def test_class_field_is_required_and_validated():
    rec = record_fixture()
    ok, missing, _invalid = records.validate_stored_rep(
        rec, record_spec(), mechanics, run_ctx())
    assert not ok
    assert "class" in missing

    rec["class"] = records.classify_rep(
        rec, record_spec(), mechanics, run_ctx())
    assert records.validate_stored_rep(
        rec, record_spec(), mechanics, run_ctx())[0]

    rec["class"]["outcome"] = "WRITER_BOUND"
    ok, _missing, invalid = records.validate_stored_rep(
        rec, record_spec(), mechanics, run_ctx())
    assert not ok
    assert any("class.outcome" in reason for reason in invalid), invalid

    rec["class"] = "VALID"
    assert not records.validate_stored_rep(
        rec, record_spec(), mechanics, run_ctx())[0]


def test_optional_present_null_is_not_missing():
    cases = [
        lambda r: r["phases"][0].__setitem__("fork_usec", None),
        lambda r: r["id"].__setitem__("retest_id", None),
        lambda r: r["phases"][0].__setitem__("late_requests", None),
        lambda r: r["phases"][0].__setitem__("digest_pre", None),
    ]
    for setter in cases:
        rec = record_fixture()
        setter(rec)
        ok, missing, invalid = records.validate_rep(
            rec, record_spec(), mechanics, run_ctx())
        assert ok, (missing, invalid)


def test_l_load_calibration_absent_is_an_error():
    rec = record_fixture()
    rec["id"]["load"] = "L10"
    rec["phases"][0]["name"] = "L10"
    rec["memory"]["phases"] = {"L10": sample_node(records.MEMWIN)}
    rec["phases"][0]["loadgen"] = valid_loadgen()
    rec["phases"][0]["cmdstats_pre"] = {"HSCAN": {"calls": 1, "usec": 1}}
    rec["phases"][0]["cmdstats_at_clone_done"] = {
        "HSCAN": {"calls": 1, "usec": 1}}
    ok, missing, _invalid = records.validate_rep(
        rec, record_spec(), mechanics, run_ctx())
    assert not ok
    assert any("phases[L10].t_ms" in name for name in missing), missing
    assert any("phases[L10].busy_share" in name for name in missing), missing

    rec["phases"][0]["t_ms"] = 10
    rec["phases"][0]["busy_share"] = 0.9
    ok, missing, invalid = records.validate_rep(
        rec, record_spec(), mechanics, run_ctx())
    assert ok, (missing, invalid)


def test_engine_died_before_engine_stop():
    rec = record_fixture()
    rec["t"]["engine_exit"] = 0
    rec["t"]["engine_stop"] = 1
    classified = records.classify_rep(
        rec, record_spec(), mechanics, run_ctx())
    assert classified["outcome"] == "ENGINE_DIED", classified


def test_gate_mode_overrides_must_be_empty():
    rec = record_fixture()
    rec["prov"]["overrides"] = {"reps": 99}
    ok, _missing, invalid = records.validate_rep(
        rec, record_spec(), mechanics, run_ctx())
    assert not ok
    assert any("overrides" in reason for reason in invalid), invalid


def test_ferrokv_config_requires_provenance_keys():
    for key in ("save", "appendonly", "io-threads", "dir", "dbfilename",
                "enable-debug-command"):
        rec = record_fixture()
        del rec["prov"]["engine_config"][key]
        ok, missing, _invalid = records.validate_rep(
            rec, record_spec(), mechanics, run_ctx())
        assert not ok, key
        assert any(f"prov.engine_config.{key}" in name
                   for name in missing), (key, missing)


def test_section_1_3_report_only_counters_and_drain():
    sp, ctx = record_spec(), run_ctx()
    rec = record_fixture()
    del rec["phases"][0]["info_post"]["fields"]["snapshot_last_start_us"]
    assert records.validate_gate(stored(rec, sp, ctx), "G1", sp,
                                 mechanics, ctx)[0]

    rec = record_fixture()
    for key in ("snapshot_l1_capture_max_bytes", "snapshot_l1_stalls",
                "snapshot_l1_stall_max_us"):
        del rec["phases"][0]["info_post"]["fields"][key]
    assert records.validate_gate(stored(rec, sp, ctx), "G2", sp,
                                 mechanics, ctx)[0]

    rec = record_fixture()
    rec["phases"][0]["loadgen"] = valid_loadgen()
    rec["phases"][0]["loadgen"]["stop_ns"] = 0
    rec["phases"][0].pop("segments")
    _ok, _missing, invalid = records.validate_rep(
        rec, record_spec(), mechanics, run_ctx())
    assert any("drain_end > loadgen.stop_ns" in reason
               for reason in invalid), invalid


def test_rep_fixture_passes_layer1():
    rec = record_fixture()
    ok, missing, invalid = records.validate_rep(
        rec, record_spec(), mechanics, run_ctx())
    assert ok, (missing, invalid)
    classified = records.classify_rep(rec, record_spec(), mechanics, run_ctx())
    assert classified["outcome"] == "VALID", classified


def test_vref_schema_and_formed_count():
    rec = {
        "schema": "adr10.vref/v1", "rep_ids": ["r1", "r2"],
        "fork_ms_median": 1.0, "fork_ms_min": 1.0,
        "max_ms_median": 1.0, "over_thr_count_median": 1.0,
        "pair_peak_bytes": 1, "sampling_miss_bound_bytes": 1,
        "g3_ratios": {}, "digest_write_free": None,
        "voids": 0, "invalids": 0, "state": "FORMED",
    }
    assert records.validate_vref(rec, reps=2)[0]
    assert not records.validate_vref(rec, reps=1)[0]
    missing = copy.deepcopy(rec)
    del missing["max_ms_median"]
    ok, absent, _invalid = records.validate_vref(missing)
    assert not ok and "max_ms_median" in absent


def test_p2a_none_is_missing():
    rec = record_fixture()
    rec["phases"][0]["bgsave"]["rtt_ms"] = None
    ok, missing, _invalid = records.validate_rep(
        rec, record_spec(), mechanics, run_ctx())
    assert not ok
    assert any("bgsave.rtt_ms" in name for name in missing), missing
    classified = records.classify_rep(rec, record_spec(), mechanics, run_ctx())
    assert classified["outcome"] == "ERROR"
    assert any("bgsave.rtt_ms" in name
               for name in classified["missing_fields"])


def test_p11_epoch_instant_is_rejected():
    rec = record_fixture()
    rec["phases"][0]["bgsave"]["send_ns"] = 1_700_000_000_000_000_000
    ok, _missing, invalid = records.validate_rep(
        rec, record_spec(), mechanics, run_ctx())
    assert not ok
    assert any("bgsave.send_ns" in reason for reason in invalid), invalid


def test_p12_every_bracket_outcome_is_mapped():
    sp = record_spec()
    bracket = record_fixture()["void"]["bracket"]
    cases = [
        ("void", "VOID", "host_load_sample", False),
        ("invalid_rerun", "INVALID", "inconclusive", False),
        ("host_unfit", "INVALID", "host_unfit", False),
        ("refused", "ERROR", "bracket_refused", False),
        ("conclusive_by_bound", "VALID", None, True),
        ("inconclusive", "VOID", "host_load_sample", False),
        ("inconclusive", "VALID", None, True),
        ("inconclusive", "INVALID", "inconclusive", False),
    ]
    settings = [(6.0, 1.0), (1.0, 1.0), (3.0, 3.0)]
    index = 0
    for outcome, kind, reason, by_bound in cases:
        case = copy.deepcopy(bracket)
        case["outcome"] = outcome
        if outcome == "inconclusive":
            measured, bound = settings[index]
            index += 1
            case["other_pct_of_core"] = measured
            case["unseen_bound_pct_of_core"] = bound
        got = records.classify_bracket(case, sp)
        assert got == (kind, reason, by_bound), (outcome, got)


def test_missing_counter_errors_only_dependent_gates():
    sp, ctx = record_spec(), run_ctx()
    rec = record_fixture()
    del rec["phases"][0]["info_post"]["fields"]["snapshot_clone_bytes_peak"]
    g4 = records.validate_gate(stored(rec, sp, ctx), "G4", sp, mechanics, ctx)
    g1 = records.validate_gate(stored(rec, sp, ctx), "G1", sp, mechanics, ctx)
    assert not g4[0] and any("snapshot_clone_bytes_peak" in name
                             for name in g4[1]), g4
    assert g1[0], g1
    del rec["phases"][0]["info_post"]["fields"]["snapshot_copy_step_max_us"]
    g10 = records.validate_gate(stored(rec, sp, ctx), "G10", sp, mechanics, ctx)
    assert not g10[0] and any("snapshot_copy_step_max_us" in name
                              for name in g10[1]), g10
    assert records.validate_gate(stored(rec, sp, ctx), "G1", sp,
                                 mechanics, ctx)[0]


def get_node(node, path):
    for key in path:
        node = node[key]
    return node


def set_node(node, path, value):
    parent = get_node(node, path[:-1])
    parent[path[-1]] = value


def node_paths(node, path=()):
    """Every node, interior and leaf; the root is the empty path."""
    yield path
    if isinstance(node, dict):
        for key, child in node.items():
            yield from node_paths(child, path + (key,))
    elif isinstance(node, list):
        for index, child in enumerate(node):
            yield from node_paths(child, path + (index,))


def same_value(left, right):
    if type(left) is not type(right):
        return False
    if isinstance(left, float) and math.isnan(left) and math.isnan(right):
        return True
    return left == right


def iter_mutations(fixture, replacements):
    for path in list(node_paths(fixture)):
        for replacement in replacements:
            if path and same_value(get_node(fixture, path), replacement):
                continue
            yield path, replacement, False
    for path in list(node_paths(fixture)):
        node = get_node(fixture, path)
        if isinstance(node, dict):
            for key in list(node):
                yield path + (key,), None, True


def apply_mutation(fixture, path, replacement, delete):
    if delete:
        mutated = copy.deepcopy(fixture)
        parent = get_node(mutated, path[:-1])
        del parent[path[-1]]
        return mutated
    value = copy.deepcopy(replacement)
    if not path:
        return value
    mutated = copy.deepcopy(fixture)
    set_node(mutated, path, value)
    return mutated


# The valid-mutation allow-list.  `classify_rep` is allowed to say VALID only
# for these leaf names: free-form provenance/report/optional fields, and
# measured values whose §1.2 identities (rtt, uncertainty, throughput,
# first-write, windows, skew bounds) are re-derived or checked elsewhere.
FREE_FORM_LEAVES = {
    "rep_id", "run_id", "config_key", "machine_id_sha256", "rig_git_sha",
    "run_plan_sha256", "loadgen_sha256", "manifest_path", "manifest_sha256",
    "rdb_cache_sha256", "size_flag", "path", "sha256", "csv_path",
    "csv_sha256", "records_path", "records_sha256", "summary_sha256",
    "result_path", "tail", "log_tail", "stderr_tail", "argv",
    "engine_argv", "error_samples", "symbols", "rep_dir", "rep_dir_fstype",
    "rep_dir_dev", "save", "appendonly", "dir", "dbfilename", "io-threads",
    "enable-debug-command", "overrides", "fields", "U", "H", "mode",
    "status_at_end", "inconclusive", "rig_dirty", "retest_id",
    "late_requests", "send_lag", "due_lag", "first1_ns", "last1_ns",
    "digest", "valkey_sampling_miss_bound_bytes", "t_ms", "busy_share",
    "fork_usec", "clone_done_seen_ns", "first_write", "segments",
    "snapshot_last_start_us", "snapshot_l1_capture_max_bytes",
    "snapshot_l1_stalls", "snapshot_l1_stall_max_us", "expected_dbsize",
    "layout", "r9_record_id", "cmd", "key", "reply",
}
MEASUREMENT_LEAVES = {
    "start_ns", "end_ns", "count", "throughput_ops_s", "p50_ms", "p99_ms",
    "max_ms", "over_threshold_count", "poll_ms", "polls", "ticks", "skewed",
    "missed", "skewed_or_missed_pct", "span_p50_ms", "span_p99_ms",
    "span_max_ms", "skew_error_bound_bytes", "rss_baseline_bytes",
    "rss_peak_bytes", "pair_peak_bytes", "nosave_first_rss_bytes",
    "nosave_last_rss_bytes", "nosave_drift_bytes", "pd_decrease_ticks",
    "children_seen", "clients", "pipeline", "rate", "read_pct", "seed",
    "requests", "reply_errors", "bytes", "min_bytes", "bracket_s",
    "other_pct_of_core", "unseen_bound_pct_of_core", "kthread_pct_of_core",
    "irq_pct_of_core", "softirq_pct_of_core", "steal_pct_of_core", "gap_ms",
    "max_gap_ms", "grid_ms", "key_index", "latency_ms", "clk_tck",
    "server_pid_info", "group_index", "position", "attempt_no", "retry_no",
    "size_mib", "K", "N", "k_hi", "rdb_bytes", "S_bytes", "deviation_pct",
    "oom_kill_delta", "returncode", "memavailable_bytes_start",
    "idle_other_pct_of_core", "idle_irq_pct_of_core",
    "idle_softirq_pct_of_core", "idle_kthread_pct_of_core",
    "idle_steal_pct_of_core", "start_file_ns", "measure_start_ns",
    "engine_spawn", "control_ready", "sampler_ready", "engine_stop",
    "send_ns", "reply_ns", "ready_ns", "inode", "input_inode", "rc",
    "dbsize",
    "snapshot_hard_expand_kill_fill_pct", "snapshot_clone_bytes_peak",
    "snapshot_clone_pin_bytes_peak", "snapshot_retired_peak_bytes",
    "db_large_index_bytes", "snapshot_copy_step_max_us",
    "snapshot_pump_call_max_us", "snapshot_clone_done_us",
    "snapshot_pump_us_at_clone_done", "snapshot_pump_calls",
    "snapshot_pump_ahead_gated", "snapshot_pump_wait_calls",
    "snapshot_hard_expand_kills", "snapshot_traversal_us",
    "snapshot_traversal_done_us", "snapshot_last_clones_attached",
    "snapshot_last_attach_us",
}


def mutation_is_free_form(path):
    return bool(path) and (path[-1] in FREE_FORM_LEAVES
                           or path[-1] in MEASUREMENT_LEAVES)


def write_free_fixture():
    rec = record_fixture()
    rec["id"]["purpose"] = "write_free"
    rec["phases"][0]["digest_pre"] = "a" * 40
    rec["phases"][0]["digest_dump"] = "a" * 40
    rec["phases"][0]["dump"]["valkey_load"]["digest"] = "a" * 40
    return rec


def test_write_free_digests_are_required_non_null():
    sp, ctx = record_spec(), run_ctx()
    good = write_free_fixture()
    ok, missing, invalid = records.validate_rep(good, sp, mechanics, ctx)
    assert ok, (missing, invalid)
    assert records.validate_gate(stored(good, sp, ctx), "G12", sp,
                                 mechanics, ctx)[0]

    for key in ("digest_pre", "digest_dump"):
        rec = write_free_fixture()
        rec["phases"][0][key] = None
        ok, missing, _invalid = records.validate_rep(rec, sp, mechanics, ctx)
        assert not ok, key
        assert any(key in name for name in missing), (key, missing)
        gate = records.validate_gate(stored(rec, sp, ctx), "G12", sp,
                                     mechanics, ctx)
        assert not gate[0] and any(key in name for name in gate[1]), \
            (key, gate)

        rec = write_free_fixture()
        rec["phases"][0].pop(key)
        ok, missing, _invalid = records.validate_rep(rec, sp, mechanics, ctx)
        assert not ok, key
        assert any(key in name for name in missing), (key, missing)

    rec = write_free_fixture()
    rec["phases"][0]["dump"]["valkey_load"]["digest"] = None
    gate = records.validate_gate(stored(rec, sp, ctx), "G12", sp,
                                 mechanics, ctx)
    assert not gate[0]
    assert any("valkey_load.digest" in name for name in gate[1]), gate


def test_entry_points_reject_non_dicts():
    sp, ctx = record_spec(), run_ctx()
    for bad in (None, 5, "x", [], float("nan"), True):
        assert not records.validate_rep(bad, sp, mechanics, ctx)[0]
        assert not records.validate_stored_rep(bad, sp, mechanics, ctx)[0]
        assert not records.validate_gate(bad, "G1", sp, mechanics, ctx)[0]
        assert records.classify_rep(bad, sp, mechanics, ctx)["outcome"] == \
            "ERROR"


def test_g15_malformed_counter_is_an_error_not_a_crash():
    sp, ctx = record_spec(), run_ctx()
    rec = load_fixture("R5", "S", "S")
    for bad in ("x", [], {}, None, True, 5.5):
        rec["phases"][0]["info_post"]["fields"][
            "snapshot_hard_expand_kills"] = bad
        ok, missing, invalid = records.validate_rep(rec, sp, mechanics, ctx)
        assert not ok, bad
        assert records.classify_rep(rec, sp, mechanics, ctx)["outcome"] == \
            "ERROR", bad
        assert not records.validate_gate(stored(rec, sp, ctx), "G15", sp,
                                         mechanics, ctx)[0]


def test_validate_gate_requires_a_well_formed_stored_class():
    sp, ctx = record_spec(), run_ctx()
    rec = record_fixture()
    assert not records.validate_gate(rec, "G1", sp, mechanics, ctx)[0]

    rec["class"] = records.classify_rep(rec, sp, mechanics, ctx)
    assert records.validate_gate(rec, "G1", sp, mechanics, ctx)[0]

    rec["class"] = "VALID"
    assert not records.validate_gate(rec, "G1", sp, mechanics, ctx)[0]

    good = record_fixture()
    good["class"] = records.classify_rep(good, sp, mechanics, ctx)
    good["class"]["outcome"] = "ERROR"
    ok, _missing, invalid = records.validate_stored_rep(
        good, sp, mechanics, ctx)
    assert not ok
    assert any("stored_verdict_mismatch" in reason for reason in invalid), \
        invalid


def test_validate_gate_id_and_phases_are_guarded_by_layering():
    sp, ctx = record_spec(), run_ctx()
    for mutate in (
            lambda r: r["id"].pop("engine"),
            lambda r: r["id"].__setitem__("engine", 5),
            lambda r: r["id"].pop("load"),
            lambda r: r.__setitem__("phases", None),
            lambda r: r.__setitem__("phases", []),
            lambda r: r["phases"][0].pop("name"),
            lambda r: r["phases"][0].__setitem__("name", 5)):
        rec = record_fixture()
        mutate(rec)
        for gate in ("G1", "G1b", "G2", "G3", "G4", "G10", "G12",
                     "G15", "G15mixed", "L8"):
            result = records.validate_gate(stored(rec, sp, ctx), gate, sp,
                                           mechanics, ctx)
            assert isinstance(result, tuple) and len(result) == 3


def test_engine_config_extra_key_is_an_error():
    sp, ctx = record_spec(), run_ctx()
    rec = record_fixture()
    rec["prov"]["engine_config"]["appendfsync"] = "always"
    ok, _missing, invalid = records.validate_rep(rec, sp, mechanics, ctx)
    assert not ok
    assert any("appendfsync" in reason for reason in invalid), invalid

    rec = record_fixture()
    rec["prov"]["engine_config"]["snapshot-pump-max-us"] = 1500
    ok, missing, invalid = records.validate_rep(rec, sp, mechanics, ctx)
    assert ok, (missing, invalid)

    negproof_ctx = run_ctx()
    negproof_ctx["expected_config"] = {"snapshot-min-duty-pct": 5}
    rec = record_fixture()
    rec["id"]["purpose"] = "negproof_mutant"
    ok, missing, invalid = records.validate_rep(
        rec, sp, mechanics, negproof_ctx)
    assert ok, (missing, invalid)
    rec["prov"]["engine_config"]["appendfsync"] = "always"
    ok, _missing, invalid = records.validate_rep(
        rec, sp, mechanics, negproof_ctx)
    assert not ok
    assert any("appendfsync" in reason for reason in invalid), invalid


def test_rep_window_and_memory_window_must_be_ordered():
    sp, ctx = record_spec(), run_ctx()
    rec = record_fixture()
    rec["void"]["rep_window"] = {"start_ns": 10, "end_ns": 5}
    ok, _missing, invalid = records.validate_rep(rec, sp, mechanics, ctx)
    assert not ok
    assert any("rep_window" in reason for reason in invalid), invalid

    rec = record_fixture()
    rec["memory"]["phases"]["A"]["window"] = {"start_ns": 10, "end_ns": 5}
    ok, _missing, invalid = records.validate_rep(rec, sp, mechanics, ctx)
    assert not ok
    assert any("window" in reason for reason in invalid), invalid


def test_section_1_2_quantities_are_rederived():
    sp, ctx = record_spec(), run_ctx()
    cases = [
        ("rtt", lambda r: r["phases"][0]["bgsave"].__setitem__(
            "rtt_ms", 5.0)),
        ("end_uncertainty", lambda r: r["phases"][0]["save"].__setitem__(
            "end_uncertainty_ns", 5)),
        ("throughput", lambda r: r["phases"][0]["segments"]["save"].__setitem__(
            "throughput_ops_s", 5.0)),
        ("first_write", lambda r: r["phases"][0]["first_write"].__setitem__(
            "first_write_ms", 5.0)),
    ]
    for name, mutate in cases:
        rec = record_fixture()
        mutate(rec)
        ok, _missing, invalid = records.validate_rep(rec, sp, mechanics, ctx)
        assert not ok, name
        assert any(token in reason
                   for reason in invalid
                   for token in (name, "throughput_ops_s",
                                 "first_write_ms", "rtt_ms",
                                 "end_uncertainty")), (name, invalid)


def test_negative_integers_are_rejected():
    sp, ctx = record_spec(), run_ctx()
    rec = record_fixture()
    rec["memory"]["phases"]["A"]["ticks"] = -1
    ok, _missing, invalid = records.validate_rep(rec, sp, mechanics, ctx)
    assert not ok
    assert any("ticks" in reason and "non-negative" in reason
               for reason in invalid), invalid


def test_digests_are_40_lower_hex_and_equal():
    sp, ctx = record_spec(), run_ctx()
    for bad in ("", "x", "z" * 40, "a" * 64, "A" * 40):
        rec = write_free_fixture()
        rec["phases"][0]["digest_pre"] = bad
        ok, missing, invalid = records.validate_rep(rec, sp, mechanics, ctx)
        assert not ok, bad
        assert any("digest_pre" in reason for reason in invalid), (bad, invalid)

    rec = write_free_fixture()
    rec["phases"][0]["digest_dump"] = "b" * 40
    rec["phases"][0]["dump"]["valkey_load"]["digest"] = "b" * 40
    assert records.validate_rep(rec, sp, mechanics, ctx)[0]
    gate = records.validate_gate(stored(rec, sp, ctx), "G12", sp,
                                 mechanics, ctx)
    assert not gate[0]
    assert any("digest_pre != digest_dump" in reason
               for reason in gate[2]), gate


def test_memory_phase_values_must_be_dicts():
    sp, ctx = record_spec(), run_ctx()
    for bad in (None, 5, "x", [], True):
        rec = record_fixture()
        rec["memory"]["phases"]["A"] = bad
        ok, _missing, invalid = records.validate_rep(rec, sp, mechanics, ctx)
        assert not ok, bad
        assert any("memory.phases.A" in reason for reason in invalid), invalid
        classified = records.classify_rep(rec, sp, mechanics, ctx)
        assert classified["outcome"] == "ERROR", (bad, classified)
        for gate in ("G1", "G3", "G12"):
            result = records.validate_gate(stored(rec, sp, ctx), gate, sp,
                                           mechanics, ctx)
            assert isinstance(result, tuple) and len(result) == 3

    rec = record_fixture()
    rec["id"]["engine"] = "valkey"
    rec["prov"]["engine_config"] = {"io-threads": 1, "save": ""}
    rec["phases"][0]["fork_usec"] = 1000
    rec["memory"]["phases"]["A"] = None
    ok, _missing, invalid = records.validate_rep(rec, sp, mechanics, ctx)
    assert not ok
    assert any("memory.phases.A" in reason for reason in invalid), invalid
    assert records.classify_rep(rec, sp, mechanics, ctx)["outcome"] == "ERROR"


def test_gate_segments_none_is_missing_not_a_crash():
    sp, ctx = record_spec(), run_ctx()
    rec = record_fixture()
    rec["phases"][0]["segments"] = None
    assert records.validate_rep(rec, sp, mechanics, ctx)[0]
    for gate in ("G2", "G3"):
        result = records.validate_gate(stored(rec, sp, ctx), gate, sp,
                                       mechanics, ctx)
        assert not result[0], gate
        assert any("segments" in name for name in result[1]), (gate, result)


def test_memory_phases_need_one_window_per_phase():
    sp, ctx = record_spec(), run_ctx()
    rec = record_fixture()
    assert records.validate_rep(rec, sp, mechanics, ctx)[0]

    rec = record_fixture()
    rec["memory"]["phases"] = {}
    ok, missing, _invalid = records.validate_rep(rec, sp, mechanics, ctx)
    assert not ok
    assert any("memory.phases.A" in name for name in missing), missing
    assert records.classify_rep(rec, sp, mechanics, ctx)["outcome"] == "ERROR"

    rec = record_fixture()
    rec["memory"]["phases"]["B"] = sample_node(records.MEMWIN)
    ok, _missing, invalid = records.validate_rep(rec, sp, mechanics, ctx)
    assert not ok
    assert any("no such phase" in reason for reason in invalid), invalid

    valkey = record_fixture()
    valkey["id"]["engine"] = "valkey"
    valkey["prov"]["engine_config"] = {"io-threads": 1, "save": ""}
    valkey["phases"][0]["fork_usec"] = 1000
    valkey["memory"]["phases"] = {}
    ok, missing, _invalid = records.validate_rep(valkey, sp, mechanics, ctx)
    assert not ok
    assert any("memory.phases.A" in name for name in missing), missing


def test_assembled_and_stored_record_split():
    sp, ctx = record_spec(), run_ctx()
    assembled = record_fixture()
    assert "class" not in assembled
    classified = records.classify_rep(assembled, sp, mechanics, ctx)
    assert classified["outcome"] == "VALID", classified
    stored = copy.deepcopy(assembled)
    stored["class"] = classified
    ok, missing, invalid = records.validate_stored_rep(
        stored, sp, mechanics, ctx)
    assert ok, (missing, invalid)


def test_clock_domain_error_precedes_engine_died():
    sp, ctx = record_spec(), run_ctx()
    rec = record_fixture()
    rec["exit"]["expected"] = False
    rec["t"]["engine_exit"] = 1_700_000_000_000_000_000
    classified = records.classify_rep(rec, sp, mechanics, ctx)
    assert classified["outcome"] == "ERROR", classified
    assert any("t.engine_exit" in reason
               for reason in classified["reasons"]), classified

    rec = record_fixture()
    rec["t"]["engine_stop"] = 1_700_000_000_000_000_010
    rec["t"]["engine_exit"] = 1_700_000_000_000_000_000
    classified = records.classify_rep(rec, sp, mechanics, ctx)
    assert classified["outcome"] == "ERROR", classified
    assert any("t.engine" in reason
               for reason in classified["reasons"]), classified


def test_crash_fuzz_every_node_never_raises():
    sp, ctx = record_spec(), run_ctx()
    fixtures = {
        "R1-ferrokv": record_fixture(),
        "R1-valkey": valkey_fixture(),
        "R5": load_fixture("R5", "S", "S"),
        "R5mixed": load_fixture("R5mixed", "S", "S"),
        "R8w": load_fixture("R8w", "A", "none", engine="ferrokv-default"),
        "L8": l8_fixture(),
        "write_free": write_free_fixture(),
    }
    replacements = [None, 5, "x", [], {}, float("nan"), -1, True]
    gates = ("G1", "G1b", "G2", "G3", "G4", "G10", "G12", "G15",
             "G15mixed", "L8")
    outcomes = {"VALID", "VOID", "INVALID", "ERROR", "ENGINE_DIED"}
    valid_off_list = []
    for name, fixture in fixtures.items():
        for path, replacement, delete in iter_mutations(fixture, replacements):
            mutated = apply_mutation(fixture, path, replacement, delete)
            where = (f"{name} {'delete' if delete else 'replace'} "
                     f"{path} = {replacement!r}")
            try:
                classified = records.classify_rep(
                    mutated, sp, mechanics, ctx)
            except Exception as exc:  # noqa: BLE001 - the failure is the test
                raise AssertionError(
                    f"classify_rep raised at {where}: "
                    f"{type(exc).__name__}: {exc}") from exc
            assert classified["outcome"] in outcomes, where
            if classified["outcome"] == "VALID" and not mutation_is_free_form(
                    path):
                valid_off_list.append((name, path, replacement, delete))
            try:
                stored_result = records.validate_stored_rep(
                    mutated, sp, mechanics, ctx)
            except Exception as exc:  # noqa: BLE001
                raise AssertionError(
                    f"validate_stored_rep raised at {where}: "
                    f"{type(exc).__name__}: {exc}") from exc
            assert isinstance(stored_result, tuple) and len(stored_result) == 3
            if not isinstance(mutated, dict):
                continue
            stored_mutation = copy.deepcopy(mutated)
            stored_mutation["class"] = classified
            try:
                records.validate_stored_rep(
                    stored_mutation, sp, mechanics, ctx)
            except Exception as exc:  # noqa: BLE001
                raise AssertionError(
                    f"validate_stored_rep(stored) raised at {where}: "
                    f"{type(exc).__name__}: {exc}") from exc
            for gate in gates:
                try:
                    result = records.validate_gate(
                        stored_mutation, gate, sp, mechanics, ctx)
                except Exception as exc:  # noqa: BLE001
                    raise AssertionError(
                        f"validate_gate {gate} raised at {where}: "
                        f"{type(exc).__name__}: {exc}") from exc
                assert isinstance(result, tuple) and len(result) == 3
    assert not valid_off_list, (
        "mutations classed VALID off the free-form allow-list: "
        + repr(valid_off_list[:40]))


def chained_events(*items, boot_id="boot-a"):
    events = []
    previous = cellstate.GENESIS
    for index, (kind, payload) in enumerate(items, 1):
        event = {"seq": index, "ts_ns": index, "boot_id": boot_id,
                 "pid": 1, "type": kind, "payload": payload,
                 "prev_sha256": previous}
        events.append(event)
        previous = cellstate.event_digest(event)
    return events


def cell_event_attempt(number=1, cells=("c",), engine="ferrokv-default",
                       reps=1, boot_id="boot-a"):
    return ("attempt_start", {"attempt_no": number, "reps": reps,
                              "engines": [engine], "cells": list(cells),
                              "purpose": "gate"})


def cell_event_rep(number, outcome, engine="ferrokv-default", cells=("c",),
                   criterion=None, rep_id="r"):
    return ("rep_done", {"attempt_no": number, "rep_id": rep_id,
                         "engine": engine, "cells": list(cells),
                         "outcome": outcome, "criterion": criterion})


def full_rep_record(outcome="VALID", engine="ferrokv-default"):
    """A full stored record (id + the complete class contract), not a stub."""
    return {
        "schema": "adr10.rep/v1",
        "id": {"schema": "adr10.rep/v1", "run_id": "run-1", "row": "R1",
               "config_key": "hash/one/100/tiny", "load": "none",
               "engine": engine, "os": "linux", "host_class": "pc-wsl",
               "purpose": "gate",
               "config": {"type": "hash", "layout": "one",
                          "size_mib": 100, "shape": "tiny"}},
        "class": {"outcome": outcome, "criterion": None, "reasons": [],
                  "missing_fields": [], "voided_clauses": []},
    }


def test_cellstate_third_void_stops_the_run():
    loaded = real_spec()
    events = chained_events(
        cell_event_attempt(),
        cell_event_rep(1, "VOID", criterion="host_load_sample"),
        cell_event_rep(1, "VOID", criterion="host_load_sample"),
        cell_event_rep(1, "VOID", criterion="host_load_sample"),
    )
    state = cellstate.fold(events, loaded)
    assert state["integrity"] == [], state["integrity"]
    assert state["stop_run"] is True
    assert state["cells"]["c"]["state"] == "RIG_BROKEN"
    assert state["cells"]["c"]["voids"] == 3


def test_cellstate_invalid_cap_is_rig_blocked_not_a_stop():
    loaded = real_spec()
    events = chained_events(
        cell_event_attempt(),
        cell_event_rep(1, "INVALID", criterion="sampler_skew"),
        cell_event_rep(1, "INVALID", criterion="sampler_skew"),
        cell_event_rep(1, "INVALID", criterion="sampler_skew"),
    )
    state = cellstate.fold(events, loaded)
    assert state["integrity"] == [], state["integrity"]
    assert state["stop_run"] is False
    assert state["cells"]["c"]["state"] == "RIG_BLOCKED"
    assert state["cells"]["c"]["invalid"]["ferrokv-default"] == 3


def test_cellstate_inconclusive_third_is_host_unfit():
    loaded = real_spec()
    events = chained_events(
        cell_event_attempt(),
        cell_event_rep(1, "INVALID", criterion="inconclusive"),
        cell_event_rep(1, "INVALID", criterion="inconclusive"),
        cell_event_rep(1, "INVALID", criterion="inconclusive"),
    )
    state = cellstate.fold(events, loaded)
    assert state["integrity"] == [], state["integrity"]
    assert state["stop_run"] is True
    assert state["stop_reason"] == cellstate.HOST_UNFIT
    assert state["cells"]["c"]["state"] == "HOST_UNFIT"


def test_cellstate_calibration_third_stops_the_run():
    loaded = real_spec()
    events = chained_events(
        cell_event_attempt(),
        ("calibration_fail", {"cell": "c", "reason": "load_calibration"}),
        ("calibration_fail", {"cell": "c", "reason": "load_calibration"}),
        ("calibration_fail", {"cell": "c", "reason": "load_calibration"}),
    )
    state = cellstate.fold(events, loaded)
    assert state["stop_run"] is True
    assert state["cells"]["c"]["state"] == "RIG_BROKEN"


def test_cellstate_second_complete_attempt_is_an_integrity_error():
    loaded = real_spec()
    complete = (cell_event_attempt(), cell_event_rep(1, "VALID"),
                ("attempt_complete", {"attempt_no": 1}))
    second = (cell_event_attempt(number=2),
              cell_event_rep(2, "VALID", rep_id="r2"),
              ("attempt_complete", {"attempt_no": 2}))
    state = cellstate.fold(chained_events(*(complete + second)), loaded)
    assert any("second complete attempt" in reason
               for reason in state["integrity"]), state["integrity"]
    assert state["cells"]["c"]["state"] == "ERROR"


def test_cellstate_same_boot_interruption_is_not_a_void():
    loaded = real_spec()
    events = chained_events(
        cell_event_attempt(boot_id="boot-a"),
        ("attempt_interrupted", {"attempt_no": 1,
                                 "kind": "same_boot_abort"}),
    )
    state = cellstate.fold(events, loaded)
    assert state["interruption_count"] == 1
    assert state["cells"]["c"]["voids"] == 0
    assert state["cells"]["c"]["state"] == "PENDING"


def test_cellstate_power_event_is_a_void():
    loaded = real_spec()
    events = chained_events(
        cell_event_attempt(boot_id="boot-a"),
        ("attempt_interrupted", {"attempt_no": 1, "kind": "power_event"}),
    )
    state = cellstate.fold(events, loaded)
    assert state["interruption_count"] == 1
    assert state["cells"]["c"]["voids"] == 1
    assert state["cells"]["c"]["state"] == "PENDING"


def test_cellstate_three_interruptions_across_restarts_rig_broken():
    loaded = real_spec()
    root = scratch_dir("interruptions")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1,
                               clock=iter(range(1, 1000)).__next__)
    for number in (1, 2, 3):
        store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1,
                            attempt_no=number)
        event = store.interrupt_open_attempt("boot-a")
        assert event["payload"]["kind"] == cellstate.SAME_BOOT_ABORT
    state = store.fold()
    assert state["integrity"] == [], state["integrity"]
    assert state["interruption_count"] == 3
    assert state["stop_run"] is True
    assert state["stop_reason"] == "interruptions"
    assert state["cells"]["c"]["state"] == "RIG_BROKEN"


def test_cellstate_startup_classifies_by_boot_id_and_recovers():
    loaded = real_spec()
    root = scratch_dir("startup")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1,
                               clock=iter(range(1, 100)).__next__)
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    interrupted, recovered = store.startup(current_boot_id="boot-b")
    assert interrupted["payload"]["kind"] == cellstate.POWER_EVENT
    assert recovered == []
    state = store.fold()
    assert state["cells"]["c"]["voids"] == 1
    assert state["cells"]["c"]["state"] == "PENDING"


def test_cellstate_retest_bookkeeping():
    loaded = real_spec()
    assert cellstate.retest_allowed(["A", "B"], loaded) is True
    assert cellstate.retest_allowed(["A", "B", "C"], loaded) is False
    assert cellstate.retest_reps(5, loaded) == 10
    complete = (cell_event_attempt(), cell_event_rep(1, "VALID"),
                ("attempt_complete", {"attempt_no": 1}))
    declared = ("retest_declared", {"retest_id": "t1", "cells": ["c"]})
    state = cellstate.fold(chained_events(*(complete + (declared,))), loaded)
    assert state["cells"]["c"]["state"] == "RETEST_RUNNING"
    retest = (cell_event_attempt(number=2, reps=1))
    retest = (retest[0], dict(retest[1], retest_id="t1"))
    retest_events = chained_events(
        *(complete + (declared, retest,
                      cell_event_rep(2, "VALID", rep_id="r1"),
                      cell_event_rep(2, "VALID", rep_id="r2"),
                      ("attempt_complete", {"attempt_no": 2}))))
    state = cellstate.fold(retest_events, loaded)
    assert state["integrity"] == [], state["integrity"]
    assert state["cells"]["c"]["state"] == "RETEST_COMPLETE"


def test_cellstate_retest_complete_requires_the_multiplier():
    loaded = real_spec()
    complete = (cell_event_attempt(), cell_event_rep(1, "VALID"),
                ("attempt_complete", {"attempt_no": 1}))
    declared = ("retest_declared", {"retest_id": "t1", "cells": ["c"]})
    retest = cell_event_attempt(number=2, reps=1)
    retest = (retest[0], dict(retest[1], retest_id="t1"))
    short = chained_events(
        *(complete + (declared, retest,
                      cell_event_rep(2, "VALID", rep_id="r1"),
                      ("attempt_complete", {"attempt_no": 2}))))
    state = cellstate.fold(short, loaded)
    assert state["cells"]["c"]["state"] != "RETEST_COMPLETE"
    assert state["cells"]["c"]["state"] == "ERROR"
    assert any("retest rep_count" in reason
               for reason in state["integrity"]), state["integrity"]
    full = chained_events(
        *(complete + (declared, retest,
                      cell_event_rep(2, "VALID", rep_id="r1"),
                      cell_event_rep(2, "VALID", rep_id="r2"),
                      ("attempt_complete", {"attempt_no": 2}))))
    state = cellstate.fold(full, loaded)
    assert state["integrity"] == [], state["integrity"]
    assert state["cells"]["c"]["state"] == "RETEST_COMPLETE"


def test_cellstate_second_complete_is_total_through_every_path():
    loaded = real_spec()
    first = (cell_event_attempt(), cell_event_rep(1, "VALID", rep_id="r1"),
             ("attempt_complete", {"attempt_no": 1}))
    second = (cell_event_attempt(number=2),
              cell_event_rep(2, "VALID", rep_id="r2"),
              ("attempt_complete", {"attempt_no": 2}))
    voids = tuple(cell_event_rep(2, "VOID", criterion="host_load_sample",
                                 rep_id=f"v{i}") for i in range(3))
    capped = chained_events(*(first + second + voids))
    state = cellstate.fold(capped, loaded)
    assert any("second complete attempt" in reason
               for reason in state["integrity"]), state["integrity"]
    assert state["cells"]["c"]["state"] == "ERROR"
    declared = ("retest_declared", {"retest_id": "t1", "cells": ["c"]})
    hidden = chained_events(*(first + second + (declared,)))
    state = cellstate.fold(hidden, loaded)
    assert any("second complete attempt" in reason
               for reason in state["integrity"]), state["integrity"]
    assert state["cells"]["c"]["state"] == "ERROR"


def test_cellstate_rig_blocked_event_yields_rig_blocked_state():
    loaded = real_spec()
    events = chained_events(
        cell_event_attempt(),
        ("rig_blocked", {"who": "pc", "cells": ["c"]}))
    state = cellstate.fold(events, loaded)
    assert state["integrity"] == [], state["integrity"]
    assert state["stop_run"] is False
    assert state["cells"]["c"]["state"] == "RIG_BLOCKED"


def test_cellstate_torn_final_line_is_repaired_via_rewrite():
    loaded = real_spec()
    root = scratch_dir("torn-final")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1)
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    original = store.events_path.read_bytes()
    inode = store.events_path.stat().st_ino
    store.events_path.write_bytes(original + b'{"seq":2,"torn":')
    events = store.load_events()
    assert events[-1]["type"] == cellstate.REPAIR
    assert [event["type"] for event in events].count(cellstate.REPAIR) == 1
    assert store.events_path.read_bytes().endswith(b"\n")
    assert store.events_path.stat().st_ino != inode
    assert not list(store.dir.glob("*.tmp"))
    again = store.load_events()
    assert [event["type"] for event in again].count(cellstate.REPAIR) == 1


def test_cellstate_invalid_json_last_line_is_repaired():
    loaded = real_spec()
    root = scratch_dir("torn-last-json")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1)
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    store.events_path.write_bytes(store.events_path.read_bytes()
                                  + b'{not json}\n')
    events = store.load_events()
    assert events[-1]["type"] == cellstate.REPAIR
    assert [event["type"] for event in events].count(cellstate.REPAIR) == 1


def test_cellstate_torn_middle_line_is_an_integrity_error():
    loaded = real_spec()
    root = scratch_dir("torn-middle")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1)
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    data = store.events_path.read_bytes()
    store.events_path.write_bytes(data + b'{not json}\n' + data)
    try:
        store.load_events()
    except cellstate.IntegrityError:
        pass
    else:
        raise AssertionError("a malformed middle line was accepted")


def test_cellstate_fold_verifies_the_head_anchor():
    loaded = real_spec()
    events = chained_events(
        cell_event_attempt(), cell_event_rep(1, "VALID"),
        ("attempt_complete", {"attempt_no": 1}))
    head = (len(events), cellstate.event_digest(events[-1]))
    assert cellstate.fold(events, loaded, head=head)["integrity"] == []
    rebuilt = copy.deepcopy(events)
    rebuilt[0]["payload"]["reps"] = 99
    for index in range(1, len(rebuilt)):
        rebuilt[index]["prev_sha256"] = cellstate.event_digest(
            rebuilt[index - 1])
    assert cellstate.verify_chain(rebuilt)
    state = cellstate.fold(rebuilt, loaded, head=head)
    assert any("events.head" in reason
               for reason in state["integrity"]), state["integrity"]
    assert state["cells"]["c"]["state"] == "ERROR"
    early = (1, cellstate.event_digest(events[0]))
    assert cellstate.fold(events, loaded, head=early)["integrity"] == []


def test_cellstate_boot_id_is_linux_proc_and_not_a_constant():
    value = cellstate._boot_id()
    assert isinstance(value, str) and value
    saved = cellstate.sys.platform
    cellstate.sys.platform = "win32"
    try:
        try:
            cellstate._boot_id()
        except NotImplementedError:
            pass
        else:
            raise AssertionError("a non-Linux boot_id did not raise")
    finally:
        cellstate.sys.platform = saved


def test_cellstate_hash_chain_rejects_reorder_drop_duplicate():
    loaded = real_spec()
    base = chained_events(
        cell_event_attempt(), cell_event_rep(1, "VALID"),
        ("attempt_complete", {"attempt_no": 1}))
    variants = {
        "reorder": [base[1], base[0], base[2]],
        "drop": [base[0], base[2]],
        "duplicate": [base[0], base[0], base[1], base[2]],
    }
    for name, events in variants.items():
        state = cellstate.fold(events, loaded)
        assert state["integrity"], name
        root = scratch_dir(f"chain-{name}")
        store = cellstate.CellStore(root, loaded, run_id="run",
                                    group_id="group", boot_id="boot-a", pid=1)
        store.events_path.write_bytes(b"".join(
            cellstate.canonical_json(event) + b"\n" for event in events))
        try:
            store.load_events()
        except cellstate.IntegrityError:
            pass
        else:
            raise AssertionError(f"{name} was accepted")


def test_cellstate_malformed_events_are_an_integrity_error():
    loaded = real_spec()
    cases = {
        "calib-no-cell": chained_events(
            ("calibration_fail", {"reason": "load_calibration"})),
        "blocked-no-cells": chained_events(
            ("rig_blocked", {"who": "pc"})),
        "unknown-outcome": chained_events(
            cell_event_attempt(), cell_event_rep(1, "BOGUS")),
    }
    for name, events in cases.items():
        state = cellstate.fold(events, loaded)
        assert state["integrity"], name


def test_cellstate_append_takes_an_exclusive_lock():
    loaded = real_spec()
    root = scratch_dir("append-lock")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1)
    calls = []
    original = cellstate.fcntl.flock

    def spy(fd, operation):
        calls.append(operation)
        return original(fd, operation)

    cellstate.fcntl.flock = spy
    try:
        store.append(cellstate.HEARTBEAT, {"t": 1})
    finally:
        cellstate.fcntl.flock = original
    assert cellstate.fcntl.LOCK_EX in calls
    assert store.lock_path.exists()


def test_cellstate_tampered_event_is_an_integrity_error():
    loaded = real_spec()
    events = chained_events(
        cell_event_attempt(), cell_event_rep(1, "VALID"))
    broken = copy.deepcopy(events)
    broken[0]["payload"]["reps"] = 99
    state = cellstate.fold(broken, loaded)
    assert state["integrity"], "a changed event must break the hash chain"
    assert state["cells"]["c"]["state"] == "ERROR"

    root = scratch_dir("tamper")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1)
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    lines = store.events_path.read_text().splitlines()
    first = json.loads(lines[0])
    first["payload"]["reps"] = 99
    lines[0] = json.dumps(first, sort_keys=True, separators=(",", ":"))
    store.events_path.write_text("\n".join(lines) + "\n")
    try:
        store.load_events()
    except cellstate.IntegrityError:
        pass
    else:
        raise AssertionError("the tampered log was accepted")


CRASH_CHILD = r"""
import sys, time
sys.path.insert(0, sys.argv[1])
import adr10_cellstate
store = adr10_cellstate.CellStore(sys.argv[2], None, run_id="run",
                                  group_id="group", boot_id="boot-a",
                                  pid=4242)
store.write_rep(sys.argv[4], sys.argv[3].encode())
sys.stdout.write("written\n")
sys.stdout.flush()
time.sleep(60)
"""


def crash_between_rep_and_event(root, rep_id, record):
    child = subprocess.Popen(
        [sys.executable, "-I", "-c", CRASH_CHILD, str(SCRIPTS), str(root),
         json.dumps(record), rep_id],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    line = child.stdout.readline()
    child.kill()
    _out, err = child.communicate(timeout=10)
    assert line.strip() == "written", (line, err)


def test_cellstate_crash_between_rep_write_and_event_is_consistent():
    loaded = real_spec()
    root = scratch_dir("crash-quarantine")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1)
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    crash_between_rep_and_event(root, "rep-orphan", full_rep_record())
    recovered = store.recover_orphans()
    assert recovered and recovered[0]["reason"] == "orphan_without_rep_done"
    state = store.fold()
    assert state["integrity"] == [], state["integrity"]
    assert state["quarantined"][0]["rep_id"] == "rep-orphan"
    assert state["cells"]["c"]["state"] == "RUNNING"
    assert state["cells"]["c"]["valid"] == {}


def test_cellstate_gate_mode_quarantines_even_with_a_resolver():
    loaded = real_spec()
    root = scratch_dir("crash-gate-quarantine")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1)
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    crash_between_rep_and_event(root, "rep-gate", full_rep_record())
    recovered = store.recover_orphans(
        resolver=lambda rep_id: {"cells": ["c"],
                                 "engine": "ferrokv-default",
                                 "attempt_no": 1})
    assert recovered and recovered[0]["reason"] == "orphan_without_rep_done"
    assert recovered[0].get("adopt") is None
    state = store.fold()
    assert state["integrity"] == [], state["integrity"]
    assert state["quarantined"][0]["rep_id"] == "rep-gate"
    assert state["cells"]["c"]["valid"] == {}
    assert state["cells"]["c"]["state"] == "RUNNING"


def test_cellstate_dev_flag_adopts_a_full_orphan_record():
    loaded = real_spec()
    root = scratch_dir("crash-adopt")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1)
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    crash_between_rep_and_event(root, "rep-adopt", full_rep_record())
    recovered = store.recover_orphans(
        resolver=lambda rep_id: {"cells": ["c"],
                                 "engine": "ferrokv-default",
                                 "attempt_no": 1},
        gate_mode=False, test_allow_adopt=True)
    assert recovered and recovered[0]["adopt"] is True
    state = store.fold()
    assert state["integrity"] == [], state["integrity"]
    assert state["quarantined"] == []
    assert state["cells"]["c"]["valid"]["ferrokv-default"] == 1
    store.complete_attempt(1)
    state = store.fold()
    assert state["cells"]["c"]["state"] == "COMPLETE"


def test_cellstate_startup_is_the_production_path_and_quarantines():
    loaded = real_spec()
    root = scratch_dir("crash-startup")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1)
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    crash_between_rep_and_event(root, "rep-startup", full_rep_record())
    interrupted, recovered = store.startup(
        resolver=lambda rep_id: {"cells": ["c"],
                                 "engine": "ferrokv-default",
                                 "attempt_no": 1})
    assert interrupted["payload"]["kind"] == cellstate.SAME_BOOT_ABORT
    assert recovered and recovered[0]["reason"] == "orphan_without_rep_done"
    assert recovered[0].get("adopt") is None
    state = store.fold()
    assert state["integrity"] == [], state["integrity"]
    assert state["cells"]["c"]["valid"] == {}
    assert state["quarantined"][0]["rep_id"] == "rep-startup"


def test_control_gap_boundary_is_a_canonical_conversion():
    sp, ctx = record_spec(), run_ctx()
    limit_ms = sp.num("common.void.criteria.control_gap.gap_ms") \
        / sp.SECONDS_PER_MILLI
    rec = record_fixture()
    rec["void"]["control"]["max_gap_ms"] = limit_ms
    classified = records.classify_rep(rec, sp, mechanics, ctx)
    assert classified["outcome"] == "VALID", classified
    rec["void"]["control"]["max_gap_ms"] = limit_ms + 0.001
    classified = records.classify_rep(rec, sp, mechanics, ctx)
    assert classified["outcome"] == "VOID", classified
    assert classified["criterion"] == "control_gap"


def _local_calibration_reason(rec, sp):
    load = rec["id"]["load"]
    if load not in ("L10", "L25", "L50", "L100"):
        return None
    entry = next((phase for phase in rec.get("phases", [])
                  if phase.get("name") == load), None)
    if entry is None or "t_ms" not in entry or "busy_share" not in entry:
        return None
    nominal = sp.num(f"cells.G15.loads.{load}.T_ms")
    low = sp.num("cells.G15.T_band_lo") * nominal
    high = sp.num("cells.G15.T_band_hi") * nominal
    busy = sp.num("cells.G15.busy_share_min")
    if not (low <= entry["t_ms"] * sp.SECONDS_PER_MILLI <= high) \
            or entry["busy_share"] < busy:
        return "load_calibration"
    return None


def test_calibration_t_ms_boundary_is_a_canonical_conversion():
    sp = record_spec()
    rec = {"id": {"load": "L10"},
           "phases": [{"name": "L10", "t_ms": 9.0, "busy_share": 0.9}]}
    assert _local_calibration_reason(rec, sp) is None
    rec["phases"][0]["t_ms"] = 12.5
    assert _local_calibration_reason(rec, sp) is None
    rec["phases"][0]["t_ms"] = 8.9
    assert _local_calibration_reason(rec, sp) == "load_calibration"
    rec["phases"][0].update(t_ms=12.6, busy_share=0.9)
    assert _local_calibration_reason(rec, sp) == "load_calibration"


def test_sampler_skew_is_a_canonical_fraction():
    loaded = real_spec()
    assert loaded.num("common.memory_sampler.skew_fail_pct") == 0.05
    saved = (sampler._SPEC_SHA256, dict(sampler._SPEC_MODELS),
             dict(sampler._SPEC_DOCS))
    sampler._SPEC_SHA256 = V7_SHA256
    sampler._SPEC_MODELS.clear()
    sampler._SPEC_DOCS.clear()
    try:
        config = sampler.memory_config(loaded.path)
    finally:
        sampler._SPEC_SHA256 = saved[0]
        sampler._SPEC_MODELS.clear()
        sampler._SPEC_MODELS.update(saved[1])
        sampler._SPEC_DOCS.clear()
        sampler._SPEC_DOCS.update(saved[2])
    assert config["skew_fail_fraction"] == 0.05


PROC_FIXTURE = SCRIPTS / "adr10_proc_fake.py"
SLEEPER = [sys.executable, "-I", "-c", "import time;time.sleep(300)"]


def proc_scratch(name):
    base = os.environ.get("ADR10_TEST_SCRATCH")
    if base:
        root = Path(base) / "proc"
    else:
        root = (ROOT.parent / "artifacts" / "adr-0010" / "c" / "step4"
                / "rig" / "r5" / "scratch" / "rig-tests")
    root.mkdir(parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix=f"{name}-", dir=str(root)))


def read_identity(path):
    pid, starttime = Path(path).read_text().split()
    return {"pid": int(pid), "starttime": int(starttime)}


def stat_identity(pid):
    try:
        data = Path(f"/proc/{int(pid)}/stat").read_text()
    except OSError:
        return None
    fields = data[data.rfind(")") + 2:].split()
    return {"pid": int(pid), "starttime": int(fields[19]), "state": fields[0]}


def identity_alive(ident):
    current = stat_identity(ident["pid"])
    return (current is not None
            and current["starttime"] == ident["starttime"]
            and current["state"] != "Z")


def wait_identity_dead(ident, timeout=10.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not identity_alive(ident):
            return True
        time.sleep(0.01)
    return False


def kill_owned(ident):
    current = stat_identity(ident["pid"])
    if current is not None and current["starttime"] == ident["starttime"]:
        try:
            os.kill(ident["pid"], signal.SIGKILL)
        except ProcessLookupError:
            pass


def wait_path(path, timeout=15.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if Path(path).exists():
            return True
        time.sleep(0.01)
    return False


def launch_driver(root, engine_mode, hold):
    ready = Path(root) / "ready"
    driver = subprocess.Popen(
        [sys.executable, "-I", str(PROC_FIXTURE), "driver",
         "--run-dir", str(root), "--ready", str(ready),
         "--engine-mode", engine_mode, "--hold", hold],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if not wait_path(ready, 15.0):
        detail = driver.stderr.read() if driver.poll() is not None else ""
        if driver.poll() is None:
            driver.kill()
            driver.wait()
        raise AssertionError(f"driver did not become ready: {detail}")
    ids = (read_identity(Path(root) / "engine.pid"),
           read_identity(Path(root) / "grandchild.pid"))
    return driver, ids


def stop_driver(driver, ids):
    if driver.poll() is None:
        driver.kill()
        try:
            driver.wait(timeout=10)
        except subprocess.TimeoutExpired:
            pass
    for ident in ids:
        kill_owned(ident)


def test_proc_sigkill_driver_leaves_zero_survivors():
    root = proc_scratch("sigkill")
    driver, ids = launch_driver(root, "chain", "sigkill")
    try:
        driver.send_signal(signal.SIGKILL)
        driver.wait(timeout=10)
        for ident in ids:
            assert wait_identity_dead(ident), (
                f"survivor after SIGKILLing the driver: {ident}")
    finally:
        stop_driver(driver, ids)


def test_proc_cleanup_on_crash_mid_rep():
    root = proc_scratch("crash")
    driver, ids = launch_driver(root, "orphan-crash", "exit-after-engine")
    try:
        rc = driver.wait(timeout=20)
        assert rc == 0, rc
        for ident in ids:
            assert wait_identity_dead(ident), (
                f"orphan survived the engine crash: {ident}")
    finally:
        stop_driver(driver, ids)


def test_proc_cleanup_on_sigint():
    root = proc_scratch("sigint")
    driver, ids = launch_driver(root, "orphan-hold", "sigint")
    try:
        driver.send_signal(signal.SIGINT)
        rc = driver.wait(timeout=15)
        assert rc != 0, rc
        for ident in ids:
            assert wait_identity_dead(ident), (
                f"orphan survived SIGINT: {ident}")
    finally:
        stop_driver(driver, ids)


def test_proc_recovery_kills_by_identity_and_spares_a_reused_pid():
    root = proc_scratch("recovery")
    supervisor = proc.ProcSupervisor(root).start()
    engine = supervisor.spawn(
        "engine", [sys.executable, "-I", str(PROC_FIXTURE), "engine",
                   "--mode", "orphan-hold",
                   "--engine-pid", str(root / "engine.pid"),
                   "--grandchild-pid", str(root / "grandchild.pid")],
        cwd=root)
    unrelated = None
    try:
        assert wait_path(root / "grandchild.pid"), "grandchild never started"
        engine_identity = proc.identity(engine.pid)
        grandchild = read_identity(root / "grandchild.pid")
        unrelated = subprocess.Popen(SLEEPER, start_new_session=True)
        unrelated_identity = proc.identity(unrelated.pid)
        registry = proc.Registry(root / "registry.jsonl")
        registry.load()
        registry.add({"role": "engine", "pid": unrelated.pid,
                      "starttime": unrelated_identity["starttime"] + 100000,
                      "boot_id": unrelated_identity["boot_id"],
                      "argv": ["x"], "cell": None, "rep_id": None,
                      "spawned_ns": 0, "status": "spawned"})
        report = proc.ProcSupervisor(root).recover(gate_mode=True)
        assert any(item["pid"] == engine.pid for item in report["killed"]), report
        assert any(item["pid"] == unrelated.pid
                   for item in report["reused"]), report
        assert report["survivors"] == [], report
        assert wait_identity_dead(engine_identity), "engine survived recovery"
        assert wait_identity_dead(grandchild), "grandchild survived recovery"
        assert unrelated.poll() is None, "a reused pid was killed"
    finally:
        if unrelated is not None:
            unrelated.kill()
            unrelated.wait()
        engine.kill()


def test_proc_spawn_inside_bracket_raises():
    root = proc_scratch("bracket")
    supervisor = proc.ProcSupervisor(root)
    with supervisor.bracket():
        try:
            supervisor.spawn("engine", SLEEPER)
        except proc.BracketSpawnError:
            pass
        else:
            raise AssertionError("spawn inside an open bracket did not raise")
    child = supervisor.spawn("engine", SLEEPER)
    try:
        assert child.alive()
        assert child.kill()["result"] == "killed"
    finally:
        child.kill()


def test_proc_affinity_failure_raises():
    root = proc_scratch("affinity-bad")
    supervisor = proc.ProcSupervisor(root)
    try:
        supervisor.spawn("engine", SLEEPER, affinity={9999})
    except proc.SpawnError as exc:
        assert "affinity" in str(exc) or "sched_setaffinity" in str(exc), exc
    else:
        raise AssertionError("an impossible affinity did not raise")
    assert not (root / "registry.jsonl").exists() or (
        proc.Registry(root / "registry.jsonl").load() == [])


def test_proc_affinity_is_applied_and_verified():
    root = proc_scratch("affinity-ok")
    supervisor = proc.ProcSupervisor(root)
    child = supervisor.spawn("engine", SLEEPER, affinity={0})
    try:
        assert os.sched_getaffinity(child.pid) == {0}
    finally:
        assert child.kill()["result"] == "killed"


def test_proc_registry_is_atomic_and_keyed_by_identity():
    root = proc_scratch("registry")
    supervisor = proc.ProcSupervisor(root)
    child = supervisor.spawn("engine", SLEEPER, cell="R1/G1", rep_id="rep-1")
    try:
        lines = [json.loads(line) for line in
                 (root / "registry.jsonl").read_text().splitlines() if line]
        assert len(lines) == 1, lines
        entry = lines[0]
        for key in ("role", "pid", "starttime", "boot_id", "argv", "cell",
                    "rep_id", "spawned_ns"):
            assert key in entry, key
        assert entry["pid"] == child.pid
        assert entry["starttime"] == proc.identity(child.pid)["starttime"]
        assert not list(root.glob("*.tmp")), "an atomic-write temp was left"
    finally:
        child.kill()


def test_proc_identity_of_a_vanished_pid_is_none():
    assert proc.identity(os.getpid())["starttime"] > 0
    assert proc.identity(99999999) is None


def main():
    tests = [(name, value) for name, value in sorted(globals().items())
             if name.startswith("test_") and callable(value)]
    failures = 0
    for name, test in tests:
        try:
            test()
        except Exception as exc:  # noqa: BLE001 - the runner reports all
            failures += 1
            print(f"FAIL {name}: {type(exc).__name__}: {exc}")
        else:
            print(f"PASS {name}")
    print(f"{len(tests) - failures}/{len(tests)} rig tests passed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
