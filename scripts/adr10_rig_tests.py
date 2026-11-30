#!/usr/bin/env python3
"""ADR-0010 (c) step 4e-2a r1 tests: the strict spec loader, mechanics, plan.

Pytest-free, like adr10_tests.py:

    python3 -I scripts/adr10_rig_tests.py

The prose/consistency/plan tests build their fixtures in memory; the real
gate-spec is used when it is reachable (ADR10_GATE_SPEC, else the pinned
step4/gate-spec.md of record).  The r3/r3b cell-state tests therefore run with
both `ADR10_GATE_SPEC` (the pinned v8.5 spec) and `ADR10_FIELD_TABLE` set; they
write only under `ADR10_TEST_SCRATCH` (or the r3 scratch tree), never /tmp.
"""
import ast
import contextlib
import copy
import csv
import hashlib
import importlib.util
import inspect
import io
import json
import math
import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import tokenize
import types
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SCRIPTS = ROOT / "scripts"
SPEC_SHA256 = "64d99f0ab0f699e89745b24ff919604edb0c473f30b8276e70194fcef2594853"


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
evaluation = load("adr10_eval")
adapters = load("adr10_adapters")
engine = load("adr10_engine")
rep = load("adr10_rep")


def gate_spec_path():
    value = os.environ.get("ADR10_GATE_SPEC")
    candidates = [Path(value)] if value else []
    base = ROOT.parent / "artifacts" / "adr-0010" / "c" / "step4"
    candidates.extend([
        base / "gate-spec.md",
        base / "history" / "gate-spec.pre-fable-v83-20261126.md",
        base / "history" / "gate-spec.pre-fable-v8-20261125.md",
    ])
    for candidate in candidates:
        if candidate.is_file() and spec.sha256_file(candidate) == SPEC_SHA256:
            return candidate
    return None


def real_spec():
    path = gate_spec_path()
    if path is None:
        raise AssertionError(
            "the pinned v8.5 gate-spec is not reachable; pinned sha "
            f"{SPEC_SHA256}; set ADR10_GATE_SPEC")
    return spec.load(str(path), SPEC_SHA256)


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
                                             "control_sleep_ms": 1},
                         "memavailable": {"min_gb": 5,
                                          "min_bytes": 5368709120}},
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


ALLOWED_LITERALS = {0.0, 1.0, 100.0, 1000.0, 1e6, 1e9,
                    1024.0}  # 1024 is the MiB unit, never a gate threshold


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
    loaded = spec.load(str(path), SPEC_SHA256)
    assert loaded.sha256 == SPEC_SHA256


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
        lambda: spec.load(str(path), SPEC_SHA256, mode="gate", prose=True))
    dev = spec.load(str(path), SPEC_SHA256, mode="dev", prose=True)
    assert len(dev.prose) == len(spec.PROSE_TABLE)
    gate = spec.load(str(path), SPEC_SHA256)
    assert gate.prose == {}
    assert raises_spec_error(
        lambda: spec.load(str(path), SPEC_SHA256, mode="bogus"))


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
    assert (mechanics.digest_timeout_s_per_gib,
            mechanics.digest_timeout_floor_s) == (600, 60)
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
    assert mechanics.MECHANICS["digest_timeout_s_per_gib"](loaded) == 600
    assert mechanics.MECHANICS["digest_timeout_floor_s"](loaded) == 60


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


RECORD_MODULES = ("adr10_records", "adr10_records_table",
                  "adr10_records_derive", "adr10_records_constraints")
RECORD_REEXPORTS = frozenset({"PRED", "rep_id_for", "VIOLATE"})


def _target_names(target):
    if isinstance(target, ast.Name):
        yield target.id
    elif isinstance(target, (ast.Tuple, ast.List)):
        for item in target.elts:
            yield from _target_names(item)


def _module_level_bindings(tree):
    names = set()
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef,
                             ast.ClassDef)):
            names.add(node.name)
        elif isinstance(node, ast.Assign):
            for target in node.targets:
                names.update(_target_names(target))
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target,
                                                            ast.Name):
            names.add(node.target.id)
        elif isinstance(node, ast.Import):
            names.update(alias.asname or alias.name.split(".")[0]
                         for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            names.update(alias.asname or alias.name
                         for alias in node.names if alias.name != "*")
    return names


def test_records_modules_have_no_dead_module_names():
    trees = {path: ast.parse(path.read_text())
             for path in sorted(SCRIPTS.glob("*.py"))}
    loaded = set()
    for tree in trees.values():
        for node in ast.walk(tree):
            if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
                loaded.add(node.id)
            elif (isinstance(node, ast.Attribute)
                  and isinstance(node.ctx, ast.Load)):
                loaded.add(node.attr)
    dead = {}
    for module in RECORD_MODULES:
        names = _module_level_bindings(trees[SCRIPTS / f"{module}.py"])
        unused = sorted(names - loaded - RECORD_REEXPORTS)
        if unused:
            dead[module] = unused
    assert not dead, dead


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
    'common.memory_sampler.info_rtt_probe_samples',
    'cells.G1.negproof_attach_sleep.factor_over_bar',
    'cells.G1.reps',
    'cells.G1.retest_trigger_ms_over_valkey_median_fork',
    'cells.G1.threshold_ms_over_fork',
    'cells.G10.reps',
    'cells.G10.wire_ops.hash.0.k',
    'cells.G10.wire_ops.hash.1.k',
    'cells.G10.wire_ops.hash.2.k',
    'cells.G10.wire_ops.hash.3.k',
    'cells.G10.wire_ops.set.0.k',
    'cells.G10.wire_ops.set.1.k',
    'cells.G10.wire_ops.threshold_ms_over_valkey',
    'cells.G11.reps',
    'cells.G12.reps',
    'cells.G13.cells_default',
    'cells.G13.cells_default_if_dirty',
    'cells.G13.cells_thread',
    'cells.G13.reps',
    'cells.G14.reps',
    'cells.G15.g2_g3_under_S_M.probe.clients',
    'cells.G15.g2_g3_under_S_M.probe.pipeline',
    'cells.G15.idle_calibration_median',
    'cells.G15.load_calibration_max_per_cell',
    'cells.G15.loads.L10.extra.clients',
    'cells.G15.loads.L10.extra.pipeline',
    'cells.G15.loads.L100.extra.clients',
    'cells.G15.loads.L100.extra.pipeline',
    'cells.G15.loads.L25.extra.clients',
    'cells.G15.loads.L25.extra.pipeline',
    'cells.G15.loads.L50.extra.clients',
    'cells.G15.loads.L50.extra.pipeline',
    'cells.G15.loads.M.clients',
    'cells.G15.loads.M.pipeline',
    'cells.G15.loads.S.clients',
    'cells.G15.loads.S.pipeline',
    'cells.G15.reps',
    'cells.G1b.attach_ms_target',
    'cells.G1b.expected_open_clones',
    'cells.G1b.fork_ms_range.0',
    'cells.G1b.fork_ms_range.1',
    'cells.G1b.reps',
    'cells.G1b.threshold_ms_over_fork',
    'cells.G2.explanation_trigger_ratio_vs_valkey',
    'cells.G2.first_write_threshold_ms_over_fork',
    'cells.G2.reps',
    'cells.G2.threshold_ms_over_valkey',
    'cells.G2.void_cap',
    'cells.G2.windows_threshold_ms_over_no_save_fork',
    'cells.G2b.direct_checks.k_fields.0',
    'cells.G2b.direct_checks.k_fields.1',
    'cells.G2b.direct_checks.k_fields.2',
    'cells.G2b.direct_checks.k_fields.3',
    'cells.G2b.fit_validity.chain_lengths.0',
    'cells.G2b.fit_validity.chain_lengths.1',
    'cells.G2b.fit_validity.chain_lengths.2',
    'cells.G2b.over_the_wire.fields',
    'cells.G2b.over_the_wire.reps',
    'cells.G2b.reps',
    'cells.G2b.sweep_axes.bytes.mb.0',
    'cells.G2b.sweep_axes.bytes.mb.1',
    'cells.G2b.sweep_axes.bytes.mb.2',
    'cells.G2b.sweep_axes.bytes.mb.3',
    'cells.G2b.sweep_axes.huge.mib.0',
    'cells.G2b.sweep_axes.huge.mib.1',
    'cells.G2b.sweep_axes.huge.mib.2',
    'cells.G2b.sweep_axes.huge.reps',
    'cells.G2b.two_chain.reps',
    'cells.G3.closed_loop.clients',
    'cells.G3.closed_loop.pipeline',
    'cells.G3.reps',
    'cells.G4.l2_bits_per_bucket',
    'cells.G4.reps',
    'cells.G5.seeds',
    'cells.G6.reps',
    'cells.G7.reps',
    'cells.G8.reps',
    'cells.G9.reps',
    'cells.L3.reps',
    'cells.L3.storm_pipeline',
    'cells.L8.reps',
    'common.dataset_layouts.10k100k.keys',
    'common.dataset_layouts.16k65k.keys',
    'common.dataset_layouts.mixed.small_fields',
    'common.dataset_layouts.one.keys',
    'common.dataset_layouts.one_huge.huge_keys',
    'common.dataset_layouts.one_huge.huge_tiny_entries',
    'common.dataset_layouts.one_huge.per_size.16.delta_max_bytes',
    'common.dataset_layouts.one_huge.per_size.16.delta_min_bytes',
    'common.dataset_layouts.one_huge.per_size.16.digests',
    'common.dataset_layouts.one_huge.per_size.16.payload_bytes',
    'common.dataset_layouts.one_huge.per_size.4.delta_max_bytes',
    'common.dataset_layouts.one_huge.per_size.4.delta_min_bytes',
    'common.dataset_layouts.one_huge.per_size.4.digests',
    'common.dataset_layouts.one_huge.per_size.4.payload_bytes',
    'common.dataset_layouts.one_huge.per_size.8.delta_max_bytes',
    'common.dataset_layouts.one_huge.per_size.8.delta_min_bytes',
    'common.dataset_layouts.one_huge.per_size.8.digests',
    'common.dataset_layouts.one_huge.per_size.8.payload_bytes',
    'common.dataset_max_rounds',
    'common.dataset_shapes.test_vectors_in_manifest',
    'common.memory_sampler.interval_selection_min_ticks',
    'common.memory_sampler.interval_selection_p99_ms_max_for_100',
    'common.memory_sampler.interval_selection_p99_ms_max_for_250',
    'common.memory_sampler.interval_selection_p99_ms_max_for_500',
    'common.memory_sampler.invalid_reps_max_per_cell',
    'common.reference.valkey_io_threads',
    'common.reference.valkey_window_extra_ticks',
    'common.retest.max_cells',
    'common.retest.max_retests',
    'common.retest.reps_multiplier',
    'common.void.criteria.host_load_sample.inconclusive_max_per_cell',
    'common.void.idle_calibration.runs',
    'common.void.interruption_max_per_run',
    'common.void.max_per_cell',
    'run_plan.R9_pre.pc_hours',
    'run_plan.rows.R1.reps',
    'run_plan.rows.R2.reps',
    'run_plan.rows.R3.reps',
    'run_plan.rows.R4.reps',
    'run_plan.rows.R5.reps',
    'run_plan.rows.R5mixed.reps',
    'run_plan.rows.R5p.reps',
    'run_plan.rows.R6.reps',
    'run_plan.rows.R7.reps',
    'run_plan.rows.R8w.reps',
    'run_plan.rows.W1.reps',
    'shipped_defaults.snapshot-min-duty-pct',
    'shipped_defaults.snapshot-pump-cap-us',
    'shipped_defaults.snapshot-pump-max-us',
    'shipped_defaults.snapshot-slice-us',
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
    assert loaded.num("common.dataset_layouts.one.sizes_mib.0") == 100 * 2 ** 20
    assert loaded.num("common.dataset_layouts.one.sizes_mib.2") == 1024 * 2 ** 20
    assert loaded.raw("cells.G2b.sweep_axes.bytes.mb.0") == 2
    assert raises_spec_error(
        lambda: loaded.num("cells.G2b.sweep_axes.bytes.mb.0"))
    assert raises_spec_error(
        lambda: loaded.num("common.dataset_layouts.one.sizes_mib.99"))


def test_l2_override_keys_are_canonical():
    loaded = real_spec()
    assert loaded.num("cells.G2b.fill_pct_hard") == 5.0
    assert abs(loaded.num("cells.G10.ceiling_min_us_for_red") - 0.00144) < 1e-12


def test_percent_vs_fraction_contract():
    rec = f1_record()
    rec["void"]["bracket"].update({"outcome": "conclusive_by_bound",
                                   "other_pct_of_core": 3.0,
                                   "unseen_bound_pct_of_core": 0.0,
                                   "inconclusive": True})
    got = _classify(rec)
    assert got["outcome"] == "VALID", got
    assert got["reasons"] == ["valid_by_bound"]
    rec = f1_record()
    rec["void"]["bracket"].update({"outcome": "void",
                                   "other_pct_of_core": 6.0,
                                   "inconclusive": False})
    got = _classify(rec)
    assert got["outcome"] == "VOID" and got["criterion"] == "host_load_sample"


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


def H(s):
    import hashlib
    return hashlib.sha256(s.encode()).hexdigest()


F1_REP_ID = "513e5da6953c851d"


def golden_ctx(win=False, dev=False):
    if win:
        run_id, os_name, host_class = "run-20261126w", "windows", "pc-win"
        machine, boot = H("machine-id-pcwin"), "0b7d4e19-6a2f-4c83-8e51-3f9a0c2d7b64"
        r9id = "r9-20261125-pcwin-01"
    else:
        run_id, os_name, host_class = "run-20261126a", "linux", "pc-wsl"
        machine, boot = H("machine-id"), "6f0e2f8a-3c1d-4b5e-9a7f-2d4c8e1b0a93"
        r9id = "r9-20261125-pcwsl-01"
    r9sha = H(r9id)
    return {
        "spec_sha256": H("gate-spec v8.2"),
        "mechanics_sha256": H("adr10_mechanics.py"),
        "run_plan_sha256": H("run_plan"),
        "rig_git_sha": H("rig")[:40], "run_id": run_id,
        "gate_mode": not dev, "os": os_name, "host_class": host_class,
        "machine_id_sha256": machine, "ncpu": 16, "boot_id": boot,
        "driver_start_ns": 3_000_000_000_000,
        "driver_end_ns": 3_100_000_000_000,
        "r9_record_id": None if dev else r9id,
        "r9_record_sha256": None if dev else r9sha,
        "taskset": {"engine": [2, 3], "loadgen": [4, 5, 6, 7],
                    "control": [8], "sampler": [9], "bracket": [9],
                    "rig": [1]},
        "manifests": {"hash/one/100/tiny": {
            "manifest_sha256": H("manifest:hash/one/100/tiny"),
            "rdb_sha256": H("rdb:hash/one/100/tiny"), "S_bytes": 104_521_216}},
        "engine_bin_sha256": {e: H("bin:" + e) for e in
                              ("valkey", "ferrokv-default", "ferrokv-thread")},
        "loadgen_sha256": H("bin:loadgen"),
        "tools_sha256": {"sampler": H("adr10_sampler.py"),
                         "control": H("adr10_control"),
                         "shim": H("adr10_spawn_shim.py"),
                         "rig": H("adr10_rig.py")},
        "expected_config": None,
    }


def _seg(start, end, count, tput, p99=0.88, mx=1.94, over=0):
    return {"start_ns": start, "end_ns": end, "count": count,
            "throughput_ops_s": tput, "p50_ms": 0.21, "p99_ms": p99,
            "max_ms": mx, "over_threshold_count": over}


def _lg(rd, rep, phase, mode, clients, rate, start, measure, stop, requests,
        seed):
    return {"mode": mode, "clients": clients, "pipeline": 1, "rate": rate,
            "read_pct": 90.0, "seed": seed, "start_file_ns": start,
            "measure_start_ns": measure, "stop_ns": stop,
            "stop_reason": "stop_file", "rc": 0, "requests": requests,
            "reply_errors": 0, "transport_errors": 0, "error_samples": [],
            "records_path": f"{rd}/lg.{phase}.bin",
            "records_sha256": H(f"lg:{rep}:{phase}"),
            "summary_sha256": H(f"lgsum:{rep}:{phase}")}


def _info(rd, rep, pre, phase, fields):
    return {"path": f"{rd}/info.{phase}.{pre}.txt",
            "sha256": H(f"info:{rep}:{phase}:{pre}"), "fields": fields}


def _memwin(start, end, first, last, rssb, rssp, pp, valkey=False):
    w = {"window": {"start_ns": start, "end_ns": end}, "ticks": 8,
         "skewed": 0, "missed": 0, "skewed_or_missed_pct": 0.0,
         "span_p50_ms": 0.61, "span_p99_ms": 0.93, "span_max_ms": 0.95,
         "skew_error_bound_bytes": 0 if not valkey else 1_572_864,
         "rss_baseline_bytes": rssb, "rss_peak_bytes": rssp,
         "pair_peak_bytes": pp, "pd_decrease_ticks": 0, "children_seen": 0,
         "nosave_first_rss_bytes": first, "nosave_last_rss_bytes": last,
         "nosave_drift_bytes": max(0, last - first)}
    if valkey:
        w["valkey_sampling_miss_bound_bytes"] = 2_097_152
    return w


POST_A = {
    "snapshot_last_start_us": 118, "snapshot_last_clones_attached": 1,
    "snapshot_last_attach_us": 96, "snapshot_l1_capture_max_bytes": 0,
    "snapshot_l1_capture_max_entries": 0, "snapshot_l1_stalls": 0,
    "snapshot_l1_stall_max_us": 0, "snapshot_clone_bytes_peak": 41_943_040,
    "snapshot_clone_pin_bytes_peak": 1_048_576,
    "snapshot_retired_peak_bytes": 0, "db_large_index_bytes": 2048,
    "snapshot_last_attached_bytes": 100_663_296,
    "snapshot_last_attached_buckets": 2_097_152,
    "snapshot_clones_touched": 1, "snapshot_copy_step_max_us": 212,
    "snapshot_pump_call_max_us": 1391,
    "snapshot_copy_step_max_pump_wall_us": 1402,
    "snapshot_copy_step_max_pump_cpu_us": 1398,
    "snapshot_copy_step_max_pump_nvcsw": 0,
    "snapshot_copy_step_max_pump_nivcsw": 0,
    "snapshot_copy_step_max_unpreempted_us": 212,
    "snapshot_clone_done_us": 695000,
    "snapshot_pump_us_at_clone_done": 41700, "snapshot_pump_calls": 1389,
    "snapshot_pump_ahead_gated": 12, "snapshot_pump_wait_calls": 0,
    "snapshot_hard_expand_kills": 0, "snapshot_hard_expand_kill_fill_pct": 0,
    "snapshot_traversal_us": 0, "snapshot_traversal_done_us": 0,
    "snapshot_run_elapsed_us": 781000, "snapshot_iter_median_us": 31,
    "snapshot_clone_bytes": 0, "snapshot_clone_pin_bytes": 0,
    "snapshot_clones_open": 0, "eventloop_cycles": 1_630_117,
    "eventloop_duration_sum": 31_544_820,
}
POST_B = dict(POST_A)
POST_B.update({
    "snapshot_clone_done_us": 701000,
    "snapshot_pump_us_at_clone_done": 42060, "snapshot_pump_calls": 1402,
    "snapshot_copy_step_max_us": 205, "snapshot_pump_call_max_us": 1388,
    "snapshot_copy_step_max_pump_wall_us": 1395,
    "snapshot_copy_step_max_pump_cpu_us": 1391,
    "snapshot_copy_step_max_unpreempted_us": 205,
    "snapshot_run_elapsed_us": 790000, "eventloop_cycles": 2_201_554,
    "eventloop_duration_sum": 44_900_311,
})


def f1_record():
    ctx = golden_ctx()
    rep = F1_REP_ID
    rd = f"/srv/adr10/run-20261126a/reps/{rep}"
    pre_a = {"snapshot_clone_bytes": 0, "snapshot_clone_pin_bytes": 0,
             "snapshot_clones_open": 0, "eventloop_cycles": 912_334,
             "eventloop_duration_sum": 18_220_115}
    pre_b = {"snapshot_clone_bytes": 0, "snapshot_clone_pin_bytes": 0,
             "snapshot_clones_open": 0, "eventloop_cycles": 1_630_117,
             "eventloop_duration_sum": 31_544_820}
    ident = {"schema": "adr10.rep/v1", "rep_id": rep,
             "run_id": "run-20261126a", "row": "R1",
             "config": {"type": "hash", "layout": "one", "size_mib": 100,
                        "shape": "tiny"},
             "config_key": "hash/one/100/tiny", "load": "none",
             "engine": "ferrokv-default", "os": "linux",
             "host_class": "pc-wsl", "machine_id_sha256": H("machine-id"),
             "group_index": 1,
             "order": ["ferrokv-default", "ferrokv-thread", "valkey"],
             "position": 0, "attempt_no": 1, "retry_no": 0,
             "purpose": "gate"}
    prov = {
        "spec_sha256": ctx["spec_sha256"],
        "run_plan_sha256": ctx["run_plan_sha256"],
        "mechanics_sha256": ctx["mechanics_sha256"],
        "rig_git_sha": ctx["rig_git_sha"], "rig_dirty": False,
        "gate_mode": True,
        "argv": ["scripts/adr10_rig.py", "run", "--mode", "gate", "--spec",
                 "/srv/adr10/gate-spec.md", "--spec-sha256",
                 ctx["spec_sha256"], "--run", "/srv/adr10/run-20261126a"],
        "overrides": {},
        "engine_bin": {"path": "/srv/adr10/bin/ferrokv-default",
                       "sha256": ctx["engine_bin_sha256"]["ferrokv-default"],
                       "bincheck": {"jemalloc": True,
                                    "symbols": ["je_malloc_conf"]}},
        "engine_argv": ["/srv/adr10/bin/ferrokv-default", "--port", "7311",
                        "--dir", rd, "--dbfilename", "dump.rdb", "--save", "",
                        "--appendonly", "no", "--enable-debug-command",
                        "local"],
        "engine_config": {"save": "", "appendonly": "no", "io-threads": "1",
                          "dir": rd, "dbfilename": "dump.rdb",
                          "enable-debug-command": "local",
                          "snapshot-slice-us": "20",
                          "snapshot-min-duty-pct": "5",
                          "snapshot-pump-cap-us": "500",
                          "snapshot-pump-max-us": "1500"},
        "config_get_path": f"{rd}/config-get.txt",
        "config_get_sha256": H("config-get:" + rep), "hooks_present": False,
        "server_pid_info": 41230, "spawned_pid": 41230,
        "valkey_version": "9.1.2", "mem_allocator": "libc",
        "loadgen_sha256": ctx["loadgen_sha256"],
        "tools_sha256": ctx["tools_sha256"],
        "dataset": {
            "manifest_path": "/srv/adr10/datasets/"
            "valkey-9.1.2_hash_S100MiB_tiny_one_seed1.manifest.json",
            "manifest_sha256": H("manifest:hash/one/100/tiny"),
            "rdb_cache_sha256": H("rdb:hash/one/100/tiny"),
            "copy_sha256": H("rdb:hash/one/100/tiny"),
            "input_sha256_after": H("rdb:hash/one/100/tiny"),
            "rdb_bytes": 28_311_498, "S_bytes": 104_521_216, "K": 1,
            "N": 1_398_101, "k_hi": 0, "size_flag": "ok",
            "deviation_pct": -0.32},
        "rep_dir": rd, "rep_dir_fstype": "ext4", "rep_dir_dev": "8:32"}
    aff = {role: {"requested": ctx["taskset"][role],
                  "observed_per_tid": {tid: list(ctx["taskset"][role])
                                       for tid in tids}}
           for role, tids in {
               "engine": ["41230", "41231"], "loadgen": ["41300"],
               "control": ["41250"], "sampler": ["41240"],
               "bracket": ["41260"], "rig": ["41000"]}.items()}
    host = {"boot_id_start": ctx["boot_id"], "boot_id_end": ctx["boot_id"],
            "memavailable_bytes_start": 9_663_676_416, "ncpu": 16,
            "r9_record_id": ctx["r9_record_id"],
            "r9_record_sha256": ctx["r9_record_sha256"],
            "idle_other_pct_of_core": 0.41, "idle_irq_pct_of_core": 0.03,
            "idle_softirq_pct_of_core": 0.06,
            "idle_kthread_pct_of_core": 0.22, "idle_steal_pct_of_core": 0.0,
            "affinity": aff, "clk_tck": 100}

    def dump(phase, size, tag, inode, exp):
        return {"path": f"{rd}/dump.{phase}.rdb", "absent_before": True,
                "bytes": size, "sha256": H(tag), "inode": inode,
                "input_inode": 1_048_577,
                "check_rdb": {"rc": 0, "tail": ""},
                "valkey_load": {"rc": 0, "dbsize": 1, "log_tail": ""},
                "expected_dbsize": exp}

    ph_a = {"name": "A", "nosave_duration_ns": 1_000_000_000,
            "loadgen": _lg(rd, rep, "A", "closed", 50, 0.0,
                           3_002_450_000_000, 3_007_452_000_000,
                           3_009_262_000_000, 168_932, 7),
            "segments": {
                "nosave": _seg(3_007_455_000_000, 3_008_455_000_000,
                               61_234, 61234.0),
                "save": _seg(3_008_455_000_000, 3_009_240_000_000,
                             47_100, 60000.0, 1.12, 2.31, 3),
                "drain": _seg(3_009_240_000_000, 3_009_250_000_000,
                              598, 59800.0)},
            "info_pre": _info(rd, rep, "pre", "A", pre_a),
            "bgsave": {"send_ns": 3_008_455_000_000,
                       "reply_ns": 3_008_455_412_000,
                       "reply": "Background saving started", "rtt_ms": 0.412},
            "rdb_saves_before": 0, "rdb_saves_after": 1,
            "save": {"poll_ms": 10.0, "polls": 79,
                     "first1_ns": 3_008_460_000_000,
                     "last1_ns": 3_009_230_000_000,
                     "first0_ns": 3_009_240_000_000,
                     "end_uncertainty_ns": 10_000_000,
                     "status_at_end": "ok"},
            "clone_done_seen_ns": 3_009_150_000_000,
            "drain_end_ns": 3_009_250_000_000,
            "drain_end_reason": "drained",
            "first_write": {
                "probe": {"cmd": "HSET", "key": "adr10:hash:one",
                          "send_ns": 3_008_455_431_000,
                          "reply_ns": 3_008_455_918_000, "reply": ":0",
                          "latency_ms": 0.487},
                "per_key": [{"key_index": 0, "src": "probe",
                             "send_ns": 3_008_455_431_000,
                             "latency_ms": 0.487}],
                "first_write_ms": 0.487},
            "info_post": _info(rd, rep, "post", "A", dict(POST_A)),
            "dump": dump("A", 28_311_604, "dump:F1:A", 1_048_611, 1)}
    ph_b = {"name": "B", "nosave_duration_ns": 1_000_000_000,
            "loadgen": _lg(rd, rep, "B", "open", 64, 30617.0,
                           3_009_300_000_000, 3_014_301_000_000,
                           3_016_135_000_000, 87_011, 8),
            "segments": {
                "nosave": _seg(3_014_310_000_000, 3_015_310_000_000,
                               30_610, 30610.0),
                "save": _seg(3_015_310_000_000, 3_016_110_000_000,
                             24_490, 30612.5, 1.12, 2.31, 3),
                "drain": _seg(3_016_110_000_000, 3_016_120_000_000,
                              306, 30600.0)},
            "info_pre": _info(rd, rep, "pre", "B", pre_b),
            "bgsave": {"send_ns": 3_015_310_000_000,
                       "reply_ns": 3_015_310_395_000,
                       "reply": "Background saving started", "rtt_ms": 0.395},
            "rdb_saves_before": 1, "rdb_saves_after": 2,
            "save": {"poll_ms": 10.0, "polls": 79,
                     "first1_ns": 3_015_320_000_000,
                     "last1_ns": 3_016_100_000_000,
                     "first0_ns": 3_016_110_000_000,
                     "end_uncertainty_ns": 10_000_000,
                     "status_at_end": "ok"},
            "clone_done_seen_ns": 3_016_020_000_000,
            "drain_end_ns": 3_016_120_000_000,
            "drain_end_reason": "drained",
            "late_requests": 4,
            "send_lag": {"p50_ms": 0.01, "p99_ms": 0.09, "max_ms": 0.6},
            "due_lag": {"p50_ms": 0.01, "p99_ms": 0.09, "max_ms": 0.6},
            "info_post": _info(rd, rep, "post", "B", dict(POST_B)),
            "dump": dump("B", 28_311_610, "dump:F1:B", 1_048_640, 1)}
    rec = {
        "id": ident, "prov": prov, "host": host,
        "t": {"engine_spawn": 3_000_100_000_000,
              "engine_ready": 3_001_350_000_000,
              "load_verified": 3_001_620_000_000,
              "input_renamed": 3_001_621_000_000,
              "sampler_ready": 3_001_780_000_000,
              "control_ready": 3_001_890_000_000,
              "bracket_ready": 3_002_400_000_000,
              "bracket_end": 3_016_215_000_000,
              "engine_stop": 3_016_900_000_000,
              "engine_exit": 3_017_050_000_000},
        "phases": [ph_a, ph_b],
        "memory": {"grid_ms": 100.0, "skew_max_ms": 50.0,
                   "csv_path": f"{rd}/mem.csv", "csv_sha256": H("mem:" + rep),
                   "sampler_rc": 0,
                   "info_rtt_idle_ms": 0.21, "info_rtt_p99_ms": 0.9,
                   "info_rtt_max_ms": 1.4,
                   "phases": {
                       "A": _memwin(3_008_455_000_000, 3_009_250_000_000,
                                    131_198_976, 131_203_072, 131_203_072,
                                    134_217_728, 134_217_728),
                       "B": _memwin(3_015_310_000_000, 3_016_120_000_000,
                                    131_207_168, 131_203_072, 131_207_168,
                                    134_221_824, 134_221_824)}},
        "void": {
            "memavailable": {"bytes": 9_663_676_416,
                             "min_bytes": 5_368_709_120, "ok": True},
            "bracket": {"result_path": f"{rd}/bracket.json",
                        "sha256": H("bracket:" + rep),
                        "start_ns": 3_002_150_000_000,
                        "ready_ns": 3_002_400_000_000,
                        "end_ns": 3_016_200_000_000, "bracket_s": 14.05,
                        "outcome": "pass", "other_pct_of_core": 0.84,
                        "unseen_bound_pct_of_core": 0.0,
                        "inconclusive": False, "U": [], "H": [],
                        "kthread_pct_of_core": 0.31,
                        "irq_pct_of_core": 0.02,
                        "softirq_pct_of_core": 0.05,
                        "steal_pct_of_core": 0.0},
            "control": {"csv_path": f"{rd}/control.csv",
                        "sha256": H("control:" + rep), "rc": 0,
                        "gaps_in_rep_window": [], "max_gap_ms": 0.0},
            "rep_window": {"start_ns": 3_007_455_000_000,
                           "end_ns": 3_016_120_000_000}},
        "exit": {"expected": True, "returncode": 0, "stderr_tail": "",
                 "oom_kill_delta": 0}}
    return rec


def f2_record():
    rec = f1_record()
    ctx = golden_ctx()
    rep = records.rep_id_for({"run_id": "run-20261126a", "row": "R1",
                              "config_key": "hash/one/100/tiny",
                              "load": "none", "engine": "valkey",
                              "group_index": 1, "attempt_no": 1,
                              "retry_no": 0, "purpose": "gate"})
    rd = f"/srv/adr10/run-20261126a/reps/{rep}"
    rec["id"]["engine"] = "valkey"
    rec["prov"]["engine_bin"]["path"] = "/srv/adr10/bin/valkey"
    rec["prov"]["engine_bin"]["sha256"] = ctx["engine_bin_sha256"]["valkey"]
    rec["prov"]["engine_argv"] = ["/srv/adr10/bin/valkey", "--port", "7313",
                                  "--dir", rd, "--dbfilename", "dump.rdb",
                                  "--save", "", "--appendonly", "no",
                                  "--enable-debug-command", "local",
                                  "--io-threads", "1"]
    rec["prov"]["engine_config"] = {
        "save": "", "appendonly": "no", "io-threads": "1", "dir": rd,
        "dbfilename": "dump.rdb", "enable-debug-command": "local"}
    rec["prov"]["mem_allocator"] = "jemalloc-5.3.0"
    rec["prov"]["rep_dir"] = rd
    rec["t"] = {"engine_spawn": 3_040_100_000_000,
                "engine_ready": 3_041_200_000_000,
                "load_verified": 3_041_450_000_000,
                "input_renamed": 3_041_451_000_000,
                "sampler_ready": 3_041_600_000_000,
                "control_ready": 3_041_700_000_000,
                "bracket_ready": 3_042_150_000_000,
                "bracket_end": 3_057_612_000_000,
                "engine_stop": 3_058_300_000_000,
                "engine_exit": 3_058_420_000_000}
    rec["void"]["bracket"].update({"start_ns": 3_041_950_000_000,
                                   "ready_ns": 3_042_150_000_000,
                                   "end_ns": 3_057_600_000_000})
    a, b = rec["phases"]
    a.update({"nosave_duration_ns": 1_000_000_000,
              "bgsave": {"send_ns": 3_048_210_000_000,
                         "reply_ns": 3_048_213_410_000,
                         "reply": "Background saving started", "rtt_ms": 3.41},
              "save": {"poll_ms": 10.0, "polls": 79,
                       "first1_ns": 3_048_220_000_000,
                       "last1_ns": 3_048_820_000_000,
                       "first0_ns": 3_048_830_000_000,
                       "end_uncertainty_ns": 10_000_000,
                       "status_at_end": "ok"},
              "drain_end_ns": 3_049_830_000_000, "drain_end_reason": "drained",
              "fork_usec": 3185,
              "info_pre": _info(rd, rep, "pre", "A", {
                  "eventloop_cycles": 801_002,
                  "eventloop_duration_sum": 15_990_440}),
              "info_post": _info(rd, rep, "post", "A", {
                  "eventloop_cycles": 1_402_119,
                  "eventloop_duration_sum": 27_500_330})})
    a.pop("clone_done_seen_ns", None)
    a["loadgen"].update({"start_file_ns": 3_042_200_000_000,
                         "measure_start_ns": 3_047_203_000_000,
                         "stop_ns": 3_049_845_000_000, "requests": 210_400})
    a["segments"] = {
        "nosave": _seg(3_047_210_000_000, 3_048_210_000_000, 58_010, 58010.0),
        "save": _seg(3_048_210_000_000, 3_048_830_000_000, 36_660,
                     59129.03225806452),
        "drain": _seg(3_048_830_000_000, 3_049_830_000_000, 58_200, 58200.0)}
    a["first_write"].update({
        "probe": {"cmd": "HSET", "key": "adr10:hash:one",
                  "send_ns": 3_048_213_431_000,
                  "reply_ns": 3_048_213_498_000, "reply": ":0",
                  "latency_ms": 0.067},
        "per_key": [{"key_index": 0, "src": "probe",
                     "send_ns": 3_048_213_431_000, "latency_ms": 0.067}],
        "first_write_ms": 0.067})
    a["dump"].update({"inode": 1_048_700, "input_inode": 1_048_690})
    b.update({"nosave_duration_ns": 1_000_000_000,
              "bgsave": {"send_ns": 3_055_910_000_000,
                         "reply_ns": 3_055_913_180_000,
                         "reply": "Background saving started", "rtt_ms": 3.18},
              "save": {"poll_ms": 10.0, "polls": 79,
                       "first1_ns": 3_055_920_000_000,
                       "last1_ns": 3_056_530_000_000,
                       "first0_ns": 3_056_540_000_000,
                       "end_uncertainty_ns": 10_000_000,
                       "status_at_end": "ok"},
              "drain_end_ns": 3_057_540_000_000, "drain_end_reason": "drained",
              "fork_usec": 3102,
              "info_pre": _info(rd, rep, "pre", "B", {
                  "eventloop_cycles": 1_402_119,
                  "eventloop_duration_sum": 27_500_330}),
              "info_post": _info(rd, rep, "post", "B", {
                  "eventloop_cycles": 1_950_004,
                  "eventloop_duration_sum": 38_700_912})})
    b.pop("clone_done_seen_ns", None)
    b.pop("first_write", None)
    b["loadgen"].update({"start_file_ns": 3_049_900_000_000,
                         "measure_start_ns": 3_054_902_000_000,
                         "stop_ns": 3_057_560_000_000, "requests": 95_300})
    b["segments"] = {
        "nosave": _seg(3_054_910_000_000, 3_055_910_000_000, 29_000, 29000.0),
        "save": _seg(3_055_910_000_000, 3_056_540_000_000, 18_900, 30000.0),
        "drain": _seg(3_056_540_000_000, 3_057_540_000_000, 29_010, 29010.0)}
    b["dump"].update({"inode": 1_048_731, "input_inode": 1_048_690})
    rec["memory"]["phases"] = {
        "A": _memwin(3_048_210_000_000, 3_049_830_000_000, 121_610_240, 121_634_816,
                     121_634_816, 121_634_816, 139_460_608, valkey=True),
        "B": _memwin(3_055_910_000_000, 3_057_540_000_000, 121_638_912, 121_634_816,
                     121_634_816, 121_638_912, 138_412_032, valkey=True)}
    for name, w in rec["memory"]["phases"].items():
        w["ticks"] = 16
    rec["memory"]["phases"]["A"]["skew_error_bound_bytes"] = 1_572_864
    rec["memory"]["phases"]["B"]["skew_error_bound_bytes"] = 1_310_720
    records.rederive(rec, real_spec(), golden_ctx())
    return rec


def f3_record():
    rec = f1_record()
    ctx = golden_ctx()
    rec["id"]["purpose"] = "write_free"
    rec["id"]["group_index"] = 0
    rep = records.rep_id_for(dict(rec["id"]))
    rd = f"/srv/adr10/run-20261126a/reps/{rep}"
    rec["prov"]["rep_dir"] = rd
    rec["prov"]["engine_argv"] = ["/srv/adr10/bin/ferrokv-default", "--port",
        "7311", "--dir", rd, "--dbfilename", "dump.rdb", "--save", "",
        "--appendonly", "no", "--enable-debug-command", "local"]
    rec["prov"]["config_get_path"] = f"{rd}/config-get.txt"
    ph = rec["phases"][0]
    rec["phases"] = [ph]
    for key in ("loadgen", "segments", "nosave_duration_ns", "first_write",
                "late_requests", "send_lag", "due_lag", "fork_usec",
                "cmdstats_pre", "cmdstats_at_clone_done", "wire_op", "r4_op"):
        ph.pop(key, None)
    ph["name"] = "writefree"
    ph.update({"bgsave": {"send_ns": 3_082_500_000_000,
                          "reply_ns": 3_082_500_380_000,
                          "reply": "Background saving started",
                          "rtt_ms": 0.38},
               "save": {"poll_ms": 10.0, "polls": 79,
                        "first1_ns": 3_082_510_000_000,
                        "last1_ns": 3_083_260_000_000,
                        "first0_ns": 3_083_270_000_000,
                        "end_uncertainty_ns": 10_000_000,
                        "status_at_end": "ok"},
               "clone_done_seen_ns": 3_083_180_000_000,
               "drain_end_ns": 3_083_280_000_000,
               "drain_end_reason": "drained",
               "digest_pre": H("digest:hash/one/100/tiny")[:40],
               "digest_dump": H("digest:hash/one/100/tiny")[:40],
               "dump": {"path": f"{rd}/dump.writefree.rdb",
                        "absent_before": True, "bytes": 28_311_600,
                        "sha256": H("dump:F3:writefree"),
                        "inode": 1_048_801, "input_inode": 1_048_790,
                        "check_rdb": {"rc": 0, "tail": ""},
                        "valkey_load": {"rc": 0, "dbsize": 1,
                                        "digest": H("digest:hash/one/100/tiny")[:40],
                                        "log_tail": ""},
                        "expected_dbsize": 1}})
    post = dict(POST_A)
    post.update({"snapshot_clone_done_us": 680000,
                 "snapshot_pump_us_at_clone_done": 40800,
                 "snapshot_pump_calls": 1361,
                 "snapshot_run_elapsed_us": 772000})
    ph["info_pre"] = _info(rd, rep, "pre", "writefree",
                           {"snapshot_clone_bytes": 0,
                            "snapshot_clone_pin_bytes": 0,
                            "snapshot_clones_open": 0,
                            "eventloop_cycles": 700_120,
                            "eventloop_duration_sum": 13_002_557})
    ph["info_post"] = _info(rd, rep, "post", "writefree", post)
    rec["t"] = {"engine_spawn": 3_080_100_000_000,
                "engine_ready": 3_081_350_000_000,
                "load_verified": 3_081_600_000_000,
                "input_renamed": 3_081_601_000_000,
                "sampler_ready": 3_081_760_000_000,
                "control_ready": 3_081_870_000_000,
                "bracket_ready": 3_082_300_000_000,
                "bracket_end": 3_084_110_000_000,
                "engine_stop": 3_084_600_000_000,
                "engine_exit": 3_084_720_000_000}
    rec["void"]["bracket"].update({"start_ns": 3_082_100_000_000,
                                   "ready_ns": 3_082_300_000_000,
                                   "end_ns": 3_084_100_000_000,
                                   "other_pct_of_core": 0.52})
    rec["memory"] = {"grid_ms": 100.0, "skew_max_ms": 50.0,
                     "csv_path": f"{rd}/mem.csv",
                     "csv_sha256": H("mem:" + rep), "sampler_rc": 0,
                     "info_rtt_idle_ms": 0.21, "info_rtt_p99_ms": 0.9,
                     "info_rtt_max_ms": 1.4,
                     "phases": {"writefree": _memwin(
                         3_082_500_000_000, 3_083_280_000_000,
                         131_198_976, 131_198_976, 131_198_976,
                         134_213_632, 134_213_632)}}
    w = rec["memory"]["phases"]["writefree"]
    for key in ("nosave_first_rss_bytes", "nosave_last_rss_bytes",
                "nosave_drift_bytes"):
        w.pop(key, None)
    ph["rdb_saves_before"], ph["rdb_saves_after"] = 0, 1
    records.rederive(rec, real_spec(), golden_ctx())
    return rec


def dg_retest():
    rec = f1_record()
    rec["id"]["purpose"] = "retest"
    rec["id"]["retest_id"] = "rt-1"
    records.rederive(rec, real_spec(), golden_ctx())
    return rec


def dg_dev():
    rec = f1_record()
    ctx = golden_ctx(dev=True)
    rec["prov"]["gate_mode"] = False
    rec["prov"]["overrides"] = {"reps": 1}
    rec["prov"]["argv"] = ["scripts/adr10_rig.py", "run", "--spec",
                           "/srv/adr10/gate-spec.md"]
    for key in ("r9_record_id", "r9_record_sha256", "idle_other_pct_of_core",
                "idle_irq_pct_of_core", "idle_softirq_pct_of_core",
                "idle_kthread_pct_of_core", "idle_steal_pct_of_core"):
        rec["host"].pop(key, None)
    records.rederive(rec, real_spec(), ctx)
    return rec, ctx


def dg_negproof():
    rec = f1_record()
    ctx = golden_ctx()
    ctx["expected_config"] = {"snapshot-min-duty-pct": "1"}
    rec["id"]["purpose"] = "negproof_mutant"
    rec["prov"]["engine_config"]["snapshot-min-duty-pct"] = "1"
    records.rederive(rec, real_spec(), ctx)
    return rec, ctx


def r5_ctx():
    ctx = golden_ctx()
    ctx["manifests"]["hash/one/1024/tiny"] = {
        "manifest_sha256": H("manifest:hash/one/1024/tiny"),
        "rdb_sha256": H("rdb:hash/one/1024/tiny"),
        "S_bytes": 1_070_596_096}
    return ctx


def _set_rd(rec, rep, ctx, win=False):
    rd = (f"D:\\adr10\\run-20261126w\\reps\\{rep}" if win
          else f"/srv/adr10/run-20261126a/reps/{rep}")
    rec["prov"]["rep_dir"] = rd
    rec["prov"]["config_get_path"] = (rd + "\\config-get.txt" if win
                                      else rd + "/config-get.txt")
    return rd


def dg_r5s():
    ctx = r5_ctx()
    rec = f1_record()
    ident = rec["id"]
    ident.update({"row": "R5", "load": "S", "group_index": 1,
                  "config": {"type": "hash", "layout": "one",
                             "size_mib": 1024, "shape": "tiny"},
                  "config_key": "hash/one/1024/tiny"})
    rep = records.rep_id_for(ident)
    rd = _set_rd(rec, rep, ctx)
    rec["prov"]["engine_argv"][4] = rd
    rec["prov"]["dataset"].update({
        "manifest_sha256": H("manifest:hash/one/1024/tiny"),
        "rdb_cache_sha256": H("rdb:hash/one/1024/tiny"),
        "copy_sha256": H("rdb:hash/one/1024/tiny"),
        "input_sha256_after": H("rdb:hash/one/1024/tiny"),
        "S_bytes": 1_070_596_096, "N": 14_315_727,
        "deviation_pct": 0.41})
    rec["phases"] = [rec["phases"][0]]
    ph = rec["phases"][0]
    ph["name"] = "S"
    ph.pop("late_requests", None)
    ph.pop("send_lag", None)
    ph.pop("due_lag", None)
    ph.pop("first_write", None)
    ph.update({"nosave_duration_ns": 1_000_000_000,
               "bgsave": {"send_ns": 3_012_455_000_000,
                          "reply_ns": 3_012_455_412_000,
                          "reply": "Background saving started",
                          "rtt_ms": 0.412},
               "save": {"poll_ms": 10.0, "polls": 79,
                        "first1_ns": 3_012_460_000_000,
                        "last1_ns": 3_013_230_000_000,
                        "first0_ns": 3_013_240_000_000,
                        "end_uncertainty_ns": 10_000_000,
                        "status_at_end": "ok"},
               "clone_done_seen_ns": 3_013_150_000_000,
               "drain_end_ns": 3_013_250_000_000,
               "drain_end_reason": "drained"})
    ph["loadgen"].update({"pipeline": 16,
                          "start_file_ns": 3_002_450_000_000,
                          "measure_start_ns": 3_007_452_000_000,
                          "stop_ns": 3_013_262_000_000, "requests": 168_932})
    ph["segments"] = {
        "nosave": _seg(3_011_455_000_000, 3_012_455_000_000, 61_234, 61234.0),
        "save": _seg(3_012_455_000_000, 3_013_240_000_000, 47_100, 60000.0,
                     1.12, 2.31, 3),
        "drain": _seg(3_013_240_000_000, 3_013_250_000_000, 598, 59800.0)}
    ph["dump"]["inode"] = 1_048_611
    ph["aux_loadgen"] = {
        "mode": "open", "clients": 1, "pipeline": 1, "rate": 1000.0,
        "read_pct": 90.0, "seed": 9,
        "start_file_ns": 3_002_455_000_000,
        "measure_start_ns": 3_007_457_000_000,
        "stop_ns": 3_013_270_000_000, "stop_reason": "stop_file", "rc": 0,
        "requests": 5_820, "reply_errors": 0, "transport_errors": 0,
        "error_samples": [], "records_path": f"{rd}/lg.S.aux.bin",
        "records_sha256": H(f"lg:{rep}:S:aux"),
        "summary_sha256": H(f"lgsum:{rep}:S:aux")}
    ph["aux_segments"] = {
        "nosave": _seg(3_011_455_000_000, 3_012_455_000_000, 1000, 1000.0,
                       0.41, 0.88, 0),
        "save": _seg(3_012_455_000_000, 3_013_240_000_000, 785, 1000.0,
                     0.97, 2.05, 1)}
    ph["aux_late_requests"] = 0
    ph["aux_send_lag"] = {"p50_ms": 0.01, "p99_ms": 0.05, "max_ms": 0.2}
    ph["aux_due_lag"] = {"p50_ms": 0.01, "p99_ms": 0.05, "max_ms": 0.2}
    rec["memory"]["phases"] = {"S": _memwin(
        3_012_455_000_000, 3_013_250_000_000, 131_198_976, 131_203_072,
        131_203_072, 134_217_728, 134_217_728)}
    rec["memory"]["csv_path"] = f"{rd}/mem.csv"
    rec["memory"]["csv_sha256"] = H("mem:" + rep)
    records.rederive(rec, real_spec(), ctx)
    return rec, ctx


def dg_r5l50():
    rec, ctx = dg_r5s()
    ident = rec["id"]
    ident.update({"load": "L50"})
    ph = rec["phases"][0]
    ph["name"] = "L50"
    rep = records.rep_id_for(ident)
    rd = _set_rd(rec, rep, ctx)
    rec["prov"]["engine_argv"][4] = rd
    ph.pop("aux_loadgen", None)
    ph.pop("aux_segments", None)
    ph.pop("aux_late_requests", None)
    ph.pop("aux_send_lag", None)
    ph.pop("aux_due_lag", None)
    ph["loadgen"]["clients"] = 1
    ph["cmdstats_pre_ns"] = 3_012_454_600_000
    ph["cmdstats_pre"] = {"hscan": {"calls": 100, "usec": 4_000_000}}
    ph["cmdstats_at_clone_done_path"] = f"{rd}/cmdstats.L50.cd.txt"
    ph["cmdstats_at_clone_done_sha256"] = H("cmdstats-cd:" + rep)
    ph["cmdstats_at_clone_done"] = {"hscan": {"calls": 112, "usec": 4_600_000}}
    ph["t_ms"] = 50.0
    ph["busy_share"] = 0.8628127696289906
    rec["memory"]["phases"] = {"L50": _memwin(
        3_012_455_000_000, 3_013_250_000_000, 131_198_976, 131_203_072,
        131_203_072, 134_217_728, 134_217_728)}
    records.rederive(rec, real_spec(), ctx)
    return rec, ctx


def dg_w1():
    ctx = golden_ctx(win=True)
    rec = f1_record()
    ident = rec["id"]
    ident.update({"row": "W1", "os": "windows", "host_class": "pc-win",
                  "machine_id_sha256": ctx["machine_id_sha256"],
                  "group_index": 1})
    rep = records.rep_id_for(ident)
    rd = _set_rd(rec, rep, ctx, win=True)
    rec["prov"].update({
        "rep_dir_fstype": "NTFS", "rep_dir_dev": "vol-5A3C9E10",
        "engine_argv": ["/srv/adr10/bin/ferrokv-default", "--port", "7311",
                        "--dir", rd, "--dbfilename", "dump.rdb", "--save", "",
                        "--appendonly", "no", "--enable-debug-command",
                        "local"]})
    rec["phases"] = [rec["phases"][0]]
    ph = rec["phases"][0]
    ph.pop("first_write", None)
    ph.pop("late_requests", None)
    ph.pop("send_lag", None)
    ph.pop("due_lag", None)
    for key in ("snapshot_copy_step_max_pump_wall_us",
                "snapshot_copy_step_max_pump_cpu_us",
                "snapshot_copy_step_max_pump_nvcsw",
                "snapshot_copy_step_max_pump_nivcsw",
                "snapshot_copy_step_max_unpreempted_us"):
        ph["info_post"]["fields"][key] = 0
    rec.pop("memory", None)
    rec["void"].pop("bracket", None)
    rec["host"].pop("affinity", None)
    rec["host"].pop("clk_tck", None)
    for key in ("idle_other_pct_of_core", "idle_irq_pct_of_core",
                "idle_softirq_pct_of_core", "idle_kthread_pct_of_core",
                "idle_steal_pct_of_core"):
        rec["host"].pop(key, None)
    for key in ("sampler_ready", "bracket_ready", "bracket_end"):
        rec["t"].pop(key, None)
    rec["host"]["boot_id_start"] = ctx["boot_id"]
    rec["host"]["boot_id_end"] = ctx["boot_id"]
    rec["t"]["engine_stop"] = 3_016_900_000_000
    rec["t"]["engine_exit"] = 3_017_050_000_000
    records.rederive(rec, real_spec(), ctx)
    return rec, ctx


R4_LAT = (1.62, 1.31, 1.44, 0.21)
R4_REPLY = (":0", ":1", "[1]", ":1")


def _replace_dir(rec, rd):
    rec["prov"]["engine_argv"][4] = rd
    rec["prov"]["config_get_path"] = rd + "/config-get.txt"


def dg_r4():
    ctx = golden_ctx()
    ctx["manifests"]["hash/one_huge/100/tiny"] = {
        "manifest_sha256": H("manifest:hash/one_huge/100/tiny"),
        "rdb_sha256": H("rdb:hash/one_huge/100/tiny"),
        "S_bytes": 222_298_112}
    rec = f1_record()
    ident = rec["id"]
    ident.update({"row": "R4", "config": {"type": "hash",
                                          "layout": "one_huge",
                                          "size_mib": 100, "shape": "tiny"},
                  "config_key": "hash/one_huge/100/tiny", "group_index": 1})
    rep = records.rep_id_for(ident)
    rd = _set_rd(rec, rep, ctx)
    _replace_dir(rec, rd)
    rec["prov"]["dataset"].update({
        "manifest_sha256": H("manifest:hash/one_huge/100/tiny"),
        "rdb_cache_sha256": H("rdb:hash/one_huge/100/tiny"),
        "copy_sha256": H("rdb:hash/one_huge/100/tiny"),
        "input_sha256_after": H("rdb:hash/one_huge/100/tiny"),
        "S_bytes": 222_298_112, "K": 13, "N": 1_398_101})
    base = rec["phases"][0]
    sizes = [16, 8, 4][1 % 3:] + [16, 8, 4][:1]
    sizes = list(records.rotate([16, 8, 4], 1))
    phases = []
    j = 0
    for s in sizes:
        for k in range(4):
            ph = copy.deepcopy(base)
            name = f"R4_{s}_{k}"
            ph["name"] = name
            delta = 7_000_000_000 * j
            ph.pop("late_requests", None)
            ph.pop("send_lag", None)
            ph.pop("due_lag", None)
            ph.pop("first_write", None)
            ph["loadgen"].update({"pipeline": 1, "rate": 0.0,
                                  "read_pct": 90.0,
                                  "start_file_ns": 3_002_450_000_000 + delta,
                                  "measure_start_ns": 3_007_452_000_000 + delta,
                                  "stop_ns": 3_009_262_000_000 + delta})
            ph["bgsave"] = {"send_ns": 3_008_455_000_000 + delta,
                            "reply_ns": 3_008_455_412_000 + delta,
                            "reply": "Background saving started",
                            "rtt_ms": 0.412}
            ph["save"].update({"first1_ns": 3_008_460_000_000 + delta,
                               "last1_ns": 3_009_230_000_000 + delta,
                               "first0_ns": 3_009_240_000_000 + delta})
            ph["clone_done_seen_ns"] = 3_009_150_000_000 + delta
            ph["drain_end_ns"] = 3_009_250_000_000 + delta
            ph["rdb_saves_before"], ph["rdb_saves_after"] = j, j + 1
            ph["dump"] = {"path": f"{rd}/dump.{name}.rdb",
                          "absent_before": True, "bytes": 28_311_604,
                          "sha256": H(f"dump:R4:{j}"),
                          "inode": 1_048_611 + j, "input_inode": 1_048_577,
                          "check_rdb": {"rc": 0, "tail": ""},
                          "valkey_load": {"rc": 0, "dbsize": 13 - j // 4,
                                          "log_tail": ""},
                          "expected_dbsize": 13 - j // 4}
            send = ph["bgsave"]["reply_ns"] + 19_000
            op = {"size_mib": s, "key_index": k,
                  "op": ("HSET", "HDEL", "HEXPIRE", "DEL")[k],
                  "send_ns": send,
                  "reply_ns": send + int(R4_LAT[k] * 1e6),
                  "reply": R4_REPLY[k], "latency_ms": R4_LAT[k],
                  "l1_pre_capture_bytes": 0, "l1_pre_capture_entries": 0}
            if k != 3:
                op["l1_post_capture_bytes"] = s * records.MIB + 64
            ph["r4_op"] = op
            ph["info_post"] = _info(rd, rep, "post", name, dict(POST_A))
            ph["info_pre"] = _info(rd, rep, "pre", name,
                                   {"snapshot_clone_bytes": 0,
                                    "snapshot_clone_pin_bytes": 0,
                                    "snapshot_clones_open": 0,
                                    "eventloop_cycles": 912_334,
                                    "eventloop_duration_sum": 18_220_115})
            phases.append(ph)
            j += 1
    rec["phases"] = phases
    rec["t"] = {"engine_spawn": 3_000_100_000_000,
                "engine_ready": 3_001_350_000_000,
                "load_verified": 3_001_620_000_000,
                "input_renamed": 3_001_621_000_000,
                "sampler_ready": 3_001_780_000_000,
                "control_ready": 3_001_890_000_000,
                "bracket_ready": 3_002_400_000_000,
                "bracket_end": 3_086_415_000_000,
                "engine_stop": 3_086_900_000_000,
                "engine_exit": 3_087_050_000_000}
    rec["void"]["bracket"].update({"start_ns": 3_002_150_000_000,
                                   "ready_ns": 3_002_400_000_000,
                                   "end_ns": 3_086_400_000_000})
    rec["memory"]["phases"] = {}
    for ph in phases:
        rec["memory"]["phases"][ph["name"]] = _memwin(
            ph["bgsave"]["send_ns"], ph["drain_end_ns"], 131_198_976,
            131_203_072, 131_203_072, 134_217_728, 134_217_728)
    rec["memory"]["csv_path"] = f"{rd}/mem.csv"
    rec["memory"]["csv_sha256"] = H("mem:" + rep)
    records.rederive(rec, real_spec(), ctx)
    return rec, ctx


def _wire_phases(base, rd, rep, names, sigmas, engine, lat):
    phases = []
    for j, (name, sigma) in enumerate(zip(names, sigmas)):
        ph = copy.deepcopy(base)
        ph["name"] = name
        delta = 8_000_000_000 * j
        ph.pop("first_write", None)
        ph.pop("late_requests", None)
        ph.pop("send_lag", None)
        ph.pop("due_lag", None)
        ph["loadgen"].update({"start_file_ns": 3_042_200_000_000 + delta,
                              "measure_start_ns": 3_047_203_000_000 + delta,
                              "stop_ns": 3_049_845_000_000 + delta})
        ph["bgsave"] = {"send_ns": 3_048_210_000_000 + delta,
                        "reply_ns": 3_048_213_410_000 + delta,
                        "reply": "Background saving started", "rtt_ms": 3.41}
        ph["save"].update({"first1_ns": 3_048_220_000_000 + delta,
                           "last1_ns": 3_048_820_000_000 + delta,
                           "first0_ns": 3_048_830_000_000 + delta})
        ph["drain_end_ns"] = 3_049_830_000_000 + delta
        ph["drain_end_reason"] = "drained"
        if engine in records.FERRO:
            ph["clone_done_seen_ns"] = ph["bgsave"]["send_ns"] + 695_000_000
        ph["rdb_saves_before"], ph["rdb_saves_after"] = j, j + 1
        if engine == "valkey":
            ph["fork_usec"] = 3185
        else:
            ph.pop("fork_usec", None)
        send = ph["bgsave"]["reply_ns"] + 21_000
        op = {"sigma_mib": sigma, "send_ns": send,
              "reply_ns": send + int(lat[j] * 1e6), "reply": ":0",
              "latency_ms": lat[j]}
        if engine in records.FERRO:
            op.update({"l1_pre_capture_bytes": 0,
                       "l1_pre_capture_entries": 0,
                       "l1_post_capture_bytes": sigma * records.MIB + 128})
        ph["wire_op"] = op
        ph["dump"] = {"path": f"{rd}/dump.{name}.rdb",
                      "absent_before": True, "bytes": 28_311_604,
                      "sha256": H(f"dump:wire:{j}"), "inode": 1_048_700 + j,
                      "input_inode": 1_048_690,
                      "check_rdb": {"rc": 0, "tail": ""},
                      "valkey_load": {"rc": 0, "dbsize": 1, "log_tail": ""},
                      "expected_dbsize": 1}
        phases.append(ph)
    return phases


def dg_r8w_v():
    ctx = golden_ctx()
    rec = f2_record()
    ident = rec["id"]
    ident.update({"row": "R8w", "load": "none", "group_index": 1})
    rep = records.rep_id_for(ident)
    rd = _set_rd(rec, rep, ctx)
    _replace_dir(rec, rd)
    names = ["W8", "W4", "W16"]
    sigmas = [8, 4, 16]
    rec["phases"] = _wire_phases(rec["phases"][0], rd, rep, names, sigmas,
                                 "valkey", (2.95, 1.62, 5.88))
    rec["t"] = {"engine_spawn": 3_040_100_000_000,
                "engine_ready": 3_041_200_000_000,
                "load_verified": 3_041_450_000_000,
                "input_renamed": 3_041_451_000_000,
                "sampler_ready": 3_041_600_000_000,
                "control_ready": 3_041_700_000_000,
                "bracket_ready": 3_042_150_000_000,
                "bracket_end": 3_066_012_000_000,
                "engine_stop": 3_066_700_000_000,
                "engine_exit": 3_066_820_000_000}
    rec["void"]["bracket"].update({"start_ns": 3_041_950_000_000,
                                   "ready_ns": 3_042_150_000_000,
                                   "end_ns": 3_066_000_000_000})
    rec["memory"]["phases"] = {}
    for ph in rec["phases"]:
        rec["memory"]["phases"][ph["name"]] = _memwin(
            ph["bgsave"]["send_ns"], ph["drain_end_ns"], 121_610_240,
            121_634_816, 121_634_816, 121_634_816, 139_460_608, valkey=True)
    for w in rec["memory"]["phases"].values():
        w["ticks"] = 16
    rec["memory"]["csv_path"] = f"{rd}/mem.csv"
    rec["memory"]["csv_sha256"] = H("mem:" + rep)
    records.rederive(rec, real_spec(), ctx)
    return rec, ctx


def dg_r8w_d():
    ctx = golden_ctx()
    rec = f1_record()
    ident = rec["id"]
    ident.update({"row": "R8w", "load": "none", "group_index": 1})
    rep = records.rep_id_for(ident)
    rd = _set_rd(rec, rep, ctx)
    _replace_dir(rec, rd)
    names = ["W8", "W4", "W16"]
    sigmas = [8, 4, 16]
    rec["phases"] = _wire_phases(rec["phases"][0], rd, rep, names, sigmas,
                                 "ferrokv-default", (2.95, 1.62, 5.88))
    rec["t"] = {"engine_spawn": 3_000_100_000_000,
                "engine_ready": 3_001_350_000_000,
                "load_verified": 3_001_620_000_000,
                "input_renamed": 3_001_621_000_000,
                "sampler_ready": 3_001_780_000_000,
                "control_ready": 3_001_890_000_000,
                "bracket_ready": 3_002_400_000_000,
                "bracket_end": 3_066_012_000_000,
                "engine_stop": 3_066_700_000_000,
                "engine_exit": 3_066_820_000_000}
    rec["void"]["bracket"].update({"start_ns": 3_002_150_000_000,
                                   "ready_ns": 3_002_400_000_000,
                                   "end_ns": 3_066_000_000_000})
    rec["memory"]["phases"] = {}
    for ph in rec["phases"]:
        w = _memwin(
            ph["bgsave"]["send_ns"], ph["drain_end_ns"], 131_198_976,
            131_203_072, 131_203_072, 134_217_728, 134_217_728)
        w["ticks"] = 16
        rec["memory"]["phases"][ph["name"]] = w
    rec["memory"]["csv_path"] = f"{rd}/mem.csv"
    rec["memory"]["csv_sha256"] = H("mem:" + rep)
    records.rederive(rec, real_spec(), ctx)
    return rec, ctx


def _golden_cases():
    return {
        "F1": (f1_record(), golden_ctx()),
        "F2": (f2_record(), golden_ctx()),
        "F3": (f3_record(), golden_ctx()),
        "retest": (dg_retest(), golden_ctx()),
        "R5S": dg_r5s(),
        "R5L50": dg_r5l50(),
        "W1": dg_w1(),
        "dev": dg_dev(),
        "negproof": dg_negproof(),
        "R4": dg_r4(),
        "R8wV": dg_r8w_v(),
        "R8wD": dg_r8w_d(),
    }


def _classify(rec, ctx=None, sp=None):
    return records.classify_rep(rec, sp or real_spec(),
                                ctx or golden_ctx(), mechanics)


def test_golden_f1_valkey_and_writefree():
    cases = _golden_cases()
    expected = {"F1": "VALID", "F2": "VALID", "F3": "VALID",
                "retest": "VALID", "R5S": "VALID", "R5L50": "VALID",
                "W1": "VALID", "dev": "VALID", "negproof": "VALID",
                "R4": "VALID", "R8wV": "VALID", "R8wD": "VALID"}
    for name, (rec, ctx) in cases.items():
        got = _classify(rec, ctx)
        assert got["outcome"] == expected[name], (name, got)
    f1 = cases["F1"][0]
    assert f1["id"]["rep_id"] == "513e5da6953c851d"
    assert f1["id"]["order"] == ["ferrokv-default", "ferrokv-thread", "valkey"]
    assert f1["id"]["position"] == 0
    assert f1["phases"][0]["bgsave"]["rtt_ms"] == 0.412
    assert f1["phases"][1]["loadgen"]["rate"] == 30617.0
    assert f1["void"]["bracket"]["bracket_s"] == 14.05
    assert f1["void"]["rep_window"] == {"start_ns": 3_007_455_000_000,
                                        "end_ns": 3_016_120_000_000}
    assert cases["F2"][0]["id"]["rep_id"] == "311da8723980ff0f"
    assert cases["F3"][0]["id"]["rep_id"] == "3bf9fb43bc0b8a49"
    assert cases["retest"][0]["id"]["rep_id"] == "e12abd4ed85b0b6f"
    assert cases["R5S"][0]["id"]["rep_id"] == "83bb29b13cda05cb"
    assert cases["R5L50"][0]["id"]["rep_id"] == "aab30a14e574433c"
    assert cases["W1"][0]["id"]["rep_id"] == "8c3eefa1f24f06b3"
    assert cases["R4"][0]["id"]["rep_id"] == "17b62246c7d13fe8"
    assert cases["R8wV"][0]["id"]["rep_id"] == "6e54cbd6f3ad1c37"
    assert cases["R8wD"][0]["id"]["rep_id"] == "0b4e8005cb39c796"


def test_golden_hand_worked_values():
    f1 = f1_record()
    assert f1["phases"][0]["segments"]["save"]["throughput_ops_s"] == 60000.0
    assert f1["phases"][1]["segments"]["save"]["throughput_ops_s"] == 30612.5
    assert f1["memory"]["phases"]["A"]["skewed_or_missed_pct"] == 0.0
    assert f1["memory"]["phases"]["A"]["nosave_drift_bytes"] == 4096
    assert f1["void"]["control"]["max_gap_ms"] == 0.0
    r5 = dg_r5s()[0]
    assert r5["phases"][0]["aux_segments"]["save"]["throughput_ops_s"] == 1000.0
    l50 = dg_r5l50()[0]
    assert l50["phases"][0]["t_ms"] == 50.0
    assert abs(l50["phases"][0]["busy_share"] - 0.8628127696289906) < 1e-12
    r4 = dg_r4()[0]
    assert [p["name"] for p in r4["phases"]][:4] == \
        ["R4_8_0", "R4_8_1", "R4_8_2", "R4_8_3"]
    assert r4["phases"][0]["r4_op"]["op"] == "HSET"


def _rows():
    return list(records.EXPANDED)


def _pattern(comps):
    out = ''
    for name, marker in comps:
        token = name
        if marker is not None and marker[0] == 'list':
            token += '[*]'
        elif marker is not None and marker[0] == 'map':
            token += '{' + marker[1] + '}'
        out = token if not out else out + '.' + token
    return out


def _resolve_input(comps, base, item):
    if item == "<record>":
        return None
    if not item.startswith("@/"):
        return item.replace("[name=A]", "[*]")
    rest = item[2:]
    up = 0
    while rest.startswith("../"):
        up += 1
        rest = rest[3:]
    if rest == "..":
        up += 1
        rest = ""
    keep = len(base) - up
    cont = _pattern(base[:keep]) if keep > 0 else ""
    rest = rest.replace("[name=A]", "[*]")
    if not rest:
        return cont
    return (cont + "." if cont else "") + rest


def _norm_d_path(path):
    path = path.replace("[{p}]", "[*]").replace("[name=A]", "[*]")
    return path.replace("[0]", "[*]")


def _d_input_paths():
    out = set()
    for comps, row, base in _rows():
        if row.src[0] != "D":
            continue
        for item in row.src[2]:
            if not isinstance(item, str):
                continue
            if item in ("<record>", "lo", "hi",
                        "nosave_start", "send", "first0", "drain_end"):
                continue
            if "." not in item and not item.startswith("@"):
                continue
            path = _resolve_input(comps, base, item)
            if path:
                out.add(_norm_d_path(path))
    return out


def test_mt_1_no_free_feeds():
    for _comps, row, _base in _rows():
        if row.src[0] == "F":
            assert not row.feeds, row.path


def test_mt_2_attested_rules_and_residual_trust():
    rows = {_pattern(comps) for comps, _row, _b in _rows()}
    ctx_keys = set(records.CTX_TABLE)
    d_inputs = _d_input_paths()
    residual = set(records.RESIDUAL_TRUST)
    constraint_ids = {c.id for c in records.CONSTRAINTS}
    for comps, row, base in _rows():
        if row.src[0] == "A_file":
            ev, sha, owner = row.src[1], row.src[2], row.src[3]
            assert ev and sha and owner
            for item in (ev, sha):
                if item.startswith("ctx:"):
                    assert item[4:] in ctx_keys, item
                else:
                    path = _resolve_input(comps, base, item)
                    if path is None:
                        continue
                    norm = _norm_d_path(path)
                    if norm.endswith("[*]") and norm not in rows:
                        norm = norm[:-3]
                    assert norm in rows, (row.path, item, norm)
        if row.src[0] == "A_drv" and row.feeds:
            path = _pattern(comps)
            named = any(tok in constraint_ids for tok in row.feeds)
            if row.kind == "instant":
                assert named or path in residual, (row.path, row.feeds)
            else:
                assert (path in d_inputs or path in residual or named), \
                    (row.path, row.feeds)
    assert isinstance(records.RESIDUAL_TRUST, tuple)
    print("RESIDUAL_TRUST", records.RESIDUAL_TRUST)


def test_mt_3_d_inputs_resolve():
    rows = {_pattern(comps) for comps, _row, _b in _rows()}
    d_rows = {_pattern(comps) for comps, row, _b in _rows()
              if row.src[0] == "D"}
    graph = {}
    for comps, row, _base in _rows():
        if row.src[0] != "D":
            continue
        here = _pattern(comps)
        edges = graph.setdefault(here, set())
        for item in row.src[2]:
            if not isinstance(item, str):
                continue
            if item in ("<record>", "lo", "hi",
                        "nosave_start", "send", "first0", "drain_end"):
                continue
            path = _resolve_input(comps, _base, item)
            if path is None:
                continue
            path = _norm_d_path(path)
            if path.endswith("[*]") and path not in rows:
                path = path[:-3]
            assert path in rows, (row.path, item, path)
            assert path != here, (row.path, item)
            if path in d_rows:
                edges.add(path)

    visiting, done = set(), set()

    def walk(node):
        if node in visiting:
            raise AssertionError("D self-reference at " + node)
        if node in done:
            return
        visiting.add(node)
        for nxt in graph.get(node, ()):
            walk(nxt)
        visiting.discard(node)
        done.add(node)

    for node in graph:
        walk(node)
    assert rows


def test_mt_4_predicate_inputs_are_safe():
    row_by_path = {_pattern(comps): row for comps, row, _b in _rows()}
    pass1 = {"id.row", "id.load", "id.engine", "id.purpose", "id.os",
             "id.config.type", "prov.gate_mode", "phases[*].name",
             "memory.phases{p}"}
    union = set()
    for name, (inputs, _fn) in records.PRED.items():
        for item in inputs:
            union.add(item)
            if item == "memory.phases{p}":
                continue
            row = row_by_path.get(item)
            assert row is not None, (name, item)
            assert row.req is records.R, (name, item, row.req)
            kind = row.kind
            ok = kind == "bool" or (isinstance(kind, tuple)
                                    and kind[0] == "enum")
            assert ok, (name, item, kind)
    assert union <= pass1, union - pass1


def test_mt_5_conditional_rows_are_exercised():
    preds = set()
    for _comps, row, _base in _rows():
        src = row.src
        if isinstance(row.req, tuple) and row.req[0] == "C":
            preds.add(row.req[1])
        if src[0] == "SW":
            preds.add(src[1])
    for name in ("ferrokv", "valkey", "wf", "aux", "r4", "wire", "linux",
                 "lcal", "open", "ferrokv_not_del"):
        assert name in preds, name
    for _name, (rec, ctx) in _golden_cases().items():
        assert _classify(rec, ctx)["outcome"] in records.ENUMS["OUTCOMES"]


def _mt6_applies(cid, rec):
    ident = rec["id"]
    phases = rec["phases"]
    engine = ident["engine"]
    gate = rec["prov"]["gate_mode"]
    bracket = rec.get("void", {}).get("bracket") is not None
    memory = (type(rec.get("memory")) is dict
              and bool(rec["memory"].get("phases")))
    loadgen0 = bool(phases) and phases[0].get("loadgen") is not None
    returns = {
        "C1": True,
        "C2": loadgen0,
        "C3": phases[0]["save"].get("first1_ns") is not None,
        "C4": engine in records.FERRO,
        "C5": phases[0].get("first_write") is not None,
        "C6": len(phases) >= 2,
        "C7": memory,
        "C8": ident["os"] == "linux"
              and type(rec.get("host", {}).get("affinity")) is dict,
        "C9": gate,
        "C10": True,
        "C11": gate,
        "C12": True,
        "C13": all("dump" in ph for ph in phases),
        "C14": bracket,
        "C15": True,
        "C16": bracket,
        "C17": ident["row"] == "R8w" and engine == "ferrokv-default",
        "C18": loadgen0,
        "C19": True,
        "C20": len(phases) >= 2 and loadgen0
               and phases[1].get("loadgen") is not None,
        "C21": bracket,
        "C21b": engine in records.FERRO,
        "C22": bracket,
        "C23": True,
        "C24": engine in records.FERRO
               and phases[0].get("drain_end_reason") == "drained",
        "C25": True,
        "C26": ident["row"] in ("R1", "R2", "R3", "R5", "R8w")
               and ident["config"]["layout"] in ("one", "10k100k", "16k65k"),
        "C27": gate and ident["os"] == "linux",
        "C28": True,
        "C29": True,
        "C29a": rec["exit"].get("returncode") is not None,
        "C30": engine == "valkey",
        "C31": phases[0].get("segments") is not None,
        "C32": memory,
        "C33": any(records.PHASE_ATTR[ph["name"]]["lcal"] for ph in phases),
        "C34": loadgen0,
        "C35": True,
        "C36": any(ph.get("wire_op") is not None
                   or ph.get("r4_op") is not None for ph in phases),
        "C37": records.PHASE_ATTR[phases[0]["name"]]["g15"] and loadgen0,
        "C38": True,
    }
    return returns[cid]


def test_mt_6_every_constraint_has_violate():
    ids = {c.id for c in records.CONSTRAINTS}
    assert set(records.VIOLATE) == ids
    s3_detected = {"C10": "id.position", "C12": "copy_sha256",
                   "C17": "engine_not_in_order",
                   "C35": "engine_config"}
    goldens = _golden_cases()
    hits = {}
    for cid in sorted(ids):
        for name, (rec, ctx) in goldens.items():
            if not _mt6_applies(cid, rec):
                continue
            hits.setdefault(cid, []).append(name)
            if cid == "C38":
                rec = copy.deepcopy(rec)
                ctx = copy.deepcopy(ctx)
                rec["class"] = {"outcome": "VALID", "criterion": None,
                                "reasons": ["tampered"], "missing_fields": [],
                                "voided_clauses": []}
                verdict = records.verify_stored(
                    json.dumps(rec).encode(), real_spec(), ctx, mechanics)
                assert verdict.consistent is False, (cid, name)
                continue
            rec, ctx = records.VIOLATE[cid](
                rec, ctx, records.bind(real_spec()))
            if cid not in s3_detected:
                records.rederive(rec, real_spec(), ctx)
            got = _classify(rec, ctx)
            assert got["outcome"] == "ERROR", (cid, name, got)
            assert not any("internal_validator_fault" in r
                           for r in got["reasons"]), (cid, name)
            mentioned = set()
            for reason in got["reasons"]:
                mentioned.update(re.findall(r"C\d+[ab]?", reason))
            assert mentioned <= {cid}, (cid, name, mentioned, got["reasons"])
            if cid in s3_detected:
                assert any(s3_detected[cid] in r for r in got["reasons"]), \
                    (cid, name, got["reasons"])
            else:
                assert any(cid in r for r in got["reasons"]), \
                    (cid, name, got["reasons"])
    assert set(hits) == ids, ids - set(hits)
    assert len({name for names in hits.values() for name in names}) > 1


def test_mt_7_out_of_kind_values():
    bad = [None, True, False, 5, 5.5, float("nan"), float("inf"),
           float("-inf"), "x", [], {}, 2 ** 63, 10 ** 400]
    for kind in ("hex16", "hex40", "hex64", "uuid", "version",
                 "bool", "instant"):
        for value in bad:
            if kind == "bool" and type(value) is bool:
                continue
            ctx = golden_ctx()
            err = records.kind_error(kind, value, ctx)
            # values that happen to be in-kind are rare; assert most reject
            if kind == "count" and type(value) is int and value >= 0:
                continue
            if kind == "dur_ms" and type(value) in (int, float) \
                    and not isinstance(value, bool) and value == value \
                    and abs(value) != float("inf"):
                continue
            assert err, (kind, value)


def test_mt_8_bind_and_gates():
    sp = real_spec()
    b = records.bind(sp, mechanics)
    assert b["sv"]["grid_ms_ferrokv"] == 100.0
    assert b["sv"]["valkey_grids_ms"] == (100.0, 250.0, 500.0)
    for names in b["sv"]["run_plan_gates"].values():
        for name in names:
            assert name in records.GATE_REQ, name


def test_mt_9_ctx_table_keys():
    used = set()

    def scan_src(src):
        if not isinstance(src, tuple) or not src:
            return
        if src[0] in ("CTX", "CTX_OR"):
            used.add(re.split(r"[\[{.]", src[1])[0])
            if src[0] == "CTX_OR":
                scan_src(src[2])
        elif src[0] == "SW":
            for item in src[1:]:
                scan_src(item)

    for _comps, row, _base in _rows():
        scan_src(row.src)
    for constraint in records.CONSTRAINTS:
        for item in constraint.paths:
            for name in re.findall(r"ctx\.([A-Za-z_][A-Za-z0-9_]*)",
                                   str(item)):
                used.add(name)
    for spec_ in records.KINDS.values():
        for key in ("lo", "hi"):
            expr = spec_.get(key)
            if isinstance(expr, str):
                for name in re.findall(r"ctx\.([A-Za-z_][A-Za-z0-9_]*)",
                                       expr):
                    used.add(name)
    assert used == set(records.CTX_TABLE), (
        used - set(records.CTX_TABLE), set(records.CTX_TABLE) - used)
    for key in ("taskset", "r9_record_sha256"):
        assert key in records.CTX_TABLE


def _feed_decision_names():
    decisions = set(records.ENUMS["OUTCOMES"])
    decisions |= set(records.ENUMS["VOID_CRITERIA"])
    decisions |= set(records.ENUMS["INVALID_REASONS"])
    decisions |= set(records.GATE_REQ)
    decisions |= {"routing", "binding", "cellstate", "r4", "r11",
                  "loadgen", "aux_loadgen"}
    decisions |= {c.id for c in records.CONSTRAINTS}
    decisions |= set(records.DERIVE)
    decisions |= set(records.CTX_TABLE)
    decisions |= {_pattern(comps).split(".")[-1] for comps, _r, _b in _rows()}
    decisions |= {"VOID." + c for c in records.ENUMS["VOID_CRITERIA"]}
    decisions |= {"INVALID." + r for r in records.ENUMS["INVALID_REASONS"]}
    decisions |= {"ERROR.bracket_refused", "cellstate.file_key",
                  "ctx.manifests key", "loadgen.rate[B]",
                  "G1.vref", "G1b.vref", "G2.vref", "G2.l1_scope",
                  "G3.assert", "G4.vref", "G4.drain", "G10.validity",
                  "G10.wire", "G15.c", "G15.writer_bound"}
    return decisions


def _bad_feed_tokens(rows):
    decisions = _feed_decision_names()
    bad = []
    for _comps, row, _base in rows:
        for token in row.feeds:
            if not isinstance(token, str) or not token \
                    or token not in decisions:
                bad.append((row.path, token))
    return bad


def test_mt_10_every_feed_is_a_token():
    assert not _bad_feed_tokens(_rows())


def test_mt_10_typo_feed_is_rejected():
    class Row:
        path = "phases[*].wire_op.latency_ms"
        feeds = ("G4",)

    assert not _bad_feed_tokens([(None, Row(), None)])
    for typo in ("G4.typo", "routing.foo", "VOID.nope",
                 "INVALID.typo", "G15._c", "cellstate.typo"):
        Row.feeds = (typo,)
        assert _bad_feed_tokens([(None, Row(), None)]), typo


def test_mt_11_every_row_has_a_ref():
    for _c, row, _b in _rows():
        assert isinstance(row.ref, str) and row.ref


def test_mt_13_paths_are_unique():
    seen = {}
    for comps, row, _b in _rows():
        key = tuple(comps)
        assert key not in seen, (row.path, seen.get(key))
        seen[key] = row.path


def test_mt_14_bounds():
    ctx = golden_ctx()
    for kind, spec_ in records.KINDS.items():
        if spec_["t"] == "int":
            hi = records._bound(spec_["hi"], ctx)
            assert hi is not None and hi < 2 ** 63, kind
        elif spec_["t"] == "num" and kind != "pct_core":
            hi = records._bound(spec_["hi"], ctx)
            assert hi is not None and math.isfinite(hi), kind
        elif spec_["t"] == "num":
            assert records._bound(spec_["hi"], ctx) is None

    def walk(kind):
        if isinstance(kind, tuple):
            if kind[0] == "list":
                assert kind[3] is not None, kind
                walk(kind[1])
            elif kind[0] == "map":
                assert kind[4] is not None, kind
                walk(kind[1])
                walk(kind[2])

    for _comps, row, _b in _rows():
        walk(row.kind)
    for kind in records.CTX_TABLE.values():
        walk(kind)


def test_mt_15_class_contract():
    for outcome in ("VALID", "ERROR"):
        rec = f1_record() if outcome == "VALID" else None
        if rec is None:
            rec = f1_record()
            rec["id"].pop("row")
            rec["id"]["row"] = "BOGUS"
        got = _classify(rec)
        assert set(got) == {"outcome", "criterion", "reasons",
                            "missing_fields", "voided_clauses"}
        assert got["criterion"] is None or got["outcome"] == "VOID"


def test_mt_16_table_shape():
    value = os.environ.get("ADR10_FIELD_TABLE")
    assert value, "ADR10_FIELD_TABLE is unset"
    path = Path(value)
    assert path.is_file(), f"ADR10_FIELD_TABLE is missing: {path}"
    import ast
    import hashlib
    import ntpath
    import posixpath
    import re
    import adr10_records_table as table

    class _Stub:
        def __getattr__(self, name):
            def call(*_a, **_k):
                raise RuntimeError("spec stub")
            return call

    ns = {name: getattr(table, name) for name in dir(table)
          if not name.startswith("_")}
    ns.update(math=math, re=re, json=json, hashlib=hashlib,
              ntpath=ntpath, posixpath=posixpath, NULLABLE=True,
              ANY="ANY", VALKEY="VALKEY", FERRO=records.FERRO,
              R4_PHASES=records.R4_PHASES, spec=_Stub(),
              SV=records.bind(real_spec(), mechanics)["sv"])
    blocks = re.findall(r"```python\n(.*?)```", path.read_text(), re.S)
    for index, block in enumerate(blocks):
        try:
            tree = ast.parse(block)
        except SyntaxError:
            continue
        for node in tree.body:
            if isinstance(node, (ast.Assign, ast.AnnAssign, ast.FunctionDef,
                                 ast.ClassDef, ast.Import, ast.ImportFrom)):
                module = ast.Module(body=[node], type_ignores=[])
                try:
                    exec(compile(module, f"<field-table:{index}>", "exec"), ns)
                except Exception:
                    pass
    for name in ("FIELDS", "CONSTRAINTS", "PHASES_FOR", "PHASE_ATTR",
                 "CTX_TABLE", "GATE_REQ"):
        assert name in ns, f"field table did not define {name}"

    def render(comps):
        out = ""
        for name, marker in comps:
            token = name
            if marker is not None and marker[0] == "list":
                token += "[*]"
            elif marker is not None and marker[0] == "map":
                token += "{" + marker[1] + "}"
            elif marker is not None and marker[0] == "idx":
                token += "[0]"
            elif marker is not None and marker[0] == "name":
                token += "[name=" + marker[1] + "]"
            out = token if not out else out + "." + token
        return out

    def norm(value):
        if isinstance(value, table.Mount):
            return ("Mount", render(records._parse(value.prefix)))
        if isinstance(value, table.Constraint):
            return ("Constraint", value.id, value.ref, value.form,
                    tuple(value.paths), value.stage)
        if isinstance(value, table.Field):
            return ("Field", value.path)
        if isinstance(value, tuple):
            if value and value[0] == "list":
                return ("list", norm(value[1]), value[2], value[3], value[4])
            if value and value[0] == "map":
                return ("map", norm(value[1]), norm(value[2]), value[3],
                        value[4])
            if value and value[0] == "const":
                return ("const", value[1])
            if value and value[0] == "enum":
                return ("enum", value[1])
            return tuple(norm(item) for item in value)
        if isinstance(value, list):
            return tuple(norm(item) for item in value)
        if isinstance(value, dict):
            return tuple(sorted((str(k), norm(v)) for k, v in value.items()))
        return value

    def expand(table_rows, prefix=None, base=None):
        prefix = [] if prefix is None else prefix
        base = prefix if base is None else base
        out = []
        for entry in table_rows:
            if isinstance(entry, table.Field):
                out.append((prefix + records._parse(entry.path), entry, base))
            elif isinstance(entry, table.Mount):
                sub = prefix + records._parse(entry.prefix)
                out.extend(expand(entry.table, sub, sub))
        return out

    def signature(row):
        return (norm(row.kind), norm(row.req), norm(row.src),
                tuple(row.feeds))

    code_rows = {render(comps): signature(row)
                 for comps, row, _b in _rows()}
    md_rows = {render(comps): signature(row)
               for comps, row, _b in expand(ns["FIELDS"])}
    assert set(code_rows) == set(md_rows), (
        "table/code path sets differ",
        sorted(set(md_rows) - set(code_rows)),
        sorted(set(code_rows) - set(md_rows)))
    for path in code_rows:
        assert code_rows[path] == md_rows[path], (
            path, code_rows[path], md_rows[path])

    code_constraints = [(c.id, c.ref, c.form, tuple(c.paths), c.stage)
                        for c in records.CONSTRAINTS]
    md_constraints = [(c.id, c.ref, c.form, tuple(c.paths), c.stage)
                      for c in ns["CONSTRAINTS"]]
    assert code_constraints == md_constraints

    assert records.PHASE_ATTR == ns["PHASE_ATTR"]

    def norm_ctx(value):
        if isinstance(value, tuple):
            if len(value) == 3 and value[0] == "int":
                return ("int", str(value[1]), str(value[2]))
            return tuple(norm_ctx(item) for item in value)
        if isinstance(value, str):
            match = re.fullmatch(r"int (\S+) <= v < U63", value)
            if match:
                return ("int", match.group(1), "U63")
            return value
        if isinstance(value, dict):
            return tuple(sorted((str(k), norm_ctx(v)) for k, v in value.items()))
        return value

    code_ctx = {k: norm_ctx(v) for k, v in records.CTX_TABLE.items()}
    md_ctx = {k: norm_ctx(v) for k, v in ns["CTX_TABLE"].items()}
    assert code_ctx == md_ctx

    def norm_gate(gates):
        return {key: [(("FERRO" if item[0] == records.FERRO else item[0]),
                       item[1], item[2], item[3])
                      for item in value]
                for key, value in gates.items()}

    assert norm_gate(records.GATE_REQ) == norm_gate(ns["GATE_REQ"])

    sv = records.bind(real_spec(), mechanics)["sv"]
    for row in records.ENUMS["ROWS"]:
        for purpose in records.ENUMS["PURPOSES"]:
            for load in records.ENUMS["LOADS"]:
                for gi in range(6):
                    for ctype in records.ENUMS["TYPES"]:
                        got = records.PHASES_FOR(row, purpose, load, gi,
                                                 ctype, sv)
                        want = ns["PHASES_FOR"](row, purpose, load, gi,
                                                ctype)
                        assert got == want, (row, purpose, load, gi, ctype,
                                             got, want)
    if "RESIDUAL_TRUST" in ns:
        assert tuple(records.RESIDUAL_TRUST) == tuple(ns["RESIDUAL_TRUST"])


def test_mt_17_conditional_present_is_unexpected():
    cases = [
        lambda r: r["phases"][1].__setitem__("first_write", {
            "probe": {"cmd": "HSET", "key": "k", "send_ns": 1,
                      "reply_ns": 1, "reply": ":0", "latency_ms": 0.0},
            "per_key": [{"key_index": 0, "src": "probe", "send_ns": 1,
                         "latency_ms": 0.0}], "first_write_ms": 0.0}),
        lambda r: r["phases"][0].__setitem__("fork_usec", 1),
        lambda r: r["phases"][0].__setitem__("digest_pre", "a" * 40),
        lambda r: r["phases"][0].__setitem__(
            "late_requests", 0),
    ]
    for mutate in cases:
        rec = f1_record()
        mutate(rec)
        got = _classify(rec)
        assert got["outcome"] == "ERROR"
        assert any("unexpected_conditional" in reason
                   for reason in got["reasons"]), got


def test_mt_18_no_internal_fault_across_golds_and_fuzz():
    for _name, (rec, ctx) in _golden_cases().items():
        got = _classify(rec, ctx)
        assert not any("internal_validator_fault" in r for r in got["reasons"])
    for rec, mutate in ((f1_record(), lambda r: r["id"].__setitem__("row", 5)),
                        (f1_record(), lambda r: r.__setitem__("phases", None))):
        mutate(rec)
        got = _classify(rec)
        assert not any("internal_validator_fault" in r for r in got["reasons"])


def test_mt_19_s0_rejects_tamper_channels():
    sp = real_spec()
    ctx = golden_ctx()
    cases = [b'{"a":NaN}', b'{"a":Infinity}',
             b'{"a":1,"a":2}', b'\xff\xfe', b'x' * (64 * 1024 * 1024 + 1),
             b'[' * 100_000 + b']' * 100_000,
             b'{"a":' + b'9' * 5000 + b'}']
    for raw in cases:
        v = records.verify_stored(raw, sp, ctx, mechanics)
        assert v.derived_class["outcome"] == "ERROR"
        assert not v.usable
        assert v.derived_class["reasons"][0].startswith("s0:")


def test_expected_config_per_key_fallback():
    rec, ctx = dg_negproof()
    assert ctx["expected_config"] == {"snapshot-min-duty-pct": "1"}
    assert _classify(rec, ctx)["outcome"] == "VALID"
    rec, ctx = dg_negproof()
    rec["prov"]["engine_config"]["snapshot-slice-us"] = "40"
    got = _classify(rec, ctx)
    assert got["outcome"] == "ERROR"
    assert any("snapshot-slice-us" in r for r in got["reasons"])
    rec, ctx = dg_negproof()
    ctx["expected_config"] = {}
    got = _classify(rec, ctx)
    assert got["outcome"] == "ERROR"
    assert any("snapshot-min-duty-pct" in r for r in got["reasons"])


def test_public_entry_guards_and_validate_mode():
    sp, ctx = real_spec(), golden_ctx()
    bad = {"id": {}}
    assert records.rederive(bad, None, ctx) is bad
    fault = records.rep_id_for({})
    assert fault.startswith("internal_validator_fault:")
    assert records.validate(f1_record(), sp, ctx, mechanics,
                            "assembled")[0] is True
    stored = f1_record()
    stored["class"] = _classify(stored, ctx)
    assert records.validate(stored, sp, ctx, mechanics, "stored")[0] is True
    assert records.validate(f1_record(), sp, ctx, mechanics,
                            "stored")[0] is False
    assembled_with_class = f1_record()
    assembled_with_class["class"] = _classify(assembled_with_class, ctx)
    ok, _missing, invalid = records.validate(
        assembled_with_class, sp, ctx, mechanics, "assembled")
    assert not ok and any("class" in r for r in invalid)
    try:
        records.validate(f1_record(), sp, ctx, mechanics, "bogus")
    except records.RecordError:
        pass
    else:
        raise AssertionError("unknown mode must raise RecordError")


def _instances(comps, root):
    out = []
    def step(idx, cur, concrete, ph, p, k):
        if idx == len(comps):
            out.append((cur, concrete, ph, p, k))
            return
        name, marker = comps[idx]
        if not isinstance(cur, dict) or name not in cur:
            return
        val = cur[name]
        last = idx == len(comps) - 1
        if marker is None:
            if last:
                out.append((val, concrete + [name], ph, p, k))
            else:
                step(idx + 1, val, concrete + [name], ph, p, k)
        elif marker[0] == "list":
            if not isinstance(val, list):
                return
            for i, item in enumerate(val):
                nph = item if (name == "phases" and isinstance(item, dict)) else ph
                if last:
                    out.append((item, concrete + [name, i], nph, p, k))
                else:
                    step(idx + 1, item, concrete + [name, i], nph, p, k)
        elif marker[0] == "map":
            if not isinstance(val, dict):
                return
            for key, item in val.items():
                np = key if marker[1] == "p" else p
                nk = key if marker[1] == "k" else k
                if last:
                    out.append((item, concrete + [name, key], ph, np, nk))
                else:
                    step(idx + 1, item, concrete + [name, key], ph, np, nk)
    step(0, root, [], None, None, None)
    return out


def _set(rec, concrete, value):
    cur = rec
    for part in concrete[:-1]:
        cur = cur[part]
    cur[concrete[-1]] = value


def _delete(rec, concrete):
    cur = rec
    for part in concrete[:-1]:
        cur = cur[part]
    del cur[concrete[-1]]


def _out_of_kind(kind):
    if kind in records.STR_KINDS:
        return [None, 5, []]
    if kind == "bool":
        return [None, 5, "x"]
    if isinstance(kind, tuple) and kind[0] in ("enum", "const"):
        return [None, 5, "zzz"]
    return [None, True, "x"]


def test_fuzz_generated_rules_a_to_g():
    sp = real_spec()
    ctx = golden_ctx()
    rec0 = f1_record()
    survivors = set()
    d_inputs = _d_input_paths()
    for comps, row, _base in _rows():
        if row.src[0] == "D" and row.src[1] == "classify":
            continue
        if isinstance(row.kind, (list, tuple)) and isinstance(row.kind, tuple) \
                and row.kind[0] in ("list", "map"):
            continue
        if row.kind == records.OBJ:
            continue
        for _val, concrete, _ph, _p, _k in _instances(comps, rec0):
            if not concrete or concrete[0] == "class":
                continue
            for bad in _out_of_kind(row.kind):
                rec = copy.deepcopy(rec0)
                _set(rec, concrete, bad)
                got = _classify(rec, ctx, sp)
                assert got["outcome"] == "ERROR", (row.path, bad, got)
                assert not any("internal_validator_fault" in r
                               for r in got["reasons"])
            if row.req is records.R or (isinstance(row.req, tuple)
                                        and row.req[0] == "C"):
                rec = copy.deepcopy(rec0)
                try:
                    _delete(rec, concrete)
                except KeyError:
                    pass
                else:
                    got = _classify(rec, ctx, sp)
                    assert got["outcome"] == "ERROR", (row.path, "delete")
            if row.src[0] in ("A_file", "A_drv", "F"):
                old = _instances(comps, rec0)
                val = next(v for v, c, *_ in old if c == concrete)
                if type(val) is int and not isinstance(val, bool):
                    candidates = (val * 2, 0, val + 1)
                elif type(val) is float:
                    candidates = (val * 2.0, 0.0, val + 1.0)
                elif type(val) is str:
                    candidates = (val + "x",)
                elif type(val) is bool:
                    candidates = (not val,)
                else:
                    continue
                every_valid = True
                for new in candidates:
                    if new == val:
                        continue
                    rec = copy.deepcopy(rec0)
                    _set(rec, concrete, new)
                    got = _classify(rec, ctx, sp)
                    assert not any("internal_validator_fault" in r
                                   for r in got["reasons"])
                    if got["outcome"] != "VALID":
                        every_valid = False
                if every_valid:
                    survivors.add(_pattern(comps))
    loose = {_pattern(comps) for comps, row, _b in _rows()
             if row.src[0] in ("A_file", "A_drv", "F")}
    allowed = loose - d_inputs
    assert survivors <= allowed, survivors - allowed
    print("FUZZ_SURVIVORS", sorted(survivors))
    print("RESIDUAL_TRUST", records.RESIDUAL_TRUST)


def test_class_contract_keys_and_criterion_rules():
    for name, (rec, ctx) in _golden_cases().items():
        got = _classify(rec, ctx)
        assert set(got) == {"outcome", "criterion", "reasons",
                            "missing_fields", "voided_clauses"}
        if got["outcome"] == "VOID":
            assert got["criterion"] in records.ENUMS["VOID_CRITERIA"]
        else:
            assert got["criterion"] is None
        if got["outcome"] != "VOID":
            assert got["voided_clauses"] == []


def test_verify_stored_three_way():
    sp, ctx = real_spec(), golden_ctx()
    rec = f1_record()
    derived = _classify(rec, ctx)
    rec["class"] = derived
    raw = json.dumps(rec).encode()
    v = records.verify_stored(raw, sp, ctx, mechanics)
    assert v.consistent and v.usable and v.stored_class == derived

    broken = f1_record()
    del broken["phases"][0]["dump"]["absent_before"]
    derived_err = _classify(broken, ctx)
    broken["class"] = derived_err
    v = records.verify_stored(json.dumps(broken).encode(), sp, ctx, mechanics)
    assert v.consistent and not v.usable
    assert v.derived_class["outcome"] == "ERROR"

    tampered = f1_record()
    tampered["class"] = derived
    tampered["class"] = dict(derived, reasons=["tampered"])
    v = records.verify_stored(json.dumps(tampered).encode(), sp, ctx, mechanics)
    assert not v.consistent and not v.usable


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
                   criterion=None, rep_id="r", reasons=None):
    payload = {"attempt_no": number, "rep_id": rep_id,
               "engine": engine, "cells": list(cells),
               "outcome": outcome, "criterion": criterion}
    if reasons is not None:
        payload["reasons"] = list(reasons)
    return ("rep_done", payload)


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


def test_cellstate_rig_perturbed_counts_under_invalid_rep_cap():
    # A1-N2: rig_perturbed is an ordinary INVALID reason under invalid_rep_cap.
    loaded = real_spec()
    events = chained_events(
        cell_event_attempt(),
        cell_event_rep(1, "INVALID", reasons=["rig_perturbed"]),
        cell_event_rep(1, "INVALID", reasons=["rig_perturbed"]),
        cell_event_rep(1, "INVALID", reasons=["rig_perturbed"]),
    )
    state = cellstate.fold(events, loaded)
    assert state["integrity"] == [], state["integrity"]
    assert state["stop_run"] is False
    assert state["cells"]["c"]["state"] == "RIG_BLOCKED"
    assert state["cells"]["c"]["invalid"]["ferrokv-default"] == 3
    assert state["cells"]["c"]["invalid_reasons"] == ["rig_perturbed"] * 3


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
                               clock=iter(range(1, 1000)).__next__,
                               ctx=golden_ctx())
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
                               clock=iter(range(1, 100)).__next__,
                               ctx=golden_ctx())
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


def test_cellstate_retest_required_cannot_lower_the_multiplier():
    loaded = real_spec()
    complete = (cell_event_attempt(), cell_event_rep(1, "VALID"),
                ("attempt_complete", {"attempt_no": 1}))
    declared = ("retest_declared", {"retest_id": "t1", "cells": ["c"]})
    retest = cell_event_attempt(number=2, reps=1)
    retest = (retest[0], dict(retest[1], retest_id="t1",
                              required={"c": {"ferrokv-default": 1}}))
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


def test_cellstate_attempt_reps_must_be_a_positive_integer():
    loaded = real_spec()
    cases = {
        "missing": ("attempt_start", {"attempt_no": 1, "cells": ["c"],
                                      "engines": ["ferrokv-default"]}),
        "zero": cell_event_attempt(reps=0),
        "negative": cell_event_attempt(reps=-1),
        "string": cell_event_attempt(reps="1"),
        "bool": cell_event_attempt(reps=True),
    }
    for name, attempt in cases.items():
        state = cellstate.fold(chained_events(attempt), loaded)
        assert any("positive integer" in reason
                   for reason in state["integrity"]), (name, state["integrity"])
        if "c" in state["cells"]:
            assert state["cells"]["c"]["state"] == "ERROR", name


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


def test_cellstate_missing_trailing_newline_keeps_the_anchored_event():
    loaded = real_spec()
    root = scratch_dir("no-trailing-newline")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1, ctx=golden_ctx())
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    events = store.load_events()
    second = store._new_event(cellstate.HEARTBEAT,
                              {"marker": "anchored-no-newline"}, events)
    data = b"".join(cellstate.canonical_json(event) + b"\n"
                    for event in events) + cellstate.canonical_json(second)
    store.events_path.write_bytes(data)
    store._write_head(2, cellstate.event_digest(second))
    loaded_events = store.load_events()
    assert [event["type"] for event in loaded_events] == [
        cellstate.ATTEMPT_START, cellstate.HEARTBEAT]
    assert loaded_events[-1]["payload"]["marker"] == "anchored-no-newline"
    assert store.events_path.read_bytes() == data, "the read path modified the log"
    assert not list(store.dir.glob("events.repaired-*"))
    store.append(cellstate.HEARTBEAT, {"marker": "after"})
    raw = store.events_path.read_bytes()
    assert raw.endswith(b"\n")
    parsed = [json.loads(line) for line in raw.split(b"\n")[:-1]]
    assert [event["seq"] for event in parsed] == [1, 2, 3]
    assert parsed[-1]["payload"]["marker"] == "after"


def test_cellstate_read_events_never_writes():
    loaded = real_spec()
    root = scratch_dir("read-only")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1, ctx=golden_ctx())
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    events = store.load_events()
    second = store._new_event(cellstate.HEARTBEAT, {"n": 2}, events)
    data = b"".join(cellstate.canonical_json(event) + b"\n" for event in events)
    store.events_path.write_bytes(data + cellstate.canonical_json(second) + b"\n")
    before = store.events_path.read_bytes()
    inode = store.events_path.stat().st_ino
    head_before = store._read_head()
    got = store.read_events()
    assert [event["seq"] for event in got] == [1, 2]
    assert store.events_path.read_bytes() == before
    assert store.events_path.stat().st_ino == inode
    assert store._read_head() == head_before
    assert not list(store.dir.glob("*.tmp"))


def test_cellstate_torn_tail_is_an_integrity_error_and_writes_nothing():
    loaded = real_spec()
    root = scratch_dir("torn-tail")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1, ctx=golden_ctx())
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    damaged = store.events_path.read_bytes() + b'{"seq":2,"torn":'
    store.events_path.write_bytes(damaged)
    inode = store.events_path.stat().st_ino
    for reader in (store.load_events, store.read_events):
        try:
            reader()
        except cellstate.IntegrityError as exc:
            assert str(exc) == "torn_tail", exc
        else:
            raise AssertionError("a torn tail was accepted")
        assert store.events_path.read_bytes() == damaged
        assert store.events_path.stat().st_ino == inode
        assert not list(store.dir.glob("events.repaired-*"))


def test_cellstate_fold_reports_torn_tail_as_rig_broken():
    loaded = real_spec()
    root = scratch_dir("torn-tail-fold")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1, ctx=golden_ctx())
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    damaged = store.events_path.read_bytes() + b'{"seq":2,"torn":'
    store.events_path.write_bytes(damaged)
    state = store.fold()
    assert state["torn_tail"] is True
    assert state["stop_run"] is True
    assert state["stop_reason"] == "torn_tail"
    assert state["cells"]["c"]["state"] == "RIG_BROKEN"
    assert store.events_path.read_bytes() == damaged
    assert not list(store.dir.glob("events.repaired-*"))


def test_cellstate_repair_torn_tail_writes_a_new_file_with_the_repair_event():
    loaded = real_spec()
    root = scratch_dir("repair-new-file")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1, ctx=golden_ctx())
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    original = store.events_path.read_bytes()
    torn = b'{"seq":2,"torn":'
    damaged = original + torn
    store.events_path.write_bytes(damaged)
    inode = store.events_path.stat().st_ino
    new_path = cellstate.repair_torn_tail(
        store.events_path, boot_id="boot-a", pid=1, clock=lambda: 5)
    assert new_path.name == "events.repaired-2-1"
    assert store.events_path.read_bytes() == damaged
    assert store.events_path.stat().st_ino == inode
    parsed = [json.loads(line) for line in new_path.read_bytes().splitlines()]
    assert len(parsed) == 2
    assert parsed[0] == json.loads(original.splitlines()[0])
    assert parsed[-1]["type"] == cellstate.REPAIR
    assert parsed[-1]["payload"]["reason"] == "torn_tail"
    assert parsed[-1]["payload"]["dropped_sha256"] == \
        cellstate.sha256_bytes(torn)
    assert new_path.read_bytes().endswith(b"\n")
    cellstate.verify_chain(parsed)
    assert not list(store.dir.glob("*.tmp"))


def test_cellstate_dev_startup_repairs_a_torn_tail():
    loaded = real_spec()
    root = scratch_dir("dev-repair")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1, ctx=golden_ctx())
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    damaged = store.events_path.read_bytes() + b'{"seq":2,"torn":'
    store.events_path.write_bytes(damaged)
    interrupted, recovered = store.startup(gate_mode=False)
    assert interrupted is None
    assert recovered == []
    assert (store.dir / "events.repaired-2-1").exists()
    assert store.events_path.read_bytes() == damaged


def test_cellstate_repeated_dev_startup_never_overwrites_a_repair():
    loaded = real_spec()
    root = scratch_dir("dev-repair-twice")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1, ctx=golden_ctx())
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    damaged = store.events_path.read_bytes() + b'{"seq":2,"torn":'
    store.events_path.write_bytes(damaged)
    store.startup(gate_mode=False)
    first = store.dir / "events.repaired-2-1"
    assert first.exists()
    first_bytes = first.read_bytes()
    first_inode = first.stat().st_ino
    second = store.startup(gate_mode=False)
    assert second == (None, [])
    assert (store.dir / "events.repaired-2-2").exists()
    assert first.read_bytes() == first_bytes
    assert first.stat().st_ino == first_inode
    assert sorted(path.name for path in store.dir.glob("events.repaired-*")) \
        == ["events.repaired-2-1", "events.repaired-2-2"]
    assert store.events_path.read_bytes() == damaged


def test_cellstate_gate_startup_torn_tail_returns_rig_broken_and_writes_nothing():
    loaded = real_spec()
    root = scratch_dir("gate-torn-startup")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1, ctx=golden_ctx())
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    damaged = store.events_path.read_bytes() + b'{"seq":2,"torn":'
    store.events_path.write_bytes(damaged)
    before = _dir_snapshot(store.dir)
    state = store.startup(gate_mode=True)
    assert isinstance(state, dict)
    assert state["torn_tail"] is True
    assert state["stop_run"] is True
    assert state["stop_reason"] == "torn_tail"
    assert state["cells"]["c"]["state"] == "RIG_BROKEN"
    assert _dir_snapshot(store.dir) == before
    assert not list(store.dir.glob("events.repaired-*"))


def _dir_snapshot(directory):
    snapshot = {}
    for path in sorted(directory.rglob("*")):
        if path.is_file():
            snapshot[str(path.relative_to(directory))] = (
                path.stat().st_ino, path.read_bytes())
    return snapshot


def test_cellstate_load_events_is_read_only():
    loaded = real_spec()
    root = scratch_dir("load-read-only")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1, ctx=golden_ctx())
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    events = store.load_events()
    second = store._new_event(cellstate.HEARTBEAT, {"n": 2}, events)
    with open(store.events_path, "ab") as handle:
        handle.write(cellstate.canonical_json(second) + b"\n")
    assert store._read_head()[0] == 1
    before = _dir_snapshot(store.dir)
    got = store.load_events()
    assert [event["seq"] for event in got] == [1, 2]
    assert _dir_snapshot(store.dir) == before
    assert store._read_head()[0] == 1
    store.advance_anchor()
    assert store._read_head()[0] == 2
    assert store.events_path.read_bytes() == before["events.jsonl"][1]


def test_cellstate_torn_middle_line_is_an_integrity_error():
    loaded = real_spec()
    root = scratch_dir("torn-middle")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1, ctx=golden_ctx())
    event1 = store.attempt_start(cells=["c"], engines=["ferrokv-default"],
                                 reps=1)
    event2 = store._new_event(cellstate.HEARTBEAT, {"marker": "target"},
                              [event1])
    event3 = store._new_event(cellstate.HEARTBEAT, {"marker": "distinct"},
                              [event1, event2])
    truncated = cellstate.canonical_json(event2)[:-3]
    data = (cellstate.canonical_json(event1) + b"\n" + truncated + b"\n"
            + cellstate.canonical_json(event3) + b"\n")
    store.events_path.write_bytes(data)
    assert json.loads(cellstate.canonical_json(event3))["seq"] == 3
    try:
        store.load_events()
    except cellstate.IntegrityError:
        pass
    else:
        raise AssertionError("a torn middle line was accepted")
    assert store.events_path.read_bytes() == data


def test_cellstate_read_head_catches_recursion_error():
    loaded = real_spec()
    root = scratch_dir("head-recursion")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1, ctx=golden_ctx())
    store.head_path.write_bytes(b'{"seq":1,"sha256":"x"}\n')
    original = cellstate.json.loads

    def deep(*args, **kwargs):
        raise RecursionError("simulated deep document")

    cellstate.json.loads = deep
    try:
        try:
            store._read_head()
        except cellstate.IntegrityError:
            pass
        except RecursionError:
            raise AssertionError("RecursionError escaped _read_head")
        else:
            raise AssertionError("a recursive head was accepted")
    finally:
        cellstate.json.loads = original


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
                                    group_id="group", boot_id="boot-a", pid=1,
                                    ctx=golden_ctx())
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
    attempt = cell_event_attempt()
    cases = {
        "calib-no-cell": chained_events(
            ("calibration_fail", {"reason": "load_calibration"})),
        "calib-wrong-cell": chained_events(
            ("calibration_fail", {"cell": 7})),
        "blocked-no-cells": chained_events(
            ("rig_blocked", {"who": "pc"})),
        "blocked-no-who": chained_events(
            ("rig_blocked", {"cells": ["c"]})),
        "superseded-no-cell": chained_events(
            ("superseded", {"by": "x"})),
        "attempt-start-no-number": chained_events(
            ("attempt_start", {"reps": 1, "cells": ["c"],
                               "engines": ["e"]})),
        "attempt-start-no-reps": chained_events(
            ("attempt_start", {"attempt_no": 1, "cells": ["c"],
                               "engines": ["e"]})),
        "attempt-start-wrong-cells": chained_events(
            ("attempt_start", {"attempt_no": 1, "reps": 1,
                               "cells": "c", "engines": ["e"]})),
        "complete-no-number": chained_events(
            attempt, ("attempt_complete", {})),
        "interrupted-no-number": chained_events(
            attempt, ("attempt_interrupted", {"kind": "same_boot_abort"})),
        "interrupted-bad-kind": chained_events(
            attempt, ("attempt_interrupted", {"attempt_no": 1,
                                              "kind": "meteor"})),
        "rep-done-wrong-cells": chained_events(
            attempt, ("rep_done", {"attempt_no": 1, "outcome": "VALID",
                                   "cells": "c", "engine": "e"})),
        "retest-declared-no-cells": chained_events(
            ("retest_declared", {"retest_id": "t1"})),
        "unknown-outcome": chained_events(
            cell_event_attempt(), cell_event_rep(1, "BOGUS")),
    }
    for name, events in cases.items():
        state = cellstate.fold(events, loaded)
        assert state["integrity"], name


def test_cellstate_required_values_are_typed():
    loaded = real_spec()

    def completed(required):
        attempt = ("attempt_start", {"attempt_no": 1, "reps": 1,
                                     "engines": ["ferrokv-default"],
                                     "cells": ["c"], "purpose": "gate",
                                     "required": required})
        return chained_events(attempt, cell_event_rep(1, "VALID"),
                              ("attempt_complete", {"attempt_no": 1}))

    cases = {
        "string": {"c": {"ferrokv-default": "x"}},
        "none": {"c": {"ferrokv-default": None}},
        "list": {"c": {"ferrokv-default": [1]}},
        "negative": {"c": {"ferrokv-default": -1}},
        "non-string-engine": {"c": {7: 1}},
        "non-dict-cell": {"c": 1},
    }
    for name, required in cases.items():
        try:
            state = cellstate.fold(completed(required), loaded)
        except TypeError:
            raise AssertionError(f"{name} required raised TypeError")
        assert any("required" in reason for reason in state["integrity"]), \
            (name, state["integrity"])
        assert state["cells"]["c"]["state"] == "ERROR", name


def test_cellstate_append_takes_an_exclusive_lock():
    loaded = real_spec()
    root = scratch_dir("append-lock")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1, ctx=golden_ctx())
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
                               boot_id="boot-a", pid=1, ctx=golden_ctx())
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
                                  pid=4242, ctx={})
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
                               boot_id="boot-a", pid=1, ctx=golden_ctx())
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    crash_between_rep_and_event(root, "rep-orphan", full_rep_record())
    recovered = store.recover_orphans()
    assert recovered and recovered[0]["reason"] == "tampered"
    state = store.fold()
    assert state["integrity"] == [], state["integrity"]
    assert state["quarantined"][0]["rep_id"] == "rep-orphan"
    assert state["cells"]["c"]["state"] == "RUNNING"
    assert state["cells"]["c"]["valid"] == {}


def test_cellstate_gate_mode_quarantines_even_with_a_resolver():
    loaded = real_spec()
    root = scratch_dir("crash-gate-quarantine")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1, ctx=golden_ctx())
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    crash_between_rep_and_event(root, "rep-gate", full_rep_record())
    recovered = store.recover_orphans(
        resolver=lambda rep_id: {"cells": ["c"],
                                 "engine": "ferrokv-default",
                                 "attempt_no": 1})
    assert recovered and recovered[0]["reason"] == "tampered"
    assert recovered[0].get("adopt") is None
    state = store.fold()
    assert state["integrity"] == [], state["integrity"]
    assert state["quarantined"][0]["rep_id"] == "rep-gate"
    assert state["cells"]["c"]["valid"] == {}
    assert state["cells"]["c"]["state"] == "RUNNING"


def _stored_golden_record(rec=None):
    """A full golden rep with its derived class written into `class`."""
    sp, ctx = real_spec(), golden_ctx()
    rec = f1_record() if rec is None else rec
    derived = records.classify_rep(rec, sp, ctx, mechanics)
    rec["class"] = derived
    return sp, ctx, rec, derived


def _orphan_store(name, sp, ctx, rep_id, raw):
    root = scratch_dir(name)
    store = cellstate.CellStore(root, sp, run_id="run", group_id="group",
                                boot_id="boot-a", pid=1, ctx=ctx)
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    store.write_rep(rep_id, raw)
    return store


def _adopt_resolver(rep_id):
    return {"cells": ["c"], "engine": "ferrokv-default", "attempt_no": 1}


def test_cellstate_dev_mode_adopts_a_full_valid_golden():
    sp, ctx, rec, derived = _stored_golden_record()
    assert derived["outcome"] == "VALID"
    store = _orphan_store("r3b-adopt-valid", sp, ctx, F1_REP_ID,
                          json.dumps(rec).encode())
    recovered = store.recover_orphans(_adopt_resolver, gate_mode=False)
    assert recovered and recovered[0]["adopt"] is True
    assert recovered[0]["outcome"] == "VALID"
    state = store.fold()
    assert state["integrity"] == [], state["integrity"]
    assert state["quarantined"] == []
    assert state["cells"]["c"]["valid"]["ferrokv-default"] == 1
    store.complete_attempt(1)
    state = store.fold()
    assert state["cells"]["c"]["state"] == "COMPLETE"


def test_cellstate_r3b_gate_mode_adopts_a_usable_record():
    sp, ctx, rec, derived = _stored_golden_record()
    store = _orphan_store("r3b-adopt-gate", sp, ctx, F1_REP_ID,
                          json.dumps(rec).encode())
    recovered = store.recover_orphans(_adopt_resolver, gate_mode=True)
    assert recovered and recovered[0]["adopt"] is True
    assert recovered[0]["outcome"] == derived["outcome"] == "VALID"
    state = store.fold()
    assert state["integrity"] == [], state["integrity"]
    assert state["cells"]["c"]["valid"]["ferrokv-default"] == 1


def test_cellstate_r3b_two_key_fake_record_is_quarantined():
    sp, ctx = real_spec(), golden_ctx()
    fake = {"schema": "adr10.rep/v1",
            "class": {"outcome": "VALID", "criterion": None, "reasons": [],
                      "missing_fields": [], "voided_clauses": []}}
    store = _orphan_store("r3b-two-key", sp, ctx, "fake",
                          json.dumps(fake).encode())
    recovered = store.recover_orphans(_adopt_resolver)
    assert recovered[0].get("adopt") is None
    assert recovered[0]["reason"] == "tampered"
    state = store.fold()
    assert state["quarantined"][0]["rep_id"] == "fake"
    assert state["cells"]["c"]["valid"] == {}


def test_cellstate_r3b_tampered_record_is_quarantined_as_tampered():
    sp, ctx, rec, _derived = _stored_golden_record()
    raw = json.dumps(rec).encode()
    old = ctx["run_id"].encode()
    needle = b'"run_id": "' + old + b'"'
    assert needle in raw
    new = old[:-1] + (b"b" if old[-1:] != b"b" else b"a")
    changed = raw.replace(needle, b'"run_id": "' + new + b'"', 1)
    assert len(changed) == len(raw) and changed != raw
    store = _orphan_store("r3b-tampered", sp, ctx, F1_REP_ID, changed)
    recovered = store.recover_orphans(_adopt_resolver)
    assert recovered[0].get("adopt") is None
    assert recovered[0]["reason"] == "tampered"


def test_cellstate_r3b_faithful_error_record_is_quarantined_with_reason():
    rec = f1_record()
    del rec["phases"][0]["dump"]["absent_before"]
    sp, ctx, rec, derived = _stored_golden_record(rec)
    assert derived["outcome"] == "ERROR"
    assert derived["reasons"]
    store = _orphan_store("r3b-faithful-error", sp, ctx, F1_REP_ID,
                          json.dumps(rec).encode())
    recovered = store.recover_orphans(_adopt_resolver)
    assert recovered[0].get("adopt") is None
    assert recovered[0]["reason"] == derived["reasons"][0]
    state = store.fold()
    assert state["cells"]["c"]["valid"] == {}


def test_cellstate_r3b_rep_done_outcome_mismatch_is_an_integrity_error():
    sp, ctx, rec, derived = _stored_golden_record()
    assert derived["outcome"] == "VALID"
    root = scratch_dir("r3b-mismatch")
    store = cellstate.CellStore(root, sp, run_id="run", group_id="group",
                                boot_id="boot-a", pid=1, ctx=ctx)
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    sha = store.write_rep(F1_REP_ID, json.dumps(rec).encode())
    store.rep_done(F1_REP_ID, sha, "INVALID", cells=["c"],
                   engine="ferrokv-default", attempt_no=1)
    state = store.fold()
    assert any("rep_done_outcome_mismatch" in item
               for item in state["integrity"]), state["integrity"]
    assert state["cells"]["c"]["state"] == "ERROR"


def test_cellstate_r3b_fold_never_adopts_a_caller_descriptor():
    loaded = real_spec()
    events = chained_events(cell_event_attempt())
    descriptor = {
        "rep_id": "caller-supplied", "sha256": "0" * 64, "adopt": True,
        "cells": ["c"], "outcome": "VALID", "engine": "ferrokv-default",
    }
    state = cellstate.fold(events, loaded, orphans=[descriptor])
    assert state["integrity"] == [], state["integrity"]
    assert state["cells"]["c"]["valid"] == {}
    assert any(item.get("rep_id") == "caller-supplied"
               for item in state["quarantined"])


def test_cellstate_r3b_orphan_adoption_is_a_reverified_event():
    sp, ctx, rec, derived = _stored_golden_record()
    root = scratch_dir("r3b-adopted-event")
    store = cellstate.CellStore(root, sp, run_id="run", group_id="group",
                                boot_id="boot-a", pid=1, ctx=ctx)
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    raw = json.dumps(rec).encode()
    sha = store.write_rep(F1_REP_ID, raw)
    recovered = store.recover_orphans(_adopt_resolver)
    assert recovered and recovered[0]["adopt"] is True
    events = store.load_events()
    adopted = [event for event in events
               if event["type"] == cellstate.ORPHAN_ADOPTED]
    assert len(adopted) == 1, [event["type"] for event in events]
    payload = adopted[0]["payload"]
    assert payload["rep_id"] == F1_REP_ID
    assert payload["sha256"] == sha
    assert payload["class"] == derived
    state = store.fold()
    assert state["integrity"] == [], state["integrity"]
    assert state["cells"]["c"]["valid"]["ferrokv-default"] == 1
    store.write_rep(F1_REP_ID, raw + b"\n")
    state = store.fold()
    assert any("orphan_adopted_sha256_mismatch" in item
               for item in state["integrity"]), state["integrity"]
    assert state["cells"]["c"]["state"] == "ERROR"


def test_cellstate_r3b_fold_is_total_under_malformed_fields():
    loaded = real_spec()
    ctx = golden_ctx()
    deep = []
    for _ in range(64):
        deep = [deep]
    weird = [None, 0, 1, True, 1.5, "", "x", [], ["x"], {}, {"x": 1},
             deep]
    attempt = {"attempt_no": 1, "purpose": "gate", "reps": 1,
               "order_swapped": False, "retest_id": None, "cells": ["c"],
               "engines": ["ferrokv-default"], "required": None}
    rep = {"attempt_no": 1, "rep_id": "r", "engine": "ferrokv-default",
           "cells": ["c"], "outcome": "VALID", "criterion": None,
           "reasons": []}
    klass = {"outcome": "VALID", "criterion": None, "reasons": [],
             "missing_fields": [], "voided_clauses": []}
    orphan = {"rep_id": "r", "sha256": cellstate.sha256_bytes(b"x"),
              "class": klass, "engine": "ferrokv-default", "cells": ["c"],
              "attempt_no": 1}
    bases = {
        "attempt_start": (attempt, [],
                          [("attempt_complete", {"attempt_no": 1})]),
        "rep_done": (rep, [("attempt_start", attempt)], []),
        "orphan_adopted": (orphan, [("attempt_start", attempt)], []),
        "attempt_complete": ({"attempt_no": 1},
                             [("attempt_start", attempt)], []),
        "attempt_interrupted": ({"attempt_no": 1,
                                 "kind": "same_boot_abort"},
                                [("attempt_start", attempt)], []),
        "rep_quarantined": ({"rep_id": "r", "cells": ["c"],
                             "reason": "x"}, [], []),
        "calibration_fail": ({"cell": "c"},
                             [("attempt_start", attempt)], []),
        "rig_broken": ({"reason": "x"}, [], []),
        "host_unfit": ({"cells": ["c"]}, [], []),
        "rig_blocked": ({"who": "w", "cells": ["c"]}, [], []),
        "retest_declared": ({"retest_id": "r", "cells": ["c"]}, [], []),
        "superseded": ({"cell": "c", "by": "b"}, [], []),
        "repair": ({"reason": "x"}, [], []),
    }
    variants = [("non-dict payload", [
        ("attempt_start", attempt), ("rep_done", ["not", "a", "dict"])])]
    for kind, (base, prefix, suffix) in bases.items():
        for field in sorted(base):
            for value in weird:
                payload = copy.deepcopy(base)
                payload[field] = copy.deepcopy(value)
                items = copy.deepcopy(prefix) + [(kind, payload)] \
                    + copy.deepcopy(suffix)
                variants.append((f"{kind}.{field}={value!r}", items))
            payload = copy.deepcopy(base)
            del payload[field]
            items = copy.deepcopy(prefix) + [(kind, payload)] \
                + copy.deepcopy(suffix)
            variants.append((f"{kind}.{field} deleted", items))
        if kind == "orphan_adopted":
            for field in sorted(klass):
                for value in weird:
                    payload = copy.deepcopy(orphan)
                    payload["class"][field] = copy.deepcopy(value)
                    items = copy.deepcopy(prefix) + [(kind, payload)]
                    variants.append(
                        (f"{kind}.class.{field}={value!r}", items))
                payload = copy.deepcopy(orphan)
                del payload["class"][field]
                items = copy.deepcopy(prefix) + [(kind, payload)]
                variants.append((f"{kind}.class.{field} deleted", items))
    root = scratch_dir("r3b-fold-fuzz")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1, ctx=ctx)

    def check(name, events):
        try:
            state = cellstate.fold(events, loaded, ctx=ctx,
                                   rep_blobs={"r": b"x"})
        except Exception as exc:
            raise AssertionError(
                f"{name}: pure fold raised {type(exc).__name__}: {exc}"
            ) from exc
        assert isinstance(state, dict), name
        store.events_path.write_bytes(b"".join(
            cellstate.canonical_json(event) + b"\n" for event in events))
        store._write_head(len(events), cellstate.event_digest(events[-1]))
        try:
            state = store.fold()
        except Exception as exc:
            raise AssertionError(
                f"{name}: CellStore.fold raised {type(exc).__name__}: {exc}"
            ) from exc
        assert isinstance(state, dict), name

    for name, items in variants:
        check(name, chained_events(*items))
    for key in ("seq", "prev_sha256", "type", "payload", "ts_ns", "boot_id",
                "pid"):
        events = chained_events(("attempt_start", copy.deepcopy(attempt)),
                                ("rep_done", copy.deepcopy(rep)))
        del events[-1][key]
        check(f"event.{key} deleted", events)


def test_cellstate_r3b_fold_crash_regressions_are_named():
    loaded = real_spec()
    ctx = golden_ctx()
    attempt = cell_event_attempt()
    rep = {"attempt_no": 1, "rep_id": "r", "engine": "ferrokv-default",
           "cells": ["c"], "outcome": "VALID", "criterion": None,
           "reasons": []}
    klass = {"outcome": "VALID", "criterion": None, "reasons": [],
             "missing_fields": [], "voided_clauses": []}
    sha = cellstate.sha256_bytes(b"x")
    cases = {}
    for label, value in (("int", 1), ("bool", True), ("float", 1.5),
                         ("dict", {"x": 1})):
        cases[f"rep_done_reasons_{label}"] = (
            chained_events(attempt, ("rep_done", dict(rep, reasons=value))),
            {"r": b"x"})
        cases[f"orphan_adopted_class_reasons_{label}"] = (
            chained_events(attempt, ("orphan_adopted", {
                "rep_id": "r", "sha256": sha,
                "class": dict(klass, reasons=value),
                "engine": "ferrokv-default", "cells": ["c"],
                "attempt_no": 1})), {"r": b"x"})
    for label, value in (("list", []), ("list_nonempty", ["x"]),
                         ("dict", {}), ("dict_nonempty", {"x": 1})):
        start = {"attempt_no": 1, "purpose": "gate", "reps": 1,
                 "order_swapped": False, "retest_id": value,
                 "cells": ["c"], "engines": ["ferrokv-default"],
                 "required": None}
        cases[f"attempt_start_retest_id_{label}"] = (
            chained_events(("attempt_start", start),
                           ("rep_done", dict(rep)),
                           ("attempt_complete", {"attempt_no": 1})),
            {"r": b"x"})
    deep = []
    for _ in range(100000):
        deep = [deep]
    events = chained_events(attempt, ("rep_done", dict(rep)))
    events[-1]["payload"]["reasons"] = deep
    cases["rep_done_reasons_deep_recursion"] = (events, {"r": b"x"})
    events = chained_events(attempt, ("orphan_adopted", {
        "rep_id": "r", "sha256": sha, "class": dict(klass),
        "engine": "ferrokv-default", "cells": ["c"], "attempt_no": 1}))
    events[-1]["payload"]["class"]["reasons"] = deep
    cases["orphan_adopted_class_reasons_deep_recursion"] = (
        events, {"r": b"x"})
    assert len(cases) == 14, sorted(cases)
    for name, (events, blobs) in cases.items():
        try:
            state = cellstate.fold(events, loaded, ctx=ctx, rep_blobs=blobs)
        except Exception as exc:
            raise AssertionError(
                f"{name}: fold raised {type(exc).__name__}: {exc}"
            ) from exc
        assert isinstance(state, dict), name
        assert state["integrity"], name


def test_cellstate_r3b_deep_fields_under_a_head_anchor_never_raise():
    loaded = real_spec()
    ctx = golden_ctx()
    attempt = cell_event_attempt()
    rep = {"attempt_no": 1, "rep_id": "r", "engine": "ferrokv-default",
           "cells": ["c"], "outcome": "VALID", "criterion": None,
           "reasons": []}
    klass = {"outcome": "VALID", "criterion": None, "reasons": [],
             "missing_fields": [], "voided_clauses": []}
    sha = cellstate.sha256_bytes(b"x")
    deep = []
    for _ in range(100000):
        deep = [deep]

    def anchored(items, mutate):
        events = chained_events(*items)
        head = (len(events), cellstate.event_digest(events[-1]))
        mutate(events[-1])
        return events, head

    cases = {
        "rep_done.reasons": anchored(
            [attempt, ("rep_done", dict(rep))],
            lambda event: event["payload"].__setitem__("reasons", deep)),
        "rep_done.criterion": anchored(
            [attempt, ("rep_done", dict(rep))],
            lambda event: event["payload"].__setitem__("criterion", deep)),
        "orphan_adopted.class.reasons": anchored(
            [attempt, ("orphan_adopted", {
                "rep_id": "r", "sha256": sha, "class": dict(klass),
                "engine": "ferrokv-default", "cells": ["c"],
                "attempt_no": 1})],
            lambda event: event["payload"]["class"].__setitem__(
                "reasons", deep)),
        "orphan_adopted.class.criterion": anchored(
            [attempt, ("orphan_adopted", {
                "rep_id": "r", "sha256": sha, "class": dict(klass),
                "engine": "ferrokv-default", "cells": ["c"],
                "attempt_no": 1})],
            lambda event: event["payload"]["class"].__setitem__(
                "criterion", deep)),
    }
    for name, (events, head) in cases.items():
        try:
            state = cellstate.fold(events, loaded, ctx=ctx,
                                   rep_blobs={"r": b"x"}, head=head)
        except Exception as exc:
            raise AssertionError(
                f"{name}: fold with a head raised {type(exc).__name__}: {exc}"
            ) from exc
        assert isinstance(state, dict), name
        assert state["integrity"], name


def test_cellstate_r3b_rep_done_naming_a_missing_rep_is_an_integrity_error():
    loaded = real_spec()
    root = scratch_dir("r3b-missing-rep")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1, ctx=golden_ctx())
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    store.rep_done("ghostrep", "0" * 64, "VALID", cells=["c"],
                   engine="ferrokv-default", attempt_no=1)
    state = store.fold()
    assert any("rep_done_missing_rep:ghostrep" in item
               for item in state["integrity"]), state["integrity"]
    assert state["cells"]["c"]["state"] == "ERROR"


def test_cellstate_r3b_ctx_is_required():
    loaded = real_spec()
    root = scratch_dir("r3b-ctx-required")
    for kwargs in ({}, {"ctx": None}):
        try:
            cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                                boot_id="boot-a", pid=1, **kwargs)
        except TypeError:
            pass
        else:
            raise AssertionError(f"CellStore accepted {kwargs!r}")


def test_cellstate_startup_is_the_production_path_and_quarantines():
    loaded = real_spec()
    root = scratch_dir("crash-startup")
    store = cellstate.CellStore(root, loaded, run_id="run", group_id="group",
                               boot_id="boot-a", pid=1, ctx=golden_ctx())
    store.attempt_start(cells=["c"], engines=["ferrokv-default"], reps=1)
    crash_between_rep_and_event(root, "rep-startup", full_rep_record())
    interrupted, recovered = store.startup(
        resolver=lambda rep_id: {"cells": ["c"],
                                 "engine": "ferrokv-default",
                                 "attempt_no": 1})
    assert interrupted["payload"]["kind"] == cellstate.SAME_BOOT_ABORT
    assert recovered and recovered[0]["reason"] == "tampered"
    assert recovered[0].get("adopt") is None
    state = store.fold()
    assert state["integrity"] == [], state["integrity"]
    assert state["cells"]["c"]["valid"] == {}
    assert state["quarantined"][0]["rep_id"] == "rep-startup"


def test_control_gap_boundary_is_a_canonical_conversion():
    sp, ctx = real_spec(), golden_ctx()
    limit_ms = sp.num("common.void.criteria.control_gap.gap_ms") \
        / sp.SECONDS_PER_MILLI
    rec = f1_record()
    start = rec["void"]["rep_window"]["start_ns"]
    end = start + int(limit_ms * 1e6)
    rec["void"]["control"]["gaps_in_rep_window"] = [
        {"start_ns": start, "end_ns": end, "gap_ms": limit_ms}]
    records.rederive(rec, sp, ctx, mechanics)
    got = _classify(rec, ctx)
    assert got["outcome"] == "VALID", got
    rec["void"]["control"]["gaps_in_rep_window"][0]["gap_ms"] = limit_ms + 0.001
    rec["void"]["control"]["gaps_in_rep_window"][0]["end_ns"] = \
        start + int((limit_ms + 0.001) * 1e6)
    records.rederive(rec, sp, ctx, mechanics)
    got = _classify(rec, ctx)
    assert got["outcome"] == "VOID", got
    assert got["criterion"] == "control_gap"


def _l50_for(usec_delta):
    rec, ctx = dg_r5l50()
    ph = rec["phases"][0]
    ph["cmdstats_at_clone_done"] = {
        "hscan": {"calls": ph["cmdstats_pre"]["hscan"]["calls"] + 12,
                  "usec": ph["cmdstats_pre"]["hscan"]["usec"] + usec_delta}}
    records.rederive(rec, real_spec(), ctx, mechanics)
    return rec, ctx


def test_calibration_t_ms_boundary_is_a_canonical_conversion():
    for delta, outcome in ((600_000, "VALID"), (557_000, "VALID"),
                           (538_800, "INVALID"), (751_200, "INVALID")):
        rec, ctx = _l50_for(delta)
        got = _classify(rec, ctx)
        assert got["outcome"] == outcome, (delta, got)
        if outcome == "INVALID":
            assert got["reasons"][0] == "load_calibration"


def test_sampler_skew_is_a_canonical_fraction():
    loaded = real_spec()
    assert loaded.num("common.memory_sampler.skew_fail_pct") == 0.05
    saved = (sampler._SPEC_SHA256, dict(sampler._SPEC_MODELS),
             dict(sampler._SPEC_DOCS))
    sampler._SPEC_SHA256 = SPEC_SHA256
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
    unrelated = subprocess.Popen(SLEEPER, cwd=str(root),
                                 start_new_session=True)
    driver = None
    ids = ()
    try:
        driver, ids = launch_driver(root, "orphan-hold", "sigkill")
        driver.send_signal(signal.SIGKILL)
        driver.wait(timeout=10)
        report = proc.ProcSupervisor(root).recover(gate_mode=True)
        assert report["survivors"] == [], report
        for ident in ids:
            assert wait_identity_dead(ident), (
                f"survivor after driver SIGKILL + recovery: {ident}")
        assert unrelated.poll() is None, (
            "an unrelated same-cwd process was killed by recovery")
    finally:
        if driver is not None:
            stop_driver(driver, ids)
        if unrelated.poll() is None:
            unrelated.kill()
            unrelated.wait()


def test_proc_cleanup_on_crash_mid_rep():
    root = proc_scratch("crash")
    driver, ids = launch_driver(root, "orphan-hold", "sigkill")
    engine_identity, grandchild_identity = ids
    try:
        driver.send_signal(signal.SIGKILL)
        driver.wait(timeout=10)
        assert wait_identity_dead(engine_identity), (
            "PDEATHSIG did not kill the engine when the driver was SIGKILLed")
        report = proc.ProcSupervisor(root).recover(gate_mode=True)
        assert report["survivors"] == [], report
        assert all(item["why"] == "session" for item in report["scanned"]), (
            f"recovery used a non-session selector: {report['scanned']}")
        for ident in ids:
            assert wait_identity_dead(ident), (
                f"survivor after driver SIGKILL + recovery: {ident}")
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
        for key in ("role", "pid", "starttime", "boot_id", "sid", "argv",
                    "cell", "rep_id", "spawned_ns"):
            assert key in entry, key
        assert entry["pid"] == child.pid
        assert entry["sid"] == child.pid
        assert entry["starttime"] == proc.identity(child.pid)["starttime"]
        assert not list(root.glob("*.tmp")), "an atomic-write temp was left"
    finally:
        child.kill()


def test_proc_identity_of_a_vanished_pid_is_none():
    assert proc.identity(os.getpid())["starttime"] > 0
    assert proc.identity(99999999) is None


def test_proc_empty_handshake_is_a_failure():
    root = proc_scratch("empty-handshake")
    supervisor = proc.ProcSupervisor(root)
    saved = proc.SHIM
    proc.SHIM = Path(root) / "no-such-shim.py"
    try:
        try:
            supervisor.spawn("engine", SLEEPER)
        except proc.SpawnError:
            pass
        else:
            raise AssertionError("an empty handshake was accepted")
    finally:
        proc.SHIM = saved


def test_proc_reap_orphans_only_reaps():
    root = proc_scratch("reap")
    supervisor = proc.ProcSupervisor(root)
    live = subprocess.Popen(SLEEPER)
    zombie = None
    try:
        supervisor.reap_orphans()
        assert live.poll() is None, "reap_orphans killed a live child"
        zombie = os.fork()
        if zombie == 0:
            os._exit(0)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            stat = stat_identity(zombie)
            if stat is None or stat["state"] == "Z":
                break
            time.sleep(0.01)
        results = supervisor.reap_orphans()
        assert any(item["pid"] == zombie and item["result"] == "reaped"
                   for item in results), results
    finally:
        if live.poll() is None:
            live.kill()
            live.wait()
        if zombie is not None:
            try:
                os.waitpid(zombie, 0)
            except OSError:
                pass


def test_proc_kill_identity_freezes_and_rechecks():
    root = proc_scratch("freeze")
    supervisor = proc.ProcSupervisor(root)
    child = supervisor.spawn("engine", SLEEPER)
    signals = []
    real_kill = os.kill
    real_stat = proc._proc_stat

    def spy_kill(pid, sig):
        if pid == child.pid:
            signals.append(sig)
        return real_kill(pid, sig)

    def fake_stat(pid):
        stat = real_stat(pid)
        if (pid == child.pid and stat is not None
                and signal.SIGSTOP in signals):
            stat = dict(stat)
            stat["starttime"] += 1
        return stat

    os.kill = spy_kill
    proc._proc_stat = fake_stat
    try:
        result = supervisor.kill_identity(child.entry)
    finally:
        os.kill = real_kill
        proc._proc_stat = real_stat
    try:
        assert result["result"] == "reused", result
        assert signal.SIGSTOP in signals, signals
        assert signal.SIGCONT in signals, signals
        assert signal.SIGKILL not in signals, signals
        assert child.alive(), "a failed re-check killed the process"
    finally:
        child.kill()


def test_proc_child_signal_rechecks_the_identity_before_killing():
    root = proc_scratch("child-signal")
    supervisor = proc.ProcSupervisor(root)
    child = supervisor.spawn("engine", SLEEPER)
    real_kill = os.kill
    signals = []

    def spy_kill(pid, sig):
        if pid == child.pid:
            signals.append(sig)
        return real_kill(pid, sig)

    os.kill = spy_kill
    try:
        original = dict(child.entry)
        child.entry["starttime"] = original["starttime"] + 1
        reused = child.signal(signal.SIGTERM)
        assert reused["result"] == "reused", reused
        assert signals == [], f"a reused identity was signalled: {signals}"
        assert child.alive(), "a reused identity killed the process"
        child.entry.clear()
        child.entry.update(original)
        sent = child.signal(signal.SIGTERM)
        assert sent["result"] == "signalled", sent
        assert signal.SIGTERM in signals, signals
        assert child.wait(timeout=5) == -signal.SIGTERM
    finally:
        os.kill = real_kill
        if child.alive():
            child.kill()


def test_proc_zombie_is_not_a_survivor():
    root = proc_scratch("zombie")
    spawner = None
    try:
        holder = subprocess.Popen(
            [sys.executable, "-I", "-c",
             "import os,sys,time\n"
             "pid=os.fork()\n"
             "if pid==0: os._exit(0)\n"
             "open(sys.argv[1],'w').write(str(pid)+'\\n')\n"
             "time.sleep(300)\n",
             str(root / "zombie.pid")],
            start_new_session=True)
        spawner = holder
        assert wait_path(root / "zombie.pid"), "no zombie was created"
        deadline = time.monotonic() + 5.0
        dead_pid = None
        while time.monotonic() < deadline:
            text = (root / "zombie.pid").read_text().strip()
            if text:
                dead_pid = int(text)
                break
            time.sleep(0.01)
        assert dead_pid is not None, "the zombie pid file stayed empty"
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            stat = stat_identity(dead_pid)
            if stat is not None and stat["state"] == "Z":
                break
            time.sleep(0.01)
        assert stat_identity(dead_pid)["state"] == "Z", "not a zombie"
        data = Path(f"/proc/{dead_pid}/stat").read_text()
        dead_sid = int(data[data.rfind(")") + 2:].split()[3])
        registry = proc.Registry(root / "registry.jsonl")
        registry.load()
        registry.add({"role": "engine", "pid": dead_pid,
                      "starttime": stat_identity(dead_pid)["starttime"],
                      "sid": dead_sid, "boot_id": proc.boot_id(),
                      "argv": ["zombie"], "cell": None, "rep_id": None,
                      "spawned_ns": 0, "status": "spawned"})
        report = proc.ProcSupervisor(root).recover(gate_mode=True)
        assert report["survivors"] == [], report
    finally:
        if spawner is not None and spawner.poll() is None:
            spawner.kill()
            spawner.wait()


def _clone(rec):
    return copy.deepcopy(rec)


def test_regression_NF_1_dump_sha_is_not_the_input():
    rec = f1_record()
    assert rec["phases"][0]["dump"]["sha256"] != \
        rec["prov"]["dataset"]["copy_sha256"]
    rec["phases"][0]["dump"]["sha256"] = \
        rec["prov"]["dataset"]["copy_sha256"]
    assert _classify(rec)["outcome"] == "VALID"


def test_regression_NF_2_memavailable_ok_is_derived():
    rec = f1_record()
    rec["void"]["memavailable"]["bytes"] = rec["void"]["memavailable"]["min_bytes"] - 1
    assert _classify(rec)["outcome"] == "ERROR"
    rec = f1_record()
    rec["void"]["memavailable"]["ok"] = False
    assert _classify(rec)["outcome"] == "ERROR"


def test_regression_NF_3_max_gap_is_derived():
    rec = f1_record()
    rec["void"]["control"]["max_gap_ms"] = 50.0
    assert _classify(rec)["outcome"] == "ERROR"


def test_regression_NF_4_skew_pct_is_derived():
    rec = f1_record()
    w = rec["memory"]["phases"]["A"]
    w["ticks"], w["skewed"], w["skewed_or_missed_pct"] = 10, 9, 0.0
    assert _classify(rec)["outcome"] == "ERROR"


def test_regression_NF_5_probe_latency_is_derived():
    rec = f1_record()
    rec["phases"][0]["first_write"]["probe"]["latency_ms"] = 0.1
    assert _classify(rec)["outcome"] == "ERROR"


def test_regression_NF_6_huge_integers_are_total():
    rec = f1_record()
    rec["phases"][0]["loadgen"]["requests"] = 10 ** 400
    got = _classify(rec)
    assert got["outcome"] == "ERROR"
    assert not any("internal_validator_fault" in r for r in got["reasons"])


def test_regression_NF_7_phase_list_is_constrained():
    rec = f1_record()
    rec["phases"].append(_clone(rec["phases"][0]))
    assert _classify(rec)["outcome"] == "ERROR"


def test_regression_NF_8_bracket_ready_matches_t():
    rec = f1_record()
    rec["void"]["bracket"]["ready_ns"] = rec["t"]["bracket_ready"] + 1
    assert _classify(rec)["outcome"] == "ERROR"


def test_regression_NF_9_affinity_is_not_vacuous():
    rec = f1_record()
    rec["host"]["affinity"]["engine"]["observed_per_tid"]["41230"] = [2]
    assert _classify(rec)["outcome"] == "ERROR"


def test_regression_NF_10_rep_id_is_derived():
    rec = f1_record()
    rec["id"]["rep_id"] = "0" * 16
    assert _classify(rec)["outcome"] == "ERROR"


def test_regression_NF_11_fullmatch_hashes():
    rec = f1_record()
    rec["prov"]["rig_git_sha"] = "a" * 40 + "\n"
    assert _classify(rec)["outcome"] == "ERROR"


def test_regression_NF_12_unknown_keys_and_pct_bounds():
    rec = f1_record()
    rec["id"]["bogus"] = 1
    assert _classify(rec)["outcome"] == "ERROR"
    rec = f1_record()
    rec["void"]["bracket"]["irq_pct_of_core"] = 1e9
    assert _classify(rec)["outcome"] == "ERROR"


def test_regression_NF_13_bracket_shares_are_read():
    rec = f1_record()
    rec["void"]["bracket"]["other_pct_of_core"] = 50.0
    assert _classify(rec)["outcome"] == "ERROR"


def test_regression_NF_14_affinity_pairs_fq13():
    assert ("rig", "engine") not in records.DISJOINT_PAIRS
    _, ctx = dg_w1()
    ctx["taskset"]["control"] = list(ctx["taskset"]["engine"])
    rec, _ = dg_w1()
    for role in rec["host"].get("affinity", {}):
        rec["host"]["affinity"][role]["requested"] = list(
            ctx["taskset"][role])
    assert _classify(rec, ctx)["outcome"] in ("ERROR", "VOID", "VALID")


def test_regression_NF_15_g10_is_every_phase():
    rec, ctx = dg_r4()
    assert records.validate_gate(rec, "G10", real_spec(), ctx, mechanics)[0]
    del rec["phases"][5]["info_post"]["fields"]["snapshot_copy_step_max_us"]
    ok, missing, _inv = records.validate_gate(
        rec, "G10", real_spec(), ctx, mechanics)
    assert not ok and any("phases[R4_8_1]" in m or "R4" in m for m in missing)


def test_regression_NF_16_bracket_window_is_ordered():
    rec = f1_record()
    rec["void"]["bracket"]["start_ns"] = \
        rec["void"]["bracket"]["end_ns"] + 1
    assert _classify(rec)["outcome"] == "ERROR"


def test_regression_NF_17_loadgen_params_and_clone_ordering():
    rec = f1_record()
    rec["phases"][0]["loadgen"]["pipeline"] = 2
    assert _classify(rec)["outcome"] == "ERROR"
    rec = f1_record()
    rec["phases"][0]["clone_done_seen_ns"] = \
        rec["phases"][0]["bgsave"]["send_ns"] - 1
    assert _classify(rec)["outcome"] == "ERROR"


def test_regression_H_1_expected_config_absent_is_error():
    rec, ctx = dg_negproof()
    ctx["expected_config"] = None
    got = _classify(rec, ctx)
    assert got["outcome"] == "ERROR"
    assert any("expected_config_absent_for_purpose" in r
               for r in got["reasons"])


def test_regression_M_1_config_kinds():
    rec = f1_record()
    rec["prov"]["engine_config"]["io-threads"] = True
    assert _classify(rec)["outcome"] == "ERROR"
    assert _classify(f1_record())["outcome"] == "VALID"


def test_regression_M_2_thread_preempt_void():
    rec = f1_record()
    f = rec["phases"][0]["info_post"]["fields"]
    f.update({"snapshot_copy_step_max_pump_wall_us": 2000,
              "snapshot_copy_step_max_pump_cpu_us": 100,
              "snapshot_copy_step_max_pump_nvcsw": 0,
              "snapshot_copy_step_max_pump_nivcsw": 1,
              "snapshot_copy_step_max_unpreempted_us": 200,
              "snapshot_copy_step_max_us": 600})
    got = _classify(rec)
    assert got["outcome"] == "VOID" and got["criterion"] == "thread_preempt"
    assert got["voided_clauses"] == ["G10.step", "G10.ceiling_trigger"]


def test_regression_M_3_drift_derived_rss_residual():
    rec = f1_record()
    rec["memory"]["phases"]["A"]["nosave_drift_bytes"] = 0
    assert _classify(rec)["outcome"] == "ERROR"
    rec = f1_record()
    rec["memory"]["phases"]["A"]["rss_baseline_bytes"] += 4096
    assert _classify(rec)["outcome"] == "VALID"


def test_regression_L_1_segment_bounds_are_derived():
    rec = f1_record()
    rec["phases"][0]["segments"]["nosave"]["start_ns"] += 1
    assert _classify(rec)["outcome"] == "ERROR"


def test_regression_L_2_no_allow_list():
    assert not hasattr(records, "FREE_FORM_LEAVES")
    assert not hasattr(records, "REP_SCHEMA_DOC")


def test_regression_L_3_config_key_derived():
    rec = f1_record()
    rec["id"]["config_key"] = "nonsense"
    assert _classify(rec)["outcome"] == "ERROR"


def test_regression_FT_1_mem_allocator():
    assert _classify(f1_record())["outcome"] == "VALID"
    rec = f2_record()
    rec["prov"]["mem_allocator"] = "libc"
    assert _classify(rec)["outcome"] == "ERROR"


def test_regression_FT_2_aux_shape():
    rec, ctx = dg_r5s()
    assert _classify(rec, ctx)["outcome"] == "VALID"
    rec["phases"][0]["aux_loadgen"]["rate"] = 0.0
    assert _classify(rec, ctx)["outcome"] == "ERROR"


def test_regression_FT_3_wire_l1_conditional():
    rec, ctx = dg_r8w_v()
    assert _classify(rec, ctx)["outcome"] == "VALID"
    rec["phases"][0]["wire_op"]["l1_pre_capture_bytes"] = 0
    got = _classify(rec, ctx)
    assert got["outcome"] == "ERROR"
    assert any("unexpected_conditional" in r for r in got["reasons"])


def test_regression_FT_4_c37_is_g15_scoped():
    rec = f1_record()
    rec["phases"][0]["clone_done_seen_ns"] = \
        rec["phases"][0]["drain_end_ns"]
    assert _classify(rec)["outcome"] == "VALID"


def test_regression_FT_5_r4_is_multi_phase():
    rec, ctx = dg_r4()
    assert len(rec["phases"]) == 12
    assert _classify(rec, ctx)["outcome"] == "VALID"


def test_regression_FT_6_gate_req_covers_every_gate():
    for name in ("G2b_wire", "G15R5p", "G2_windows", "G14", "timer_probe",
                 "L3", "G9", "G15mixed"):
        assert name in records.GATE_REQ


def test_regression_FT_7_disjoint_pairs():
    assert ("rig", "engine") not in records.DISJOINT_PAIRS
    assert ("sampler", "control") in records.DISJOINT_PAIRS


def test_regression_FT_8_w1_shape():
    rec, ctx = dg_w1()
    assert _classify(rec, ctx)["outcome"] == "VALID"
    assert "memory" not in rec and "bracket" not in rec["void"]


def test_regression_FT_9_cmdstats_sources():
    rec, ctx = dg_r5l50()
    assert _classify(rec, ctx)["outcome"] == "VALID"
    rec["phases"][0]["cmdstats_at_clone_done"] = {}
    assert _classify(rec, ctx)["outcome"] == "ERROR"


def test_regression_FT_10_config_get_path_row():
    assert any(row.path == "prov.config_get_path" for _c, row, _b in _rows())


def test_regression_FT_11_wire_validity():
    rec, ctx = dg_r8w_v()
    rec["phases"][0]["wire_op"]["reply"] = ":1"
    got = _classify(rec, ctx)
    assert got["outcome"] == "INVALID" and got["reasons"][0] == "wire_validity"
    rec, ctx = dg_r8w_d()
    rec["phases"][0]["wire_op"]["l1_pre_capture_bytes"] = 1
    got = _classify(rec, ctx)
    assert got["outcome"] == "INVALID" and got["reasons"][0] == "wire_validity"


def test_r7b_rig_perturbed_boundaries():
    # A-1 / v8.5: strictly > 2 ms on the idle probe, both engines.
    rec = f1_record()
    rec["memory"]["info_rtt_idle_ms"] = 2.5
    got = _classify(rec)
    assert got["outcome"] == "INVALID", got
    assert got["reasons"] == ["rig_perturbed"], got
    assert got["reasons"][0] in records.ENUMS["INVALID_REASONS"]

    rec = f2_record()
    rec["memory"]["info_rtt_idle_ms"] = 2.5
    got = _classify(rec)
    assert got["outcome"] == "INVALID", got
    assert got["reasons"] == ["rig_perturbed"], got

    rec = f1_record()
    rec["memory"]["info_rtt_idle_ms"] = 2.0
    assert _classify(rec)["outcome"] == "VALID"

    rec = f1_record()
    rec["memory"]["info_rtt_idle_ms"] = 0.3
    rec["memory"]["info_rtt_max_ms"] = 40.0
    assert _classify(rec)["outcome"] == "VALID"


def test_r7b_p50_is_not_a_record_field():
    # A1-N1: the record has no info_rtt_p50_ms row (memory is a closed OBJ).
    rec = f1_record()
    rec["memory"]["info_rtt_p50_ms"] = 0.5
    got = _classify(rec)
    assert got["outcome"] == "ERROR", got
    assert any("info_rtt_p50_ms" in item for item in got["reasons"]), got


def test_regression_FT_12_per_key_relative_grammar():
    rec = f1_record()
    assert rec["phases"][0]["first_write"]["per_key"][0]["send_ns"] == \
        rec["phases"][0]["first_write"]["probe"]["send_ns"]


def test_regression_FT_13_residual_trust_present():
    assert len(records.RESIDUAL_TRUST) >= 20
    assert "t.engine_exit" in records.RESIDUAL_TRUST


def test_regression_FT_14_refused_precedence():
    rec = f1_record()
    rec["void"]["bracket"].update({"outcome": "refused",
                                   "other_pct_of_core": 50.0})
    got = _classify(rec)
    assert got["outcome"] == "ERROR" and got["reasons"] == ["bracket_refused"]


def test_regression_FT_15_c5_isclose():
    rec = f1_record()
    rec["phases"][0]["first_write"]["probe"]["latency_ms"] = 0.4870000001
    assert _classify(rec)["outcome"] == "VALID"
    rec = f1_record()
    rec["phases"][0]["first_write"]["probe"]["latency_ms"] = 0.6
    assert _classify(rec)["outcome"] == "ERROR"


def test_regression_FT_16_gate_token_forms():
    rec = f1_record()
    rec["prov"]["argv"] = ["scripts/adr10_rig.py", "run", "--mode=gate",
                           "--spec-sha256=" + golden_ctx()["spec_sha256"]]
    assert _classify(rec)["outcome"] == "VALID"


def test_regression_FT_17_expected_cfg_wildcard():
    rec, ctx = dg_negproof()
    assert rec["prov"]["engine_config"]["snapshot-min-duty-pct"] == "1"
    assert _classify(rec, ctx)["outcome"] == "VALID"


def test_regression_FT_18_spec_float_isclose():
    rec = f1_record()
    assert rec["phases"][0]["save"]["poll_ms"] == 10.0
    assert _classify(rec)["outcome"] == "VALID"


def test_regression_FT_19_nosave_min_floor():
    rec, ctx = dg_r5s()
    rec["phases"][0]["nosave_duration_ns"] = 500_000_000
    records.rederive(rec, real_spec(), ctx, mechanics)
    got = _classify(rec, ctx)
    assert got["outcome"] == "ERROR"
    assert any("C18" in r for r in got["reasons"])


def test_regression_FT_20_per_key_send_is_attested():
    row = next(row for comps, row, _b in _rows()
               if _pattern(comps) ==
               "phases[*].first_write.per_key[*].send_ns")
    assert row.src[0] == "A_file" and row.src[1].startswith("@/")



_R4_FIELDS = {
    "snapshot_clone_bytes_peak": 1000,
    "snapshot_clone_pin_bytes_peak": 0,
    "snapshot_retired_peak_bytes": 0,
    "db_large_index_bytes": 0,
    "snapshot_last_attached_bytes": 1000,
    "snapshot_last_attached_buckets": 100,
    "snapshot_clones_touched": 2,
    "snapshot_last_attached_entries": 100,
    "snapshot_clone_entries_copied": 90,
    "snapshot_last_clones_attached": 16000,
    "snapshot_last_attach_us": 1,
    "snapshot_clone_done_us": 1000,
    "snapshot_pump_calls": 10,
    "snapshot_pump_ahead_gated": 0,
    "snapshot_pump_wait_calls": 0,
    "snapshot_hard_expand_kills": 0,
    "snapshot_copy_step_max_us": 300,
    "snapshot_pump_call_max_us": 1700,
    "snapshot_l1_capture_max_bytes": 0,
    "snapshot_l1_capture_max_entries": 0,
    "snapshot_l1_stalls": 0,
    "snapshot_l1_stall_max_us": 0,
}


def r4_cell(gate, row="R1", build="default", load="none",
            config="hash/one/100/tiny"):
    return evaluation.CellKey(row, gate, build, "linux", config, load)


def _r4_segments(save_max=5.0, tput_ns=1000.0, tput_s=1000.0,
                 p99_ns=1.0, p99_s=1.0):
    def segment(throughput, p99, maximum):
        return {"start_ns": 1, "end_ns": 2, "count": 10,
                "throughput_ops_s": throughput, "p50_ms": 1.0,
                "p99_ms": p99, "max_ms": maximum,
                "over_threshold_count": 0}
    return {"nosave": segment(tput_ns, p99_ns, 1.0),
            "save": segment(tput_s, p99_s, save_max),
            "drain": segment(tput_ns, p99_ns, 1.0)}


def _r4_dump(dbsize=10):
    return {"check_rdb": {"rc": 0, "tail": ""},
            "valkey_load": {"rc": 0, "dbsize": dbsize, "log_tail": ""},
            "expected_dbsize": dbsize}


def _r4_phases(fields, rtt=1.0, fork_usec=3000, save_max=5.0,
               first_write=1.0, tput_ns=1000.0, tput_s=1000.0,
               p99_ns=1.0, p99_s=1.0, drain="drained"):
    loadgen = {"mode": "closed", "clients": 50, "pipeline": 1,
               "rate": tput_ns * 0.5, "read_pct": 90.0, "write_pct": 10.0}
    phase_a = {"name": "A", "bgsave": {"rtt_ms": rtt},
               "segments": _r4_segments(save_max, tput_ns, tput_s,
                                        p99_ns, p99_s),
               "loadgen": dict(loadgen), "info_post": {"fields": dict(fields)},
               "drain_end_reason": drain, "dump": _r4_dump()}
    if first_write is not None:
        phase_a["first_write"] = {"first_write_ms": first_write}
    if fork_usec is not None:
        phase_a["fork_usec"] = fork_usec
    phase_b = {"name": "B", "segments": _r4_segments(save_max, tput_ns,
                                                    tput_s, p99_ns, p99_s),
               "loadgen": dict(loadgen, mode="open"),
               "info_post": {"fields": dict(fields)}, "dump": _r4_dump()}
    return [phase_a, phase_b]


def r4_rep(engine="ferrokv-default", row="R1", load="none", purpose="gate",
           rtt=1.0, fork_usec=3000, save_max=5.0, first_write=1.0,
           tput_ns=1000.0, tput_s=1000.0, p99_ns=1.0, p99_s=1.0,
           fields=None, drain="drained", memory=None, dataset=None,
           phases=None):
    merged = dict(_R4_FIELDS)
    merged.update(fields or {})
    if phases is None:
        phases = _r4_phases(merged, rtt=rtt, fork_usec=fork_usec,
                            save_max=save_max, first_write=first_write,
                            tput_ns=tput_ns, tput_s=tput_s, p99_ns=p99_ns,
                            p99_s=p99_s, drain=drain)
    if memory is None:
        memory = {"phases": {"A": {
            "pair_peak_bytes": 1000, "rss_peak_bytes": 500,
            "rss_baseline_bytes": 100, "nosave_drift_bytes": 0,
            "skewed_or_missed_pct": 0.0, "skew_error_bound_bytes": 0,
            "valkey_sampling_miss_bound_bytes": 0}}}
    if dataset is None:
        dataset = {"S_bytes": 100 * 1024 * 1024, "N": 10, "K": 1}
    return {
        "id": {"rep_id": "0" * 16, "engine": engine, "purpose": purpose,
               "row": row, "load": load, "config_key": "hash/one/100/tiny",
               "config": {"type": "hash", "layout": "one", "size_mib": 100,
                          "shape": "tiny"}},
        "phases": phases, "memory": memory,
        "prov": {"dataset": dataset},
        "class": {"outcome": "VALID", "voided_clauses": []},
    }


def _r4_ref(gate, spec, **kwargs):
    return evaluation.build_vref([r4_rep(engine="valkey", **kwargs)
                                  for _ in range(spec.raw(f"cells.{gate}.reps"))],
                                 spec, gate)


def test_r4_probe_p1a_g1_without_a_reference_is_error():
    spec = real_spec()
    reps = [r4_rep(rtt=12.0) for _ in range(spec.raw("cells.G1.reps"))]
    result = evaluation.eval_g1(r4_cell("G1"), reps, None, {}, spec)
    assert result["verdict"] == "ERROR"


def test_r4_probe_p1b_g1_does_not_pool_valkey_reps():
    spec = real_spec()
    ref = _r4_ref("G1", spec)
    reps = [r4_rep(engine="valkey") for _ in range(spec.raw("cells.G1.reps"))]
    reps += [r4_rep(rtt=50.0) for _ in range(spec.raw("cells.G1.reps"))]
    result = evaluation.eval_g1(r4_cell("G1"), reps, ref, {}, spec)
    bar = next(c for c in result["clauses"] if c["name"] == "G1.bar")
    assert bar["lhs"] == 50.0
    assert result["verdict"] == "FAIL"


def test_r4_probe_p1c_g1_valkey_fork_zero_is_error():
    spec = real_spec()
    ref = _r4_ref("G1", spec, fork_usec=0)
    assert ref["state"] == "ERROR"
    reps = [r4_rep(rtt=1.0) for _ in range(spec.raw("cells.G1.reps"))]
    result = evaluation.eval_g1(r4_cell("G1"), reps, ref, {}, spec)
    assert result["verdict"] == "ERROR"


def test_r4_probe_p2a_g2_missing_first_write_or_crashed_max_is_error():
    spec = real_spec()
    ref = _r4_ref("G2", spec)
    reps = [r4_rep() for _ in range(spec.raw("cells.G2.reps"))]
    reps[0] = r4_rep(first_write=None)
    result = evaluation.eval_g2(r4_cell("G2"), reps, ref, {}, spec)
    assert result["verdict"] == "ERROR"
    reps = [r4_rep() for _ in range(spec.raw("cells.G2.reps"))]
    reps[0]["phases"][0]["segments"]["save"]["max_ms"] = None
    result = evaluation.eval_g2(r4_cell("G2"), reps, ref, {}, spec)
    assert result["verdict"] == "ERROR"


def test_r4_probe_p2b_g2_without_a_valkey_fork_is_error():
    spec = real_spec()
    reps = [r4_rep(first_write=12.0)
            for _ in range(spec.raw("cells.G2.reps"))]
    result = evaluation.eval_g2(r4_cell("G2"), reps, None, {}, spec)
    assert result["verdict"] == "ERROR"


def _r4_g2_calib(t_c=1.0, t_e=10.0, t_b=1.0, fork_min=1.0):
    return {"t_c_ms": t_c, "t_e_ms": t_e, "t_b_ms_per_mb": t_b,
            "valkey_fork_min_ms": fork_min}


def _r4_g2_exempt(config, **over):
    entry = {"config_key": config, "k_cmd": 1, "N_design": 1,
             "Sigma_design_mb": 1, "R_cell": 0}
    entry.update(over)
    return entry


def test_r4_g2_exempt_cell_needs_every_rep_to_confirm_the_capture():
    config = "hash/one/100/tiny"
    spec = copy.deepcopy(real_spec())
    set_path(spec.doc, "cells.G2.l1_exempt_cells", [_r4_g2_exempt(config)])
    ref = _r4_ref("G2", spec)
    calib = _r4_g2_calib()
    tiny = {"snapshot_l1_capture_max_entries": 1,
            "snapshot_l1_capture_max_bytes": 1}
    reps = [r4_rep(save_max=50.0, first_write=50.0, fields=tiny)
            for _ in range(spec.raw("cells.G2.reps"))]
    gated = evaluation.eval_g2(r4_cell("G2"), reps, ref, calib, spec)
    assert gated["verdict"] == "FAIL"
    assert not any(c["name"] == "G2.l1_scope" for c in gated["clauses"])

    confirmed = {"snapshot_l1_capture_max_entries": 1,
                 "snapshot_l1_capture_max_bytes": 1024 * 1024}
    reps = [r4_rep(save_max=50.0, first_write=50.0, fields=confirmed)
            for _ in range(spec.raw("cells.G2.reps"))]
    exempt = evaluation.eval_g2(r4_cell("G2"), reps, ref, calib, spec)
    assert exempt["verdict"] == "NOT_IMPLEMENTED"
    assert evaluation.cell_outcome(exempt) == "INCOMPLETE"
    assert any(c["name"] == "G2.l1_scope" for c in exempt["clauses"])

    bare = copy.deepcopy(real_spec())
    set_path(bare.doc, "cells.G2.l1_exempt_cells", [config])
    reps = [r4_rep(save_max=50.0, first_write=50.0, fields=confirmed)
            for _ in range(bare.raw("cells.G2.reps"))]
    refused = evaluation.eval_g2(r4_cell("G2"), reps, ref, calib, bare)
    assert refused["verdict"] == "FAIL"
    assert not any(c["name"] == "G2.l1_scope" for c in refused["clauses"])


def test_r4_g2_l1_exemption_requires_the_designed_inequality():
    config = "hash/one/100/tiny"
    spec = copy.deepcopy(real_spec())
    set_path(spec.doc, "cells.G2.l1_exempt_cells", [_r4_g2_exempt(config)])
    ref = _r4_ref("G2", spec)
    big = {"snapshot_l1_capture_max_entries": 1,
           "snapshot_l1_capture_max_bytes": 10 * 1024 * 1024}
    reps = [r4_rep(save_max=999.0, first_write=999.0, fields=big)
            for _ in range(spec.raw("cells.G2.reps"))]
    below = _r4_g2_calib(t_c=0.0, t_e=0.0, t_b=0.0, fork_min=10.0)
    result = evaluation.eval_g2(r4_cell("G2"), reps, ref, below, spec)
    assert result["verdict"] == "FAIL"
    assert not any(c["name"] == "G2.l1_scope" for c in result["clauses"])
    tiny = {"snapshot_l1_capture_max_entries": 1,
            "snapshot_l1_capture_max_bytes": 1}
    reps = [r4_rep(save_max=999.0, first_write=999.0, fields=tiny)
            for _ in range(spec.raw("cells.G2.reps"))]
    result = evaluation.eval_g2(r4_cell("G2"), reps, ref,
                                _r4_g2_calib(), spec)
    assert result["verdict"] == "FAIL"
    assert not any(c["name"] == "G2.l1_scope" for c in result["clauses"])


def test_r4_g3_phase_configuration_mismatch_is_error():
    spec = real_spec()
    reps = [r4_rep() for _ in range(spec.raw("cells.G3.reps"))]
    reps[0]["phases"][0]["loadgen"]["clients"] = 999
    result = evaluation.eval_g3(r4_cell("G3"), reps, None, {}, spec)
    assert result["verdict"] == "ERROR"
    clause = next(c for c in result["clauses"]
                  if c["name"] == "G3.phase_config")
    assert clause["pass"] == "ERROR"


def test_r4_probe_p3_g3_missing_ferro_ratio_is_error():
    spec = real_spec()
    reps = [r4_rep() for _ in range(spec.raw("cells.G3.reps"))]
    del reps[0]["phases"][0]["segments"]["save"]["throughput_ops_s"]
    result = evaluation.eval_g3(r4_cell("G3"), reps, None, {}, spec)
    assert result["verdict"] == "ERROR"


def test_r4_probe_p3b_g3_valkey_ratios_do_not_feed_the_cell():
    spec = real_spec()
    reps = [r4_rep() for _ in range(spec.raw("cells.G3.reps"))]
    reps += [r4_rep(engine="valkey", tput_s=1.0, p99_s=100.0)
             for _ in range(spec.raw("cells.G3.reps"))]
    result = evaluation.eval_g3(r4_cell("G3"), reps, None, {}, spec)
    assert result["verdict"] == "PASS"


def test_r4_probe_p4_g4_disabled_counter_is_error():
    spec = real_spec()
    reps = [r4_rep() for _ in range(spec.raw("cells.G4.reps"))]
    del reps[0]["phases"][0]["info_post"]["fields"][
        "snapshot_clone_bytes_peak"]
    result = evaluation.eval_g4(r4_cell("G4"), reps, None, {}, spec)
    assert result["verdict"] == "ERROR"


def test_r4_g4_passed_via_slack_requires_the_slack_band():
    spec = real_spec()
    reps = [r4_rep() for _ in range(spec.raw("cells.G4.reps"))]
    result = evaluation.eval_g4(r4_cell("G4"), reps, None, {}, spec)
    rss = next(c for c in result["clauses"] if c["name"] == "G4.rss")
    assert "via slack: False" in rss["expr"]

    l2 = (spec.num("cells.G4.l2_fixed_mib")
          + _R4_FIELDS["snapshot_clones_touched"]
          * spec.num("cells.G4.l2_per_touched_clone_kib")
          + math.ceil(_R4_FIELDS["snapshot_last_attached_buckets"]
                      * spec.raw("cells.G4.l2_bits_per_bucket")
                      / len("12345678")))
    base = (_R4_FIELDS["snapshot_clone_bytes_peak"]
            + _R4_FIELDS["snapshot_retired_peak_bytes"]
            + _R4_FIELDS["db_large_index_bytes"] + l2)
    memory = {"phases": {"A": {
        "pair_peak_bytes": 1000, "rss_peak_bytes": 100 + base + 1,
        "rss_baseline_bytes": 100, "nosave_drift_bytes": 0,
        "skewed_or_missed_pct": 0.0, "skew_error_bound_bytes": 0,
        "valkey_sampling_miss_bound_bytes": 0}}}
    reps = [r4_rep(memory=memory) for _ in range(spec.raw("cells.G4.reps"))]
    result = evaluation.eval_g4(r4_cell("G4"), reps, None, {}, spec)
    rss = next(c for c in result["clauses"] if c["name"] == "G4.rss")
    assert rss["pass"] is True
    assert "via slack: True" in rss["expr"]


def test_r4_g4_missing_required_fields_are_errors_not_ni():
    spec = real_spec()
    count = spec.raw("cells.G4.reps")
    reps = [r4_rep() for _ in range(count)]
    del reps[0]["memory"]["phases"]["A"]["rss_peak_bytes"]
    result = evaluation.eval_g4(r4_cell("G4"), reps, None, {}, spec)
    assert result["verdict"] == "ERROR"
    reps = [r4_rep() for _ in range(count)]
    del reps[0]["prov"]["dataset"]["S_bytes"]
    result = evaluation.eval_g4(r4_cell("G4"), reps, None, {}, spec)
    assert result["verdict"] == "ERROR"
    reps = [r4_rep() for _ in range(count)]
    del reps[0]["phases"][0]["info_post"]["fields"][
        "snapshot_last_attached_bytes"]
    result = evaluation.eval_g4(r4_cell("G4"), reps, None, {}, spec)
    assert result["verdict"] == "ERROR"
    reps = [r4_rep(purpose="write_free",
                   fields={"snapshot_clone_entries_copied": 10,
                           "snapshot_last_attached_entries": 10})
            for _ in range(count)]
    del reps[0]["prov"]["dataset"]["N"]
    result = evaluation.eval_g4(r4_cell("G4"), reps, None, {}, spec)
    assert result["verdict"] == "ERROR"


def test_r4_g4_missing_drain_reason_is_error():
    spec = real_spec()
    reps = [r4_rep() for _ in range(spec.raw("cells.G4.reps"))]
    del reps[0]["phases"][0]["drain_end_reason"]
    result = evaluation.eval_g4(r4_cell("G4"), reps, None, {}, spec)
    assert result["verdict"] == "ERROR"
    drain = next(c for c in result["clauses"] if c["name"] == "G4.drain")
    assert drain["pass"] == "ERROR"


def test_r4_g4_excludes_write_free_reps():
    spec = real_spec()
    reps = [r4_rep() for _ in range(spec.raw("cells.G4.reps"))]
    wf = _r4_write_free()
    wf["phases"][0]["info_post"] = {"fields": {
        "snapshot_clone_bytes_peak": 10 ** 12,
        "snapshot_last_attached_bytes": 0}}
    reps.append(wf)
    result = evaluation.eval_g4(r4_cell("G4"), reps, None, {}, spec)
    assert result["verdict"] == "PASS"
    assert not any(c["name"] == "G4.rep_count" for c in result["clauses"])


def test_r4_probe_p5_g12_digest_mismatch_fails_and_bad_digest_errors():
    spec = real_spec()
    ref = {"digest_write_free": "b" * 40}

    def write_free(pre, dumped):
        phase = {"name": "writefree", "digest_pre": pre,
                 "digest_dump": dumped, "dump": _r4_dump()}
        return r4_rep(purpose="write_free", phases=[phase])

    reps = [r4_rep() for _ in range(spec.raw("cells.G12.reps"))]
    reps.append(write_free("a" * 40, "a" * 40))
    result = evaluation.eval_g12(r4_cell("G12"), reps, ref, {}, spec)
    assert result["verdict"] == "FAIL"
    reps[-1] = write_free("zz", "zz")
    result = evaluation.eval_g12(r4_cell("G12"), reps, ref, {}, spec)
    assert result["verdict"] == "ERROR"
    reps[-1] = write_free("a" * 40, "a" * 40)
    result = evaluation.eval_g12(
        r4_cell("G12"), reps,
        {"digest_write_free": "not-a-40-hex-digest"}, {}, spec)
    assert result["verdict"] == "ERROR"


def _r4_write_free(pre=None, dumped=None):
    phase = {"name": "writefree",
             "digest_pre": "a" * 40 if pre is None else pre,
             "digest_dump": "a" * 40 if dumped is None else dumped,
             "dump": _r4_dump()}
    return r4_rep(purpose="write_free", phases=[phase])


def test_r4_g12_zero_timed_reps_is_never_pass():
    spec = real_spec()
    ref = {"digest_write_free": "a" * 40}
    reps = [_r4_write_free()]
    result = evaluation.eval_g12(r4_cell("G12"), reps, ref, {}, spec)
    assert result["verdict"] == "ERROR"
    assert any(c["name"] == "G12.rep_count" for c in result["clauses"])


def test_r4_g12_valkey_reps_do_not_fill_the_cell_build_count():
    spec = real_spec()
    ref = {"digest_write_free": "a" * 40}
    reps = [r4_rep(engine="valkey")
            for _ in range(spec.raw("cells.G12.reps"))]
    reps.append(_r4_write_free())
    result = evaluation.eval_g12(r4_cell("G12"), reps, ref, {}, spec)
    assert result["verdict"] == "ERROR"
    count = next(c for c in result["clauses"] if c["name"] == "G12.rep_count")
    assert count["lhs"] == 0


def test_r4_g12_missing_dump_fields_are_clause_errors():
    spec = real_spec()
    ref = {"digest_write_free": "a" * 40}
    reps = [r4_rep() for _ in range(spec.raw("cells.G12.reps"))]
    reps.append(_r4_write_free())
    del reps[0]["phases"][0]["dump"]["check_rdb"]["rc"]
    result = evaluation.eval_g12(r4_cell("G12"), reps, ref, {}, spec)
    assert result["verdict"] == "ERROR"
    reps = [r4_rep() for _ in range(spec.raw("cells.G12.reps"))]
    reps.append(_r4_write_free())
    del reps[0]["phases"][0]["dump"]["valkey_load"]["dbsize"]
    result = evaluation.eval_g12(r4_cell("G12"), reps, ref, {}, spec)
    assert result["verdict"] == "ERROR"


def test_r4_g12_timed_reps_without_measurement_dumps_are_error():
    spec = real_spec()
    ref = {"digest_write_free": "a" * 40}
    reps = [r4_rep() for _ in range(spec.raw("cells.G12.reps"))]
    for rep in reps:
        for phase in rep["phases"]:
            phase.pop("dump", None)
    reps.append(_r4_write_free())
    result = evaluation.eval_g12(r4_cell("G12"), reps, ref, {}, spec)
    assert result["verdict"] == "ERROR"
    assert any(c["name"] == "G12.check_rdb" and c["pass"] == "ERROR"
               for c in result["clauses"])
    assert any(c["name"] == "G12.valkey_load" and c["pass"] == "ERROR"
               for c in result["clauses"])

    reps = [r4_rep() for _ in range(spec.raw("cells.G12.reps"))]
    for rep in reps:
        for phase in rep["phases"]:
            phase["dump"] = None
    reps.append(_r4_write_free())
    result = evaluation.eval_g12(r4_cell("G12"), reps, ref, {}, spec)
    assert result["verdict"] == "ERROR"


def test_r4_g12_unknown_purpose_is_error():
    spec = real_spec()
    ref = {"digest_write_free": "a" * 40}
    reps = [r4_rep() for _ in range(spec.raw("cells.G12.reps"))]
    reps.append(_r4_write_free())
    reps.append(r4_rep(purpose="gat"))
    result = evaluation.eval_g12(r4_cell("G12"), reps, ref, {}, spec)
    assert result["verdict"] == "ERROR"
    assert "unknown_purpose:gat" in result["reasons"]
    clause = next(c for c in result["clauses"] if c["name"] == "G12.purpose")
    assert clause["pass"] == "ERROR"


def test_r4_g12_digest_rep_is_scoped_to_the_cell_build():
    spec = real_spec()
    ref = {"digest_write_free": "a" * 40}
    reps = [r4_rep(engine="ferrokv-default")
            for _ in range(spec.raw("cells.G12.reps"))]
    wrong = _r4_write_free()
    wrong["id"]["engine"] = "ferrokv-thread"
    reps.append(wrong)
    result = evaluation.eval_g12(
        r4_cell("G12", build="default"), reps, ref, {}, spec)
    assert result["verdict"] == "ERROR"
    assert any(c["name"] == "G12.digest" and c["pass"] == "ERROR"
               for c in result["clauses"])

    reps = [r4_rep(engine="ferrokv-thread")
            for _ in range(spec.raw("cells.G12.reps"))]
    right = _r4_write_free()
    right["id"]["engine"] = "ferrokv-thread"
    reps.append(right)
    result = evaluation.eval_g12(
        r4_cell("G12", build="thread"), reps, ref, {}, spec)
    assert result["verdict"] == "PASS"


def test_r4_probe_p6_g10_zero_counters_is_error():
    spec = real_spec()
    fields = {"snapshot_copy_step_max_us": 0,
              "snapshot_pump_call_max_us": 0,
              "snapshot_clone_done_us": 0, "snapshot_pump_calls": 0}
    reps = [r4_rep(fields=fields) for _ in range(spec.raw("cells.G10.reps"))]
    result = evaluation.eval_g10(r4_cell("G10"), reps, None, {}, spec)
    assert result["verdict"] == "ERROR"
    assert "no_save_work" in result["reasons"]


def test_r4_probe_p6b_g10_r4_skips_the_l10_pump_bar():
    spec = real_spec()
    fields = {"snapshot_copy_step_max_us": 400,
              "snapshot_pump_call_max_us": 1800,
              "snapshot_clone_done_us": 1000, "snapshot_pump_calls": 10}
    reps = [r4_rep(row="R4", fields=fields)
            for _ in range(spec.raw("cells.G10.reps"))]
    result = evaluation.eval_g10(r4_cell("G10", row="R4"), reps, None, {},
                                 spec)
    assert not any(c["name"] == "G10.l10_l100_pump_call"
                   for c in result["clauses"])
    assert all(c["pass"] is True for c in result["clauses"]
               if c["name"] in ("G10.pump_call", "G10.step",
                                "G10.ceiling_trigger"))
    assert result["verdict"] == "NOT_IMPLEMENTED"


def test_r4_g10_evaluates_every_phase_even_with_zero_done_and_pumps():
    spec = real_spec()
    reps = [r4_rep() for _ in range(spec.raw("cells.G10.reps"))]
    for rep in reps:
        rep["phases"][1]["info_post"]["fields"].update({
            "snapshot_copy_step_max_us": 9999,
            "snapshot_pump_call_max_us": 1700,
            "snapshot_clone_done_us": 0, "snapshot_pump_calls": 0})
    result = evaluation.eval_g10(r4_cell("G10"), reps, None, {}, spec)
    assert result["verdict"] == "FAIL"
    assert any(c["name"] == "G10.step" and c["pass"] is False
               for c in result["clauses"])
    every = evaluation.g10_invariant_all_reps(reps, spec)
    assert every["verdict"] == "FAIL"
    assert any(c["name"] == "G10.step" and c["pass"] is False
               for c in every["clauses"])


def test_r4_g10_absent_counters_are_error_even_in_a_quiet_phase():
    spec = real_spec()
    reps = [r4_rep() for _ in range(spec.raw("cells.G10.reps"))]
    reps[0]["phases"][1]["info_post"]["fields"].update({
        "snapshot_clone_done_us": 0, "snapshot_pump_calls": 0})
    del reps[0]["phases"][1]["info_post"]["fields"][
        "snapshot_copy_step_max_us"]
    result = evaluation.eval_g10(r4_cell("G10"), reps, None, {}, spec)
    assert result["verdict"] == "ERROR"
    assert any(c["name"] == "G10.step" and c["pass"] == "ERROR"
               for c in result["clauses"])


def test_r4_probe_p7_g1b_zero_attached_fails():
    spec = real_spec()
    ref = _r4_ref("G1b", spec)
    fields = {"snapshot_last_clones_attached": 0}
    reps = [r4_rep(fields=fields) for _ in range(spec.raw("cells.G1b.reps"))]
    assert evaluation.eval_g1b(r4_cell("G1b"), reps, ref, {}, spec)[
        "verdict"] == "FAIL"
    assert evaluation.eval_g1b(r4_cell("G1b"), reps, None, {}, spec)[
        "verdict"] == "ERROR"


def test_r4_probe_p8_p8b_g15_deferred_to_r14():
    """P8/P8b (G15 calibration and T-band) are deferred to increment r14."""
    assert not hasattr(evaluation, "eval_g15")


def test_r4_probe_p9_g1_trigger_is_retest_not_fail():
    spec = real_spec()
    ref = _r4_ref("G1", spec)
    reps = [r4_rep(rtt=value) for value in (1.0, 1.0, 1.0, 1.0, 9.0)]
    result = evaluation.eval_g1(r4_cell("G1"), reps, ref, {}, spec)
    assert result["verdict"] == "RETEST_TRIGGERED"
    assert result["retest_triggered"] is True
    assert next(c for c in result["clauses"]
                if c["name"] == "G1.bar")["pass"] is True


def test_r4_probe_p10_l8_deferred_to_r16():
    """P10 (L8 hard-expand kills) is deferred to increment r16."""
    assert not hasattr(evaluation, "eval_l8")


def test_r4_every_clause_records_a_spec_key_path():
    spec = real_spec()
    g1_ref = _r4_ref("G1", spec)
    g2_ref = _r4_ref("G2", spec)
    g1b_ref = _r4_ref("G1b", spec)
    g4_reps = [r4_rep() for _ in range(spec.raw("cells.G4.reps"))]
    wf = r4_rep(purpose="write_free", phases=[{
        "name": "writefree", "digest_pre": "a" * 40, "digest_dump": "a" * 40,
        "dump": _r4_dump()}])
    g12_reps = [r4_rep() for _ in range(spec.raw("cells.G12.reps"))] + [wf]
    results = [
        evaluation.eval_g1(r4_cell("G1"),
                           [r4_rep() for _ in range(spec.raw("cells.G1.reps"))],
                           g1_ref, {}, spec),
        evaluation.eval_g1b(r4_cell("G1b"),
                            [r4_rep() for _ in range(
                                spec.raw("cells.G1b.reps"))],
                            g1b_ref, {}, spec),
        evaluation.eval_g2(r4_cell("G2"),
                           [r4_rep() for _ in range(spec.raw("cells.G2.reps"))],
                           g2_ref, {}, spec),
        evaluation.eval_g3(r4_cell("G3"),
                           [r4_rep() for _ in range(spec.raw("cells.G3.reps"))],
                           None, {}, spec),
        evaluation.eval_g4(r4_cell("G4"), g4_reps, None, {}, spec),
        evaluation.eval_g10(r4_cell("G10"),
                            [r4_rep() for _ in range(
                                spec.raw("cells.G10.reps"))],
                            None, {}, spec),
        evaluation.eval_g12(r4_cell("G12"), g12_reps,
                            {"digest_write_free": "a" * 40}, {}, spec),
    ]
    for result in results:
        assert result["clauses"]
        for clause in result["clauses"]:
            for path in clause["key_paths"]:
                assert isinstance(path, str) and path
                spec.resolve(path)


class _R4ClauseScope:
    def __init__(self, recorder, name):
        self._recorder = recorder
        self.name = name

    def __enter__(self):
        self._recorder._stack.append(self.name)
        self._recorder.clause_reads.setdefault(self.name, set())
        return self

    def __exit__(self, exc_type, exc, traceback):
        self._recorder._stack.pop()
        return False


class _R4Recorder:
    def __init__(self, spec):
        self._spec = spec
        self.reads = []
        self.clause_reads = {}
        self._stack = []

    def _record(self, path):
        self.reads.append(path)
        if self._stack:
            self.clause_reads.setdefault(self._stack[-1], set()).add(path)

    def clause(self, name):
        return _R4ClauseScope(self, name)

    def raw(self, path):
        self._record(path)
        return self._spec.raw(path)

    def num(self, path):
        self._record(path)
        return self._spec.num(path)

    def resolve(self, path):
        self._record(path)
        return self._spec.resolve(path)

    def bool(self, path):
        self._record(path)
        return self._spec.bool(path)

    def str(self, path):
        self._record(path)
        return self._spec.str(path)

    def __getattr__(self, name):
        return getattr(self._spec, name)


class _StaticClauseReads:
    def __init__(self, mapping):
        self.clause_reads = mapping


def _assert_clause_reads(result, recorder):
    for clause in result["clauses"]:
        expected = set(clause["key_paths"])
        actual = recorder.clause_reads.get(clause["name"], set())
        assert expected == actual, (
            clause["name"], sorted(expected), sorted(actual))


def test_r4_clause_key_paths_are_the_keys_actually_read():
    base = real_spec()
    g1_spec = _R4Recorder(base)
    g1 = evaluation.eval_g1(
        r4_cell("G1"),
        [r4_rep() for _ in range(base.raw("cells.G1.reps"))],
        _r4_ref("G1", base), {}, g1_spec)
    _assert_clause_reads(g1, g1_spec)

    g1b_spec = _R4Recorder(base)
    g1b = evaluation.eval_g1b(
        r4_cell("G1b"),
        [r4_rep() for _ in range(base.raw("cells.G1b.reps"))],
        _r4_ref("G1b", base), {}, g1b_spec)
    _assert_clause_reads(g1b, g1b_spec)
    rtt = next(c for c in g1b["clauses"] if c["name"] == "G1b.rtt")
    assert rtt["key_paths"] == ["cells.G1.threshold_ms_over_fork"]

    g4_spec = _R4Recorder(base)
    g4 = evaluation.eval_g4(
        r4_cell("G4"),
        [r4_rep() for _ in range(base.raw("cells.G4.reps"))],
        None, {}, g4_spec)
    _assert_clause_reads(g4, g4_spec)
    assert "cells.G4.drain_ratio" not in g4_spec.reads
    assert "cells.G4.entries_copied_pass" not in g4_spec.reads
    clone = next(c for c in g4["clauses"] if c["name"] == "G4.clone_bytes")
    assert "cells.G4.no_adopt_clone_bytes_ratio" in clone["key_paths"]
    assert "cells.G4.l2_fixed_mib" in clone["key_paths"]
    assert "cells.G4.l2_per_touched_clone_kib" in clone["key_paths"]
    assert "cells.G4.l2_bits_per_bucket" in clone["key_paths"]
    assert "cells.G4.clone_bytes_pass_no_adopt" not in clone["key_paths"]
    rss = next(c for c in g4["clauses"] if c["name"] == "G4.rss")
    assert "cells.G4.slack_mb" in rss["key_paths"]
    assert "cells.G4.slack_pct" in rss["key_paths"]
    assert "cells.G4.rss_pass" not in rss["key_paths"]
    drain = next(c for c in g4["clauses"] if c["name"] == "G4.drain")
    assert drain["key_paths"] == []
    entries = next(c for c in g4["clauses"] if c["name"] == "G4.entries_copied")
    assert entries["key_paths"] == []

    g2_spec = _R4Recorder(base)
    g2 = evaluation.eval_g2(
        r4_cell("G2"),
        [r4_rep() for _ in range(base.raw("cells.G2.reps"))],
        _r4_ref("G2", base), {}, g2_spec)
    _assert_clause_reads(g2, g2_spec)

    g3_spec = _R4Recorder(base)
    g3 = evaluation.eval_g3(
        r4_cell("G3"),
        [r4_rep() for _ in range(base.raw("cells.G3.reps"))],
        None, {}, g3_spec)
    _assert_clause_reads(g3, g3_spec)

    g10_spec = _R4Recorder(base)
    g10 = evaluation.eval_g10(
        r4_cell("G10"),
        [r4_rep() for _ in range(base.raw("cells.G10.reps"))],
        None, {}, g10_spec)
    _assert_clause_reads(g10, g10_spec)

    g12_spec = _R4Recorder(base)
    g12 = evaluation.eval_g12(
        r4_cell("G12"),
        [r4_rep() for _ in range(base.raw("cells.G12.reps"))]
        + [_r4_write_free()],
        {"digest_write_free": "a" * 40}, {}, g12_spec)
    _assert_clause_reads(g12, g12_spec)
    assert "cells.G12.pass" not in g12_spec.reads
    assert "cells.G12.key_count" not in g12_spec.reads

    exempt_spec = copy.deepcopy(base)
    config = "hash/one/100/tiny"
    set_path(exempt_spec.doc, "cells.G2.l1_exempt_cells",
             [_r4_g2_exempt(config)])
    exempt_rec = _R4Recorder(exempt_spec)
    confirmed = {"snapshot_l1_capture_max_entries": 1,
                 "snapshot_l1_capture_max_bytes": 1024 * 1024}
    exempt = evaluation.eval_g2(
        r4_cell("G2"),
        [r4_rep(save_max=50.0, first_write=50.0, fields=confirmed)
         for _ in range(exempt_spec.raw("cells.G2.reps"))],
        _r4_ref("G2", exempt_spec), _r4_g2_calib(), exempt_rec)
    _assert_clause_reads(exempt, exempt_rec)
    assert any(c["name"] == "G2.l1_scope" for c in exempt["clauses"])

    fake = {"clauses": [{"name": "bad",
                         "key_paths": ["cells.G4.entries_copied_pass"]}]}
    unread = _StaticClauseReads({"bad": {"cells.G4.reps"}})
    try:
        _assert_clause_reads(fake, unread)
    except AssertionError:
        pass
    else:
        raise AssertionError("plant2: an unread key path was accepted")


def test_r4_clause_key_paths_reject_a_wrong_but_resolving_path():
    """plant1: `cells.G4.reps` added to G4.clone_bytes must be rejected.

    It resolves and is read elsewhere by eval_g4, so only per-clause equality
    can reject it.
    """
    spec = real_spec()
    recorder = _R4Recorder(spec)
    reps = [r4_rep() for _ in range(spec.raw("cells.G4.reps"))]
    result = evaluation.eval_g4(r4_cell("G4"), reps, None, {}, recorder)
    clone = next(c for c in result["clauses"] if c["name"] == "G4.clone_bytes")
    expected = {"cells.G4.no_adopt_clone_bytes_ratio", *evaluation._L2_PATHS}
    assert recorder.clause_reads["G4.clone_bytes"] == expected
    clone["key_paths"].append("cells.G4.reps")
    try:
        _assert_clause_reads(result, recorder)
    except AssertionError:
        pass
    else:
        raise AssertionError(
            "plant1: a wrong-but-resolving path was accepted")


def test_r4_g1_unknown_purpose_is_error():
    spec = real_spec()
    ref = _r4_ref("G1", spec)
    reps = [r4_rep(rtt=1.0) for _ in range(spec.raw("cells.G1.reps"))]
    reps.append(r4_rep(purpose="gat", rtt=999.0))
    result = evaluation.eval_g1(r4_cell("G1"), reps, ref, {}, spec)
    assert result["verdict"] == "ERROR"
    assert "unknown_purpose:gat" in result["reasons"]
    assert any(c["name"] == "G1.purpose" for c in result["clauses"])


def test_r4_g1b_unknown_purpose_is_error():
    spec = real_spec()
    ref = _r4_ref("G1b", spec)
    reps = [r4_rep() for _ in range(spec.raw("cells.G1b.reps"))]
    reps.append(r4_rep(purpose="gat"))
    result = evaluation.eval_g1b(r4_cell("G1b"), reps, ref, {}, spec)
    assert result["verdict"] == "ERROR"
    assert "unknown_purpose:gat" in result["reasons"]
    assert any(c["name"] == "G1b.purpose" for c in result["clauses"])


def test_r4_g2_unknown_purpose_is_error():
    spec = real_spec()
    ref = _r4_ref("G2", spec)
    reps = [r4_rep() for _ in range(spec.raw("cells.G2.reps"))]
    reps.append(r4_rep(purpose="gat", first_write=999.0, save_max=999.0))
    result = evaluation.eval_g2(r4_cell("G2"), reps, ref, {}, spec)
    assert result["verdict"] == "ERROR"
    assert "unknown_purpose:gat" in result["reasons"]
    assert any(c["name"] == "G2.purpose" for c in result["clauses"])


def test_r4_g3_unknown_purpose_is_error():
    spec = real_spec()
    reps = [r4_rep() for _ in range(spec.raw("cells.G3.reps"))]
    reps.append(r4_rep(purpose="gat", tput_s=0.0))
    result = evaluation.eval_g3(r4_cell("G3"), reps, None, {}, spec)
    assert result["verdict"] == "ERROR"
    assert "unknown_purpose:gat" in result["reasons"]
    assert any(c["name"] == "G3.purpose" for c in result["clauses"])


def test_r4_g4_unknown_purpose_is_error():
    spec = real_spec()
    reps = [r4_rep() for _ in range(spec.raw("cells.G4.reps"))]
    reps.append(r4_rep(
        purpose="gat",
        fields={"snapshot_clone_bytes_peak": 10 ** 15}))
    result = evaluation.eval_g4(r4_cell("G4"), reps, None, {}, spec)
    assert result["verdict"] == "ERROR"
    assert "unknown_purpose:gat" in result["reasons"]
    assert any(c["name"] == "G4.purpose" for c in result["clauses"])


def test_r4_g10_unknown_purpose_is_error():
    spec = real_spec()
    reps = [r4_rep() for _ in range(spec.raw("cells.G10.reps"))]
    reps.append(r4_rep(purpose="gat"))
    result = evaluation.eval_g10(r4_cell("G10"), reps, None, {}, spec)
    assert result["verdict"] == "ERROR"
    assert "unknown_purpose:gat" in result["reasons"]
    assert any(c["name"] == "G10.purpose" for c in result["clauses"])


def test_r4_g10_all_reps_unknown_purpose_is_error():
    spec = real_spec()
    reps = [r4_rep(), r4_rep(purpose="gat")]
    result = evaluation.g10_invariant_all_reps(reps, spec)
    assert result["verdict"] == "ERROR"
    assert "unknown_purpose:gat" in result["reasons"]
    assert any(c["name"] == "G10.purpose" for c in result["clauses"])


def test_r4_build_vref_unknown_purpose_is_error():
    spec = real_spec()
    reps = [r4_rep(engine="valkey")
            for _ in range(spec.raw("cells.G1.reps"))]
    reps.append(r4_rep(engine="valkey", purpose="gat"))
    ref = evaluation.build_vref(reps, spec, "G1")
    assert ref["state"] == "ERROR"
    assert "unknown_purpose:gat" in ref["reasons"]


def test_r4_recoverage_g1_pass_and_fail():
    spec = real_spec()
    ref = _r4_ref("G1", spec)
    good = [r4_rep(rtt=4.0) for _ in range(spec.raw("cells.G1.reps"))]
    bad = [r4_rep(rtt=8.0) for _ in range(spec.raw("cells.G1.reps"))]
    assert evaluation.eval_g1(r4_cell("G1"), good, ref, {}, spec)[
        "verdict"] == "PASS"
    assert evaluation.eval_g1(r4_cell("G1"), bad, ref, {}, spec)[
        "verdict"] == "FAIL"


def test_r4_recoverage_g2_first_write_bar():
    spec = real_spec()
    ref = _r4_ref("G2", spec)
    good = [r4_rep(first_write=2.0, save_max=4.0)
            for _ in range(spec.raw("cells.G2.reps"))]
    bad = [r4_rep(first_write=8.0, save_max=4.0)
           for _ in range(spec.raw("cells.G2.reps"))]
    assert evaluation.eval_g2(r4_cell("G2"), good, ref, {}, spec)[
        "verdict"] == "PASS"
    assert evaluation.eval_g2(r4_cell("G2"), bad, ref, {}, spec)[
        "verdict"] == "FAIL"


def test_r4_recoverage_g10_invariant_and_ceiling():
    spec = real_spec()
    good = [r4_rep() for _ in range(spec.raw("cells.G10.reps"))]
    assert evaluation.eval_g10(r4_cell("G10"), good, None, {}, spec)[
        "verdict"] == "PASS"
    fields = {"snapshot_copy_step_max_us": 600,
              "snapshot_pump_call_max_us": 1700}
    bad = [r4_rep(fields=fields)
           for _ in range(spec.raw("cells.G10.reps"))]
    result = evaluation.eval_g10(r4_cell("G10"), bad, None, {}, spec)
    assert result["verdict"] == "FAIL"
    assert not next(c for c in result["clauses"]
                    if c["name"] == "G10.ceiling_trigger")["pass"]


def test_r4_g10_all_reps_covers_every_build_while_the_cell_is_scoped():
    spec = real_spec()
    bad = {"snapshot_copy_step_max_us": 600,
           "snapshot_pump_call_max_us": 1700}
    reps = [r4_rep(engine="ferrokv-default"),
            r4_rep(engine="ferrokv-thread", fields=bad)]
    scoped = evaluation.eval_g10(
        r4_cell("G10", build="default"), reps, None, {}, spec)
    assert scoped["verdict"] == "PASS"
    every = evaluation.g10_invariant_all_reps(reps, spec)
    assert every["verdict"] == "FAIL"
    assert any(c["name"] == "G10.ceiling_trigger" and c["pass"] is False
               for c in every["clauses"])


def test_r4_g10_all_reps_skips_valkey_and_needs_a_ferro_rep():
    spec = real_spec()
    valkey = r4_rep(engine="valkey")
    result = evaluation.g10_invariant_all_reps([valkey], spec)
    assert result["verdict"] == "ERROR"
    assert "rep_count:0" in result["reasons"]


def test_r4_recoverage_g4_ni_never_passes_then_live():
    spec = real_spec()
    reps = [r4_rep() for _ in range(spec.raw("cells.G4.reps"))]
    live = evaluation.eval_g4(r4_cell("G4"), reps, None, {}, spec)
    assert live["verdict"] == "PASS"
    for rep in reps:
        del rep["phases"][0]["info_post"]["fields"][
            "snapshot_last_attached_entries"]
        del rep["phases"][0]["info_post"]["fields"][
            "snapshot_clone_entries_copied"]
    ni = evaluation.eval_g4(r4_cell("G4"), reps, None, {}, spec)
    assert ni["verdict"] == "NOT_IMPLEMENTED"
    assert any(c["pass"] == "NOT_IMPLEMENTED" for c in ni["clauses"])
    assert evaluation.cell_outcome(ni) == "INCOMPLETE"


def test_r4_g10_clause_level_voids_are_excluded():
    spec = real_spec()
    reps = [r4_rep() for _ in range(spec.raw("cells.G10.reps"))]
    for rep in reps:
        rep["phases"] = [rep["phases"][0]]
    bad = {"snapshot_copy_step_max_us": 600,
           "snapshot_pump_call_max_us": 1700}
    reps[0]["phases"][0]["info_post"]["fields"].update(bad)
    reps[0]["class"]["voided_clauses"] = ["G10.step",
                                          "G10.ceiling_trigger"]
    result = evaluation.eval_g10(r4_cell("G10"), reps, None, {}, spec)
    assert sum(c["name"] == "G10.step" for c in result["clauses"]) \
        == len(reps) - 1
    assert result["verdict"] == "PASS"
    assert "clause_voided:G10.step" in result["reasons"]


def test_r4_phase_names_agree_between_spec_and_phases_for():
    loaded = real_spec()
    assert "R4ops" not in spec.NON_LOAD_PHASES
    assert set(spec.R4_PHASE_NAMES) <= spec.NON_LOAD_PHASES
    sv = {"wire_sizes_mib": [16, 8, 4],
          "wire_ops": {"hash": [{} for _ in range(4)],
                       "set": [{} for _ in range(4)]}}
    names = records.PHASES_FOR("R4", "gate", "none", 0, "hash", sv)
    assert set(names) == set(spec.R4_PHASE_NAMES)


# ---------------------------------------------------------------------------
# r7: A_file adapters (memory windows, Valkey +10, G4, control, bracket)
# ---------------------------------------------------------------------------
R7_BASE = 5_000_000_000
R7_INTERVAL = 100_000_000
R7_WINDOW_END = R7_BASE + 800_000_000
R7_POLL_DELAY_NS = 2_500_000


def _r7_pd():
    return {-6: 0, -5: 10, -4: 20, -3: 30, -2: 40, -1: 50, 0: 100,
            1: 200, 2: 300, 4: 500, 5: 400, 6: 600, 7: 700, 8: 800,
            9: 900}


def _r7_span():
    return {0: 1.0, 1: 2.0, 2: 3.0, 4: 60.0, 5: 4.0, 6: 5.0, 7: 6.0,
            8: 7.0, 9: 8.0}


def _r7_row(k, in_progress="0", delay_ns=0, missed=None):
    if missed is None:
        missed = k == 3
    grid = R7_BASE + k * R7_INTERVAL
    tick = grid + delay_ns
    span = _r7_span().get(k, 1.0)
    rss = 1000 + k * 100
    pd = _r7_pd().get(k, 0)
    children = "4242" if k in (0, 1, 2, 4) else ""
    return {
        "wall_time": "", "elapsed_ms": f"{(grid - R7_BASE) / 1e6:.3f}",
        "tick_monotonic_ns": "" if missed else str(tick),
        "grid_monotonic_ns": str(grid),
        "tick_span_ms": "" if missed else f"{span:.3f}",
        "tick_skewed": "0" if missed else ("1" if k == 4 else "0"),
        "tick_missed": "1" if missed else "0",
        "info_rtt_ms": "0.500000",
        "rdb_bgsave_in_progress": in_progress,
        "engine_pid": "41230",
        "engine_rss_bytes": "" if missed else str(rss),
        "fork_child_pids": "" if missed else children,
        "fork_child_rss_bytes": "",
        "fork_child_private_dirty_bytes":
            "" if missed or not children else str(pd),
        "fork_child_private_clean_bytes": "",
        "pair_bytes": "" if missed else str(rss + pd),
        "pair_peak_bytes": "",
        "mem_available_bytes": "",
        "sample_error": "missed" if missed else "",
        "probe": "",
    }


def _r7_probe_row(k, rtt_ms):
    row = _r7_row(k)
    row["probe"] = "1"
    row["info_rtt_ms"] = f"{rtt_ms:.6f}"
    return row


R7_PROBE_RTTS = (0.2, 0.3, 0.4, 0.5, 0.6)


def _r7_memory_rows():
    probes = [_r7_probe_row(-15 + index, rtt)
              for index, rtt in enumerate(R7_PROBE_RTTS)]
    return probes + [_r7_row(k) for k in range(-6, 10)]


def _r7_memory_expected():
    return {
        "window": {"start_ns": R7_BASE, "end_ns": R7_WINDOW_END},
        "ticks": 9, "skewed": 1, "missed": 1,
        "skewed_or_missed_pct": 100.0 * 2 / 9,
        "span_p50_ms": 4.0, "span_p99_ms": 60.0, "span_max_ms": 60.0,
        "skew_error_bound_bytes": 120.0,
        "rss_baseline_bytes": 900, "rss_peak_bytes": 1800,
        "pair_peak_bytes": 2600,
        "nosave_first_rss_bytes": 500, "nosave_last_rss_bytes": 900,
        "nosave_drift_bytes": 400,
        "pd_decrease_ticks": 1, "children_seen": 4,
    }


R7_INFO_EXPECTED = {"info_rtt_idle_ms": 0.4,
                    "info_rtt_p99_ms": 0.5,
                    "info_rtt_max_ms": 0.5}


def _r7_memory_record(engine="ferrokv-default"):
    return {
        "id": {"engine": engine},
        "memory": {"grid_ms": 100.0,
                   **copy.deepcopy(R7_INFO_EXPECTED),
                   "phases": {"A": copy.deepcopy(_r7_memory_expected())}},
        "phases": [{"name": "A", "loadgen": {},
                    "bgsave": {"send_ns": R7_BASE},
                    "drain_end_ns": R7_WINDOW_END,
                    "nosave_duration_ns": 500_000_000}],
        "void": {"rep_window": {"start_ns": R7_BASE,
                                "end_ns": R7_WINDOW_END}},
    }


def test_r7_memory_window_slicing_on_a_fixture():
    rec = _r7_memory_record()
    got = adapters.memory_windows(rec, _r7_memory_rows())
    assert got["A"] == _r7_memory_expected(), got
    assert adapters.rederive_memory(rec, _r7_memory_rows()) == []


def test_r7_memory_rederive_catches_a_one_unit_tamper():
    rec = _r7_memory_record()
    rec["memory"]["phases"]["A"]["ticks"] += 1
    problems = adapters.rederive_memory(rec, _r7_memory_rows())
    assert any("ticks" in item for item in problems), problems


def test_r7_info_rtt_rederive_matches_and_catches_a_tamper():
    rec = _r7_memory_record()
    rows = _r7_memory_rows()
    got = adapters.info_rtt_stats(rec, rows)
    assert got == R7_INFO_EXPECTED, got
    # A1-N1: p50 never goes into the record.
    assert "info_rtt_p50_ms" not in got
    assert adapters.rederive_memory(rec, rows) == []
    for key in ("info_rtt_idle_ms", "info_rtt_p99_ms",
                "info_rtt_max_ms"):
        tampered = _r7_memory_record()
        tampered["memory"][key] += 1.0
        problems = adapters.rederive_memory(tampered, rows)
        assert any(key in item for item in problems), (key, problems)


def test_r7_control_gap_inside_the_window_is_found():
    rows = [
        {"gap_start_ns": "500000000", "gap_end_ns": "600000000"},
        {"gap_start_ns": "1200000000", "gap_end_ns": "1203000000"},
        {"gap_start_ns": "1990000000", "gap_end_ns": "2100000000"},
        {"gap_start_ns": "1700000000000000000",
         "gap_end_ns": "1700000000002000000"},
    ]
    rec = {"void": {"rep_window": {"start_ns": 1_000_000_000,
                                   "end_ns": 2_000_000_000},
                    "control": {"gaps_in_rep_window": [
                        {"start_ns": 1_200_000_000,
                         "end_ns": 1_203_000_000, "gap_ms": 3.0},
                        {"start_ns": 1_990_000_000,
                         "end_ns": 2_100_000_000, "gap_ms": 110.0}],
                        "max_gap_ms": 110.0}}}
    got = adapters.control_gaps(rec, rows)
    assert [gap["start_ns"] for gap in got["gaps_in_rep_window"]] == [
        1_200_000_000, 1_990_000_000]
    assert got["max_gap_ms"] == 110.0
    assert got["gaps_in_rep_window"][0]["gap_ms"] == 3.0
    assert adapters.rederive_control(rec, rows) == []
    rec["void"]["control"]["gaps_in_rep_window"][0]["start_ns"] = 1_200_000_001
    assert adapters.rederive_control(rec, rows)


def test_r7_control_gap_script_writes_monotonic_columns():
    directory = scratch_dir("r7-control")
    out = directory / "gaps.csv"
    result = subprocess.run(
        [sys.executable, "-I", str(SCRIPTS / "adr10_control_gap.py"),
         "--out", str(out), "--interval-ms", "1", "--gap-ms", "2",
         "--duration", "0.05"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=30)
    assert result.returncode == 0, result.stdout.decode()
    header = out.read_text().splitlines()[0]
    assert header == "gap_start_ns,gap_end_ns,gap_ms", header


def test_r7_g4_baseline_and_drift_match_and_tamper():
    rec = _r7_memory_record()
    got = adapters.g4_baseline_drift(rec, _r7_memory_rows())
    assert got == {"rss_baseline_bytes": 900, "rss_peak_bytes": 1800,
                   "nosave_first_rss_bytes": 500,
                   "nosave_last_rss_bytes": 900,
                   "nosave_drift_bytes": 400}, got
    assert adapters.rederive_g4(rec, _r7_memory_rows()) == []
    rec["memory"]["phases"]["A"]["nosave_drift_bytes"] = 401
    problems = adapters.rederive_g4(rec, _r7_memory_rows())
    assert any("nosave_drift_bytes" in item for item in problems), problems


def _r7_valkey_rows(first0, end):
    # One in-progress tick per grid until the save poller's first0, then 0.
    # The range covers `drain_end_ns` (10 extra ticks) with margin.
    return [_r7_row(k, in_progress=(
                "1" if R7_BASE + k * R7_INTERVAL < first0 else "0"),
                missed=False)
            for k in range(-2, 21)]


def _r7_valkey_record(first0, end):
    phase = {"name": "A", "bgsave": {"send_ns": R7_BASE},
             "save": {"first0_ns": first0}, "drain_end_ns": end}
    return {"id": {"engine": "valkey"}, "memory": {"grid_ms": 100.0,
            "phases": {"A": {"window": {"start_ns": R7_BASE,
                                        "end_ns": end}}}},
            "phases": [phase]}


def test_r7_valkey_window_uses_the_save_poller_first0():
    first0 = R7_BASE + 500_000_000
    end = first0 + 10 * R7_INTERVAL
    rows = _r7_valkey_rows(first0, end)
    rec = _r7_valkey_record(first0, end)
    assert adapters.valkey_windows(rec, rows, 10)["A"][
        "drain_end_ns"] == end
    assert adapters.rederive_valkey(rec, rows, 10) == []
    rec["phases"][0]["drain_end_ns"] = end - 1
    problems = adapters.rederive_valkey(rec, rows, 10)
    assert any("drain_end_ns" in item for item in problems), problems


def test_r7_valkey_rederive_checks_the_pinned_csv_transition():
    first0 = R7_BASE + 500_000_000
    end = first0 + 10 * R7_INTERVAL
    rec = _r7_valkey_record(first0, end)
    rows = _r7_valkey_rows(first0, end)
    assert adapters.rederive_valkey(rec, rows, 10) == []
    # The review's tampered rows: every tick shifted and still in progress.
    tampered = []
    for row in rows:
        row = dict(row)
        for key in ("tick_monotonic_ns", "grid_monotonic_ns"):
            row[key] = str(int(row[key]) + 7_777_777)
        row["rdb_bgsave_in_progress"] = "1"
        tampered.append(row)
    problems = adapters.rederive_valkey(rec, tampered, 10)
    assert problems, "a CSV with no 1 -> 0 transition was accepted"
    # A first0 that is too late for the last in-progress row also fails.
    late = first0 + 3 * R7_INTERVAL
    rec_late = _r7_valkey_record(late, late + 10 * R7_INTERVAL)
    problems = adapters.rederive_valkey(rec_late, rows, 10)
    assert any("first0_ns" in item for item in problems), problems


def test_r7_valkey_rederive_requires_rows_up_to_drain_end():
    first0 = R7_BASE + 500_000_000
    end = first0 + 10 * R7_INTERVAL
    rec = _r7_valkey_record(first0, end)
    rows = [row for row in _r7_valkey_rows(first0, end)
            if int(row["grid_monotonic_ns"]) < end]
    problems = adapters.rederive_valkey(rec, rows, 10)
    assert any("drain_end_ns" in item for item in problems), problems


def test_r7_valkey_rederive_rejects_a_fabricated_first0_drain_pair():
    first0 = R7_BASE + 500_000_000
    end = first0 + 10 * R7_INTERVAL
    rows = _r7_valkey_rows(first0, end)
    shifted_first0 = first0 + 3 * R7_INTERVAL
    shifted_end = shifted_first0 + 10 * R7_INTERVAL
    rec = _r7_valkey_record(shifted_first0, shifted_end)
    rec["memory"]["phases"]["A"]["window"]["end_ns"] = shifted_end
    # The internal D pair agrees; only the pinned CSV can catch it.
    assert adapters.valkey_windows(rec, rows, 10)["A"][
        "drain_end_ns"] == shifted_end
    problems = adapters.rederive_valkey(rec, rows, 10)
    assert problems, "a fabricated first0/drain pair disagreed with the CSV"


def test_r7_memory_window_is_closed_at_both_ends():
    rec = _r7_memory_record()
    rows = _r7_memory_rows()
    got = adapters.memory_windows(rec, rows)
    # k=0 is exactly start and k=8 is exactly end: both are inside.
    assert got["A"]["rss_peak_bytes"] == 1800
    assert got["A"]["ticks"] == 9
    # One interval outside either end is excluded.
    rows = [row for row in rows if not (
        row["grid_monotonic_ns"] == str(R7_BASE - R7_INTERVAL) or
        row["grid_monotonic_ns"] == str(R7_WINDOW_END + R7_INTERVAL))]
    assert adapters.memory_windows(rec, rows)["A"]["ticks"] == 9


def test_r7_missed_tick_uses_the_grid_not_elapsed_ms():
    # Wake-to-poll delay is non-zero: the measured tick is 2.5 ms after its
    # grid, while the missed tick sits exactly on the closed window end.
    rec = _r7_memory_record()
    rows = [_r7_row(k, delay_ns=R7_POLL_DELAY_NS, missed=(k == 8))
            for k in range(-6, 10)]
    got = adapters.memory_windows(rec, rows)
    assert got["A"]["missed"] == 1, got
    assert got["A"]["ticks"] == 9, got
    # The measured tick exactly on the grid at end (k=8) is late and outside;
    # the missed tick on the same grid is inside, because no elapsed_ms was
    # added to the anchor.
    rows = [_r7_row(k, delay_ns=R7_POLL_DELAY_NS, missed=False)
            for k in range(-6, 10)]
    got = adapters.memory_windows(rec, rows)
    assert got["A"]["ticks"] == 8, got


def _r7_bracket_report():
    return {
        "start_time_ns": 2_000, "end_time_ns": 9_000, "outcome": "pass",
        "other_pct_of_core": 0.84, "unseen_bound_pct_of_core": 0.0,
        "inconclusive": False,
        "uncovered_identities": [
            {"pid": 10, "starttime": 100, "ppid": 1, "num_threads": 2,
             "gap_s": 0.25}],
        "head_set": [
            {"pid": 11, "starttime": 101, "ppid": 1, "num_threads": 1,
             "head_gap_s": 0.5}],
        "kthread_pct_of_core": 0.3, "irq_pct_of_core": 0.02,
        "softirq_pct_of_core": 0.05, "steal_pct_of_core": 0.0,
    }


def test_r7_bracket_wrapper_maps_the_sampler_report():
    report = _r7_bracket_report()
    mapped = adapters.bracket_result(report)
    assert mapped["start_ns"] == 2_000 and mapped["end_ns"] == 9_000
    assert mapped["U"][0]["gap_s"] == 0.25
    assert mapped["H"][0]["gap_s"] == 0.5
    rec = {"void": {"bracket": dict(mapped)}}
    assert adapters.rederive_bracket(rec, report) == []
    rec["void"]["bracket"]["other_pct_of_core"] = 0.85
    problems = adapters.rederive_bracket(rec, report)
    assert any("other_pct_of_core" in item for item in problems), problems


def test_r7_bracket_argv_and_stdout_parse():
    argv = adapters.bracket_argv("/s/adr10_sampler.py", [11, 12], 10,
                                 "/run/ready", "/run/stop", "/s/spec.md",
                                 "a" * 64)
    assert argv.count("--root") == 2
    assert "--ready-file" in argv and "--stop-file" in argv
    report = _r7_bracket_report()
    text = json.dumps(report, indent=2) + "\n"
    assert adapters.parse_bracket_stdout(text) == report


def test_r7_bracket_stdout_requires_exactly_one_json_document():
    report = _r7_bracket_report()
    text = json.dumps(report, indent=2) + "\n"
    for bad in ("READY\n" + text, text + text, "", "   ", "not json",
                text + "\ntrailing"):
        try:
            adapters.parse_bracket_stdout(bad)
        except adapters.AdapterError:
            pass
        else:
            raise AssertionError(f"accepted a non-single JSON document: {bad!r}")


def test_r7_bracket_result_refuses_null_or_non_iterable_lists():
    for key in ("uncovered_identities", "head_set"):
        for bad in (None, 3, "text", {"pid": 1}):
            report = _r7_bracket_report()
            report[key] = bad
            try:
                adapters.bracket_result(report)
            except adapters.AdapterError:
                pass
            else:
                raise AssertionError(f"{key}={bad!r} was accepted")
    report = _r7_bracket_report()
    report["head_set"] = [None]
    try:
        adapters.bracket_result(report)
    except adapters.AdapterError:
        pass
    else:
        raise AssertionError("a null identity was accepted")


def test_r7_load_spec_requires_the_record_spec_pin():
    path = real_spec().path
    args = types.SimpleNamespace(spec=str(path), spec_sha256=SPEC_SHA256)
    for record in ({"prov": {}}, {}):
        try:
            adapters._load_spec(args, record)
        except adapters.AdapterError:
            pass
        else:
            raise AssertionError("a record without prov.spec_sha256 passed")
    assert adapters._load_spec(args, {"prov": {"spec_sha256": SPEC_SHA256}})
    try:
        adapters._load_spec(args, {"prov": {"spec_sha256": "0" * 64}})
    except adapters.AdapterError:
        pass
    else:
        raise AssertionError("a mismatched prov.spec_sha256 passed")


def _r7_write_csv(path, rows):
    with open(path, "w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def _r7_cli_record(record_path, csv_path):
    rec = _r7_memory_record()
    rec["memory"]["csv_sha256"] = adapters.sha256_file(csv_path)
    record_path.write_text(json.dumps(rec))
    return rec


def test_r7_rederive_cli_matches_and_refuses_a_tamper():
    directory = scratch_dir("r7-rederive")
    rows = _r7_memory_rows()
    record_path = directory / "rec.json"
    csv_path = directory / "mem.csv"
    _r7_write_csv(csv_path, rows)
    rec = _r7_cli_record(record_path, csv_path)
    argv = ["--adapter", "memory", "--record", str(record_path),
            "--csv", str(csv_path), "--rederive"]
    with contextlib.redirect_stdout(io.StringIO()):
        assert adapters.main(argv) == 0
    rec["memory"]["phases"]["A"]["span_max_ms"] = 61.0
    record_path.write_text(json.dumps(rec))
    with contextlib.redirect_stdout(io.StringIO()):
        assert adapters.main(argv) == 1


def test_r7_rederive_rejects_a_wrong_evidence_sha():
    directory = scratch_dir("r7-sha-wrong")
    rows = _r7_memory_rows()
    record_path = directory / "rec.json"
    csv_path = directory / "mem.csv"
    _r7_write_csv(csv_path, rows)
    rec = _r7_cli_record(record_path, csv_path)
    rec["memory"]["csv_sha256"] = "f" * 64
    record_path.write_text(json.dumps(rec))
    argv = ["--adapter", "memory", "--record", str(record_path),
            "--csv", str(csv_path), "--rederive"]
    with contextlib.redirect_stdout(io.StringIO()):
        assert adapters.main(argv) == 2


def test_r7_rederive_rejects_a_missing_evidence_file():
    directory = scratch_dir("r7-sha-missing")
    rows = _r7_memory_rows()
    csv_path = directory / "mem.csv"
    _r7_write_csv(csv_path, rows)
    record_path = directory / "rec.json"
    _r7_cli_record(record_path, csv_path)
    missing = directory / "absent.csv"
    argv = ["--adapter", "memory", "--record", str(record_path),
            "--csv", str(missing), "--rederive"]
    with contextlib.redirect_stdout(io.StringIO()):
        assert adapters.main(argv) == 2


def test_r7_rederive_rejects_a_truncated_csv_even_at_a_row_boundary():
    directory = scratch_dir("r7-sha-truncated")
    rows = _r7_memory_rows()
    record_path = directory / "rec.json"
    csv_path = directory / "mem.csv"
    _r7_write_csv(csv_path, rows)
    _r7_cli_record(record_path, csv_path)
    # Keep whole rows, so the CSV parses: only the sha can catch it.
    lines = csv_path.read_text().splitlines()
    csv_path.write_text("\n".join(lines[:-2]) + "\n")
    argv = ["--adapter", "memory", "--record", str(record_path),
            "--csv", str(csv_path), "--rederive"]
    with contextlib.redirect_stdout(io.StringIO()):
        assert adapters.main(argv) == 2


def test_r7_bracket_rederive_rejects_a_missing_key():
    directory = scratch_dir("r7-bracket-key")
    report = _r7_bracket_report()
    report.pop("steal_pct_of_core")
    json_path = directory / "bracket.json"
    json_path.write_text(json.dumps(report))
    rec = {"void": {"bracket": {
        "sha256": adapters.sha256_file(json_path)}}}
    record_path = directory / "rec.json"
    record_path.write_text(json.dumps(rec))
    argv = ["--adapter", "bracket", "--record", str(record_path),
            "--json", str(json_path), "--rederive"]
    with contextlib.redirect_stdout(io.StringIO()):
        assert adapters.main(argv) == 2


def test_r7_control_rederive_rejects_a_wrong_sha():
    directory = scratch_dir("r7-control-sha")
    rows = [{"gap_start_ns": "1200000000", "gap_end_ns": "1203000000",
             "gap_ms": "3.000000"}]
    csv_path = directory / "control.csv"
    _r7_write_csv(csv_path, rows)
    rec = {"void": {"rep_window": {"start_ns": 1_000_000_000,
                                   "end_ns": 2_000_000_000},
                    "control": {"sha256": "f" * 64,
                                "gaps_in_rep_window": [
                                    {"start_ns": 1_200_000_000,
                                     "end_ns": 1_203_000_000,
                                     "gap_ms": 3.0}],
                                "max_gap_ms": 3.0}}}
    record_path = directory / "rec.json"
    record_path.write_text(json.dumps(rec))
    argv = ["--adapter", "control", "--record", str(record_path),
            "--csv", str(csv_path), "--rederive"]
    with contextlib.redirect_stdout(io.StringIO()):
        assert adapters.main(argv) == 2


def test_r7_bracket_rederive_rejects_truncated_json_and_missing_file():
    directory = scratch_dir("r7-bracket-json")
    json_path = directory / "bracket.json"
    json_path.write_text('{"start_time_ns": 1,')
    rec = {"void": {"bracket": {
        "sha256": adapters.sha256_file(json_path)}}}
    record_path = directory / "rec.json"
    record_path.write_text(json.dumps(rec))
    argv = ["--adapter", "bracket", "--record", str(record_path),
            "--json", str(json_path), "--rederive"]
    with contextlib.redirect_stdout(io.StringIO()):
        assert adapters.main(argv) == 2
    argv[argv.index(str(json_path))] = str(directory / "absent.json")
    with contextlib.redirect_stdout(io.StringIO()):
        assert adapters.main(argv) == 2


def _r7b_info_body(names):
    lines = ["# Persistence"]
    for name in names:
        lines.append(f"{name}:1")
    return ("\r\n".join(lines) + "\r\n").encode()


def _r7b_fake_info_server(body, stop_file, stop_after_pairs):
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(("127.0.0.1", 0))
    server.listen(1)
    port = server.getsockname()[1]
    log = []

    def serve():
        connection, _ = server.accept()
        reader = connection.makefile("rb")
        pairs = 0
        try:
            while True:
                header = reader.readline()
                if not header or header[:1] != b"*":
                    break
                args = []
                for _ in range(int(header[1:])):
                    length = int(reader.readline()[1:])
                    args.append(reader.read(length).decode())
                    reader.read(2)
                log.append(args)
                connection.sendall(b"$%d\r\n%s\r\n" % (len(body), body))
                if args == ["INFO", "memory"]:
                    pairs += 1
                    if pairs >= stop_after_pairs:
                        Path(stop_file).write_text("stop\n")
        finally:
            reader.close()
            connection.close()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    return server, port, log, thread


def test_r7b_probe_then_grid_command_log_on_both_engines():
    # v8.5 `info_rtt_probe`: exactly 5 two-section probe samples, then the grid
    # pairs.  Nothing else (no plain INFO, no INFO everything) on either engine.
    directory = scratch_dir("r7b-resp")
    saved = (sampler._SPEC_SHA256, dict(sampler._SPEC_MODELS), sampler._STOP)
    sampler._SPEC_SHA256 = SPEC_SHA256
    sampler._STOP = False
    try:
        for engine in ("ferrovk", "valkey"):
            out = directory / f"mem-{engine}.csv"
            stop = directory / f"stop-{engine}"
            required = sampler.required_fields(engine, False)
            server, port, log, thread = _r7b_fake_info_server(
                _r7b_info_body(required), stop, 5 + 3)
            try:
                args = types.SimpleNamespace(
                    address=f"127.0.0.1:{port}", pid=os.getpid(),
                    engine=engine, l_cell=False, spec=real_spec().path,
                    spec_sha256=SPEC_SHA256, out=str(out),
                    interval_ms=5.0, duration=0.0, stop_file=str(stop),
                    window_start_ms=None, window_end_ms=None,
                    dataset_size_bytes=1 << 30)
                stdout = io.StringIO()
                with contextlib.redirect_stdout(stdout):
                    rc = sampler.run_sampler(args)
            finally:
                server.close()
                thread.join(timeout=5)
            assert rc == 0
            pair = [["INFO", "persistence"], ["INFO", "memory"]]
            assert log[:10] == pair * 5, log[:20]
            rest = log[10:]
            assert rest and len(rest) % 2 == 0, rest
            for index in range(0, len(rest), 2):
                assert rest[index:index + 2] == pair, rest
            text = stdout.getvalue()
            assert text.startswith("READY\n"), text[:40]
            report = json.loads(text[text.index("{"):])
            assert report["info_rtt_probe_samples"] == 5
            for key in ("info_rtt_idle_ms", "info_rtt_p50_ms",
                        "info_rtt_p99_ms", "info_rtt_max_ms"):
                assert key in report, key
            with out.open(newline="") as fh:
                rows = list(csv.DictReader(fh))
            assert len(rows) > 5
            assert all(row["probe"] == "1" for row in rows[:5]), rows[:5]
            assert all(row["probe"] == "" for row in rows[5:]), rows[5:]
    finally:
        sampler._SPEC_SHA256 = saved[0]
        sampler._SPEC_MODELS.clear()
        sampler._SPEC_MODELS.update(saved[1])
        sampler._STOP = saved[2]


R7_FAKE_BRACKET = """import argparse, json, os, time
p = argparse.ArgumentParser()
p.add_argument("--ready-file"); p.add_argument("--stop-file")
p.add_argument("--series-out"); p.add_argument("--root", action="append")
p.add_argument("--void-bracket", action="store_true")
args, _ = p.parse_known_args()
assert str(os.getppid()) in (args.root or []), (args.root, os.getppid())
SLOW
with open(args.ready_file, "w") as fh:
    fh.write("ready\\n")
with open(args.series_out, "w") as fh:
    fh.write("t_ns,pid\\n")
while not os.path.exists(args.stop_file):
    time.sleep(0.01)
print(json.dumps(REPORT))
"""


def _r7_fake_bracket(directory, name="fake_bracket.py", slow=0.0):
    script = directory / name
    script.write_text(R7_FAKE_BRACKET.replace(
        "REPORT", repr(_r7_bracket_report())).replace(
        "SLOW", f"time.sleep({slow!r})" if slow else ""))
    return script


def test_r7_bracket_runner_spawns_supervised_with_affinity_and_series():
    directory = scratch_dir("r7-bracket-runner")
    script = _r7_fake_bracket(directory)
    cores = sorted(os.sched_getaffinity(0))
    affinity = {cores[0]}
    supervisor = proc.ProcSupervisor(directory / "supervised")
    runner = adapters.BracketRunner(
        supervisor, sampler_path=script, roots=[os.getpid()],
        rig_pid=os.getpid(), ready_file=directory / "ready",
        stop_file=directory / "stop", spec="/s/spec.md",
        spec_sha256="a" * 64, series_out=directory / "series.csv",
        affinity=affinity, log_path=directory / "bracket.log")
    # bracket_argv owns readiness, roots, affinity and --series-out.
    child = runner.start(timeout=15)
    try:
        assert runner.observed_affinity == affinity
        assert os.sched_getaffinity(child.pid) == affinity
        assert runner.argv().count("--series-out") == 1
        assert runner.ready_path.read_text() == f"{child.pid} {runner.nonce}\n"
        entries = proc.Registry(
            directory / "supervised" / "registry.jsonl").load()
        assert [entry["role"] for entry in entries] == ["bracket"]
    finally:
        report = runner.stop(timeout=15)
    assert report == _r7_bracket_report()
    assert (directory / "series.csv").exists()


def test_r7_bracket_start_waits_for_this_brackets_ready():
    directory = scratch_dir("r7-bracket-stale-ready")
    script = _r7_fake_bracket(directory, slow=1.2)
    stale = directory / "ready"
    stale.write_text("999 stale-nonce\n")
    cores = sorted(os.sched_getaffinity(0))
    runner = adapters.BracketRunner(
        proc.ProcSupervisor(directory / "supervised"),
        sampler_path=script, roots=[os.getpid()], rig_pid=os.getpid(),
        ready_file=stale, stop_file=directory / "stop", spec="/s/spec.md",
        spec_sha256="a" * 64, series_out=directory / "series.csv",
        affinity={cores[0]}, log_path=directory / "bracket.log")
    began = time.monotonic()
    child = runner.start(timeout=15)
    elapsed = time.monotonic() - began
    try:
        assert elapsed >= 1.0, elapsed
        assert runner.ready_path.read_text() == f"{child.pid} {runner.nonce}\n"
        assert stale.read_text() == "999 stale-nonce\n"
    finally:
        runner.stop(timeout=15)


def test_r7_bracket_start_refuses_an_existing_log():
    directory = scratch_dir("r7-bracket-log-exists")
    script = _r7_fake_bracket(directory)
    cores = sorted(os.sched_getaffinity(0))
    log = directory / "bracket.log"
    log.write_text("prior document\n")
    runner = adapters.BracketRunner(
        proc.ProcSupervisor(directory / "supervised"),
        sampler_path=script, roots=[os.getpid()], rig_pid=os.getpid(),
        ready_file=directory / "ready", stop_file=directory / "stop",
        spec="/s/spec.md", spec_sha256="a" * 64,
        series_out=directory / "series.csv", affinity={cores[0]},
        log_path=log)
    try:
        runner.start(timeout=5)
    except adapters.BracketRunError:
        pass
    else:
        runner.child.kill()
        raise AssertionError("a pre-existing bracket log was accepted")
    assert log.read_text() == "prior document\n"


def test_r7_bracket_start_refuses_an_existing_ready_for_the_nonce():
    directory = scratch_dir("r7-bracket-ready-exists")
    script = _r7_fake_bracket(directory)
    cores = sorted(os.sched_getaffinity(0))
    nonce = "fixed-nonce"
    outer = adapters.bracket_ready_path(directory / "ready", nonce)
    outer.write_text("stale\n")
    runner = adapters.BracketRunner(
        proc.ProcSupervisor(directory / "supervised"),
        sampler_path=script, roots=[os.getpid()], rig_pid=os.getpid(),
        ready_file=directory / "ready", stop_file=directory / "stop",
        spec="/s/spec.md", spec_sha256="a" * 64,
        series_out=directory / "series.csv", affinity={cores[0]},
        log_path=directory / "bracket.log", nonce=nonce)
    try:
        runner.start(timeout=5)
    except adapters.BracketRunError:
        pass
    else:
        runner.child.kill()
        raise AssertionError("a pre-existing nonce ready file was accepted")
    assert outer.read_text() == "stale\n"


# ---------------------------------------------------------------------------
# r8: engine lifecycle
# ---------------------------------------------------------------------------
class _R8Client:
    def __init__(self, cmd=None, cmd_raw=None):
        self._cmd = cmd or (lambda *args: b"")
        self._raw = cmd_raw or (lambda *args: (b"", b""))
        self.calls = []

    def cmd(self, *args):
        self.calls.append(tuple(args))
        return self._cmd(*args)

    def cmd_raw(self, *args):
        self.calls.append(tuple(args))
        return self._raw(*args)

    def close(self):
        pass


def _r8_session(directory):
    session = engine.EngineSession.__new__(engine.EngineSession)
    session.rep_dir = Path(directory).resolve()
    session.engine = "ferrokv-default"
    session.input_inode = None
    session.input_sha256 = None
    session.t = {}
    session._oom_start = engine._oom_kill()
    return session


def test_r8_info_sections_are_allowlisted():
    assert engine.sections_for() == ("server", "memory", "persistence", "stats")
    assert engine.sections_for(post=True) == (
        "memory", "persistence", "stats")
    assert engine.sections_for(commandstats=True)[-1] == "commandstats"
    for name in ("keyspace", "everything", "all", "default"):
        assert name not in engine.ALLOWED_INFO_SECTIONS
    # A forbidden section cannot be smuggled in through the helper.
    original = engine.INFO_PRE_SECTIONS
    try:
        engine.INFO_PRE_SECTIONS = ("server", "keyspace")
        try:
            engine.sections_for()
        except engine.EngineError:
            pass
        else:
            raise AssertionError("a forbidden INFO section was accepted")
    finally:
        engine.INFO_PRE_SECTIONS = original


def test_r8_engine_argv_matches_the_design():
    common = engine.engine_argv("ferrokv-thread", "/bin/ferrokv", "/d", 7000)
    assert common[:1] == ["/bin/ferrokv"]
    for flag in ("--port", "--dir", "--dbfilename", "--save", "--appendonly",
                 "--enable-debug-command"):
        assert flag in common, common
    assert common[common.index("--dbfilename") + 1] == "dump.rdb"
    assert common[common.index("--save") + 1] == ""
    assert common[common.index("--appendonly") + 1] == "no"
    assert common[common.index("--enable-debug-command") + 1] == "local"
    assert "--io-threads" not in common
    valkey = engine.engine_argv("valkey", "/bin/valkey", "/d", 7000)
    assert valkey[valkey.index("--io-threads") + 1] == "1"


def test_r8_prepare_input_is_a_fresh_hashed_copy():
    cache = scratch_dir("r8-copy-cache")
    source = cache / "cache.rdb"
    source.write_bytes(b"manifest-bytes")
    expected = hashlib.sha256(source.read_bytes()).hexdigest()
    target = cache / "rep"
    session = _r8_session(target)
    got = session.prepare_input(source, expected)
    assert got["copy_sha256"] == expected
    assert (target / "dump.rdb").read_bytes() == source.read_bytes()
    # A second call over the same rep must never reuse the first dump.
    try:
        session.prepare_input(source, expected)
    except engine.EngineError:
        pass
    else:
        raise AssertionError("a stale dump.rdb was accepted")
    # A manifest sha mismatch is C4 ERROR.
    other = cache / "other"
    bad = _r8_session(other)
    try:
        bad.prepare_input(source, "0" * 64)
    except engine.EngineError:
        pass
    else:
        raise AssertionError("a wrong copy sha was accepted")


def test_r8_dump_inode_differs_but_sha_may_equal_the_input():
    directory = scratch_dir("r8-inode-sha")
    session = _r8_session(directory)
    session.wait_save = lambda *args, **kwargs: {"status": "ok"}
    payload = b"identical-content"
    (directory / "dump.rdb").write_bytes(payload)
    renamed = session.rename_input()
    assert not (directory / "dump.rdb").exists()
    assert (directory / "input.rdb").read_bytes() == payload
    # FQ-11: a fresh file with the same bytes is fine; only the inode differs.
    (directory / "dump.rdb").write_bytes(payload)
    dump = session.capture_dump("A", saves_before=0)
    assert dump["sha256"] == renamed["input_sha256"] == hashlib.sha256(
        payload).hexdigest()
    assert dump["inode"] != dump["input_inode"]
    assert dump["absent_before"] is True
    assert dump["bytes"] == len(payload)
    # A hard link is the same inode: C13 ERROR, never a pass.
    directory2 = scratch_dir("r8-inode-same")
    session2 = _r8_session(directory2)
    session2.wait_save = lambda *args, **kwargs: {"status": "ok"}
    (directory2 / "dump.rdb").write_bytes(b"x")
    session2.rename_input()
    os.link(directory2 / "input.rdb", directory2 / "dump.rdb")
    try:
        session2.capture_dump("B", saves_before=0)
    except engine.EngineError:
        pass
    else:
        raise AssertionError("a dump with the input inode was accepted")


def test_r8_bgsave_requires_background_saving_started():
    ok = _R8Client(cmd=lambda *args: b"Background saving started")
    session = _r8_session(scratch_dir("r8-bgsave"))
    session.connect = lambda: ok
    got = session.bgsave()
    assert got["reply"] == "Background saving started"
    assert got["rtt_ms"] >= 0.0
    for reply in (engine.dataset.Err(b"ERR background save already in "
                                     b"progress"), b"OK"):
        bad = _R8Client(cmd=lambda *args, reply=reply: reply)
        session.connect = lambda bad=bad: bad
        try:
            session.bgsave()
        except engine.BgsaveError:
            pass
        else:
            raise AssertionError(f"BGSAVE reply {reply!r} was accepted")


def test_r8_info_capture_pins_the_raw_text_and_sections():
    payload = b"# Server\r\nprocess_id:42\r\n"
    stub = _R8Client(cmd_raw=lambda *args: (b"$x\r\n" + payload, payload))
    session = _r8_session(scratch_dir("r8-info-capture"))
    session.connect = lambda: stub
    path = session.rep_dir / "info_pre.txt"
    got = session.capture_info(path)
    assert path.read_bytes() == payload
    assert got["sha256"] == engine.sha256_bytes(payload)
    assert got["fields"]["process_id"] == "42"
    assert stub.calls[-1] == ("INFO", "server", "memory", "persistence",
                              "stats")
    try:
        session.capture_info(path)
    except engine.EngineError:
        pass
    else:
        raise AssertionError("an existing INFO capture was overwritten")


def test_r8_config_get_pins_the_verbatim_reply():
    raw = b"*2\r\n$4\r\nsave\r\n$0\r\n\r\n"
    stub = _R8Client(cmd_raw=lambda *args: (raw, [b"save", b""]))
    session = _r8_session(scratch_dir("r8-config-get"))
    session.connect = lambda: stub
    got = session.capture_config_get(session.rep_dir / "config_get.resp")
    assert (session.rep_dir / "config_get.resp").read_bytes() == raw
    assert got["sha256"] == engine.sha256_bytes(raw)
    assert got["values"] == {"save": ""}
    assert stub.calls[-1][:2] == ("CONFIG", "GET")
    for key in ("save", "appendonly", "io-threads", "dir", "dbfilename",
                "enable-debug-command", engine.HOOKS_KEY):
        assert key in stub.calls[-1]


def test_r8_hooks_present_derives_from_the_pinned_config_get():
    directory = scratch_dir("r8-hooks-pinned")
    raw = b"*4\r\n$4\r\nsave\r\n$0\r\n\r\n"
    values = [b"save", b"", engine.HOOKS_KEY.encode(), b"0"]
    stub = _R8Client(cmd_raw=lambda *args: (raw, values))
    session = _r8_session(directory)
    session.connect = lambda: stub
    got = session.capture_config_get(directory / "config_get.resp")
    assert engine.HOOKS_KEY in stub.calls[-1]
    assert engine.HOOKS_KEY in got["values"]
    # hooks_present is a pure read of the pinned pairs, not a new socket GET.
    session.connect = lambda: (_ for _ in ()).throw(
        AssertionError("hooks_present opened an unpinned CONFIG GET"))
    assert session.hooks_present(got["values"]) is True
    assert session.hooks_present({"save": ""}) is False


def test_r8_engine_source_has_no_numeric_timeout_literals():
    source = Path(engine.__file__).read_text()
    assert not re.search(r"timeout\s*=\s*\d", source), (
        "a bare timeout= literal is left in adr10_engine")
    assert not re.search(r"\.settimeout\s*\(\s*[0-9]", source), (
        "a bare settimeout() argument is left in adr10_engine")
    assert not re.search(r"\.wait\s*\(\s*[0-9]", source), (
        "a bare wait() argument is left in adr10_engine")


def test_r9_rep_source_has_no_numeric_timeouts_or_sleeps():
    source = Path(rep.__file__).read_text()
    for pattern in (r"time\.sleep\s*\(\s*[0-9]", r"timeout\s*=\s*[0-9]",
                    r"\.settimeout\s*\(\s*[0-9]",
                    r"\.wait\s*\(\s*[0-9]"):
        assert not re.search(pattern, source), (
            f"a bare numeric timeout/sleep is left in adr10_rep: {pattern}")


def test_r9_probe_uses_the_type_command_and_never_wrongtype():
    sizes = {"hash_field_bytes": 8, "hash_value_bytes": 8,
             "set_member_bytes": 8}
    man = {"shape_sizes": sizes,
           "loadgen_spec": {"keys": ["adr10:set:one"]}}
    hash_probe = rep.probe_command("hash", man, 1, "tiny")
    assert hash_probe["cmd"] == "HSET" and hash_probe["reply"] == ":0"
    set_probe = rep.probe_command("set", man, 1, "tiny")
    assert set_probe["cmd"] == "SREM" and set_probe["reply"] == ":1"
    assert b"SREM" in set_probe["raw"] and b"SADD" not in set_probe["raw"]
    assert b"HSET" not in set_probe["raw"]
    wide = dict(sizes, set_member_bytes=100)
    man["shape_sizes"] = wide
    probe = rep.probe_command("set", man, 1, "100b")
    assert b"SREM" in probe["raw"]
    try:
        rep.probe_command("list", man, 1, "tiny")
    except rep.RepError:
        pass
    else:
        raise AssertionError("an unknown type got a probe")


def test_r9_numeric_info_is_the_closed_counter_map():
    fields = {"snapshot_clone_done_us": "5",
              "snapshot_hard_expand_kill_fill_pct": "1.5",
              "io_threads_active": "0", "valkey_version": "9.1.2"}
    got = rep._numeric_info(fields)
    assert got == {"snapshot_clone_done_us": 5,
                   "snapshot_hard_expand_kill_fill_pct": 1.5}
    try:
        rep._numeric_info({"snapshot_clone_done_us": "x"})
    except rep.RepError:
        pass
    else:
        raise AssertionError("a non-numeric counter was accepted")


def test_r9_default_taskset_is_disjoint_and_bracket_is_the_sampler():
    cpus = sorted(os.sched_getaffinity(0))
    if len(cpus) < 4:
        return
    taskset = rep._default_taskset()
    for a, b in (("engine", "loadgen"), ("sampler", "control"),
                 ("sampler", "engine"), ("sampler", "loadgen"),
                 ("control", "engine"), ("control", "loadgen")):
        assert not (set(taskset[a]) & set(taskset[b])), (a, b)
    assert sorted(taskset["bracket"]) == sorted(taskset["sampler"])


def test_r8_check_rdb_and_valkey_load_timeouts_scale():
    assert (mechanics.check_rdb_timeout_s_per_gib,
            mechanics.check_rdb_timeout_floor_s) == (600, 60)
    assert (mechanics.valkey_load_timeout_s_per_gib,
            mechanics.valkey_load_timeout_floor_s) == (600, 60)
    for scale in (engine.check_rdb_timeout_s, engine.valkey_load_timeout_s,
                  engine.digest_timeout_s):
        assert scale(0) == 60
        assert scale(engine.GIB) == 600
        assert scale(2 * engine.GIB) == 1200


def test_r8_verify_config_checks_the_frozen_values():
    session = _r8_session(scratch_dir("r8-config-verify"))
    shipped = {"snapshot-slice-us": "20", "snapshot-min-duty-pct": "5",
               "snapshot-pump-cap-us": "500", "snapshot-pump-max-us": "1500"}
    valkey_expected = {"io-threads": "1", "save": ""}
    good = {"save": "", "appendonly": "no", "dbfilename": "dump.rdb",
            "dir": str(session.rep_dir), "enable-debug-command": "local",
            **shipped}
    session.verify_config(good, shipped, valkey_expected)
    for key, value in (("save", "x"), ("appendonly", "yes"),
                       ("dbfilename", "other.rdb"), ("dir", "/elsewhere"),
                       ("enable-debug-command", "no"),
                       ("snapshot-slice-us", "21")):
        bad = dict(good)
        bad[key] = value
        try:
            session.verify_config(bad, shipped, valkey_expected)
        except engine.EngineError:
            pass
        else:
            raise AssertionError(f"bad CONFIG {key}={value!r} accepted")


def test_r8_verify_config_refuses_empty_expected_dicts():
    session = _r8_session(scratch_dir("r8-config-empty"))
    shipped = {"snapshot-slice-us": "20", "snapshot-min-duty-pct": "5",
               "snapshot-pump-cap-us": "500", "snapshot-pump-max-us": "1500"}
    valkey_expected = {"io-threads": "1", "save": ""}
    good = {"save": "", "appendonly": "no", "dbfilename": "dump.rdb",
            "dir": str(session.rep_dir), "enable-debug-command": "local",
            **shipped}
    for empty in ({}, None):
        for expected in ((empty, valkey_expected),
                         (shipped, empty)):
            try:
                session.verify_config(good, *expected)
            except engine.EngineError:
                pass
            else:
                raise AssertionError(
                    f"empty expected dict {expected!r} was skipped")
    try:
        session.verify_config(good)
    except TypeError:
        pass
    else:
        raise AssertionError("a missing expected dict was accepted")


def test_r8_shutdown_classifies_timeout_and_clean_exit():
    directory = scratch_dir("r8-shutdown")
    supervisor = proc.ProcSupervisor(directory / "supervised")
    script = directory / "child.py"
    script.write_text(
        "import signal,sys,time\n"
        "def _clean(*_a):\n"
        "    sys.exit(0)\n"
        "if sys.argv[2] == 'clean':\n"
        "    signal.signal(signal.SIGTERM, _clean)\n"
        "else:\n"
        "    signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        "open(sys.argv[1], 'w').write('ready\\n')\n"
        "while True:\n"
        "    time.sleep(0.1)\n")

    def start(mode, ready):
        child = supervisor.spawn(
            "engine", [sys.executable, str(script), str(ready), mode],
            affinity=sorted(os.sched_getaffinity(0))[:1])
        deadline = time.monotonic() + 10
        while not ready.exists():
            if time.monotonic() >= deadline:
                child.kill()
                raise AssertionError("fake engine child never became ready")
            time.sleep(0.01)
        return child

    clean = start("clean", directory / "clean.ready")
    session = _r8_session(directory)
    session.child = clean
    session.client = None
    got = session.shutdown(timeout=10)
    assert got["expected"] is True and got["returncode"] == 0, got
    stuck = start("stuck", directory / "stuck.ready")
    session2 = _r8_session(directory)
    session2.child = stuck
    session2.client = None
    got = session2.shutdown(timeout=0.2)
    assert got["expected"] is False and got["signal"] == 9, got


def _r8_persistence(fields):
    raw = ("# Persistence\r\n"
           + "".join(f"{key}:{value}\r\n" for key, value in fields.items())
           ).encode()
    return raw, raw


def test_r8_shutdown_uses_sigterm_not_a_shutdown_command():
    directory = scratch_dir("r8-sigterm-only")
    supervisor = proc.ProcSupervisor(directory / "supervised")
    script = directory / "child.py"
    script.write_text(
        "import signal,sys,time\n"
        "def _clean(*_a):\n"
        "    sys.exit(0)\n"
        "signal.signal(signal.SIGTERM, _clean)\n"
        "open(sys.argv[1], 'w').write('ready\\n')\n"
        "while True:\n"
        "    time.sleep(0.1)\n")
    ready = directory / "ready"
    child = supervisor.spawn("engine", [sys.executable, str(script),
                                        str(ready)])
    deadline = time.monotonic() + 10
    while not ready.exists():
        if time.monotonic() >= deadline:
            child.kill()
            raise AssertionError("fake engine child never became ready")
        time.sleep(0.01)
    client = _R8Client(cmd=lambda *args: b"")
    session = _r8_session(directory)
    session.child = child
    session.client = client
    got = session.shutdown(timeout=1)
    assert got["expected"] is True and got["returncode"] == 0, got
    assert not any(call and call[0] == "SHUTDOWN" for call in client.calls), (
        f"a command-based stop was used: {client.calls}")


def test_r8_wait_ready_uses_the_mechanics_timeout():
    signature = inspect.signature(engine.EngineSession.wait_ready)
    assert signature.parameters["timeout"].default is None, (
        "wait_ready must take its timeout from adr10_mechanics")
    saved_timeout = engine.mechanics.engine_ready_timeout_s
    saved_monotonic = engine.time.monotonic
    saved_sleep = engine.time.sleep
    clock = [0.0]

    def fake_monotonic():
        value = clock[0]
        clock[0] += 1.0
        return value

    session = _r8_session(scratch_dir("r8-ready-timeout"))

    def no_connect():
        raise OSError("no engine")

    session.connect = no_connect
    engine.mechanics.engine_ready_timeout_s = 0.001
    engine.time.monotonic = fake_monotonic
    engine.time.sleep = lambda _s: None
    try:
        try:
            session.wait_ready()
        except engine.EngineError as exc:
            assert "0.001" in str(exc), exc
        else:
            raise AssertionError("an always-loading engine was ready")
    finally:
        engine.mechanics.engine_ready_timeout_s = saved_timeout
        engine.time.monotonic = saved_monotonic
        engine.time.sleep = saved_sleep


def test_r8_digest_timeout_scales_with_the_dataset():
    assert (mechanics.digest_timeout_s_per_gib,
            mechanics.digest_timeout_floor_s) == (600, 60)
    assert engine.digest_timeout_s(0) == 60
    assert engine.digest_timeout_s(engine.GIB) == 600
    assert engine.digest_timeout_s(2 * engine.GIB) == 1200
    params = inspect.signature(engine.EngineSession.debug_digest).parameters
    assert params["dataset_bytes"].default is inspect.Parameter.empty


def test_r8_verify_load_requires_both_expected_configs():
    params = inspect.signature(engine.EngineSession.verify_load).parameters
    for name in ("expected_config", "expected_valkey_config"):
        assert params[name].default is inspect.Parameter.empty, (
            f"verify_load {name} must not default to None")
    session = _r8_session(scratch_dir("r8-verify-load-required"))
    try:
        session.verify_load({})
    except TypeError:
        pass
    else:
        raise AssertionError("verify_load without expected config was accepted")


def test_r8_wait_save_requires_ok_and_an_incremented_counter():
    directory = scratch_dir("r8-wait-save")
    (directory / "dump.rdb").write_bytes(b"dump")
    session = _r8_session(directory)
    ok = _R8Client(cmd_raw=lambda *args: _r8_persistence(
        {"rdb_bgsave_in_progress": "0", "rdb_last_bgsave_status": "ok",
         "rdb_saves": "1"}))
    session.connect = lambda: ok
    evidence = directory / "info_save.txt"
    got = session.wait_save(0, evidence_path=evidence)
    assert got["status"] == "ok" and got["rdb_saves"] == 1
    assert evidence.exists() and got["path"] == str(evidence)
    # A delayed failure is a BgsaveError, never an accepted dump.
    failed = _R8Client(cmd_raw=lambda *args: _r8_persistence(
        {"rdb_bgsave_in_progress": "0", "rdb_last_bgsave_status": "err",
         "rdb_saves": "1"}))
    session.connect = lambda: failed
    try:
        session.wait_save(0)
    except engine.BgsaveError:
        pass
    else:
        raise AssertionError("rdb_last_bgsave_status:err was accepted")
    # A completed status with an unchanged counter is not a completed save.
    stale = _R8Client(cmd_raw=lambda *args: _r8_persistence(
        {"rdb_bgsave_in_progress": "0", "rdb_last_bgsave_status": "ok",
         "rdb_saves": "0"}))
    session.connect = lambda: stale
    try:
        session.wait_save(0, timeout=0.05)
    except engine.BgsaveError:
        pass
    else:
        raise AssertionError("an unincremented rdb_saves was accepted")


def test_r8_capture_dump_waits_for_the_save():
    directory = scratch_dir("r8-capture-waits")
    (directory / "dump.rdb").write_bytes(b"dump")
    session = _r8_session(directory)
    session.input_inode = 1
    session.connect = lambda: _R8Client(
        cmd_raw=lambda *args: _r8_persistence(
            {"rdb_bgsave_in_progress": "0",
             "rdb_last_bgsave_status": "err", "rdb_saves": "1"}))
    try:
        session.capture_dump("A", saves_before=0)
    except engine.BgsaveError:
        pass
    else:
        raise AssertionError("capture_dump accepted a failed BGSAVE")
    assert (directory / "dump.rdb").exists(), (
        "a failed save was renamed into a dump")


def test_r8_prepare_input_requires_a_new_folder():
    cache = scratch_dir("r8-fresh-folder")
    source = cache / "cache.rdb"
    source.write_bytes(b"bytes")
    expected = hashlib.sha256(source.read_bytes()).hexdigest()
    rep = cache / "existing"
    rep.mkdir()
    session = _r8_session(rep)
    try:
        session.prepare_input(source, expected)
    except engine.EngineError:
        pass
    else:
        raise AssertionError("an existing rep folder was reused")


def test_r8_check_rdb_raises_on_a_bad_dump():
    directory = scratch_dir("r8-check-rdb")
    dump = directory / "dump.rdb"
    dump.write_bytes(b"not-an-rdb")

    def checker(name, rc):
        path = directory / name
        path.write_text(f"#!/usr/bin/env python3\nimport sys\nsys.exit({rc})\n")
        path.chmod(0o755)
        return path

    session = _r8_session(directory)
    session.check_rdb_bin = checker("bad-check", 1)
    try:
        session.check_rdb(dump)
    except engine.EngineError:
        pass
    else:
        raise AssertionError("valkey-check-rdb rc=1 was returned as success")
    session.check_rdb_bin = checker("good-check", 0)
    assert session.check_rdb(dump)["rc"] == 0


def test_r8_rename_noreplace_never_overwrites():
    directory = scratch_dir("r8-rename-noreplace")
    source = directory / "dump.rdb"
    target = directory / "input.rdb"
    source.write_bytes(b"source")
    target.write_bytes(b"target")
    try:
        engine.rename_noreplace(source, target)
    except engine.EngineError:
        pass
    else:
        raise AssertionError("an existing target was overwritten")
    assert target.read_bytes() == b"target"
    assert source.read_bytes() == b"source"
    saved = engine._renameat2_noreplace
    engine._renameat2_noreplace = lambda *_args: False
    try:
        try:
            engine.rename_noreplace(source, target)
        except engine.EngineError:
            pass
        else:
            raise AssertionError("the link fallback overwrote a target")
    finally:
        engine._renameat2_noreplace = saved
    assert target.read_bytes() == b"target"
    moved = directory / "moved.rdb"
    engine.rename_noreplace(source, moved)
    assert not source.exists() and moved.read_bytes() == b"source"


def test_r8_verify_load_pins_its_info_read():
    directory = scratch_dir("r8-info-verify")
    raw = (b"# Server\r\nprocess_id:999\r\n# Persistence\r\nloading:0\r\n")
    session = _r8_session(directory)
    session.child = types.SimpleNamespace(pid=4242)
    session.connect = lambda: _R8Client(cmd_raw=lambda *args: (raw, raw))
    try:
        session.verify_load({}, expected_config={}, expected_valkey_config={})
    except engine.EngineError:
        pass
    else:
        raise AssertionError("a foreign process_id was accepted")
    pinned = directory / "info_verify.txt"
    assert pinned.exists() and pinned.read_bytes() == raw


def test_r8_rdb_saves_is_a_pinned_read():
    directory = scratch_dir("r8-rdb-saves-pinned")
    raw = b"# Persistence\r\nrdb_saves:7\r\n"
    session = _r8_session(directory)
    session.connect = lambda: _R8Client(cmd_raw=lambda *args: (raw, raw))
    path = directory / "info_saves_before.txt"
    got = session.rdb_saves(path)
    assert got["value"] == 7 and got["path"] == str(path)
    assert path.read_bytes() == raw


def test_r7_bracket_start_refuses_a_missing_ready_parent():
    directory = scratch_dir("r7-bracket-missing-parent")
    script = _r7_fake_bracket(directory)
    cores = sorted(os.sched_getaffinity(0))
    missing = directory / "absent" / "ready"
    runner = adapters.BracketRunner(
        proc.ProcSupervisor(directory / "supervised"),
        sampler_path=script, roots=[os.getpid()], rig_pid=os.getpid(),
        ready_file=missing, stop_file=directory / "stop", spec="/s/spec.md",
        spec_sha256="a" * 64, series_out=directory / "series.csv",
        affinity={cores[0]}, log_path=missing.with_name("bracket.log"))
    try:
        runner.start(timeout=5)
    except adapters.BracketRunError:
        pass
    else:
        runner.child.kill()
        raise AssertionError("a missing ready parent was not a BracketRunError")


def test_r7_bracket_stop_uses_the_nonce_and_refuses_a_stale_stop():
    directory = scratch_dir("r7-bracket-stop-nonce")
    script = _r7_fake_bracket(directory)
    cores = sorted(os.sched_getaffinity(0))
    nonce = "stop-nonce"
    stale = adapters.bracket_stop_path(directory / "stop", nonce)
    stale.write_text("old\n")
    runner = adapters.BracketRunner(
        proc.ProcSupervisor(directory / "supervised"),
        sampler_path=script, roots=[os.getpid()], rig_pid=os.getpid(),
        ready_file=directory / "ready", stop_file=directory / "stop",
        spec="/s/spec.md", spec_sha256="a" * 64,
        series_out=directory / "series.csv", affinity={cores[0]},
        log_path=directory / "bracket.log", nonce=nonce)
    try:
        runner.start(timeout=5)
    except adapters.BracketRunError:
        pass
    else:
        runner.child.kill()
        raise AssertionError("a stale nonce stop file was accepted")
    assert stale.read_text() == "old\n"


def test_r7_non_monotonic_sampler_csv_is_an_adapter_error():
    rec = _r7_memory_record()
    rows = _r7_memory_rows()
    measured = [index for index, row in enumerate(rows)
                if row.get("probe") != "1"]
    first, second = measured[0], measured[1]
    rows[first], rows[second] = rows[second], rows[first]
    try:
        adapters.memory_windows(rec, rows)
    except adapters.AdapterError:
        pass
    else:
        raise AssertionError("a non-monotonic sampler CSV was accepted")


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
