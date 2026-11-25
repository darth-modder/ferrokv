#!/usr/bin/env python3
"""ADR-0010 (c) step 4e-2a r1 tests: the strict spec loader, mechanics, plan.

Pytest-free, like adr10_tests.py:

    python3 -I scripts/adr10_rig_tests.py

The prose/consistency/plan tests build their fixtures in memory; the real
gate-spec is used when it is reachable (ADR10_GATE_SPEC, else the sibling
artifacts tree).  No file is written.
"""
import copy
import importlib.util
import io
import os
import sys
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


def gate_spec_path():
    value = os.environ.get("ADR10_GATE_SPEC")
    candidates = [Path(value)] if value else []
    candidates.append(ROOT.parent / "artifacts" / "adr-0010" / "c" / "step4"
                      / "gate-spec.md")
    for candidate in candidates:
        if candidate.is_file() and spec.sha256_file(candidate) == V7_SHA256:
            return candidate
    return None


def real_spec():
    path = gate_spec_path()
    if path is None:
        return None
    return spec.load(str(path), V7_SHA256)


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


ALLOWED_LITERALS = {0.0, 1.0}


def raises_spec_error(fn):
    try:
        fn()
    except spec.SpecError:
        return True
    return False


def test_missing_key_raises_spec_error():
    tiny = spec.Spec("tiny", "0" * 64, {"number": 1, "text": "x",
                                         "flag": True})
    assert tiny.num("number") == 1
    assert tiny.raw("number") == 1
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
    path = gate_spec_path()
    if path is None:
        return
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
    path = gate_spec_path()
    if path is None:
        return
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
    for path in sorted(SCRIPTS.glob("adr10_eval*.py")):
        stray = [number for number in numeric_literals(path.read_text())
                 if number not in ALLOWED_LITERALS]
        assert not stray, (path.name, stray)


def test_mechanics_values_and_sha():
    assert (mechanics.heartbeat_s, mechanics.engine_ready_timeout_s,
            mechanics.loadgen_max_duration_s) == (5, 600, 3600)
    assert len(mechanics.sha256()) == 64
    loaded = real_spec()
    if loaded is not None:
        assert mechanics.drain_timeout_s_per_gib(loaded) == 30
        assert mechanics.save_poll_ms(loaded) == 0.01
        assert mechanics.r1_warmup_s(loaded) == 5


def test_strict_fallback_parses_the_real_spec():
    path = gate_spec_path()
    if path is None:
        return
    try:
        import yaml
    except ImportError:
        return
    text = spec.yaml_text(path)
    assert spec._strict_yaml(text) == yaml.safe_load(text)


def test_unit_conversion_by_key_suffix():
    loaded = real_spec()
    if loaded is None:
        return
    assert loaded.num("cells.G10.ceiling_us") == 0.0015
    assert loaded.num("common.memory_sampler.interval_ms") == 0.1
    assert loaded.num("cells.G3.no_save_window_min_s") == 1
    assert loaded.num("cells.G4.l2_fixed_mib") == 2 * 1024 * 1024
    assert loaded.num("cells.G4.l2_per_touched_clone_kib") == 64 * 1024
    assert loaded.num("common.dataset_size_tolerance_pct") == 0.02
    assert loaded.num("common.memory_sampler.skew_error_bound_mib") == \
        16 * 1024 * 1024
    assert loaded.num("common.memory_sampler.skew_error_bound_pct_of_s") == \
        0.01
    assert loaded.num("cells.G15.R5p_pre_4c_pump_us") == 0.00025
    assert loaded.num("cells.G4.slack_mb") == 16 * 1024 * 1024
    assert loaded.num("common.void.criteria.memavailable.min_gb") == \
        5 * 1024 * 1024 * 1024
    assert loaded.raw("cells.L3.drain_s_per_gb") == 30
    assert loaded.raw("cells.G9.pump_probe_bytes_s") == 1048576


def test_threshold_ids_have_v7_numeric_keys():
    loaded = real_spec()
    if loaded is None:
        return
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
        assert loaded.num(loaded.threshold_path(ident)) == value, ident


def test_run_plan_matrix_is_derived_from_the_spec():
    plan_doc = {
        "run_plan": {
            "engines": {"V": "valkey", "D": "ferrokv-default",
                        "T": "ferrokv-thread"},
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
    keys = {(c["row"], c["gate"], c["build"], c["os"], c["config_key"],
             c["load"]) for c in cells}
    assert len(keys) == len(cells)
    assert matrix["external"] == [{"gate": "G2b_bench", "status": "EXTERNAL"}]


def test_real_run_plan_matrix():
    loaded = real_spec()
    if loaded is None:
        return
    matrix = spec.expected_matrix(loaded)
    cells = matrix["cells"]
    keys = {(c["row"], c["gate"], c["build"], c["os"], c["config_key"],
             c["load"]) for c in cells}
    assert len(keys) == len(cells)
    assert len([c for c in cells if c["row"] == "R1"]) == 8 * 2 * 6
    assert all(isinstance(c["reps"], int) and c["reps"] > 0 for c in cells)
    assert all(c["build"] in {"default", "thread"} for c in cells)
    assert not any(c["build"] == "valkey" for c in cells)
    assert {e["gate"] for e in matrix["external"]} >= {"G2b_bench", "G13"}
    assert {c["os"] for c in cells} == {"linux", "windows"}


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
