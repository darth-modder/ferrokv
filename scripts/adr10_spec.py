#!/usr/bin/env python3
"""ADR-0010 (c) step 4e-2a r1: the one strict gate-spec loader.

The gate-spec markdown carries its YAML in fenced blocks.  This module is the
only parser of that block.  `load()` requires the caller to pass the spec
sha256; there is no default pin.  It checks `required_keys`, runs the
consistency asserts and (dev mode only) the prose-number cross-check.

Every accessor raises `SpecError` on a missing key or a wrong type; there is no
fallback and no default.  `num()` converts a value to the canonical unit named
by its key suffix:

    _us, _ms, _s      -> seconds
    _pct              -> fraction (percent / 100)
    _kib, _mib, _mb   -> bytes (`_mb` follows common.dataset_size_units)
    _gb, _bytes       -> bytes

`raw()` returns the value as written, for the few YAML-owned mechanics that are
rates rather than thresholds (`drain_s_per_gb`, `pump_probe_bytes_s`).
"""
import hashlib
import re
from pathlib import Path

# The dev-only prose table below was rewritten against gate-spec v7.  It is a
# cross-check of the prose, never a gate input: gate mode refuses to run it.
PROSE_SHA256 = "01fb3caf9d708976b7aa53bc0df9a9c2015394cd96e8bc54c7db5cfef1c878c6"

YAML_BLOCK = re.compile(r"```yaml[ \t]*\r?\n(.*?)```", re.DOTALL | re.IGNORECASE)
FORMULA_FACTOR = re.compile(r"\s*([0-9]+(?:\.[0-9]+)?)\s*\*")

# (id, exact substring that must occur (None: the key must exist), value as
# written in the prose).  Dev-only; v7 numeric keys are the gate source.
PROSE_TABLE = (
    ("P.g15_warm_s", "cells.G15.window",
     "steady state for >= 5 s before BGSAVE", 5),
    ("P.t_band_lo", "cells.G15.T_ms_definition",
     "[T_band_lo, T_band_hi] x loads.<L>.T_ms", 0.9),
    ("P.t_band_hi", "cells.G15.T_ms_definition",
     "[T_band_lo, T_band_hi] x loads.<L>.T_ms", 1.25),
    ("P.busy_min", "cells.G15.T_ms_definition",
     "hscan_busy_share = delta cmdstat_hscan usec / wall_us between the two "
     "samples >= busy_share_min", 0.80),
    ("P.calib_max", "cells.G15.T_ms_definition",
     "at most load_calibration_max_per_cell per cell, the next stops the run",
     2),
    ("P.r5p_lo", "cells.G15.R5p_pre_4c_duty",
     "within [0.5, 2.0] x (100 * 0.25 / (T_ms + 0.25))", 0.5),
    ("P.r5p_hi", "cells.G15.R5p_pre_4c_duty",
     "within [0.5, 2.0] x (100 * 0.25 / (T_ms + 0.25))", 2.0),
    ("P.r5p_us", "cells.G15.R5p_pre_4c_duty",
     "within [0.5, 2.0] x (100 * 0.25 / (T_ms + 0.25))", 0.25),
    ("P.nosave_min_s", "cells.G3.no_save_window_duration", ">= 1 s", 1),
    ("P.valkey_extra_ticks", "common.reference.valkey_pair_memory",
     "rdb_bgsave_in_progress = 0 plus 10 ticks", 10),
    ("P.skew_16mib", "common.memory_sampler.skew_error_bound",
     "> max(16 MiB, 1% of S)", 16),
    ("P.skew_1pct", "common.memory_sampler.skew_error_bound",
     "> max(16 MiB, 1% of S)", 0.01),
    ("P.third_invalid", "common.memory_sampler.invalid_rep_cap",
     "a third invalid rep of one engine (Valkey or FerroKV) in one cell", 3),
    ("P.third_inconclusive",
     "common.void.criteria.host_load_sample.inconclusive_rule",
     "the third such rep of one cell marks the host unfit", 3),
    ("P.bracket_min_s", "common.void.criteria.host_load_sample.bracket",
     "extended at the end to 2 s", 2),
    ("P.l2_fixed", "cells.G4.l2",
     "2 MiB + per-touched-clone <= 64 KiB pending + 1 bit/bucket", 2),
    ("P.l2_clone", "cells.G4.l2",
     "2 MiB + per-touched-clone <= 64 KiB pending + 1 bit/bucket", 64),
    ("P.l2_bits", "cells.G4.l2",
     "2 MiB + per-touched-clone <= 64 KiB pending + 1 bit/bucket", 1),
    ("P.over_thr_ms", "cells.G2.over_2ms_report", None, 2),
)

# v7 numeric keys that replace the §3.1 prose numbers.  Evaluators read these
# through `Spec.threshold()` (or `Spec.num()` with the same key path).
THRESHOLDS = {
    "P.g15_warm_s": "cells.G15.steady_state_min_s",
    "P.t_band_lo": "cells.G15.T_band_lo",
    "P.t_band_hi": "cells.G15.T_band_hi",
    "P.busy_min": "cells.G15.busy_share_min",
    "P.calib_max": "cells.G15.load_calibration_max_per_cell",
    "P.r5p_lo": "cells.G15.R5p_band_lo",
    "P.r5p_hi": "cells.G15.R5p_band_hi",
    "P.r5p_us": "cells.G15.R5p_pre_4c_pump_us",
    "P.nosave_min_s": "cells.G3.no_save_window_min_s",
    "P.valkey_extra_ticks": "common.reference.valkey_window_extra_ticks",
    "P.skew_16mib": "common.memory_sampler.skew_error_bound_mib",
    "P.skew_1pct": "common.memory_sampler.skew_error_bound_pct_of_s",
    "P.third_invalid": "common.memory_sampler.invalid_reps_max_per_cell",
    "P.third_inconclusive":
        "common.void.criteria.host_load_sample.inconclusive_max_per_cell",
    "P.bracket_min_s": "common.void.criteria.host_load_sample.bracket_min_s",
    "P.l2_fixed": "cells.G4.l2_fixed_mib",
    "P.l2_clone": "cells.G4.l2_per_touched_clone_kib",
    "P.l2_bits": "cells.G4.l2_bits_per_bucket",
    "P.over_thr_ms": "cells.G2.over_threshold_report_ms",
}

_TIME_FACTOR = {"us": 1e-6, "ms": 1e-3, "s": 1.0}
_KIB = 1024
_MIB = 1024 * 1024
_GIB = 1024 * 1024 * 1024
_MB_FACTORS = {"MiB": _MIB, "MB": 1000000}


class SpecError(Exception):
    """A missing, mistyped, inconsistent or unpinned spec."""


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def yaml_text(path):
    text = Path(path).read_text(encoding="utf-8", errors="replace")
    blocks = YAML_BLOCK.findall(text)
    if not blocks:
        raise SpecError(f"no ```yaml block found in {path}")
    return "\n".join(blocks)


def _split_flow(text, sep=","):
    parts = []
    buf = []
    depth = 0
    quote = None
    for char in text:
        if quote is not None:
            buf.append(char)
            if char == quote:
                quote = None
            continue
        if char in "'\"":
            quote = char
            buf.append(char)
        elif char in "[{":
            depth += 1
            buf.append(char)
        elif char in "]}":
            depth -= 1
            buf.append(char)
        elif char == sep and depth == 0:
            parts.append("".join(buf).strip())
            buf = []
        else:
            buf.append(char)
    tail = "".join(buf).strip()
    if tail:
        parts.append(tail)
    return parts


def _partition_colon(text):
    depth = 0
    quote = None
    for index, char in enumerate(text):
        if quote is not None:
            if char == quote:
                quote = None
            continue
        if char in "'\"":
            quote = char
        elif char in "[{":
            depth += 1
        elif char in "]}":
            depth -= 1
        elif char == ":" and depth == 0:
            return text[:index].strip(), text[index + 1:]
    return None, text


def _yaml_scalar(text):
    text = text.strip()
    if not text or text in ("null", "~"):
        return None
    if text.lower() in ("true", "false"):
        return text.lower() == "true"
    if len(text) >= 2 and text[0] in "'\"" and text[-1] == text[0]:
        inner = text[1:-1]
        return inner.replace("''", "'") if text[0] == "'" else inner
    if text.startswith("[") and text.endswith("]"):
        return [_yaml_scalar(item) for item in _split_flow(text[1:-1])]
    if text.startswith("{") and text.endswith("}"):
        out = {}
        for item in _split_flow(text[1:-1]):
            key, value = _partition_colon(item)
            if key is None:
                raise ValueError(f"inline mapping item {item!r} has no ':'")
            out[_yaml_scalar(key)] = _yaml_scalar(value)
        return out
    if re.fullmatch(r"[-+]?[0-9]+", text):
        return int(text)
    if re.fullmatch(r"[-+]?(?:[0-9]+\.[0-9]*|[0-9]*\.[0-9]+)"
                    r"(?:[eE][-+]?[0-9]+)?", text):
        return float(text)
    return text


def _strict_yaml(text):
    """Minimal strict parser for the fenced block when PyYAML is absent."""
    lines = []
    for raw in text.splitlines():
        content = []
        quote = None
        for char in raw:
            if quote is not None:
                content.append(char)
                if char == quote:
                    quote = None
            elif char in "'\"":
                quote = char
                content.append(char)
            elif char == "#":
                break
            else:
                content.append(char)
        stripped = "".join(content).rstrip()
        if not stripped.strip():
            continue
        indent = len(raw) - len(raw.lstrip(" "))
        lines.append((indent, stripped.lstrip()))

    def parse_block(index, indent):
        if index >= len(lines):
            return None, index
        if lines[index][1].startswith("- "):
            seq = []
            while index < len(lines) and lines[index][0] == indent \
                    and lines[index][1].startswith("- "):
                item = lines[index][1][2:].strip()
                index += 1
                key, value = _partition_colon(item)
                is_map = (item and item[0] not in "'\"[{" and key is not None
                          and re.fullmatch(r"[A-Za-z0-9_.-]+", key) is not None
                          and index < len(lines) and lines[index][0] > indent
                          and not lines[index][1].startswith("- "))
                if is_map:
                    entry = {}
                    if value.strip():
                        entry[_yaml_scalar(key)] = _yaml_scalar(value)
                    else:
                        child, index = parse_block(index, lines[index][0])
                        entry[_yaml_scalar(key)] = child
                    if index < len(lines) and lines[index][0] > indent \
                            and not lines[index][1].startswith("- "):
                        more, index = parse_block(index, lines[index][0])
                        if not isinstance(more, dict):
                            raise ValueError("sequence mapping item expected")
                        entry.update(more)
                    seq.append(entry)
                elif item:
                    seq.append(_yaml_scalar(item))
                elif index < len(lines) and lines[index][0] > indent:
                    child, index = parse_block(index, lines[index][0])
                    seq.append(child)
                else:
                    seq.append(None)
            return seq, index
        mapping = {}
        while index < len(lines) and lines[index][0] == indent:
            key, value = _partition_colon(lines[index][1])
            if key is None:
                raise ValueError(f"line {lines[index][1]!r} has no ':'")
            index += 1
            if value.strip():
                mapping[_yaml_scalar(key)] = _yaml_scalar(value)
            elif index < len(lines) and (lines[index][0] > indent
                                         or (lines[index][0] == indent
                                             and lines[index][1].startswith("- "))):
                child, index = parse_block(index, lines[index][0])
                mapping[_yaml_scalar(key)] = child
            else:
                mapping[_yaml_scalar(key)] = None
        return mapping, index

    doc, index = parse_block(0, lines[0][0] if lines else 0)
    if index != len(lines):
        raise ValueError(f"unsupported YAML near {lines[index][1]!r}")
    return doc


def load_document(path):
    text = yaml_text(path)
    try:
        import yaml
    except ImportError:
        try:
            doc = _strict_yaml(text)
        except ValueError as exc:
            raise SpecError(f"{path}: cannot parse YAML block: {exc}") from exc
    else:
        try:
            doc = yaml.safe_load(text)
        except yaml.YAMLError as exc:
            raise SpecError(f"{path}: cannot parse YAML block: {exc}") from exc
    if not isinstance(doc, dict):
        raise SpecError(f"{path}: the YAML block must be a mapping")
    return doc


def _resolve(doc, path):
    current = doc
    for key in path.split("."):
        if not isinstance(current, dict) or key not in current:
            raise SpecError(f"required YAML key {path} is missing")
        current = current[key]
    return current


def _number(doc, path):
    value = _resolve(doc, path)
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise SpecError(f"YAML key {path} must be a number, "
                        f"got {type(value).__name__}")
    return value


def _string(doc, path):
    value = _resolve(doc, path)
    if not isinstance(value, str):
        raise SpecError(f"YAML key {path} must be a string, "
                        f"got {type(value).__name__}")
    return value


def _bool(doc, path):
    value = _resolve(doc, path)
    if not isinstance(value, bool):
        raise SpecError(f"YAML key {path} must be a bool, "
                        f"got {type(value).__name__}")
    return value


def _unit_of(path):
    tokens = path.rsplit(".", 1)[-1].split("_")
    if "pct" in tokens:
        return "pct"
    for token in reversed(tokens):
        if token in _TIME_FACTOR or token in ("kib", "mib", "mb", "gb",
                                              "bytes"):
            return token
    return None


def _convert(doc, path, value):
    unit = _unit_of(path)
    if unit in _TIME_FACTOR:
        return value * _TIME_FACTOR[unit]
    if unit == "pct":
        return value / 100.0
    if unit == "kib":
        return value * _KIB
    if unit == "mib":
        return value * _MIB
    if unit == "mb":
        units = _string(doc, "common.dataset_size_units")
        if units not in _MB_FACTORS:
            raise SpecError(f"common.dataset_size_units {units!r} has no "
                            f"_mb factor")
        return value * _MB_FACTORS[units]
    if unit == "gb":
        return value * _GIB
    if unit == "bytes":
        return value
    return value


def _required_path(group):
    if group == "common":
        return "common"
    if group == "run_plan":
        return "run_plan"
    if group.startswith("common.") or group.startswith("reds."):
        return group
    if group.startswith("G") or group.startswith("L") \
            or group.startswith("prune_"):
        return "cells." + group
    return "common." + group


def check_required(doc):
    groups = _resolve(doc, "required_keys")
    if not isinstance(groups, dict):
        raise SpecError("required_keys must be a mapping")
    for group, keys in groups.items():
        path = _required_path(group)
        node = _resolve(doc, path)
        if not isinstance(node, dict):
            raise SpecError(f"YAML key {path} must be a mapping")
        for key in keys:
            if key not in node:
                raise SpecError(f"required YAML key {path}.{key} is missing")


def check_prose(doc, sha256):
    """Dev-only: assert every §3.1 prose number is present in the YAML text."""
    if sha256 != PROSE_SHA256:
        raise SpecError(f"the prose table is bound to {PROSE_SHA256}; "
                        f"{sha256} is a different spec")
    values = {}
    for ident, path, substring, value in PROSE_TABLE:
        if substring is None:
            _resolve(doc, path)
        else:
            text = _string(doc, path)
            if text.find(substring) < 0:
                raise SpecError(f"{ident}: {substring!r} is missing from {path}")
        values[ident] = value
    return values


def check_consistency(doc):
    ceiling = (_number(doc, "cells.G10.ceiling_us"),
               _number(doc, "cells.G15.ceiling_us"),
               _number(doc, "variables.ceiling_us.value"),
               _number(doc, "shipped_defaults.snapshot-pump-max-us"))
    if len(set(ceiling)) != 1:
        raise SpecError(f"ceiling_us is inconsistent: {ceiling}")
    if _number(doc, "variables.min_duty_pct.value") != \
            _number(doc, "shipped_defaults.snapshot-min-duty-pct"):
        raise SpecError("min_duty_pct differs from shipped default")
    if _number(doc, "cells.G2.void_gap_ms") != \
            _number(doc, "common.void.criteria.control_gap.gap_ms"):
        raise SpecError("G2 void_gap_ms differs from control_gap.gap_ms")
    if _number(doc, "cells.G2.control_sleep_ms") != \
            _number(doc, "common.void.criteria.control_gap.control_sleep_ms"):
        raise SpecError("G2 control_sleep_ms differs from control_sleep_ms")
    if _number(doc, "cells.G2.void_cap") != \
            _number(doc, "common.void.max_per_cell"):
        raise SpecError("G2 void_cap differs from void.max_per_cell")
    if _number(doc, "variables.duty_slack_pct.value") != \
            _number(doc, "cells.G15.L50_L100.duty_slack_pct"):
        raise SpecError("duty_slack_pct differs from L50_L100.duty_slack_pct")
    for group in ("S_M_L10_L25", "L50_L100"):
        formula = f"formulas.clone_time_{group}_ms.expr"
        factor_key = f"cells.G15.{group}.clone_time_factor"
        expr = _string(doc, formula)
        factor = _number(doc, factor_key)
        if factor_key not in expr:
            raise SpecError(f"{formula} does not reference {factor_key}")
        match = FORMULA_FACTOR.match(expr)
        if match and float(match.group(1)) != factor:
            raise SpecError(f"{formula} factor {match.group(1)} differs "
                            f"from {factor_key}")


class Spec:
    def __init__(self, path, sha256, doc, prose=None):
        self.path = str(path)
        self.sha256 = sha256
        self.doc = doc
        self.prose = dict(prose or {})

    def resolve(self, path):
        return _resolve(self.doc, path)

    def raw(self, path):
        """The value as written; no unit conversion (rates and counts)."""
        return _number(self.doc, path)

    def num(self, path):
        """A number converted to seconds, bytes or a fraction by its suffix."""
        return _convert(self.doc, path, _number(self.doc, path))

    def str(self, path):
        return _string(self.doc, path)

    def bool(self, path):
        return _bool(self.doc, path)

    def threshold(self, ident):
        try:
            path = THRESHOLDS[ident]
        except KeyError:
            raise SpecError(f"unknown threshold id {ident}") from None
        return self.num(path)

    def threshold_path(self, ident):
        try:
            return THRESHOLDS[ident]
        except KeyError:
            raise SpecError(f"unknown threshold id {ident}") from None


def load(path, expected_sha256=None, mode="gate", prose=False):
    if not isinstance(expected_sha256, str) or not expected_sha256:
        raise SpecError("an expected spec sha256 is required")
    if mode not in ("gate", "dev"):
        raise SpecError(f"mode must be gate or dev, got {mode!r}")
    if mode == "gate" and prose:
        raise SpecError("the prose-number extraction table is dev-only; "
                        "gate mode reads the v7 numeric keys")
    actual = sha256_file(path)
    if actual != expected_sha256:
        raise SpecError(f"{path}: sha256 {actual} does not match the required "
                        f"{expected_sha256}")
    doc = load_document(path)
    check_required(doc)
    check_consistency(doc)
    values = check_prose(doc, actual) if prose else {}
    return Spec(path, actual, doc, values)


ENGINES = {
    "V": "valkey",
    "D": "ferrokv-default",
    "T": "ferrokv-thread",
}
BUILDS = {"D": "default", "T": "thread"}


def _row_pairs(row):
    datasets = row.get("datasets")
    if isinstance(datasets, dict):
        return [(config, load)
                for config, loads in datasets.items() for load in loads]
    loads = row.get("loads")
    if loads is None:
        loads = [row["load"]] if "load" in row else ["none"]
    if isinstance(datasets, list):
        return [(config, load) for config in datasets for load in loads]
    return [(None, load) for load in loads]


def expected_matrix(spec):
    """Derive the expected cell matrix from run_plan in the spec, only."""
    plan = spec.resolve("run_plan")
    rows = plan.get("rows")
    if not isinstance(rows, dict) or not rows:
        raise SpecError("run_plan.rows must be a non-empty mapping")
    cells = []
    seen = set()
    for row_name, row in rows.items():
        if row.get("calibration"):
            continue
        if not isinstance(row, dict):
            raise SpecError(f"run_plan.rows.{row_name} must be a mapping")
        if row_name not in ENGINES.values() and "engines" not in row:
            raise SpecError(f"run_plan.rows.{row_name} needs engines")
        builds = [BUILDS[engine] for engine in row.get("engines", [])
                  if engine in BUILDS]
        os_name = row.get("os", "linux")
        gates = row.get("gates")
        if not isinstance(gates, list) or not gates:
            raise SpecError(f"run_plan.rows.{row_name} needs gates")
        reps = row.get("reps")
        if not isinstance(reps, int) or isinstance(reps, bool) or reps < 1:
            raise SpecError(f"run_plan.rows.{row_name} needs a positive reps")
        for config_key, load in _row_pairs(row):
            for build in builds:
                for gate in gates:
                    key = (row_name, gate, build, os_name, config_key, load)
                    if key in seen:
                        raise SpecError(f"duplicate expected cell {key}")
                    seen.add(key)
                    cells.append({
                        "row": row_name,
                        "gate": gate,
                        "build": build,
                        "os": os_name,
                        "config_key": config_key,
                        "load": load,
                        "reps": reps,
                        "status": "RUN",
                    })
    external = plan.get("external")
    if not isinstance(external, list) or not external:
        raise SpecError("run_plan.external must be a non-empty list")
    return {
        "cells": cells,
        "external": [{"gate": name, "status": "EXTERNAL"}
                     for name in external],
    }
