#!/usr/bin/env python3
"""ADR-0010 (c) step 4e-2a r1: the one strict gate-spec loader.

The gate-spec markdown carries its YAML in fenced blocks.  This module is the
only parser of that block.  `load()` requires the caller to pass the spec
sha256; there is no default pin.  It checks `required_keys`, runs the
consistency asserts and (dev mode only) the prose-number cross-check.

Every accessor raises `SpecError` on a missing key or a wrong type; there is no
fallback and no default.

Architect ruling (r1 fix round 1), which supersedes the design's raw-unit
arithmetic: `num()` returns canonical SI units.

    time                 -> seconds
    sizes                -> bytes (_kib, _mib, _mb = MiB, _gb = GiB)
    percentages          -> fractions (_pct and _pct_minus both / 100)
    rates                -> bytes/s, seconds/byte, ops/s as named

Unit detection uses ONLY the explicit suffix table below, matched against the
whole trailing suffix of the leaf key, longest suffix first.  A handful of keys
carry their unit token mid-key; those exact names are in `_KEY_OVERRIDE_TABLE`
and nowhere else (there is no general token scanning).  Any other key outside
the table is a `SpecError` naming the key; the caller must use `raw()`
explicitly, which returns the YAML scalar unconverted.  A `value` leaf (e.g.
`variables.X.value`) takes its unit from the sibling `units` field.

The `shipped_defaults` block uses hyphenated CONFIG spellings (`-us`, `-pct`),
which are not leaf suffixes.  `Spec.shipped_default(name)` converts those exact
names to canonical units through its own explicit map.
"""
import hashlib
import re
from pathlib import Path

# The dev-only prose table below was rewritten against gate-spec v7 and is
# re-pinned to v8.4.  It is a cross-check of the prose, never a gate input:
# gate mode refuses to run it.
PROSE_SHA256 = "51f5275a1f41bb1a66209f37cb82d6dc4d45a436f6480aca723bf9f6853a5d78"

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

# Counts whose key does not end in a suffix from the table.  They are read
# with raw(), as the architect ruling requires, not guessed as a unit.
DIMENSIONLESS_THRESHOLDS = {
    "P.calib_max",
    "P.third_invalid",
    "P.third_inconclusive",
    "P.valkey_extra_ticks",
    "P.l2_bits",
}

_TIME_FACTOR = {"us": 1e-6, "ms": 1e-3, "s": 1.0}
# Public canonical factors for consumers that convert a measured quantity.
SECONDS_PER_MILLI = _TIME_FACTOR["ms"]
SECONDS_PER_MICRO = _TIME_FACTOR["us"]
_KIB = 1024
_MIB = 1024 * 1024
_GIB = 1024 * 1024 * 1024
PERCENT = 100

# (trailing suffix, converter).  `_mb` is MiB: the architect ruling adopts the
# design §2.1 binary units unconditionally.  `_convert` orders this by suffix
# length, so a compound suffix always wins over its shorter component.
_SUFFIX_TABLE = (
    ("_pct_minus", lambda value: value / PERCENT),
    ("_pct_of_s", lambda value: value / PERCENT),
    ("_bytes_s", lambda value: value),
    ("_s_per_gb", lambda value: value / _GIB),
    ("_ms_per_mb", lambda value: value * _TIME_FACTOR["ms"] / _MIB),
    ("_ops_s", lambda value: value),
    ("_pct", lambda value: value / PERCENT),
    ("_kib", lambda value: value * _KIB),
    ("_mib", lambda value: value * _MIB),
    ("_mb", lambda value: value * _MIB),
    ("_gb", lambda value: value * _GIB),
    ("_bytes", lambda value: value),
    ("_us", lambda value: value * _TIME_FACTOR["us"]),
    ("_ms", lambda value: value * _TIME_FACTOR["ms"]),
    ("_s", lambda value: value),
    ("_factor", lambda value: value),
    ("_ratio", lambda value: value),
    ("_min", lambda value: value),
    ("_max", lambda value: value),
    ("_lo", lambda value: value),
    ("_hi", lambda value: value),
    ("_share", lambda value: value),
)
_SUFFIXES_BY_LENGTH = tuple(
    sorted(_SUFFIX_TABLE, key=lambda row: len(row[0]), reverse=True))

# Exact leaf keys whose unit token is mid-key.  This is the whole list: no
# general token scan exists, and every other unknown key raises.  `_pct_of_s`
# is a trailing suffix (above), not an override.
_KEY_OVERRIDE_TABLE = {
    "other_process_cpu_max_pct_of_core": lambda value: value / PERCENT,
    "host_fit_max_other_pct_of_core": lambda value: value / PERCENT,
    # 500 (percent) -> 5.0 (fraction); 1440 (us) -> 0.00144 s.
    "fill_pct_hard": lambda value: value / PERCENT,
    "ceiling_min_us_for_red": lambda value: value * _TIME_FACTOR["us"],
}

# The shipped-default CONFIG spellings are hyphenated, so they are raw-only for
# `num()`.  This explicit map is the only canonical-unit accessor for them.
_SHIPPED_DEFAULT_TABLE = {
    "snapshot-slice-us": lambda value: value * _TIME_FACTOR["us"],
    "snapshot-pump-cap-us": lambda value: value * _TIME_FACTOR["us"],
    "snapshot-pump-max-us": lambda value: value * _TIME_FACTOR["us"],
    "snapshot-min-duty-pct": lambda value: value / PERCENT,
}

# The `units` sibling of a `value` leaf names its unit explicitly.
_UNIT_FIELD_TABLE = {
    "us": lambda value: value * _TIME_FACTOR["us"],
    "ms": lambda value: value * _TIME_FACTOR["ms"],
    "s": lambda value: value,
    "pct": lambda value: value / PERCENT,
    "kib": lambda value: value * _KIB,
    "mib": lambda value: value * _MIB,
    "mb": lambda value: value * _MIB,
    "gb": lambda value: value * _GIB,
    "bytes": lambda value: value,
    "bytes/s": lambda value: value,
    "ops/s": lambda value: value,
    "s/gb": lambda value: value / _GIB,
    "ms/mb": lambda value: value * _TIME_FACTOR["ms"] / _MIB,
}


class SpecError(Exception):
    """A missing, mistyped, inconsistent or unpinned spec."""


def sha256_file(path):
    digest = hashlib.sha256()
    try:
        with open(path, "rb") as handle:
            for chunk in iter(lambda: handle.read(1 << 20), b""):
                digest.update(chunk)
    except OSError as exc:
        raise SpecError(f"{path}: cannot read for sha256: {exc}") from exc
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
        if isinstance(current, list):
            if re.fullmatch(r"[0-9]+", key) is None:
                raise SpecError(f"required YAML key {path}: {key!r} is not "
                                f"a list index")
            index = int(key)
            if index >= len(current):
                raise SpecError(f"required YAML key {path} is missing")
            current = current[index]
            continue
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


def _convert(doc, path, value):
    segments = path.split(".")
    leaf = segments[-1]
    if leaf == "value":
        parent_path = path.rsplit(".", 1)[0] if "." in path else ""
        parent = _resolve(doc, parent_path)
        if not isinstance(parent, dict) or "units" not in parent:
            raise SpecError(f"YAML key {path} is a value leaf without a "
                            f"sibling units field")
        units = parent["units"]
        if not isinstance(units, str):
            raise SpecError(f"YAML key {parent_path}.units must be a string")
        converter = _UNIT_FIELD_TABLE.get(units)
        if converter is None:
            raise SpecError(f"YAML key {path} has unknown units {units!r}")
        return converter(value)
    # A list element takes its unit from the parent key's suffix, e.g.
    # cells.G10.wire_ops.sizes_mib.0 -> base key sizes_mib -> MiB.
    if re.fullmatch(r"[0-9]+", leaf) is not None:
        if len(segments) < 2:
            raise SpecError(f"YAML key {path} is a list index without a "
                            f"parent key")
        unit_key = segments[-2]
    else:
        unit_key = leaf
    override = _KEY_OVERRIDE_TABLE.get(unit_key)
    if override is not None:
        return override(value)
    for suffix, converter in _SUFFIXES_BY_LENGTH:
        if unit_key.endswith(suffix):
            return converter(value)
    raise SpecError(f"YAML key {path} has no unit suffix in the suffix table; "
                    f"use raw() explicitly")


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
    criteria = _resolve(doc, "common.void.criteria")
    memavailable = (criteria.get("memavailable")
                    if isinstance(criteria, dict) else None)
    if isinstance(memavailable, dict) and "min_gb" in memavailable \
            and "min_bytes" in memavailable:
        if _convert(doc, "common.void.criteria.memavailable.min_gb",
                    _number(doc, "common.void.criteria.memavailable.min_gb")) \
                != _convert(doc, "common.void.criteria.memavailable.min_bytes",
                            _number(doc, "common.void.criteria.memavailable.min_bytes")):
            raise SpecError("memavailable min_gb differs from min_bytes")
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
    PERCENT = PERCENT
    SECONDS_PER_MILLI = SECONDS_PER_MILLI
    SECONDS_PER_MICRO = SECONDS_PER_MICRO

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
        """Canonical SI by the explicit suffix table (or the units sibling)."""
        return _convert(self.doc, path, _number(self.doc, path))

    def str(self, path):
        return _string(self.doc, path)

    def bool(self, path):
        return _bool(self.doc, path)

    def shipped_default(self, name):
        """Canonical units for a hyphenated `shipped_defaults` CONFIG key."""
        converter = _SHIPPED_DEFAULT_TABLE.get(name)
        if converter is None:
            raise SpecError(f"unknown shipped_default {name!r}")
        return converter(_number(self.doc, f"shipped_defaults.{name}"))

    def threshold(self, ident):
        try:
            path = THRESHOLDS[ident]
        except KeyError:
            raise SpecError(f"unknown threshold id {ident}") from None
        if ident in DIMENSIONLESS_THRESHOLDS:
            return self.raw(path)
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
R4_PHASE_NAMES = tuple(f"R4_{size}_{k}" for size in (16, 8, 4)
                       for k in range(4))
NON_LOAD_PHASES = {"A", "B", "closed_loop", "writefree",
                   "W16", "W8", "W4", *R4_PHASE_NAMES}
WINDOWS_GATES = {"G2_windows", "G14", "timer_probe"}
LOADLESS_GATES = {"L8"}


def _require(row, row_name, field):
    if field not in row:
        raise SpecError(f"run_plan.rows.{row_name}.{field} is missing")
    return row[field]


def _string_list(value, field):
    if not isinstance(value, list) or not value:
        raise SpecError(f"{field} must be a non-empty list")
    for item in value:
        if not isinstance(item, str) or not item:
            raise SpecError(f"{field} entries must be non-empty strings")
    return value


def _row_engines(row_name, row):
    engines = _string_list(_require(row, row_name, "engines"),
                           f"run_plan.rows.{row_name}.engines")
    for engine in engines:
        if engine not in ENGINES:
            raise SpecError(f"run_plan.rows.{row_name}.engines has unknown "
                            f"engine {engine!r}")
    return engines


def _row_gates(row_name, row):
    return _string_list(_require(row, row_name, "gates"),
                        f"run_plan.rows.{row_name}.gates")


def _row_reps(row_name, row):
    reps = _require(row, row_name, "reps")
    if not isinstance(reps, int) or isinstance(reps, bool) or reps < 1:
        raise SpecError(f"run_plan.rows.{row_name}.reps must be a positive "
                        f"integer")
    return reps


def _is_windows_gate(gate):
    """Windows-only gate detection is case-insensitive (carry-over r3)."""
    lowered = gate.lower()
    return (lowered in {name.lower() for name in WINDOWS_GATES}
            or "windows" in lowered)


def _row_os(row_name, row, plan, gates):
    # PENDING-FABLE: v7 states no run_plan-level default and R1-R8w omit `os`.
    # Until Fable rules, a missing row `os` is an error unless the spec states
    # the default once as run_plan.default_os; there is no os inference.  The
    # default is one of {linux, windows}, and a row with a Windows-only gate
    # must state `os` explicitly (no default may relabel it); an explicit
    # `os: linux` on a Windows-only gate is a SpecError.
    windows_gates = [gate for gate in gates if _is_windows_gate(gate)]
    if "os" in row:
        os_name = row["os"]
        if not isinstance(os_name, str) or os_name not in ("linux", "windows"):
            raise SpecError(f"run_plan.rows.{row_name}.os must be linux or "
                            f"windows")
        if windows_gates and os_name != "windows":
            raise SpecError(f"run_plan.rows.{row_name}.os is {os_name} for "
                            f"Windows gates {windows_gates}")
        return os_name
    if windows_gates:
        raise SpecError(f"run_plan.rows.{row_name}.os is missing for Windows "
                        f"gates {windows_gates}")
    default = plan.get("default_os")
    if default is not None:
        if not isinstance(default, str) or default not in ("linux", "windows"):
            raise SpecError("run_plan.default_os must be linux or windows")
        return default
    raise SpecError(f"run_plan.rows.{row_name}.os is missing and "
                    f"run_plan.default_os is not stated")


def _row_loads(row_name, row, gates):
    if "loads" in row:
        return _string_list(row["loads"], f"run_plan.rows.{row_name}.loads")
    if "load" in row:
        load = row["load"]
        if not isinstance(load, str) or not load:
            raise SpecError(f"run_plan.rows.{row_name}.load must be a string")
        return [load]
    if "phases" in row:
        phases = _string_list(row["phases"],
                              f"run_plan.rows.{row_name}.phases")
        if all(phase in NON_LOAD_PHASES for phase in phases):
            return ["none"]
    if gates and all(gate in {"G10"} or gate in LOADLESS_GATES
                     for gate in gates) \
            and any(gate in LOADLESS_GATES for gate in gates):
        # L8 is a loadless row by design; v7 omits its load/phases fields.
        return ["none"]
    raise SpecError(f"run_plan.rows.{row_name}.load is missing")


def _row_pairs(row_name, row):
    """Return (config_key, load) pairs, or None when datasets is absent."""
    if "datasets" not in row:
        return None
    datasets = row["datasets"]
    if isinstance(datasets, dict):
        if not datasets:
            raise SpecError(f"run_plan.rows.{row_name}.datasets is empty")
        pairs = []
        for config_key, loads in datasets.items():
            if not isinstance(config_key, str) or not config_key:
                raise SpecError(f"run_plan.rows.{row_name}.datasets has a "
                                f"non-string config key")
            loads = _string_list(
                loads, f"run_plan.rows.{row_name}.datasets.{config_key}")
            pairs.extend((config_key, load) for load in loads)
        return pairs
    configs = _string_list(datasets, f"run_plan.rows.{row_name}.datasets")
    loads = _row_loads(row_name, row, _row_gates(row_name, row))
    return [(config_key, load) for config_key in configs for load in loads]


def _row_reference_loads(row_name, row):
    """The loads the row itself states, derived from the same pairs as the
    matrix.  `_row_pairs` is the single source of truth, so a `datasets`
    mapping is never shadowed by a load-free `phases` list.  An empty result
    raises."""
    pairs = _row_pairs(row_name, row)
    if pairs is not None:
        ordered = []
        for _config_key, load in pairs:
            if load not in ordered:
                ordered.append(load)
        if not ordered:
            raise SpecError(f"run_plan.rows.{row_name}.datasets yields no "
                            f"loads")
        return ordered
    if "loads" in row:
        return _string_list(row["loads"], f"run_plan.rows.{row_name}.loads")
    if "load" in row:
        load = row["load"]
        if not isinstance(load, str) or not load:
            raise SpecError(f"run_plan.rows.{row_name}.load must be a string")
        return [load]
    if "phases" in row:
        phases = _string_list(row["phases"],
                              f"run_plan.rows.{row_name}.phases")
        if all(phase in NON_LOAD_PHASES for phase in phases):
            return ["none"]
    gates = _row_gates(row_name, row)
    if all(gate in {"G10"} or gate in LOADLESS_GATES for gate in gates) \
            and any(gate in LOADLESS_GATES for gate in gates):
        return ["none"]
    raise SpecError(f"run_plan.rows.{row_name}.valkey_loads is missing and "
                    f"the row states no loads")


def _row_reference(row_name, row, engines):
    """The Valkey reference engine and the loads the row states for it."""
    if "V" not in engines:
        return None, []
    if "valkey_loads" in row:
        return "valkey", _string_list(
            row["valkey_loads"], f"run_plan.rows.{row_name}.valkey_loads")
    return "valkey", _row_reference_loads(row_name, row)


def _row_binary(row_name, row, doc):
    """A row `binary` carried into every cell of the row.

    A bare name (e.g. `r5_prime_binary`) resolves to that top-level spec
    string; a literal 40-hex sha is carried as written.  A stated `binary`
    that names no top-level spec key, or a missing target, is a SpecError.
    """
    if "binary" not in row:
        return None
    name = row["binary"]
    if not isinstance(name, str) or not name:
        raise SpecError(f"run_plan.rows.{row_name}.binary must be a non-empty "
                        f"string")
    if name in doc:
        resolved = doc[name]
        if not isinstance(resolved, str) or not resolved:
            raise SpecError(f"run_plan.rows.{row_name}.binary {name!r} names "
                            f"a non-string spec key")
        return resolved
    if re.fullmatch(r"[0-9a-f]{40}", name):
        return name
    raise SpecError(f"run_plan.rows.{row_name}.binary {name!r} names no "
                    f"top-level spec key")


def _row_write_free(row_name, row):
    """R1's write-free rep flag, carried into every cell of the row."""
    if "write_free_rep_per_dataset_engine" not in row:
        return None
    value = row["write_free_rep_per_dataset_engine"]
    if not isinstance(value, bool):
        raise SpecError(f"run_plan.rows.{row_name}."
                        f"write_free_rep_per_dataset_engine must be a bool")
    return value


def expected_matrix(spec):
    """Derive the expected cell matrix from run_plan in the spec, only.

    No field is defaulted: a missing dataset or load is a SpecError, and an
    `os` must come from the row or from the explicit run_plan.default_os the
    spec states once (v7 states neither, so it raises until Fable rules).  W1
    has no datasets in v7, so it is emitted as NOT_IMPLEMENTED with that reason
    rather than inventing a config key.
    """
    plan = spec.resolve("run_plan")
    if not isinstance(plan, dict):
        raise SpecError("run_plan must be a mapping")
    if "default_os" in plan:
        default_os = plan["default_os"]
        if not isinstance(default_os, str) or default_os not in ("linux",
                                                                 "windows"):
            raise SpecError("run_plan.default_os must be linux or windows")
    if "rows" not in plan or not isinstance(plan["rows"], dict) \
            or not plan["rows"]:
        raise SpecError("run_plan.rows must be a non-empty mapping")
    rows = plan["rows"]
    cells = []
    seen = set()
    for row_name, row in rows.items():
        if not isinstance(row, dict):
            raise SpecError(f"run_plan.rows.{row_name} must be a mapping")
        if "calibration" in row and row["calibration"]:
            continue
        engines = _row_engines(row_name, row)
        gates = _row_gates(row_name, row)
        reps = _row_reps(row_name, row)
        os_name = _row_os(row_name, row, plan, gates)
        binary = _row_binary(row_name, row, spec.doc)
        write_free = _row_write_free(row_name, row)
        builds = [BUILDS[engine] for engine in engines if engine in BUILDS]
        pairs = _row_pairs(row_name, row)
        if pairs is None:
            if row_name != "W1":
                raise SpecError(
                    f"run_plan.rows.{row_name}.datasets is missing")
            reference_engine, reference_loads = _row_reference(
                row_name, row, engines)
            for build in builds:
                for gate in gates:
                    key = (row_name, gate, build, os_name, "", "")
                    if key in seen:
                        raise SpecError(f"duplicate expected cell {key}")
                    seen.add(key)
                    cell = {
                        "row": row_name,
                        "gate": gate,
                        "build": build,
                        "os": os_name,
                        "reps": reps,
                        "status": "NOT_IMPLEMENTED",
                        "reason": f"run_plan.rows.{row_name}.datasets is "
                                  f"missing",
                        "valkey_engine": reference_engine,
                        "valkey_loads": list(reference_loads),
                        "has_valkey_reference": False,
                    }
                    if binary is not None:
                        cell["binary"] = binary
                    if write_free is not None:
                        cell["write_free_rep_per_dataset_engine"] = write_free
                    cells.append(cell)
            continue
        reference_engine, reference_loads = _row_reference(
            row_name, row, engines)
        for config_key, load in pairs:
            for build in builds:
                for gate in gates:
                    key = (row_name, gate, build, os_name, config_key, load)
                    if key in seen:
                        raise SpecError(f"duplicate expected cell {key}")
                    seen.add(key)
                    cell = {
                        "row": row_name,
                        "gate": gate,
                        "build": build,
                        "os": os_name,
                        "config_key": config_key,
                        "load": load,
                        "reps": reps,
                        "status": "RUN",
                        "valkey_engine": reference_engine,
                        "valkey_loads": list(reference_loads),
                        "has_valkey_reference": bool(
                            reference_engine and load in reference_loads),
                    }
                    if binary is not None:
                        cell["binary"] = binary
                    if write_free is not None:
                        cell["write_free_rep_per_dataset_engine"] = write_free
                    cells.append(cell)
    external = plan.get("external")
    if not isinstance(external, list) or not external:
        raise SpecError("run_plan.external must be a non-empty list")
    return {
        "cells": cells,
        "external": [{"gate": name, "status": "EXTERNAL"}
                     for name in external],
    }
