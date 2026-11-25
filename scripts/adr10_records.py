#!/usr/bin/env python3
"""ADR-0010 (c) step 4e-2a r2: rep records, validators and classification.

This module is pure: it reads no file and takes the spec, the mechanics and a
run context from the caller.  `validate_rep` is validity layer 1 (design
§1.4); `validate_gate` is validity layer 2 (§1.3), evaluated per gate so a
missing counter errors only the cells that need it; `classify_rep` is §1.4's
classification; `validate_vref` checks the §1.5 Valkey reference record.

There are no defaults.  A required field that is absent, or present as None,
is reported under its path.  The fable v7 rulings are applied: same-boot
interruptions are a run-level cap (not a void), the invalid cap is per engine,
WRITER_BOUND is an attempt label (never a verdict), and the per-boot instant
bounds are `[driver_start_ns, driver_end_ns]`.

The schema is split in two deliberately.  An *assembled* record is what the
writer produces before classification: `REP_SCHEMA_DOC` and `validate_rep`
describe it, and it has no `class`.  `classify_rep` takes an assembled record
and produces the §1.2-I `class` object.  A *stored* record is an assembled
record plus that produced `class`; `STORED_REP_SCHEMA_DOC` describes it, and
`validate_stored_rep` and the layer-2 evaluator (`validate_gate`) take it.
This keeps `class` from being a precondition of producing `class`.
"""
import math
import re

REP_SCHEMA = "adr10.rep/v1"
VREF_SCHEMA = "adr10.vref/v1"

STR = "str"
INT = "int"
NUM = "num"
BOOL = "bool"
DICT = "dict"
# INT/NUM are non-negative by default (§1.2, Low-4).  A field that is
# genuinely allowed to be negative names that here, so the allowance is
# explicit in the schema instead of an exception hidden in the checker.
SIGNED_INT = ("signed_int", None)
SIGNED_NUM = ("signed_num", None)

HEX40 = re.compile(r"^[0-9a-f]{40}$")


def LIST(item):
    return ("list", item)


def NULLABLE(inner):
    return ("nullable", inner)


def NONNULL(inner):
    """An optional field that may be absent but, when present, may not be
    None (INFO counters are numbers, never JSON null)."""
    return ("nonnull", inner)


class ENUM:
    def __init__(self, *values):
        self.values = set(values)


PURPOSES = ENUM("gate", "retest", "writer_bound_tmpfs", "write_free", "calib_C",
                "pilot", "negproof_control", "negproof_mutant", "smoke")
ROWS = ENUM("R1", "R2", "R3", "R4", "R5", "R5mixed", "R5p", "R6", "R7",
            "R8w", "W1", "R9")
LOADS = ENUM("none", "S", "M", "L10", "L25", "L50", "L100", "idle")
PHASES = ENUM("A", "B", "S", "M", "L10", "L25", "L50", "L100", "idle",
              "R4ops", "L8", "writefree")
BRACKET_OUTCOMES = ENUM("pass", "valid", "valid_by_bound",
                        "conclusive_by_bound", "inconclusive", "void",
                        "invalid_rerun", "host_unfit", "refused")
VREF_STATES = ENUM("FORMED", "RIG_BLOCKED", "ERROR", "INCOMPLETE")


SEGMENT = {
    "start_ns": INT, "end_ns": INT, "count": INT, "throughput_ops_s": NUM,
    "p50_ms": NUM, "p99_ms": NUM, "max_ms": NUM, "over_threshold_count": INT,
}
SAVE = {
    "poll_ms": NUM, "polls": INT, "first1_ns": NULLABLE(INT),
    "last1_ns": NULLABLE(INT), "first0_ns": INT,
    "end_uncertainty_ns": INT, "status_at_end": STR,
}
DUMP = {
    "path": STR, "absent_before": BOOL, "bytes": INT, "sha256": STR,
    "inode": INT, "input_inode": INT,
    "check_rdb": {"rc": INT, "tail": STR},
    "valkey_load": {"rc": INT, "dbsize": INT, "digest": NULLABLE(STR),
                    "log_tail": STR},
    "expected_dbsize": INT,
}
FIRST_WRITE = {
    "probe": {"cmd": STR, "key": STR, "send_ns": INT, "reply_ns": INT,
              "reply": STR, "latency_ms": NUM},
    "per_key": LIST({"key_index": INT,
                     "src": ENUM("probe", "loadgen"),
                     "send_ns": INT, "latency_ms": NUM}),
    "first_write_ms": NUM,
}
LOADGEN = {
    "mode": STR, "clients": INT, "pipeline": INT, "rate": NUM,
    "read_pct": NUM, "seed": INT, "start_file_ns": INT,
    "measure_start_ns": INT, "stop_ns": INT, "stop_reason": STR, "rc": INT,
    "requests": INT, "reply_errors": INT, "transport_errors": INT,
    "error_samples": LIST(STR), "records_path": STR, "records_sha256": STR,
    "summary_sha256": STR,
}
# Every INFO counter any classifier or layer-2 validator reads has an explicit
# type (§1.4, High-1).  They are optional (not every engine emits every
# counter) but a present value is a non-negative number, never null.
INFO_COUNTERS = {
    "snapshot_last_start_us": INT,
    "snapshot_last_clones_attached": INT,
    "snapshot_last_attach_us": INT,
    "snapshot_l1_capture_max_bytes": INT,
    "snapshot_l1_stalls": INT,
    "snapshot_l1_stall_max_us": INT,
    "snapshot_clone_bytes_peak": INT,
    "snapshot_clone_pin_bytes_peak": INT,
    "snapshot_retired_peak_bytes": INT,
    "db_large_index_bytes": INT,
    "snapshot_copy_step_max_us": INT,
    "snapshot_pump_call_max_us": INT,
    "snapshot_clone_done_us": INT,
    "snapshot_pump_us_at_clone_done": INT,
    "snapshot_pump_calls": INT,
    "snapshot_pump_ahead_gated": INT,
    "snapshot_pump_wait_calls": INT,
    "snapshot_hard_expand_kills": INT,
    "snapshot_traversal_us": INT,
    "snapshot_traversal_done_us": INT,
    "snapshot_hard_expand_kill_fill_pct": NUM,
}
INFO_FIELDS = {f"?{name}": NONNULL(kind)
               for name, kind in INFO_COUNTERS.items()}
PHASE = {
    "name": PHASES,
    "?loadgen": LOADGEN,
    "?segments": {"nosave": SEGMENT, "save": SEGMENT, "drain": SEGMENT},
    "?late_requests": INT, "?send_lag": DICT, "?due_lag": DICT,
    "info_pre": {"path": STR, "sha256": STR, "fields": INFO_FIELDS},
    "bgsave": {"send_ns": INT, "reply_ns": INT, "reply": STR, "rtt_ms": NUM},
    "?fork_usec": INT,
    "rdb_saves_before": INT, "rdb_saves_after": INT,
    "save": SAVE,
    "?clone_done_seen_ns": INT,
    "drain_end_ns": INT,
    "drain_end_reason": ENUM("drained", "timeout"),
    "?first_write": FIRST_WRITE,
    "info_post": {"path": STR, "sha256": STR, "fields": INFO_FIELDS},
    "?cmdstats_pre": DICT, "?cmdstats_at_clone_done": DICT,
    "dump": DUMP,
    "?digest_pre": STR, "?digest_dump": STR,
    "?t_ms": NUM, "?busy_share": NUM,
}
MEMWIN = {
    "window": {"start_ns": INT, "end_ns": INT},
    "ticks": INT, "skewed": INT, "missed": INT,
    "skewed_or_missed_pct": NUM,
    "span_p50_ms": NUM, "span_p99_ms": NUM, "span_max_ms": NUM,
    "skew_error_bound_bytes": INT, "rss_baseline_bytes": INT,
    "rss_peak_bytes": INT, "pair_peak_bytes": INT,
    "nosave_first_rss_bytes": INT, "nosave_last_rss_bytes": INT,
    "nosave_drift_bytes": INT, "?valkey_sampling_miss_bound_bytes": INT,
    "pd_decrease_ticks": INT, "children_seen": INT,
}
BRACKET = {
    "result_path": STR, "sha256": STR, "start_ns": INT, "ready_ns": INT,
    "end_ns": INT, "bracket_s": NUM, "outcome": BRACKET_OUTCOMES,
    "other_pct_of_core": NUM, "unseen_bound_pct_of_core": NUM,
    "inconclusive": BOOL, "U": DICT, "H": DICT,
    "kthread_pct_of_core": NUM, "irq_pct_of_core": NUM,
    "softirq_pct_of_core": NUM, "steal_pct_of_core": NUM,
}
AFFINITY = {role: {"requested": LIST(INT), "observed_per_tid": DICT}
            for role in ("engine", "loadgen", "control", "sampler", "bracket",
                         "rig")}

REP_SCHEMA_DOC = {
    "id": {
        "schema": STR, "rep_id": STR, "run_id": STR, "row": ROWS,
        "config": {"type": ENUM("hash", "set"), "layout": STR,
                   "size_mib": INT, "shape": ENUM("tiny", "100b")},
        "config_key": STR, "load": LOADS,
        "engine": ENUM("valkey", "ferrokv-default", "ferrokv-thread"),
        "os": ENUM("linux", "windows"),
        "host_class": ENUM("pc-wsl", "pc-win", "laptop"),
        "machine_id_sha256": STR, "group_index": INT,
        "order": LIST(STR), "position": INT, "attempt_no": INT,
        "retry_no": INT, "purpose": PURPOSES, "?retest_id": STR,
    },
    "prov": {
        "spec_sha256": STR, "run_plan_sha256": STR, "mechanics_sha256": STR,
        "rig_git_sha": STR, "rig_dirty": BOOL, "gate_mode": BOOL,
        "argv": LIST(STR), "overrides": DICT,
        "engine_bin": {"path": STR, "sha256": STR,
                       "bincheck": {"jemalloc": BOOL,
                                    "symbols": LIST(STR)}},
        "engine_argv": LIST(STR), "engine_config": DICT,
        "hooks_present": BOOL, "server_pid_info": INT,
        "valkey_version": STR, "mem_allocator": STR,
        "loadgen_sha256": STR,
        "tools_sha256": {"sampler": STR, "control": STR, "shim": STR,
                         "rig": STR},
        "dataset": {
            "manifest_path": STR, "manifest_sha256": STR,
            "rdb_cache_sha256": STR, "copy_sha256": STR,
            "input_sha256_after": STR, "rdb_bytes": INT, "S_bytes": INT,
            "K": INT, "N": INT, "k_hi": INT, "size_flag": STR,
            "deviation_pct": SIGNED_NUM,
        },
        "rep_dir": STR, "rep_dir_fstype": STR, "rep_dir_dev": STR,
    },
    "host": {
        "boot_id_start": STR, "boot_id_end": STR,
        "memavailable_bytes_start": INT,
        "?r9_record_id": STR,
        "?idle_other_pct_of_core": NUM, "?idle_irq_pct_of_core": NUM,
        "?idle_softirq_pct_of_core": NUM, "?idle_kthread_pct_of_core": NUM,
        "?idle_steal_pct_of_core": NUM,
        "affinity": AFFINITY, "clk_tck": INT,
    },
    "t": {
        "engine_spawn": INT, "engine_ready": INT, "load_verified": INT,
        "input_renamed": INT, "sampler_ready": INT, "control_ready": INT,
        "bracket_ready": INT, "bracket_end": INT, "engine_stop": INT,
        "engine_exit": INT,
    },
    "phases": LIST(PHASE),
    "memory": {
        "grid_ms": NUM, "csv_path": STR, "csv_sha256": STR,
        "sampler_rc": INT, "phases": DICT,
    },
    "void": {
        "memavailable": {"bytes": INT, "min_bytes": INT, "ok": BOOL},
        "bracket": BRACKET,
        "control": {"csv_path": STR, "sha256": STR, "rc": INT,
                    "gaps_in_rep_window": LIST(
                        {"start_ns": INT, "end_ns": INT, "gap_ms": NUM}),
                    "max_gap_ms": NUM},
        "rep_window": {"start_ns": INT, "end_ns": INT},
    },
    "exit": {
        "expected": BOOL, "?returncode": SIGNED_INT, "?signal": SIGNED_INT,
        "stderr_tail": STR, "oom_kill_delta": INT,
    },
}

CLASS_SCHEMA = {
    "outcome": ENUM("VALID", "VOID", "INVALID", "ERROR", "ENGINE_DIED"),
    "criterion": NULLABLE(STR), "reasons": LIST(STR),
    "missing_fields": LIST(STR),
}

STORED_REP_SCHEMA_DOC = dict(REP_SCHEMA_DOC)
STORED_REP_SCHEMA_DOC["class"] = CLASS_SCHEMA

VREF_SCHEMA_DOC = {
    "schema": STR, "rep_ids": LIST(STR),
    "fork_ms_median": NULLABLE(NUM), "fork_ms_min": NULLABLE(NUM),
    "max_ms_median": NULLABLE(NUM),
    "over_thr_count_median": NULLABLE(NUM),
    "pair_peak_bytes": NULLABLE(INT),
    "sampling_miss_bound_bytes": NULLABLE(INT),
    "g3_ratios": NULLABLE(DICT), "digest_write_free": NULLABLE(STR),
    "voids": INT, "invalids": INT, "state": VREF_STATES,
}


class RecordError(Exception):
    """A malformed call (missing run context), never a malformed record."""


def _join(path, key):
    return f"{path}.{key}" if path else key


def _check(value, schema, path, missing, invalid):
    if isinstance(schema, ENUM):
        if not isinstance(value, str) or value not in schema.values:
            invalid.append(f"{path}: {value!r} is not one of "
                           f"{sorted(schema.values)}")
        return
    if isinstance(schema, tuple):
        kind, inner = schema
        if kind == "nullable":
            if value is not None:
                _check(value, inner, path, missing, invalid)
            return
        if kind == "nonnull":
            _check(value, inner, path, missing, invalid)
            return
        if kind == "signed_int":
            if type(value) is not int:
                invalid.append(f"{path}: expected an integer")
            return
        if kind == "signed_num":
            if type(value) not in (int, float):
                invalid.append(f"{path}: expected a number")
            elif isinstance(value, float) and not math.isfinite(value):
                invalid.append(f"{path}: expected a finite number")
            return
        if not isinstance(value, list):
            invalid.append(f"{path}: expected a list")
            return
        for index, item in enumerate(value):
            _check(item, inner, f"{path}[{index}]", missing, invalid)
        return
    if isinstance(schema, dict):
        if not isinstance(value, dict):
            invalid.append(f"{path}: expected an object")
            return
        for name, sub in schema.items():
            optional = name.startswith("?")
            key = name[1:] if optional else name
            child = _join(path, key)
            if key not in value:
                if not optional:
                    missing.append(child)
            elif value[key] is None:
                if not optional:
                    if not (isinstance(sub, tuple)
                            and sub[0] == "nullable"):
                        missing.append(child)
                elif isinstance(sub, tuple) and sub[0] == "nonnull":
                    _check(None, sub[1], child, missing, invalid)
            else:
                _check(value[key], sub, child, missing, invalid)
        return
    if schema == STR:
        if not isinstance(value, str) or isinstance(value, bool):
            invalid.append(f"{path}: expected a string")
    elif schema == INT:
        if type(value) is not int:
            invalid.append(f"{path}: expected an integer")
        elif value < 0:
            invalid.append(f"{path}: expected a non-negative integer")
    elif schema == NUM:
        if type(value) not in (int, float):
            invalid.append(f"{path}: expected a number")
        elif isinstance(value, float) and not math.isfinite(value):
            invalid.append(f"{path}: expected a finite number")
        elif value < 0:
            invalid.append(f"{path}: expected a non-negative number")
    elif schema == BOOL:
        if type(value) is not bool:
            invalid.append(f"{path}: expected a bool")
    elif schema == DICT:
        if not isinstance(value, dict):
            invalid.append(f"{path}: expected an object")


def _walk_ns(value, path):
    if isinstance(value, dict):
        for key, child in value.items():
            yield from _walk_ns(child, _join(path, key))
    elif isinstance(value, list):
        for index, child in enumerate(value):
            yield from _walk_ns(child, f"{path}[{index}]")
    else:
        leaf = path.rsplit(".", 1)[-1]
        if leaf.endswith("_ns") and leaf != "end_uncertainty_ns":
            yield path, value


def _phase(rec, name):
    phases = rec.get("phases") if isinstance(rec, dict) else None
    if not isinstance(phases, list):
        return None
    for entry in phases:
        if isinstance(entry, dict) and entry.get("name") == name:
            return entry
    return None


def _ferrokv(engine):
    return engine in ("ferrokv-default", "ferrokv-thread")


def _same_config(actual, expected):
    if isinstance(expected, bool):
        if isinstance(actual, bool):
            return actual is expected
        return str(actual).strip().lower() in (("true", "1", "yes")
                                               if expected else
                                               ("false", "0", "no"))
    if isinstance(expected, (int, float)):
        try:
            return float(actual) == float(expected)
        except (TypeError, ValueError):
            return False
    return str(actual) == str(expected)


def _ctx(run_ctx, key):
    if key not in run_ctx:
        raise RecordError(f"run_ctx.{key} is required")
    return run_ctx[key]


def _present(mapping, key, path, missing):
    if (not isinstance(mapping, dict) or key not in mapping
            or mapping[key] is None):
        missing.append(_join(path, key))
        return False
    return True


def _clock_domain_invalid(rec, run_ctx):
    """Layer-1 clock-domain checks (§1.4.5), usable before classification."""
    start = _ctx(run_ctx, "driver_start_ns")
    end = _ctx(run_ctx, "driver_end_ns")
    if type(start) is not int or type(end) is not int or start > end:
        raise RecordError("run_ctx driver bounds must be integers, start<=end")
    invalid = []
    for path, value in _walk_ns(rec, ""):
        if value is None:
            continue
        if type(value) is not int:
            invalid.append(f"{path}: instant must be an integer ns")
        elif value < start or value > end:
            invalid.append(f"{path}: instant {value} outside "
                           f"[{start}, {end}] CLOCK_MONOTONIC")
    t = rec.get("t") if isinstance(rec, dict) else None
    if isinstance(t, dict):
        for key, value in t.items():
            path = f"t.{key}"
            if type(value) is not int:
                invalid.append(f"{path}: instant must be an integer ns")
            elif value < start or value > end:
                invalid.append(f"{path}: instant {value} outside "
                               f"[{start}, {end}] CLOCK_MONOTONIC")
    return invalid


def validate_rep(rec, spec, mechanics, run_ctx):
    """Validity layer 1 (§1.4) for an assembled record.  Returns (ok, missing,
    invalid)."""
    if not isinstance(rec, dict):
        return False, [], ["<root>: expected an object"]
    missing, invalid = [], []
    _check(rec, REP_SCHEMA_DOC, "", missing, invalid)
    if missing or invalid:
        return False, missing, invalid

    ident = rec["id"]
    prov = rec["prov"]
    if ident["schema"] != REP_SCHEMA:
        invalid.append("id.schema: not adr10.rep/v1")
    if ident["purpose"] == "retest" and (
            "retest_id" not in ident or ident["retest_id"] is None):
        missing.append("id.retest_id")
    if not rec["phases"]:
        missing.append("phases")

    invalid.extend(_clock_domain_invalid(rec, run_ctx))

    memory_phases = rec["memory"]["phases"]
    for name, window in memory_phases.items():
        _check(window, MEMWIN, f"memory.phases.{name}", missing, invalid)
        if isinstance(window, dict) and isinstance(window.get("window"), dict):
            span = window["window"]
            start = span.get("start_ns")
            end = span.get("end_ns")
            if type(start) is int and type(end) is int and start > end:
                invalid.append(f"memory.phases.{name}.window: "
                               f"start_ns > end_ns")
    phase_names = [entry["name"] for entry in rec["phases"]]
    for name in phase_names:
        if name not in memory_phases:
            missing.append(f"memory.phases.{name}")
    for name in memory_phases:
        if name not in phase_names:
            invalid.append(f"memory.phases.{name}: no such phase")

    load = ident["load"]
    row = ident["row"]
    l_loads = ("L10", "L25", "L50", "L100")
    for entry in rec["phases"]:
        name = entry["name"]
        path = f"phases[{name}]"
        if load != "none":
            _present(entry, "loadgen", path, missing)
            _present(entry, "segments", path, missing)
        if row in ("R1", "R2") and name == "A":
            _present(entry, "first_write", path, missing)
        if name == "B":
            for key in ("late_requests", "send_lag", "due_lag"):
                _present(entry, key, path, missing)
        if load in l_loads:
            for key in ("cmdstats_pre", "cmdstats_at_clone_done"):
                _present(entry, key, path, missing)
            if name == load:
                for key in ("t_ms", "busy_share"):
                    _present(entry, key, path, missing)
    if load in l_loads and _phase(rec, load) is None:
        missing.append(f"phases[{load}]")

    if ident["purpose"] == "write_free":
        for entry in rec["phases"]:
            name = entry["name"]
            path = f"phases[{name}]"
            for key in ("digest_pre", "digest_dump"):
                _present(entry, key, path, missing)

    if ident["engine"] == "valkey":
        for name, window in memory_phases.items():
            if isinstance(window, dict):
                _present(window, "valkey_sampling_miss_bound_bytes",
                         f"memory.phases.{name}", missing)

    if prov["spec_sha256"] != _ctx(run_ctx, "spec_sha256"):
        invalid.append("prov.spec_sha256: does not match the run spec")
    if prov["mechanics_sha256"] != _ctx(run_ctx, "mechanics_sha256"):
        invalid.append("prov.mechanics_sha256: does not match mechanics")
    if prov["gate_mode"] != _ctx(run_ctx, "gate_mode"):
        invalid.append("prov.gate_mode: does not match the run mode")
    if prov["gate_mode"] and prov["overrides"] != {}:
        invalid.append("prov.overrides: must be empty in gate mode")

    if prov["gate_mode"]:
        host = rec["host"]
        for key in ("r9_record_id", "idle_other_pct_of_core",
                    "idle_irq_pct_of_core", "idle_softirq_pct_of_core",
                    "idle_kthread_pct_of_core", "idle_steal_pct_of_core"):
            _present(host, key, "host", missing)

    engine = ident["engine"]
    if engine == "valkey":
        _valkey_config(prov, spec, missing, invalid)
    else:
        _ferrokv_config(rec, spec, run_ctx, missing, invalid)
    if prov["hooks_present"] and not ident["purpose"].startswith("negproof_"):
        invalid.append("prov.hooks_present: true outside a negproof")

    if not prov["engine_bin"]["bincheck"]["jemalloc"]:
        invalid.append("prov.engine_bin.bincheck.jemalloc: false")

    _affinity(rec["host"]["affinity"], missing, invalid)

    if rec["memory"]["sampler_rc"] != 0:
        invalid.append("memory.sampler_rc: nonzero")
    if rec["void"]["control"]["rc"] != 0:
        invalid.append("void.control.rc: nonzero")
    if rec["void"]["bracket"]["outcome"] == "refused":
        invalid.append("void.bracket.outcome: refused")

    if rec["exit"]["expected"] is not True:
        invalid.append("exit.expected: false")
    has_returncode = ("returncode" in rec["exit"]
                      and rec["exit"]["returncode"] is not None)
    has_signal = "signal" in rec["exit"] and rec["exit"]["signal"] is not None
    if not (has_returncode or has_signal):
        missing.append("exit.returncode|signal")

    order = ("engine_ready", "load_verified", "input_renamed", "sampler_ready")
    for left, right in zip(order, order[1:]):
        if rec["t"][left] > rec["t"][right]:
            invalid.append(f"t.{left} > t.{right}")
    window = rec["void"]["rep_window"]
    if window["start_ns"] > window["end_ns"]:
        invalid.append("void.rep_window: start_ns > end_ns")
    if rec["t"]["bracket_ready"] > window["start_ns"]:
        invalid.append("t.bracket_ready > void.rep_window.start_ns")
    if window["end_ns"] > rec["t"]["bracket_end"]:
        invalid.append("void.rep_window.end_ns > t.bracket_end")

    manifest_sha = _ctx(run_ctx, "manifest_rdb_sha256")
    dataset = prov["dataset"]
    if not (dataset["copy_sha256"] == dataset["input_sha256_after"]
            == manifest_sha):
        invalid.append("prov.dataset: copy != input_after != manifest rdb")
    for entry in rec["phases"]:
        _phase_checks(entry, engine, manifest_sha, missing, invalid)

    return not (missing or invalid), missing, invalid


def _valkey_config(prov, spec, missing, invalid):
    config = prov["engine_config"]
    checks = (("io-threads", spec.resolve("common.reference.valkey_io_threads")),
              ("save", spec.resolve("common.reference.valkey_save")))
    for key, expected in checks:
        if key not in config:
            missing.append(f"prov.engine_config.{key}")
        elif not _same_config(config[key], expected):
            invalid.append(f"prov.engine_config.{key}: does not match the "
                           f"Valkey reference")


_PROV_CONFIG_KEYS = ("save", "appendonly", "io-threads", "dir", "dbfilename",
                     "enable-debug-command")


def _ferrokv_config(rec, spec, run_ctx, missing, invalid):
    purpose = rec["id"]["purpose"]
    shipped = spec.resolve("shipped_defaults")
    if purpose in ("negproof_mutant", "smoke"):
        expected = _ctx(run_ctx, "expected_config")
        declared = expected
    else:
        expected = shipped
        declared = None
    config = rec["prov"]["engine_config"]
    for key, value in config.items():
        if key in _PROV_CONFIG_KEYS or key in expected:
            continue
        if key in shipped and _same_config(value, shipped[key]):
            continue
        if declared is not None and key in declared:
            continue
        invalid.append(f"prov.engine_config.{key}: unexpected key")
    for key, value in expected.items():
        if key not in config:
            missing.append(f"prov.engine_config.{key}")
        elif not _same_config(config[key], value):
            invalid.append(f"prov.engine_config.{key}: differs from the "
                           f"expected default")
    for key in _PROV_CONFIG_KEYS:
        _present(config, key, "prov.engine_config", missing)


def _affinity(affinity, missing, invalid):
    sets = []
    for role, entry in affinity.items():
        requested = entry["requested"]
        observed = entry["observed_per_tid"]
        if not isinstance(requested, list) or not all(
                type(tid) is int for tid in requested):
            invalid.append(f"host.affinity.{role}.requested: expected ints")
            continue
        if not isinstance(observed, dict):
            invalid.append(
                f"host.affinity.{role}.observed_per_tid: expected an object")
            continue
        seen = []
        ok = True
        for tid, tids in observed.items():
            if not isinstance(tids, list) or not all(
                    type(item) is int for item in tids):
                invalid.append(f"host.affinity.{role}.observed_per_tid."
                               f"{tid}: expected a list of ints")
                ok = False
                continue
            seen.extend(tids)
        if not ok:
            continue
        if sorted(set(seen)) != sorted(set(requested)):
            invalid.append(f"host.affinity.{role}: observed differs from "
                           f"requested")
        sets.append((role, set(requested)))
    for index, (role_a, set_a) in enumerate(sets):
        for role_b, set_b in sets[index + 1:]:
            if set_a & set_b:
                invalid.append(f"host.affinity.{role_a}/{role_b}: overlap")


def _close(actual, expected, rel_tol=1 / 1e9, abs_tol=1 / 1e9):
    return abs(actual - expected) <= max(abs_tol, rel_tol * abs(expected))


def _rederive_segment(seg, path, invalid):
    duration_s = (seg["end_ns"] - seg["start_ns"]) / 1e9
    count = seg["count"]
    if duration_s > 0:
        expected = count / duration_s
    elif count == 0:
        expected = 0.0
    else:
        invalid.append(f"{path}: {count} ops in a zero-length window")
        return
    if not _close(seg["throughput_ops_s"], expected, abs_tol=0.0):
        invalid.append(f"{path}.throughput_ops_s: does not equal "
                       f"count/duration")


def _phase_checks(entry, engine, manifest_sha, missing, invalid):
    name = entry["name"]
    bgsave = entry["bgsave"]
    save = entry["save"]
    dump = entry["dump"]
    if bgsave["reply"] != "Background saving started":
        invalid.append(f"phases[{name}].bgsave.reply: unexpected")
    if bgsave["send_ns"] > bgsave["reply_ns"]:
        invalid.append(f"phases[{name}].bgsave: reply before send")
    expected_rtt = (bgsave["reply_ns"] - bgsave["send_ns"]) / 1e6
    if not _close(bgsave["rtt_ms"], expected_rtt):
        invalid.append(f"phases[{name}].bgsave.rtt_ms: does not equal "
                       f"(reply_ns - send_ns)/1e6")
    if entry["rdb_saves_after"] != entry["rdb_saves_before"] + 1:
        invalid.append(f"phases[{name}].rdb_saves: after != before + 1")
    if dump["absent_before"] is not True:
        invalid.append(f"phases[{name}].dump.absent_before: false")
    if dump["inode"] == dump["input_inode"]:
        invalid.append(f"phases[{name}].dump.inode: equals input_inode")
    if dump["bytes"] <= 0:
        invalid.append(f"phases[{name}].dump.bytes: not positive")
    if dump["sha256"] != manifest_sha:
        invalid.append(f"phases[{name}].dump.sha256: does not match manifest")
    if save["first0_ns"] < bgsave["reply_ns"]:
        invalid.append(f"phases[{name}].save.first0_ns < bgsave.reply_ns")
    anchor = save["last1_ns"]
    if anchor is None:
        anchor = bgsave["send_ns"]
    expected_uncertainty = save["first0_ns"] - max(anchor, bgsave["send_ns"])
    if save["end_uncertainty_ns"] != expected_uncertainty:
        invalid.append(f"phases[{name}].save.end_uncertainty_ns: does not "
                       f"equal first0_ns - max(last1_ns, send_ns)")
    if entry["drain_end_ns"] < save["first0_ns"]:
        invalid.append(f"phases[{name}].drain_end_ns < save.first0_ns")
    segments = entry["segments"] if "segments" in entry else None
    if segments is not None and isinstance(segments, dict):
        nosave, save_seg = segments["nosave"], segments["save"]
        if not (nosave["start_ns"] < nosave["end_ns"] == bgsave["send_ns"]):
            invalid.append(f"phases[{name}].segments.nosave: window != send")
        if save_seg["start_ns"] != bgsave["send_ns"]:
            invalid.append(f"phases[{name}].segments.save: start != send")
        for segment in ("nosave", "save", "drain"):
            _rederive_segment(segments[segment],
                              f"phases[{name}].segments.{segment}", invalid)
    first_write = entry.get("first_write") if isinstance(entry, dict) else None
    if isinstance(first_write, dict):
        per_key = first_write["per_key"]
        if not per_key:
            invalid.append(f"phases[{name}].first_write.per_key: empty")
        else:
            expected_first = max(item["latency_ms"] for item in per_key)
            if not _close(first_write["first_write_ms"], expected_first):
                invalid.append(f"phases[{name}].first_write.first_write_ms: "
                               f"does not equal the maximum per-key latency")
    for key in ("digest_pre", "digest_dump"):
        digest = entry[key] if key in entry else None
        if digest is not None and not HEX40.match(digest):
            invalid.append(f"phases[{name}].{key}: not 40 lowercase hex")
    valkey_digest = dump["valkey_load"]["digest"]
    if valkey_digest is not None and not HEX40.match(valkey_digest):
        invalid.append(f"phases[{name}].dump.valkey_load.digest: "
                       f"not 40 lowercase hex")
    if "loadgen" in entry and entry["loadgen"] is not None:
        loadgen = entry["loadgen"]
        if loadgen["rc"] != 0:
            invalid.append(f"phases[{name}].loadgen.rc: nonzero")
        if loadgen["stop_reason"] != "stop_file":
            invalid.append(f"phases[{name}].loadgen.stop_reason: not "
                           f"stop_file")
        if loadgen["transport_errors"] != 0:
            invalid.append(f"phases[{name}].loadgen.transport_errors: "
                           f"nonzero")
        if loadgen["requests"] <= 0:
            invalid.append(f"phases[{name}].loadgen.requests: not positive")
        if entry["drain_end_ns"] > loadgen["stop_ns"]:
            invalid.append(f"phases[{name}]: drain_end > loadgen.stop_ns")
    if _ferrokv(engine) and ("clone_done_seen_ns" not in entry
                             or entry["clone_done_seen_ns"] is None):
        missing.append(f"phases[{name}].clone_done_seen_ns")
    if engine == "valkey" and ("fork_usec" not in entry
                               or entry["fork_usec"] is None):
        missing.append(f"phases[{name}].fork_usec")


def _require(mapping, key, path, missing):
    if (not isinstance(mapping, dict) or key not in mapping
            or mapping[key] is None):
        missing.append(f"{path}.{key}")
        return False
    return True


def _require_info(entry, keys, path, missing):
    info_post = entry.get("info_post") if isinstance(entry, dict) else None
    fields = info_post.get("fields") if isinstance(info_post, dict) else None
    for key in keys:
        _require(fields, key, f"{path}.info_post.fields", missing)


def _require_segment(entry, segment, keys, missing):
    name = entry.get("name") if isinstance(entry, dict) else None
    segments = entry.get("segments") if isinstance(entry, dict) else None
    if not isinstance(segments, dict):
        missing.append(f"phases[{name}].segments")
        return None
    seg = segments.get(segment)
    if not isinstance(seg, dict):
        missing.append(f"phases[{name}].segments.{segment}")
        return None
    for key in keys:
        _require(seg, key, f"phases[{name}].segments.{segment}", missing)
    return seg


def _child(entry, key):
    return entry.get(key) if isinstance(entry, dict) else None


def _positive_count(seg, key, path, invalid):
    if isinstance(seg, dict):
        value = seg.get(key)
        if type(value) is int and value <= 0:
            invalid.append(f"{path}.{key}: not positive")


def _phase_name(load):
    return load if isinstance(load, str) and load in PHASES.values else "A"


def validate_gate(rec, gate, spec, mechanics=None, run_ctx=None):
    """Validity layer 2 (§1.3) for one gate on a stored record.  Returns
    (ok, missing, invalid).

    By construction the gate body only runs on a layer-1-valid stored record:
    the stored-record validation (which also re-derives ``class``) runs first
    and any non-dict, layer-1 failure or missing/malformed/mismatched class
    returns before any gate logic."""
    if not isinstance(rec, dict):
        return False, [], ["<root>: expected an object"]
    if mechanics is None or run_ctx is None:
        return False, [], ["validate_gate: mechanics and run_ctx are required"]
    stored_ok, stored_missing, stored_invalid = validate_stored_rep(
        rec, spec, mechanics, run_ctx)
    if not stored_ok:
        return False, stored_missing, stored_invalid
    missing, invalid = [], []
    engine = rec["id"]["engine"]
    load = rec["id"]["load"]
    if gate == "G1":
        entry = _phase(rec, "A")
        if entry is None:
            missing.append("phases[A]")
        elif engine == "valkey":
            if not _require(entry, "fork_usec", "phases[A]", missing):
                pass
            elif type(entry["fork_usec"]) is not int:
                invalid.append("phases[A].fork_usec: expected an integer")
            elif entry["fork_usec"] <= 0:
                invalid.append("phases[A].fork_usec: Valkey always forks")
        else:
            _require(_child(entry, "bgsave"), "rtt_ms", "phases[A].bgsave",
                     missing)
    elif gate == "G1b":
        entry = _phase(rec, "A")
        if not _ferrokv(engine):
            pass
        elif entry is None:
            missing.append("phases[A]")
        else:
            _require(_child(entry, "bgsave"), "rtt_ms", "phases[A].bgsave",
                     missing)
            _require_info(entry, ("snapshot_last_clones_attached",
                                  "snapshot_last_attach_us"),
                          "phases[A]", missing)
    elif gate == "G2":
        entry = _phase(rec, "A")
        if entry is None:
            missing.append("phases[A]")
        else:
            _require_segment(entry, "save", ("max_ms",), missing)
            first_write = _child(entry, "first_write")
            if not isinstance(first_write, dict):
                missing.append("phases[A].first_write.first_write_ms")
            else:
                _require(first_write, "first_write_ms",
                         "phases[A].first_write", missing)
    elif gate == "G3":
        a, b = _phase(rec, "A"), _phase(rec, "B")
        if a is None:
            missing.append("phases[A]")
        else:
            for segment in ("nosave", "save"):
                seg = _require_segment(a, segment, ("count",
                                                    "throughput_ops_s"),
                                       missing)
                _positive_count(seg, "count", f"phases[A].segments.{segment}",
                                invalid)
        if b is None:
            missing.append("phases[B]")
        else:
            for segment in ("nosave", "save"):
                seg = _require_segment(b, segment, ("count", "p99_ms"),
                                       missing)
                _positive_count(seg, "count", f"phases[B].segments.{segment}",
                                invalid)
    elif gate == "G4":
        if _ferrokv(engine):
            entry = _phase(rec, "A")
            if entry is None:
                missing.append("phases[A]")
            else:
                _require_info(entry, ("snapshot_clone_bytes_peak",
                                      "snapshot_clone_pin_bytes_peak",
                                      "snapshot_retired_peak_bytes",
                                      "db_large_index_bytes"),
                              "phases[A]", missing)
    elif gate == "G10":
        if _ferrokv(engine):
            entry = _phase(rec, "A")
            if entry is None:
                missing.append("phases[A]")
            else:
                _require_info(entry, ("snapshot_copy_step_max_us",
                                      "snapshot_pump_call_max_us"),
                              "phases[A]", missing)
    elif gate == "G12":
        for entry in rec["phases"]:
            name = _child(entry, "name")
            _require(entry, "dump", f"phases[{name}]", missing)
        if rec["id"]["purpose"] == "write_free":
            for entry in rec["phases"]:
                name = _child(entry, "name")
                for key in ("digest_pre", "digest_dump"):
                    _require(entry, key, f"phases[{name}]", missing)
                dump = _child(entry, "dump")
                vload = _child(dump, "valkey_load")
                digest = (vload.get("digest")
                          if isinstance(vload, dict) else None)
                if not digest:
                    missing.append(
                        f"phases[{name}].dump.valkey_load.digest")
                pre = _child(entry, "digest_pre")
                dumped = _child(entry, "digest_dump")
                if pre is not None and dumped is not None and pre != dumped:
                    invalid.append(f"phases[{name}]: digest_pre != "
                                   f"digest_dump")
                if digest is not None and pre is not None and pre != digest:
                    invalid.append(f"phases[{name}]: digest_pre != the "
                                   f"Valkey digest")
    elif gate in ("G15", "G15mixed"):
        name = _phase_name(load)
        entry = _phase(rec, name)
        if not _ferrokv(engine):
            pass
        elif entry is None:
            missing.append(f"phases[{name}]")
        else:
            keys = ["snapshot_clone_done_us",
                    "snapshot_pump_us_at_clone_done",
                    "snapshot_last_clones_attached", "snapshot_pump_calls",
                    "snapshot_pump_ahead_gated", "snapshot_pump_wait_calls",
                    "snapshot_hard_expand_kills"]
            if gate == "G15mixed":
                keys += ["snapshot_traversal_us",
                         "snapshot_traversal_done_us"]
            _require_info(entry, keys, f"phases[{name}]", missing)
            if (not isinstance(entry, dict)
                    or "clone_done_seen_ns" not in entry
                    or entry["clone_done_seen_ns"] is None):
                missing.append(f"phases[{name}].clone_done_seen_ns")
            if load in ("L10", "L25", "L50", "L100"):
                command = spec.str(f"cells.G15.loads.{load}.long_cmd")
                for key in ("cmdstats_pre", "cmdstats_at_clone_done"):
                    mapping = _child(entry, key)
                    if (not isinstance(mapping, dict)
                            or command not in mapping):
                        missing.append(f"phases[{name}].{key}[{command}]")
    elif gate == "L8":
        entry = _phase(rec, _phase_name(load))
        if entry is None:
            phases = rec.get("phases") if isinstance(rec, dict) else None
            entry = phases[0] if phases else None
        if engine != "ferrokv-thread":
            pass
        elif entry is None:
            missing.append("phases")
        else:
            _require_info(entry, ("snapshot_hard_expand_kills",
                                  "snapshot_hard_expand_kill_fill_pct"),
                          f"phases[{entry['name']}]", missing)
    else:
        raise RecordError(f"unknown gate {gate!r}")
    return not (missing or invalid), missing, invalid


def classify_bracket(bracket, spec):
    """Map a bracket outcome.  Returns (kind, reason, valid_by_bound)."""
    outcome = bracket["outcome"]
    if outcome in ("pass", "valid"):
        return "VALID", None, False
    if outcome in ("valid_by_bound", "conclusive_by_bound"):
        return "VALID", None, True
    if outcome == "void":
        return "VOID", "host_load_sample", False
    if outcome == "invalid_rerun":
        return "INVALID", "inconclusive", False
    if outcome == "host_unfit":
        return "INVALID", "host_unfit", False
    if outcome == "refused":
        return "ERROR", "bracket_refused", False
    if outcome == "inconclusive":
        # One canonical contract: the limit is a fraction from num(); the
        # measured shares are percentages, converted here.
        measured = bracket["other_pct_of_core"] / spec.PERCENT
        bound = bracket["unseen_bound_pct_of_core"] / spec.PERCENT
        limit = spec.num(
            "common.void.criteria.host_load_sample."
            "other_process_cpu_max_pct_of_core")
        if measured > limit:
            return "VOID", "host_load_sample", False
        if measured + bound <= limit:
            return "VALID", None, True
        return "INVALID", "inconclusive", False
    return "ERROR", "bracket_outcome_unknown", False


def _counter(entry, name):
    fields = entry["info_post"]["fields"]
    return fields[name] if name in fields else None


def _invalid_g15(rec):
    if rec["id"]["row"] not in ("R5", "R5mixed"):
        return None
    for entry in rec["phases"]:
        attached = _counter(entry, "snapshot_last_clones_attached")
        clone_done = _counter(entry, "snapshot_clone_done_us")
        kills = _counter(entry, "snapshot_hard_expand_kills")
        if attached == 0 or clone_done == 0 or (kills is not None and kills > 0):
            return "g15_window"
    return None


def _invalid_calibration(rec, spec):
    load = rec["id"]["load"]
    if load not in ("L10", "L25", "L50", "L100"):
        return None
    entry = _phase(rec, load)
    if entry is None or "t_ms" not in entry or "busy_share" not in entry:
        return None
    nominal = spec.num(f"cells.G15.loads.{load}.T_ms")  # seconds
    lo = spec.num("cells.G15.T_band_lo") * nominal
    hi = spec.num("cells.G15.T_band_hi") * nominal
    busy = spec.num("cells.G15.busy_share_min")
    if not (lo <= entry["t_ms"] * spec.SECONDS_PER_MILLI <= hi) \
            or entry["busy_share"] < busy:
        return "load_calibration"
    return None


def _class(outcome, criterion, reasons, missing):
    return {"outcome": outcome, "criterion": criterion,
            "reasons": list(reasons), "missing_fields": list(missing)}


def classify_rep(rec, spec, mechanics, run_ctx):
    """Classify one assembled record (§1.4).  Returns the §1.2 ``class``
    object; the caller stores it alongside the record."""
    if not isinstance(rec, dict):
        return _class("ERROR", None, ["<root>: expected an object"], [])
    clock_invalid = _clock_domain_invalid(rec, run_ctx)
    if clock_invalid:
        return _class("ERROR", None, clock_invalid, [])
    exit_info = rec.get("exit") if isinstance(rec, dict) else None
    if isinstance(exit_info, dict) and exit_info.get("expected") is False:
        return _class("ENGINE_DIED", None, ["engine_died"], [])
    t = rec.get("t") if isinstance(rec, dict) else None
    if isinstance(t, dict) and t.get("engine_stop") is not None \
            and t.get("engine_exit") is not None:
        stop = t["engine_stop"]
        exit_ns = t["engine_exit"]
        if type(stop) is int and type(exit_ns) is int and exit_ns < stop:
            return _class("ENGINE_DIED", None, ["engine_died"], [])
    ok, missing, invalid = validate_rep(rec, spec, mechanics, run_ctx)
    if not ok:
        return _class("ERROR", None, invalid or ["layer1"], missing)

    bracket = rec["void"]["bracket"]
    kind, reason, by_bound = classify_bracket(bracket, spec)
    if kind == "ERROR":
        return _class("ERROR", None, [reason], [])

    void = rec["void"]
    criteria = spec.resolve("common.void.criteria")

    def as_void(criterion):
        if criterion not in criteria:
            return _class("ERROR", None, ["reject_unknown_criterion"], [])
        return _class("VOID", criterion, [criterion], [])

    if rec["host"]["boot_id_start"] != rec["host"]["boot_id_end"]:
        return as_void("power_event")
    if void["memavailable"]["ok"] is not True:
        return as_void("memavailable")
    if kind == "VOID":
        return as_void(reason)
    gap_limit = spec.num("common.void.criteria.control_gap.gap_ms")  # seconds
    if void["control"]["max_gap_ms"] * spec.SECONDS_PER_MILLI \
            > gap_limit:
        return as_void("control_gap")

    if kind == "INVALID":
        return _class("INVALID", None, [reason], [])

    skew_limit = spec.num("common.memory_sampler.skew_fail_pct")  # fraction
    for window in rec["memory"]["phases"].values():
        if isinstance(window, dict) \
                and window["skewed_or_missed_pct"] / spec.PERCENT \
                > skew_limit:
            return _class("INVALID", None, ["sampler_skew"], [])
    if rec["id"]["engine"] == "valkey":
        pct_of_s = spec.num(
            "common.memory_sampler.skew_error_bound_pct_of_s")
        bound_limit = max(
            spec.num("common.memory_sampler.skew_error_bound_mib"),
            rec["prov"]["dataset"]["S_bytes"] * pct_of_s)
        for window in rec["memory"]["phases"].values():
            if isinstance(window, dict) \
                    and window["skew_error_bound_bytes"] > bound_limit:
                return _class("INVALID", None, ["skew_bound"], [])
    g15 = _invalid_g15(rec)
    if g15 is not None:
        return _class("INVALID", None, [g15], [])
    calibration = _invalid_calibration(rec, spec)
    if calibration is not None:
        return _class("INVALID", None, [calibration], [])

    return _class("VALID", None,
                  ["valid_by_bound"] if by_bound else [], [])


def validate_class(record_class):
    if not isinstance(record_class, dict):
        return False, [], ["<root>: expected an object"]
    missing, invalid = [], []
    _check(record_class, CLASS_SCHEMA, "", missing, invalid)
    return not (missing or invalid), missing, invalid


def validate_stored_rep(rec, spec, mechanics, run_ctx):
    """Validity layer 1 for a stored record: assembled fields plus the
    produced ``class``.  Returns (ok, missing, invalid).

    The stored class is re-derived with ``classify_rep``; a stored class that
    differs from it is ``ERROR stored_verdict_mismatch`` (§R0.5)."""
    if not isinstance(rec, dict):
        return False, [], ["<root>: expected an object"]
    ok, missing, invalid = validate_rep(rec, spec, mechanics, run_ctx)
    class_missing, class_invalid = [], []
    if "class" not in rec or rec["class"] is None:
        class_missing.append("class")
    else:
        _check(rec["class"], CLASS_SCHEMA, "class",
               class_missing, class_invalid)
        if not class_missing and not class_invalid:
            derived = classify_rep(rec, spec, mechanics, run_ctx)
            if rec["class"] != derived:
                invalid.append("class: stored_verdict_mismatch")
    missing = missing + class_missing
    invalid = invalid + class_invalid
    return not (missing or invalid), missing, invalid


def validate_vref(rec, reps=None):
    """Check the §1.5 Valkey reference record.  Returns (ok, missing, invalid)."""
    missing, invalid = [], []
    _check(rec, VREF_SCHEMA_DOC, "", missing, invalid)
    if missing or invalid:
        return False, missing, invalid
    if rec["schema"] != VREF_SCHEMA:
        invalid.append("schema: not adr10.vref/v1")
    if rec["state"] == "FORMED":
        if reps is not None and len(rec["rep_ids"]) != reps:
            invalid.append("rep_ids: a formed reference needs exactly reps")
        for key in ("fork_ms_median", "max_ms_median", "pair_peak_bytes"):
            if rec[key] is None:
                invalid.append(f"{key}: a formed reference needs a value")
    return not (missing or invalid), missing, invalid
