#!/usr/bin/env python3
"""ADR-0010 (c) step 4e-2a r4: the pure gate evaluators.

Every evaluator is a pure function of validated rep records, the Valkey
reference, calibration records and the spec.  It never reads a file and never
uses a fallback: a missing evidence field makes its clause ERROR, and every
threshold is read by key path from `adr10_spec`'s canonical contract.

Clause outcomes are the design's set: True, False, "ERROR" and
"NOT_IMPLEMENTED".  Gate verdicts are PASS, FAIL, ERROR, NOT_IMPLEMENTED and
RETEST_TRIGGERED (G1 only), with the design's precedence.

A NOT_IMPLEMENTED verdict is a cell-level INCOMPLETE (R0.1); `cell_outcome`
performs that mapping for the state machine.  G4's NOT_IMPLEMENTED clauses are
therefore never PASS.
"""
import math
import re
import statistics
from collections import namedtuple

CellKey = namedtuple("CellKey", "row gate build os config_key load")

BUILDS = {"default": "ferrokv-default", "thread": "ferrokv-thread"}
FERRO = ("ferrokv-default", "ferrokv-thread")
L_LOADS = ("L10", "L25", "L50", "L100")
TIMED_PURPOSES = ("gate", "retest", "pilot", "negproof_control",
                  "negproof_mutant", "smoke", "writer_bound_tmpfs")
# The r2b field table's PURPOSES enum: TIMED_PURPOSES plus the write-free and
# calibration purposes.  Any other value is an ERROR, never a dropped rep.
KNOWN_PURPOSES = frozenset(TIMED_PURPOSES) | {"write_free", "calib_C"}
HEX40 = re.compile(r"[0-9a-f]{40}")
_BITS_PER_BYTE = len("12345678")
_MIB = 1024 * 1024

ERROR = "ERROR"
NI = "NOT_IMPLEMENTED"


class _Missing(Exception):
    def __init__(self, path):
        super().__init__(path)
        self.path = path


def _get(obj, path):
    current = obj
    for part in path.split("."):
        if not isinstance(current, dict) or part not in current \
                or current[part] is None:
            raise _Missing(path)
        current = current[part]
    return current


def _cell(cell, name):
    if isinstance(cell, dict):
        return cell[name]
    return getattr(cell, name)


def _phase(rec, name):
    for phase in rec.get("phases", []):
        if phase.get("name") == name:
            return phase
    raise _Missing(f"phases[name={name}]")


def _engine(rec):
    return rec["id"]["engine"]


def _purpose(rec):
    return rec["id"].get("purpose")


def _build_reps(reps, cell):
    engine = BUILDS[_cell(cell, "build")]
    return [rep for rep in reps if _engine(rep) == engine]


def _filter_reps(reps, engines=None, timed=None):
    """The one rep filter every evaluator must use.

    Returns `(selected, unknown)`.  `unknown` is the sorted set of purposes
    that are not in `KNOWN_PURPOSES`; callers turn any such value into an
    ERROR.  A rep is never silently dropped: an unrecognised purpose is
    surfaced even when its engine would not have been selected anyway.
    `timed=True/False` restricts the known purposes to timed/non-timed reps.
    """
    if engines is None:
        allowed = None
    elif isinstance(engines, str):
        allowed = {engines}
    else:
        allowed = set(engines)
    selected = []
    unknown = []
    for rep in reps:
        purpose = _purpose(rep)
        if purpose not in KNOWN_PURPOSES:
            unknown.append(purpose)
            continue
        if allowed is not None and _engine(rep) not in allowed:
            continue
        if timed is not None and (purpose in TIMED_PURPOSES) != timed:
            continue
        selected.append(rep)
    return selected, sorted(set(unknown))


def _purpose_clause(gate, unknown):
    values = sorted(set(unknown))
    clause = _clause(
        f"{gate}.purpose", [], "every rep has a known purpose", values,
        sorted(KNOWN_PURPOSES), ERROR)
    return clause, [f"unknown_purpose:{value}" for value in values]


def _valkey_reps(reps):
    return _filter_reps(reps, engines="valkey", timed=True)


class _NoClauseScope:
    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        return False


def _clause_scope(spec, name):
    """Open the recorder's per-clause scope, or a no-op for a plain Spec."""
    factory = getattr(spec, "clause", None)
    return factory(name) if factory is not None else _NoClauseScope()


def _clause(name, key_paths, expr, lhs, rhs, passed):
    return {"name": name, "key_paths": list(key_paths), "expr": expr,
            "lhs": lhs, "rhs": rhs, "pass": passed}


def _result(clauses, retest_triggered=False, reasons=()):
    outcomes = [clause["pass"] for clause in clauses]
    if ERROR in outcomes:
        verdict = ERROR
    elif False in outcomes:
        verdict = "FAIL"
    elif NI in outcomes:
        verdict = NI
    elif retest_triggered:
        verdict = "RETEST_TRIGGERED"
    else:
        verdict = "PASS"
    found = list(reasons)
    for clause in clauses:
        if clause["pass"] == ERROR:
            found.append(f"error:{clause['name']}")
        elif clause["pass"] == NI:
            found.append(f"not_implemented:{clause['name']}")
    return {"verdict": verdict, "clauses": clauses,
            "retest_triggered": bool(retest_triggered), "reasons": found}


def cell_outcome(result):
    """The state-machine outcome for a GateResult (NOT_IMPLEMENTED -> INCOMPLETE)."""
    return "INCOMPLETE" if result["verdict"] == NI else result["verdict"]


def _ms(spec, path):
    """A mid-key `_ms` threshold, read raw in its stated millisecond unit."""
    return spec.raw(path)


def _us(spec, path):
    """A `_us` spec key in the record's microsecond unit."""
    return spec.num(path) / spec.SECONDS_PER_MICRO


def _pct(spec, path):
    """A `_pct` spec key in the record's 0-100 percentage unit."""
    return spec.num(path) * spec.PERCENT


def _ref_gate(reps, spec, gate, state=None):
    """Build the Valkey reference record for a gate's group attempt."""
    ref = {"gate": gate, "rep_ids": [], "fork_ms_median": None,
           "fork_ms_min": None, "max_ms_median": None,
           "over_thr_count_median": None, "pair_peak_bytes": None,
           "sampling_miss_bound_bytes": None, "g3_ratios": None,
           "digest_write_free": None, "voids": [], "invalids": [],
           "state": state or "FORMED", "reasons": []}
    if state is not None and state != "FORMED":
        return ref
    try:
        planned = spec.raw(f"cells.{gate}.reps")
    except Exception:
        planned = None
    valkey, unknown = _valkey_reps(reps)
    if unknown:
        ref["state"] = ERROR
        ref["reasons"].extend(f"unknown_purpose:{value}" for value in unknown)
        return ref
    if planned is not None and len(valkey) != planned:
        ref["state"] = "INCOMPLETE"
        ref["reasons"].append(f"rep_count:{len(valkey)}")
        return ref
    if not valkey:
        ref["state"] = "INCOMPLETE"
        ref["reasons"].append("no_valkey_reps")
        return ref
    forks = []
    maxima = []
    over = []
    pairs = []
    bounds = []
    ratio_t = []
    ratio_p = []
    for rep in valkey:
        ref["rep_ids"].append(rep["id"]["rep_id"])
        try:
            forks.append(_get(_phase(rep, "A"), "fork_usec"))
        except _Missing:
            ref["state"] = ERROR
            ref["reasons"].append(f"missing:phases[name=A].fork_usec")
            return ref
        try:
            maxima.append(_get(_phase(rep, "A"), "segments.save.max_ms"))
        except _Missing:
            pass
        try:
            over.append(_get(_phase(rep, "A"),
                             "segments.save.over_threshold_count"))
        except _Missing:
            pass
        try:
            pairs.append(_get(rep["memory"]["phases"]["A"],
                              "pair_peak_bytes"))
        except (KeyError, TypeError):
            pass
        try:
            bounds.append(_get(rep["memory"]["phases"]["A"],
                               "valkey_sampling_miss_bound_bytes"))
        except (KeyError, TypeError):
            pass
        try:
            a = _get(_phase(rep, "A"), "segments")
            b = _get(_phase(rep, "B"), "segments")
            ratio_t.append(b["save"]["throughput_ops_s"]
                           / b["nosave"]["throughput_ops_s"])
            ratio_p.append(a["save"]["p99_ms"] / a["nosave"]["p99_ms"])
        except (KeyError, _Missing, ZeroDivisionError):
            pass
    if any(value <= 0 for value in forks):
        ref["state"] = ERROR
        ref["reasons"].append("valkey_fork_not_positive")
        return ref
    ref["fork_ms_median"] = statistics.median(
        [value / 1000 for value in forks])
    ref["fork_ms_min"] = min(forks) / 1000
    if maxima:
        ref["max_ms_median"] = statistics.median(maxima)
    if over:
        ref["over_thr_count_median"] = statistics.median(over)
    if pairs:
        ref["pair_peak_bytes"] = statistics.median(pairs)
    if bounds:
        ref["sampling_miss_bound_bytes"] = max(bounds)
    if ratio_t and ratio_p:
        ref["g3_ratios"] = {"throughput": statistics.median(ratio_t),
                            "p99": statistics.median(ratio_p)}
    for rep in reps:
        if _engine(rep) == "valkey" and _purpose(rep) == "write_free":
            try:
                ref["digest_write_free"] = _get(_phase(rep, "writefree"),
                                                "digest_pre")
            except _Missing:
                pass
    return ref


def build_vref(reps, spec, gate, state=None):
    """Public vref builder: one Valkey reference per cell group attempt."""
    return _ref_gate(reps, spec, gate, state=state)


def _bad_ref(ref):
    if ref is None:
        return ERROR
    state = ref.get("state")
    return ERROR if state in (None, "FORMED") else state


def _ref_result(gate, ref):
    state = _bad_ref(ref)
    clause = _clause(f"{gate}.reference", [],
                     "reference is FORMED", ref, "FORMED", ERROR)
    return {"verdict": state, "clauses": [clause], "retest_triggered": False,
            "reasons": [f"reference_not_formed:{state}"]}


def _g1_bar(spec, filter_ctx, ref, reps):
    clauses = []
    reasons = []
    if ref is None or ref.get("state") != "FORMED":
        # Design §3.2: G1 is ERROR when its reference is not FORMED, unlike
        # G1b and G2, which propagate the reference state (RIG_BLOCKED or
        # INCOMPLETE) through `_ref_result` per §1.5.
        state = _bad_ref(ref)
        clauses.append(_clause("G1.reference", [],
                               "reference is FORMED", ref,
                               "FORMED", ERROR))
        reasons.append(f"reference_not_formed:{state}")
        return clauses, reasons, False
    ref_ms = ref["fork_ms_median"]
    with _clause_scope(spec, "G1.rep_count"):
        planned = spec.raw("cells.G1.reps")
    engine = BUILDS[_cell(filter_ctx, "build")]
    rtts = []
    for rep in reps:
        if _engine(rep) != engine:
            continue
        try:
            rtts.append(_get(_phase(rep, "A"), "bgsave.rtt_ms"))
        except _Missing:
            reasons.append("missing:phases[name=A].bgsave.rtt_ms")
    if len(rtts) != planned:
        clauses.append(_clause(
            "G1.rep_count", ["cells.G1.reps"], "len(ferrokv reps) == reps",
            len(rtts), planned, ERROR))
        reasons.append(f"rep_count:{len(rtts)}")
        return clauses, reasons, False
    median = statistics.median(rtts)
    with _clause_scope(spec, "G1.bar"):
        threshold = _ms(spec, "cells.G1.threshold_ms_over_fork")
        bar = median <= ref_ms + threshold
        clauses.append(_clause(
            "G1.bar", ["cells.G1.threshold_ms_over_fork"],
            "median_of_reps(client_rtt_ms) <= valkey_fork_ms + threshold",
            median, ref_ms + threshold, bar))
    trigger_threshold = _ms(
        spec, "cells.G1.retest_trigger_ms_over_valkey_median_fork")
    trigger = any(value > ref_ms + trigger_threshold for value in rtts)
    return clauses, reasons, (trigger and bar)


def eval_g1(cell, reps, ref, calib, spec):
    clauses = []
    reasons = []
    selected, unknown = _filter_reps(
        reps, engines=BUILDS[_cell(cell, "build")])
    if unknown:
        clause, why = _purpose_clause("G1", unknown)
        clauses.append(clause)
        reasons.extend(why)
    with _clause_scope(spec, "G1.assertions"):
        if spec.str("cells.G1.metric") != "median_of_reps" \
                or spec.bool("cells.G1.reps_interleaved") is not True:
            clauses.append(_clause(
                "G1.assertions",
                ["cells.G1.metric", "cells.G1.reps_interleaved"],
                "metric == median_of_reps and reps_interleaved", None, None,
                ERROR))
    bar_clauses, bar_reasons, trigger = _g1_bar(spec, cell, ref, selected)
    clauses.extend(bar_clauses)
    reasons.extend(bar_reasons)
    return _result(clauses, retest_triggered=trigger, reasons=reasons)


def eval_g1b(cell, reps, ref, calib, spec):
    if ref is None or ref.get("state") != "FORMED":
        return _ref_result("G1b", ref)
    clauses = []
    reasons = []
    engine = BUILDS[_cell(cell, "build")]
    ferro, unknown = _filter_reps(reps, engines=engine)
    if unknown:
        clause, why = _purpose_clause("G1b", unknown)
        clauses.append(clause)
        reasons.extend(why)
    with _clause_scope(spec, "G1b.rep_count"):
        planned = spec.raw("cells.G1b.reps")
    with _clause_scope(spec, "G1b.attached"):
        keys = spec.raw("common.dataset_layouts.16k65k.keys")
    if len(ferro) != planned:
        clauses.append(_clause(
            "G1b.rep_count", ["cells.G1b.reps"],
            "len(ferrokv reps) == reps", len(ferro), planned, ERROR))
        reasons.append(f"rep_count:{len(ferro)}")
    attached_ok = True
    attached_error = False
    rtts = []
    rtt_error = False
    for rep in ferro:
        try:
            attached = _get(_phase(rep, "A"),
                            "info_post.fields.snapshot_last_clones_attached")
            attached_ok = attached_ok and attached == keys
        except _Missing as exc:
            reasons.append(f"missing:{exc.path}")
            attached_error = True
        try:
            rtts.append(_get(_phase(rep, "A"), "bgsave.rtt_ms"))
        except _Missing as exc:
            reasons.append(f"missing:{exc.path}")
            rtt_error = True
    clauses.append(_clause(
        "G1b.attached", ["common.dataset_layouts.16k65k.keys"],
        "snapshot_last_clones_attached == keys in every rep", attached_ok,
        True, ERROR if attached_error else attached_ok))
    ref_ms = ref["fork_ms_median"]
    with _clause_scope(spec, "G1b.rtt"):
        threshold = _ms(spec, "cells.G1.threshold_ms_over_fork")
        if rtt_error or not rtts:
            clauses.append(_clause(
                "G1b.rtt", ["cells.G1.threshold_ms_over_fork"],
                "median_of_reps(client_rtt_ms) <= valkey_fork_ms + threshold",
                None, None, ERROR))
        else:
            median = statistics.median(rtts)
            passed = median <= ref_ms + threshold
            clauses.append(_clause(
                "G1b.rtt", ["cells.G1.threshold_ms_over_fork"],
                "median_of_reps(client_rtt_ms) <= valkey_fork_ms + threshold",
                median, ref_ms + threshold, passed))
    return _result(clauses, reasons=reasons)


def _l1_exemption(spec, cell):
    """The pre-registered L1 exemption for this cell, if any.

    v8.4's `l1_exempt_cells` is empty.  An entry is a mapping carrying the
    designed capture (`k_cmd`, `N_design` and `Sigma_design_mb`, with `R_cell`
    optional); a bare config string is not an exemption and is ignored.
    """
    config = _cell(cell, "config_key")
    for entry in spec.resolve("cells.G2.l1_exempt_cells") or []:
        if isinstance(entry, dict) and (
                entry.get("config_key") == config
                or entry.get("cell") == config):
            return entry
    return None


def _l1_designed_exceeds(exempt, calib, spec, reasons):
    """The designed-cost inequality from `cells.G2.l1_scope_rule`.

    t_c_ms*k_cmd*(1+R_cell) + t_e_ms*N_design + t_b_ms_per_mb*Sigma_design_mb
        > valkey_fork_min_ms + fork_slack_ms
    with the R8 rates and the run's Valkey fork_min from `calib`; designed
    values, never per-rep maxima.
    """
    try:
        n_design = exempt["N_design"]
        sigma_design = exempt["Sigma_design_mb"]
        k_cmd = exempt["k_cmd"]
        r_cell = exempt.get("R_cell", 0)
        t_c = calib["t_c_ms"]
        t_e = calib["t_e_ms"]
        t_b = calib["t_b_ms_per_mb"]
        fork_min = calib["valkey_fork_min_ms"]
        designed = (t_c * k_cmd * (1 + r_cell) + t_e * n_design
                    + t_b * sigma_design)
        slack = spec.raw("variables.fork_slack_ms.value")
        return designed > fork_min + slack
    except (KeyError, TypeError):
        reasons.append("missing:l1_design")
        return False


def _l1_counters_confirm(exempt, ferro, reasons):
    """Every rep must show the designed capture counters (l1_scope_rule)."""
    n_design = exempt.get("N_design")
    sigma_design = exempt.get("Sigma_design_mb")
    if n_design is None or sigma_design is None:
        reasons.append("missing:l1_design")
        return False
    for rep in ferro:
        try:
            entries = _get(_phase(rep, "A"),
                           "info_post.fields.snapshot_l1_capture_max_entries")
            capture = _get(_phase(rep, "A"),
                           "info_post.fields.snapshot_l1_capture_max_bytes")
        except _Missing as exc:
            reasons.append(f"missing:{exc.path}")
            return False
        if entries < n_design or capture < sigma_design * _MIB:
            return False
    return True


def eval_g2(cell, reps, ref, calib, spec):
    if ref is None or ref.get("state") != "FORMED":
        return _ref_result("G2", ref)
    clauses = []
    reasons = []
    ferro, unknown = _filter_reps(
        reps, engines=BUILDS[_cell(cell, "build")], timed=True)
    if unknown:
        clause, why = _purpose_clause("G2", unknown)
        clauses.append(clause)
        reasons.extend(why)
    with _clause_scope(spec, "G2.rep_count"):
        planned = spec.raw("cells.G2.reps")
    if len(ferro) != planned:
        clauses.append(_clause(
            "G2.rep_count", ["cells.G2.reps"],
            "len(ferrokv reps) == reps", len(ferro), planned, ERROR))
        reasons.append(f"rep_count:{len(ferro)}")
    with _clause_scope(spec, "G2.l1_scope"):
        exempt = _l1_exemption(spec, cell)
        if exempt is not None \
                and _l1_designed_exceeds(exempt, calib, spec, reasons) \
                and _l1_counters_confirm(exempt, ferro, reasons):
            clauses.append(_clause(
                "G2.l1_scope",
                ["cells.G2.l1_exempt_cells", "variables.fork_slack_ms.value"],
                "exempt cell: designed cost > fork_min + slack and every rep "
                "confirms the designed capture", True, True, NI))
            return _result(clauses, reasons=reasons)
    with _clause_scope(spec, "G2.max"):
        threshold = _ms(spec, "cells.G2.threshold_ms_over_valkey")
    with _clause_scope(spec, "G2.first_write"):
        fw_threshold = _ms(
            spec, "cells.G2.first_write_threshold_ms_over_fork")
    max_ok = True
    fw_ok = True
    max_error = ref["max_ms_median"] is None
    fw_error = False
    max_lhs = None
    fw_lhs = None
    for rep in ferro:
        try:
            value = _get(_phase(rep, "A"), "segments.save.max_ms")
            max_lhs = value if max_lhs is None else max(max_lhs, value)
            max_ok = max_ok and value <= ref["max_ms_median"] + threshold
        except _Missing as exc:
            reasons.append(f"missing:{exc.path}")
            max_error = True
        try:
            value = _get(_phase(rep, "A"), "first_write.first_write_ms")
            fw_lhs = value if fw_lhs is None else max(fw_lhs, value)
            fw_ok = fw_ok and value <= ref["fork_ms_median"] + fw_threshold
        except _Missing as exc:
            reasons.append(f"missing:{exc.path}")
            fw_error = True
    clauses.append(_clause(
        "G2.max", ["cells.G2.threshold_ms_over_valkey"],
        "every_rep_max_ms <= valkey_max_ms + threshold", max_lhs,
        None if ref["max_ms_median"] is None else ref["max_ms_median"] + threshold,
        ERROR if max_error else max_ok))
    clauses.append(_clause(
        "G2.first_write", ["cells.G2.first_write_threshold_ms_over_fork"],
        "ferrovk_first_write_ms <= valkey_fork_ms + threshold", fw_lhs,
        ref["fork_ms_median"] + fw_threshold,
        ERROR if fw_error else fw_ok))
    return _result(clauses, reasons=reasons)


def eval_g3(cell, reps, ref, calib, spec):
    clauses = []
    reasons = []
    ferro, unknown = _filter_reps(
        reps, engines=BUILDS[_cell(cell, "build")])
    if unknown:
        clause, why = _purpose_clause("G3", unknown)
        clauses.append(clause)
        reasons.extend(why)
    with _clause_scope(spec, "G3.rep_count"):
        planned = spec.raw("cells.G3.reps")
    if len(ferro) != planned:
        clauses.append(_clause(
            "G3.rep_count", ["cells.G3.reps"],
            "len(ferrokv reps) == reps", len(ferro), planned, ERROR))
        reasons.append(f"rep_count:{len(ferro)}")
    with _clause_scope(spec, "G3.throughput"):
        ratio_min = spec.num("cells.G3.throughput_ratio_min")
    with _clause_scope(spec, "G3.p99"):
        p99_max = spec.num("cells.G3.p99_ratio_max")
    with _clause_scope(spec, "G3.phase_config"):
        clients = spec.raw("cells.G3.closed_loop.clients")
        pipeline = spec.raw("cells.G3.closed_loop.pipeline")
        read_pct = spec.raw("cells.G3.closed_loop.read_pct")
        write_pct = spec.raw("cells.G3.closed_loop.write_pct")
        capacity = spec.num("cells.G3.open_loop_capacity_pct")
    tp_ok = True
    tp_error = False
    tput_lhs = None
    tput_rhs = None
    p99_ok = True
    p99_error = False
    p99_lhs = None
    p99_rhs = None
    config_ok = True
    config_error = False
    for rep in ferro:
        try:
            a = _phase(rep, "A")
            b = _phase(rep, "B")
            tput_save = _get(a, "segments.save.throughput_ops_s")
            tput_nosave = _get(a, "segments.nosave.throughput_ops_s")
            bound = ratio_min * tput_nosave
            tput_lhs = tput_save if tput_lhs is None else min(tput_lhs,
                                                              tput_save)
            tput_rhs = bound if tput_rhs is None else max(tput_rhs, bound)
            tp_ok = tp_ok and tput_save >= bound
            p99_save = _get(b, "segments.save.p99_ms")
            p99_nosave = _get(b, "segments.nosave.p99_ms")
            bound = p99_max * p99_nosave
            p99_lhs = p99_save if p99_lhs is None else max(p99_lhs, p99_save)
            p99_rhs = bound if p99_rhs is None else max(p99_rhs, bound)
            p99_ok = p99_ok and p99_save <= bound
            lg = _get(a, "loadgen")
            if (lg.get("clients") != clients
                    or lg.get("pipeline") != pipeline
                    or lg.get("read_pct") != read_pct
                    or lg.get("write_pct") != write_pct):
                config_ok = False
            expected_b = capacity * tput_nosave
            if not math.isclose(_get(b, "loadgen.rate"), expected_b):
                config_ok = False
        except _Missing as exc:
            reasons.append(f"missing:{exc.path}")
            tp_error = True
            p99_error = True
            config_error = True
    clauses.append(_clause(
        "G3.throughput", ["cells.G3.throughput_ratio_min"],
        "save.throughput >= ratio_min * nosave.throughput", tput_lhs,
        tput_rhs, ERROR if tp_error else tp_ok))
    clauses.append(_clause(
        "G3.p99", ["cells.G3.p99_ratio_max"],
        "save.p99 <= ratio_max * nosave.p99", p99_lhs, p99_rhs,
        ERROR if p99_error else p99_ok))
    clauses.append(_clause(
        "G3.phase_config",
        ["cells.G3.closed_loop.clients", "cells.G3.closed_loop.pipeline",
         "cells.G3.closed_loop.read_pct", "cells.G3.closed_loop.write_pct",
         "cells.G3.open_loop_capacity_pct"],
        "A loadgen == closed_loop and B rate == capacity * A.nosave throughput",
        config_ok, True,
        ERROR if config_error or not config_ok else True))
    return _result(clauses, reasons=reasons)


def _l2_bytes(fields, spec):
    fixed = spec.num("cells.G4.l2_fixed_mib")
    per_clone = spec.num("cells.G4.l2_per_touched_clone_kib")
    bits = spec.raw("cells.G4.l2_bits_per_bucket")
    buckets = _get(fields, "snapshot_last_attached_buckets")
    touched = _get(fields, "snapshot_clones_touched")
    return (fixed + touched * per_clone
            + math.ceil(buckets * bits / _BITS_PER_BYTE))


_L2_PATHS = ("cells.G4.l2_fixed_mib", "cells.G4.l2_per_touched_clone_kib",
             "cells.G4.l2_bits_per_bucket")


def _g4_pass(error, ni, ok):
    if error:
        return ERROR
    if ni:
        return NI
    return ok


def eval_g4(cell, reps, ref, calib, spec):
    clauses = []
    reasons = []
    ferro, unknown = _filter_reps(
        reps, engines=BUILDS[_cell(cell, "build")], timed=True)
    if unknown:
        clause, why = _purpose_clause("G4", unknown)
        clauses.append(clause)
        reasons.extend(why)
    with _clause_scope(spec, "G4.rep_count"):
        planned = spec.raw("cells.G4.reps")
    if len(ferro) != planned:
        clauses.append(_clause(
            "G4.rep_count", ["cells.G4.reps"],
            "len(ferrokv reps) == reps", len(ferro), planned, ERROR))
        reasons.append(f"rep_count:{len(ferro)}")
    required = ("snapshot_clone_bytes_peak", "snapshot_clone_pin_bytes_peak",
                "snapshot_retired_peak_bytes", "db_large_index_bytes")
    with _clause_scope(spec, "G4.required_counters"):
        inputs = list(spec.resolve("cells.G4.inputs_required"))
    entry_inputs = ("snapshot_last_attached_entries",
                    "snapshot_clone_entries_copied")
    drain_ok = True
    drain_error = False
    required_ok = True
    clone_ok = True
    clone_error = False
    clone_ni = False
    rss_ok = True
    rss_error = False
    rss_ni = False
    entries_ok = True
    entries_error = False
    entries_ni = False
    via_slack = False
    clone_lhs = None
    clone_rhs = None
    rss_lhs = None
    rss_rhs = None
    for rep in ferro:
        try:
            phase = _phase(rep, "A")
            fields = _get(phase, "info_post.fields")
        except _Missing as exc:
            reasons.append(f"missing:{exc.path}")
            required_ok = False
            clone_error = rss_error = entries_error = True
            continue
        required_missing = False
        for name in required:
            try:
                _get(fields, name)
            except _Missing as exc:
                reasons.append(f"missing:{exc.path}")
                required_ok = False
                required_missing = True
        if required_missing:
            clone_error = rss_error = True
            continue
        with _clause_scope(spec, "G4.drain"):
            try:
                drain_reason = _get(phase, "drain_end_reason")
                drain_ok = drain_ok and drain_reason == "drained"
            except _Missing as exc:
                reasons.append(f"missing:{exc.path}")
                drain_error = True
        missing = [name for name in inputs if name not in fields]
        non_entry_missing = [name for name in missing
                             if name not in entry_inputs]
        entry_missing = [name for name in missing if name in entry_inputs]
        for name in missing:
            reasons.append(f"missing:info_post.fields.{name}")
        if non_entry_missing:
            clone_error = rss_error = True
        if entry_missing:
            clone_ni = rss_ni = entries_ni = True
        requested = not non_entry_missing
        with _clause_scope(spec, "G4.clone_bytes"):
            l2 = None
            try:
                l2 = _l2_bytes(fields, spec)
            except _Missing as exc:
                if requested:
                    reasons.append(f"missing:{exc.path}")
                clone_error = rss_error = True
                l2 = None
            ratio = spec.num("cells.G4.no_adopt_clone_bytes_ratio")
            if requested and l2 is not None:
                try:
                    attached = _get(fields, "snapshot_last_attached_bytes")
                    clone_peak = _get(fields, "snapshot_clone_bytes_peak")
                    bound = ratio * attached + l2
                    clone_lhs = clone_peak if clone_lhs is None \
                        else max(clone_lhs, clone_peak)
                    clone_rhs = bound if clone_rhs is None \
                        else min(clone_rhs, bound)
                    clone_ok = clone_ok and clone_peak <= bound
                except _Missing as exc:
                    reasons.append(f"missing:{exc.path}")
                    clone_error = True
        with _clause_scope(spec, "G4.rss"):
            l2_rss = None
            try:
                l2_rss = _l2_bytes(fields, spec)
            except _Missing:
                l2_rss = None
            slack_mb = spec.num("cells.G4.slack_mb")
            slack_pct = spec.num("cells.G4.slack_pct")
            if requested and l2_rss is not None:
                try:
                    clone_peak = _get(fields, "snapshot_clone_bytes_peak")
                    retired = _get(fields, "snapshot_retired_peak_bytes")
                    db_index = _get(fields, "db_large_index_bytes")
                    memory = _get(rep, "memory.phases.A")
                    rss_delta = (_get(memory, "rss_peak_bytes")
                                 - _get(memory, "rss_baseline_bytes"))
                    drift = _get(memory, "nosave_drift_bytes")
                    slack = max(
                        slack_mb,
                        slack_pct * _get(rep, "prov.dataset.S_bytes")) + drift
                    base = clone_peak + retired + db_index + l2_rss
                    rss_bound = base + slack
                    rss_lhs = rss_delta if rss_lhs is None \
                        else max(rss_lhs, rss_delta)
                    rss_rhs = rss_bound if rss_rhs is None \
                        else min(rss_rhs, rss_bound)
                    passed = rss_delta <= rss_bound
                    rss_ok = rss_ok and passed
                    if base < rss_delta <= rss_bound:
                        via_slack = True
                except _Missing as exc:
                    reasons.append(f"missing:{exc.path}")
                    rss_error = True
        if not entry_missing:
            with _clause_scope(spec, "G4.entries_copied"):
                try:
                    copied = _get(fields, "snapshot_clone_entries_copied")
                    attached_entries = _get(fields,
                                            "snapshot_last_attached_entries")
                    if _purpose(rep) == "write_free":
                        total = (_get(rep, "prov.dataset.N")
                                 * _get(rep, "prov.dataset.K"))
                        entries_ok = entries_ok and copied == attached_entries \
                            and attached_entries == total
                    else:
                        entries_ok = entries_ok and copied <= attached_entries
                except _Missing as exc:
                    reasons.append(f"missing:{exc.path}")
                    entries_error = True
    clauses.append(_clause(
        "G4.required_counters", ["cells.G4.inputs_required"],
        "the four §1.3 counters are present", required_ok, True,
        True if required_ok else ERROR))
    clauses.append(_clause(
        "G4.drain", [],
        "drain_end_reason == drained", drain_ok, "drained",
        ERROR if drain_error else drain_ok))
    clauses.append(_clause(
        "G4.clone_bytes",
        ["cells.G4.no_adopt_clone_bytes_ratio", *_L2_PATHS],
        "clone_bytes_peak <= ratio * attached_value_bytes + L2", clone_lhs,
        clone_rhs, _g4_pass(clone_error, clone_ni, clone_ok)))
    clauses.append(_clause(
        "G4.rss",
        ["cells.G4.slack_mb", "cells.G4.slack_pct", *_L2_PATHS],
        "rss_delta_peak <= clone + retired + db_index + L2 + slack (flag "
        f"via slack: {via_slack})", rss_lhs, rss_rhs,
        _g4_pass(rss_error, rss_ni, rss_ok)))
    clauses.append(_clause(
        "G4.entries_copied", [],
        "entries_copied <= attached_entries (write-free: == and == N*K)",
        entries_ok, True,
        _g4_pass(entries_error, entries_ni, entries_ok)))
    return _result(clauses, reasons=reasons)


def _g10_us(spec, path):
    return _us(spec, path)


def _g10_rep_clauses(rep, spec, load=None, row=None):
    """Evaluate the G10 clauses on one FerroKV rep (all of its save phases)."""
    clauses = []
    reasons = []
    voided = set(rep.get("class", {}).get("voided_clauses", []))
    worked = False
    for phase in rep.get("phases", []):
        fields = (phase.get("info_post") or {}).get("fields") or {}
        if fields.get("snapshot_clone_done_us", 0) > 0 \
                or fields.get("snapshot_pump_calls", 0) > 0:
            worked = True
    if not worked:
        clauses.append(_clause(
            "G10.save_work", [],
            "the rep ran a save that copied", 0, 1, ERROR))
        reasons.append("no_save_work")
        return clauses, reasons
    for phase in rep.get("phases", []):
        try:
            fields = _get(phase, "info_post.fields")
            step = _get(fields, "snapshot_copy_step_max_us")
            pump = _get(fields, "snapshot_pump_call_max_us")
        except _Missing as exc:
            reasons.append(f"missing:{exc.path}")
            with _clause_scope(spec, "G10.pump_call"):
                ceiling = _g10_us(spec, "cells.G10.ceiling_us")
                clauses.append(_clause(
                    "G10.pump_call", ["cells.G10.ceiling_us"],
                    "pump_call_max_us <= ceiling_us + copy_step_max_us",
                    None, None, ERROR))
            with _clause_scope(spec, "G10.step"):
                ceiling = _g10_us(spec, "cells.G10.ceiling_us")
                invariant_max = _g10_us(spec, "cells.G10.invariant_max_us")
                clauses.append(_clause(
                    "G10.step",
                    ["cells.G10.ceiling_us", "cells.G10.invariant_max_us"],
                    "ceiling_us + copy_step_max_us <= invariant_max_us",
                    None, None, ERROR))
            continue
        if "G10.step" not in voided:
            with _clause_scope(spec, "G10.step"):
                ceiling = _g10_us(spec, "cells.G10.ceiling_us")
                invariant_max = _g10_us(spec, "cells.G10.invariant_max_us")
                clauses.append(_clause(
                    "G10.step",
                    ["cells.G10.ceiling_us", "cells.G10.invariant_max_us"],
                    "ceiling_us + copy_step_max_us <= invariant_max_us",
                    ceiling + step, invariant_max,
                    ceiling + step <= invariant_max))
        else:
            reasons.append("clause_voided:G10.step")
        if "G10.pump_call" not in voided:
            with _clause_scope(spec, "G10.pump_call"):
                ceiling = _g10_us(spec, "cells.G10.ceiling_us")
                clauses.append(_clause(
                    "G10.pump_call", ["cells.G10.ceiling_us"],
                    "pump_call_max_us <= ceiling_us + copy_step_max_us", pump,
                    ceiling + step, pump <= ceiling + step))
        else:
            reasons.append("clause_voided:G10.pump_call")
        if "G10.ceiling_trigger" not in voided:
            with _clause_scope(spec, "G10.ceiling_trigger"):
                trigger_cap = _g10_us(
                    spec, "cells.G10.copy_step_ceiling_trigger_us")
                clauses.append(_clause(
                    "G10.ceiling_trigger",
                    ["cells.G10.copy_step_ceiling_trigger_us"],
                    "copy_step_max_us <= ceiling_trigger_us", step,
                    trigger_cap, step <= trigger_cap))
        else:
            reasons.append("clause_voided:G10.ceiling_trigger")
        if load in L_LOADS and row != "R4":
            with _clause_scope(spec, "G10.l10_l100_pump_call"):
                l10_cap = _g10_us(
                    spec, "cells.G10.l10_l100_pump_call_max_us")
                if pump <= l10_cap:
                    clauses.append(_clause(
                        "G10.l10_l100_pump_call",
                        ["cells.G10.l10_l100_pump_call_max_us"],
                        "pump_call_max_us <= l10_l100_pump_call_max_us",
                        pump, l10_cap, True))
                else:
                    clauses.append(_clause(
                        "G10.l10_l100_pump_call",
                        ["cells.G10.l10_l100_pump_call_max_us"],
                        "pump_call_max_us <= l10_l100_pump_call_max_us",
                        pump, l10_cap, False))
    return clauses, reasons


def eval_g10(cell, reps, ref, calib, spec):
    clauses = []
    reasons = []
    engines = BUILDS[_cell(cell, "build")] \
        if _cell(cell, "build") in BUILDS else FERRO
    requested, unknown = _filter_reps(reps, engines=engines)
    if unknown:
        clause, why = _purpose_clause("G10", unknown)
        clauses.append(clause)
        reasons.extend(why)
    if not requested:
        clauses.append(_clause(
            "G10.rep_count", [],
            "at least one FerroKV rep", 0, 1, ERROR))
        reasons.append("rep_count:0")
    for rep in requested:
        added, added_reasons = _g10_rep_clauses(
            rep, spec, _cell(cell, "load"), _cell(cell, "row"))
        clauses.extend(added)
        reasons.extend(added_reasons)
    if _cell(cell, "row") == "R4":
        clauses.append(_clause(
            "G10.wire", [],
            "R4 wire ops are measured and gated", None, None, NI))
    return _result(clauses, reasons=reasons)


def g10_invariant_all_reps(reps, spec):
    """Evaluate g10_invariant on every FerroKV rep, of any build and cell.

    v8.4 gives `formulas.g10_invariant` a run-wide scope; the per-cell
    evaluator stays scoped to one build, while the r11 summary calls this on
    every FerroKV rep it has.
    """
    clauses = []
    reasons = []
    ferro, unknown = _filter_reps(reps, engines=FERRO)
    if unknown:
        clause, why = _purpose_clause("G10", unknown)
        clauses.append(clause)
        reasons.extend(why)
    if not ferro:
        clauses.append(_clause(
            "G10.rep_count", [],
            "at least one FerroKV rep", 0, 1, ERROR))
        reasons.append("rep_count:0")
    for rep in ferro:
        added, added_reasons = _g10_rep_clauses(rep, spec)
        clauses.extend(added)
        reasons.extend(added_reasons)
    return _result(clauses, reasons=reasons)


def eval_g12(cell, reps, ref, calib, spec):
    clauses = []
    reasons = []
    build_reps, unknown = _filter_reps(
        reps, engines=BUILDS[_cell(cell, "build")])
    if unknown:
        clause, why = _purpose_clause("G12", unknown)
        clauses.append(clause)
        reasons.extend(why)
    with _clause_scope(spec, "G12.rep_count"):
        planned = spec.raw("cells.G12.reps")
    timed = [rep for rep in build_reps if _purpose(rep) in TIMED_PURPOSES]
    if len(timed) != planned:
        clauses.append(_clause(
            "G12.rep_count", ["cells.G12.reps"],
            "len(cell build timed reps) == reps", len(timed), planned, ERROR))
        reasons.append(f"rep_count:{len(timed)}")
    check_ok = True
    check_error = False
    load_ok = True
    load_error = False
    dumps = 0
    for rep in timed:
        phases = rep.get("phases", [])
        if not phases:
            reasons.append("missing:dump")
            check_error = load_error = True
        for phase in phases:
            dump = phase.get("dump")
            if not isinstance(dump, dict):
                reasons.append("missing:dump")
                check_error = load_error = True
                continue
            dumps += 1
            try:
                if _get(dump, "check_rdb.rc") != 0:
                    check_ok = False
            except _Missing as exc:
                reasons.append(f"missing:{exc.path}")
                check_error = True
            try:
                if _get(dump, "valkey_load.rc") != 0:
                    load_ok = False
                if _get(dump, "valkey_load.dbsize") \
                        != _get(dump, "expected_dbsize"):
                    load_ok = False
            except _Missing as exc:
                reasons.append(f"missing:{exc.path}")
                load_error = True
    if not dumps:
        clauses.append(_clause(
            "G12.dump_present", [],
            "at least one timed dump is present", 0, 1, ERROR))
        reasons.append("missing:dump")
    clauses.append(_clause(
        "G12.check_rdb", [],
        "valkey-check-rdb rc == 0 for every dump", check_ok, True,
        ERROR if check_error or not dumps else check_ok))
    clauses.append(_clause(
        "G12.valkey_load", [],
        "valkey_load rc == 0 and dbsize == expected_dbsize", load_ok, True,
        ERROR if load_error or not dumps else load_ok))
    with _clause_scope(spec, "G12.digest"):
        wants_wf = spec.bool("cells.G12.write_free_rep_per_R1_config")
        wf = [rep for rep in build_reps if _purpose(rep) == "write_free"]
        if not wants_wf:
            pass
        elif not wf:
            clauses.append(_clause(
                "G12.digest", ["cells.G12.write_free_rep_per_R1_config"],
                "a write-free rep per R1 config", 0, 1, ERROR))
            reasons.append("missing:write_free_rep")
        else:
            digest_ok = True
            format_ok = True
            digest_error = False
            reference = ref.get("digest_write_free") if ref else None
            if reference is None:
                clauses.append(_clause(
                    "G12.digest", ["cells.G12.write_free_rep_per_R1_config"],
                    "the reference carries digest_write_free", None, None,
                    ERROR))
                reasons.append("missing:reference_digest")
                return _result(clauses, reasons=reasons)
            if not HEX40.fullmatch(reference):
                format_ok = False
            for rep in wf:
                try:
                    pre = _get(_phase(rep, "writefree"), "digest_pre")
                    dumped = _get(_phase(rep, "writefree"), "digest_dump")
                except _Missing as exc:
                    reasons.append(f"missing:{exc.path}")
                    digest_error = True
                    continue
                if not (HEX40.fullmatch(pre) and HEX40.fullmatch(dumped)):
                    format_ok = False
                if pre != dumped or pre != reference:
                    digest_ok = False
            if digest_error:
                clauses.append(_clause(
                    "G12.digest", ["cells.G12.write_free_rep_per_R1_config"],
                    "both write-free digests are present", None, None, ERROR))
                reasons.append("missing:digest")
            elif not format_ok:
                clauses.append(_clause(
                    "G12.digest", ["cells.G12.write_free_rep_per_R1_config"],
                    "digests are non-empty 40-hex strings", None, None,
                    ERROR))
                reasons.append("bad_digest_format")
            else:
                clauses.append(_clause(
                    "G12.digest", ["cells.G12.write_free_rep_per_R1_config"],
                    "ferro.digest_pre == ferro.digest_dump == "
                    "vref.digest_write_free", digest_ok, True, digest_ok))
    return _result(clauses, reasons=reasons)
