#!/usr/bin/env python3
"""ADR-0010 (c) step 4e-2a r1: the one module of rig mechanics.

These are the mechanics the YAML does not define (design §1.9).  They are not
thresholds: no gate verdict reads them.  The module sha256 is stamped into
every record and pinned by the summary.

Two entries the design first listed here have moved into gate-spec v7
(`common.save_poll_ms`, `common.loadgen_warmup_s`), and the drain cap was
always the YAML's (`cells.L3.drain_s_per_gb`).  They are read through the spec
with the canonical `num()` accessor, so there is exactly one source of truth;
`drain_timeout_s_per_byte` returns seconds per byte, the canonical SI unit.

r9 adds the R1 timeline budgets (design §2.2).  Every wait and interval used by
`adr10_rep.py` lives here, so the r8 no-numeric-timeout source guard extends to
it without exception.
"""
import hashlib
from pathlib import Path

heartbeat_s = 5
engine_ready_timeout_s = 600
loadgen_max_duration_s = 3600
# A DEBUG DIGEST is O(dataset): a bare per-connection timeout is scale-unsafe.
# The engine module computes max(floor, per_gib * dataset GiB).
digest_timeout_s_per_gib = 600
digest_timeout_floor_s = 60
# valkey-check-rdb reads the whole dump, so its wait scales the same way.
check_rdb_timeout_s_per_gib = 600
check_rdb_timeout_floor_s = 60
# A verifying Valkey loads the whole dump, so its load wait scales too.
valkey_load_timeout_s_per_gib = 600
valkey_load_timeout_floor_s = 60
# Fixed socket budgets: one connection's connect/RTT, and the port-open window.
socket_timeout_s = 5
connect_window_s = 2
# Fixed process-stop budgets: SIGTERM -> wait -> SIGKILL floor.
engine_stop_timeout_s = 60
valkey_stop_timeout_s = 30

# r9 R1 rep timeline budgets (design §2.2).  None of these is a gate threshold.
# Poll cadence for a ready/evidence file a child writes.
proc_poll_s = 0.01
# Wait after measure_start + nosave_duration so the BGSAVE send is not early
# under scheduling jitter (C18 is `send >= measure_start + D`).
phase_margin_s = 0.05
# Let the sampler produce a pre-window tick before a write-free BGSAVE (the
# §1.2F baseline needs a tick before the window start).
sampler_settle_s = 0.5
sampler_stop_timeout_s = 30
control_stop_timeout_s = 30
loadgen_summary_timeout_s = 120
bracket_ready_timeout_s = 60
bracket_stop_timeout_s = 120
poller_join_timeout_s = 30
# A save-poller INFO read that times out is a missed poll, not a rig fault;
# only this many consecutive failures (a dead engine) abort the wait.
poller_max_consecutive_errors = 50

# FQ-10 / FQ-33: the frozen gate-CLI flags a gate record may not carry.
FORBIDDEN_GATE_FLAGS = ("--short", "--reps", "--max-configs", "--g15-loads",
                        "--dataset-keys", "--allow-host-unfit", "--interval-ms",
                        "--force", "--timer-trigger-ms")
FORBIDDEN_GATE_FLAG_PATTERNS = ("--*-size-mb", "--dev-*")


def save_poll_s(spec):
    return spec.num("common.save_poll_ms")


def r1_warmup_s(spec):
    return spec.num("common.loadgen_warmup_s")


def drain_timeout_s_per_byte(spec):
    """The drain cap in canonical seconds per byte (multiply by S_bytes)."""
    return spec.num("cells.L3.drain_s_per_gb")


def sha256():
    return hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


def _constant(value):
    def read(_spec):
        return value
    return read


# Every entry is a callable taking the spec, so the dict has one uniform value
# type.  Names carry the unit the returned value is in; `save_poll_s` is
# seconds even though the YAML key is `common.save_poll_ms`.
MECHANICS = {
    "heartbeat_s": _constant(heartbeat_s),
    "engine_ready_timeout_s": _constant(engine_ready_timeout_s),
    "loadgen_max_duration_s": _constant(loadgen_max_duration_s),
    "digest_timeout_s_per_gib": _constant(digest_timeout_s_per_gib),
    "digest_timeout_floor_s": _constant(digest_timeout_floor_s),
    "check_rdb_timeout_s_per_gib": _constant(check_rdb_timeout_s_per_gib),
    "check_rdb_timeout_floor_s": _constant(check_rdb_timeout_floor_s),
    "valkey_load_timeout_s_per_gib": _constant(valkey_load_timeout_s_per_gib),
    "valkey_load_timeout_floor_s": _constant(valkey_load_timeout_floor_s),
    "socket_timeout_s": _constant(socket_timeout_s),
    "connect_window_s": _constant(connect_window_s),
    "engine_stop_timeout_s": _constant(engine_stop_timeout_s),
    "valkey_stop_timeout_s": _constant(valkey_stop_timeout_s),
    "save_poll_s": save_poll_s,
    "r1_warmup_s": r1_warmup_s,
    "drain_timeout_s_per_byte": drain_timeout_s_per_byte,
    "proc_poll_s": _constant(proc_poll_s),
    "phase_margin_s": _constant(phase_margin_s),
    "sampler_settle_s": _constant(sampler_settle_s),
    "sampler_stop_timeout_s": _constant(sampler_stop_timeout_s),
    "control_stop_timeout_s": _constant(control_stop_timeout_s),
    "loadgen_summary_timeout_s": _constant(loadgen_summary_timeout_s),
    "bracket_ready_timeout_s": _constant(bracket_ready_timeout_s),
    "bracket_stop_timeout_s": _constant(bracket_stop_timeout_s),
    "poller_join_timeout_s": _constant(poller_join_timeout_s),
    "poller_max_consecutive_errors": _constant(
        poller_max_consecutive_errors),
}
