#!/usr/bin/env python3
"""ADR-0010 (c) step 4e-2a r1: the one module of rig mechanics.

These are the mechanics the YAML does not define (design §1.9).  They are not
thresholds: no gate verdict reads them.  The module sha256 is stamped into
every record and pinned by the summary.

Two entries the design first listed here have moved into gate-spec v7
(`common.save_poll_ms`, `common.loadgen_warmup_s`), and the drain cap was
always the YAML's (`cells.L3.drain_s_per_gb`).  They are read through the spec
so there is exactly one source of truth.
"""
import hashlib
from pathlib import Path

heartbeat_s = 5
engine_ready_timeout_s = 600
loadgen_max_duration_s = 3600


def save_poll_ms(spec):
    return spec.num("common.save_poll_ms")


def r1_warmup_s(spec):
    return spec.num("common.loadgen_warmup_s")


def drain_timeout_s_per_gib(spec):
    return spec.raw("cells.L3.drain_s_per_gb")


def sha256():
    return hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


MECHANICS = {
    "heartbeat_s": heartbeat_s,
    "engine_ready_timeout_s": engine_ready_timeout_s,
    "loadgen_max_duration_s": loadgen_max_duration_s,
    "save_poll_ms": "common.save_poll_ms",
    "r1_warmup_s": "common.loadgen_warmup_s",
    "drain_timeout_s_per_gib": "cells.L3.drain_s_per_gb",
}
