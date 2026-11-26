#!/usr/bin/env python3
"""ADR-0010 (c) step 4e-2a r3: the append-only cell event log and its fold.

Design §1.6.  A group's state is one append-only `events.jsonl`, one JSON
object per line, each carrying the sha256 of the previous line (`prev_sha256`,
GENESIS for the first).  `fold` is a pure function from the event list to the
derived state; the caps it applies are read from the gate-spec through
`Spec.raw`/`Spec.num`, never hard-coded.

Disk safety:
- a rep record is written `reps/<rep_id>.json.tmp` -> fsync -> rename -> fsync
  of the directory, and only then is its `rep_done` event appended;
- an event line is written, fsynced, and only then is the chain head file
  (`events.head`) replaced atomically;
- a crash between the rep write and the event append leaves an orphan rep.
  `CellStore.recover_orphans` reconciles it deterministically: a valid record
  whose cell mapping the caller supplies is adopted (a `rep_done` event is
  appended); every other orphan is reported by a `rep_quarantined` event and
  never counted.

A tampered line breaks the hash chain (or the head anchor) and the fold reports
a run-level integrity error.
"""
import hashlib
import json
import os
import time
from pathlib import Path

GENESIS = "0" * 64

ATTEMPT_START = "attempt_start"
HEARTBEAT = "heartbeat"
REP_DONE = "rep_done"
REP_QUARANTINED = "rep_quarantined"
ATTEMPT_COMPLETE = "attempt_complete"
ATTEMPT_INTERRUPTED = "attempt_interrupted"
CALIBRATION_FAIL = "calibration_fail"
RIG_BROKEN = "rig_broken"
HOST_UNFIT = "host_unfit"
RIG_BLOCKED = "rig_blocked"
RETEST_DECLARED = "retest_declared"
SUPERSEDED = "superseded"

EVENT_TYPES = frozenset({
    ATTEMPT_START, HEARTBEAT, REP_DONE, REP_QUARANTINED, ATTEMPT_COMPLETE,
    ATTEMPT_INTERRUPTED, CALIBRATION_FAIL, RIG_BROKEN, HOST_UNFIT,
    RIG_BLOCKED, RETEST_DECLARED, SUPERSEDED,
})

POWER_EVENT = "power_event"
SAME_BOOT_ABORT = "same_boot_abort"


class IntegrityError(Exception):
    """The event log is structurally or cryptographically inconsistent."""


def canonical_json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def event_digest(event):
    return hashlib.sha256(canonical_json(event)).hexdigest()


def sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


def verify_chain(events):
    """Return the head sha256; raise IntegrityError on a seq/link mismatch."""
    previous = GENESIS
    for index, event in enumerate(events):
        if not isinstance(event, dict):
            raise IntegrityError(f"event {index + 1}: not an object")
        if event.get("seq") != index + 1:
            raise IntegrityError(
                f"event {index + 1}: seq is {event.get('seq')!r}")
        if event.get("prev_sha256") != previous:
            raise IntegrityError(
                f"event {index + 1}: prev_sha256 does not link")
        previous = event_digest(event)
    return previous


def _empty_counters():
    return {"valid": {}, "invalid": {}, "voids": 0, "inconclusive": 0,
            "host_unfit": False, "calibration_failures": 0,
            "errors": [], "engine_died": [], "invalid_reasons": []}


def _reason(payload):
    if payload.get("criterion"):
        return payload["criterion"]
    reasons = payload.get("reasons") or []
    return reasons[0] if reasons else ""


def _add(mapping, key, amount=1):
    mapping[key] = mapping.get(key, 0) + amount


def _attempt_required(attempt, cell, spec):
    declared = attempt.get("required")
    if isinstance(declared, dict) and cell in declared:
        return dict(declared[cell])
    reps = attempt.get("reps") or 0
    if attempt.get("retest_id"):
        reps = reps * spec.raw("common.retest.reps_multiplier")
    return {engine: reps for engine in attempt.get("engines", [])}


def _attempt_satisfied(attempt, cell, spec):
    required = _attempt_required(attempt, cell, spec)
    if not required:
        return False
    valid = {}
    for contribution in attempt["contribs"]:
        if contribution["cell"] == cell \
                and contribution["outcome"] == "VALID":
            _add(valid, contribution["engine"])
    return all(valid.get(engine, 0) >= needed
               for engine, needed in required.items())


def fold(events, spec, orphans=None):
    """Fold `events` (already parsed) into the derived state.

    Pure: it never touches the filesystem.  `orphans` is an optional list of
    recovered rep descriptors; those marked `adopt` with a cell mapping are
    applied as `rep_done`, the rest are reported under `quarantined`.
    """
    state = {
        "integrity": [],
        "stop_run": False,
        "stop_reason": None,
        "interruption_count": 0,
        "interruption_kinds": [],
        "interruptions": [],
        "retest_declarations": [],
        "quarantined": [],
        "attempts": [],
        "cells": {},
    }
    try:
        verify_chain(events)
    except IntegrityError as exc:
        state["integrity"].append(str(exc))

    attempts = {}
    loose = []
    cells = {}

    def cell_record(key):
        return cells.setdefault(key, _empty_counters())

    def note_cells(keys):
        for key in keys:
            cell_record(key)

    for index, event in enumerate(events):
        kind = event.get("type")
        payload = event.get("payload") or {}
        if kind not in EVENT_TYPES:
            state["integrity"].append(f"event {index + 1}: unknown type {kind!r}")
            continue
        if kind == ATTEMPT_START:
            number = payload.get("attempt_no")
            if number in attempts:
                state["integrity"].append(
                    f"event {index + 1}: duplicate attempt_start {number}")
                continue
            attempt = {
                "attempt_no": number,
                "purpose": payload.get("purpose"),
                "reps": payload.get("reps"),
                "required": payload.get("required"),
                "order_swapped": bool(payload.get("order_swapped")),
                "retest_id": payload.get("retest_id"),
                "engines": list(payload.get("engines") or []),
                "cells": list(payload.get("cells") or []),
                "boot_id": event.get("boot_id"),
                "status": "open",
                "contribs": [],
                "start_index": index,
            }
            attempts[number] = attempt
            note_cells(attempt["cells"])
        elif kind == REP_DONE:
            number = payload.get("attempt_no")
            attempt = attempts.get(number)
            if attempt is None:
                open_attempts = [a for a in attempts.values()
                                 if a["status"] == "open"]
                attempt = open_attempts[-1] if open_attempts else None
            keys = list(payload.get("cells") or
                        (attempt["cells"] if attempt else []))
            engine = payload.get("engine")
            contribution = {
                "cell": None, "engine": engine,
                "outcome": payload.get("outcome"),
                "reason": _reason(payload),
                "attempt_no": attempt["attempt_no"] if attempt else None,
                "index": index,
                "rep_id": payload.get("rep_id"),
            }
            for key in keys:
                cell_record(key)
                if attempt is not None and key not in attempt["cells"]:
                    attempt["cells"].append(key)
                item = dict(contribution, cell=key)
                if attempt is not None:
                    attempt["contribs"].append(item)
                else:
                    loose.append(item)
        elif kind == REP_QUARANTINED:
            state["quarantined"].append(dict(payload))
            for key in payload.get("cells") or []:
                cell_record(key)
        elif kind == ATTEMPT_COMPLETE:
            number = payload.get("attempt_no")
            attempt = attempts.get(number)
            if attempt is None:
                state["integrity"].append(
                    f"event {index + 1}: complete for unknown attempt {number}")
                continue
            if attempt["status"] != "open":
                state["integrity"].append(
                    f"event {index + 1}: attempt {number} completed twice")
                continue
            attempt["status"] = "complete"
        elif kind == ATTEMPT_INTERRUPTED:
            number = payload.get("attempt_no")
            attempt = attempts.get(number)
            if attempt is not None:
                attempt["status"] = "interrupted"
                attempt["interrupt_kind"] = payload.get("kind")
                note_cells(attempt["cells"])
                if payload.get("kind") == POWER_EVENT:
                    for key in attempt["cells"]:
                        loose.append({
                            "cell": key, "engine": None, "outcome": "VOID",
                            "reason": POWER_EVENT, "attempt_no": None,
                            "index": index, "rep_id": None})
            state["interruption_count"] += 1
            state["interruption_kinds"].append(payload.get("kind"))
            state["interruptions"].append(dict(payload))
        elif kind == CALIBRATION_FAIL:
            key = payload.get("cell")
            cell_record(key)["calibration_failures"] += 1
        elif kind == RIG_BROKEN:
            state["stop_run"] = True
            state["stop_reason"] = payload.get("reason", RIG_BROKEN)
        elif kind == HOST_UNFIT:
            state["stop_run"] = True
            state["stop_reason"] = HOST_UNFIT
            for key in payload.get("cells") or []:
                cell_record(key)["host_unfit"] = True
        elif kind == RIG_BLOCKED:
            for key in payload.get("cells") or []:
                cell_record(key)["errors"].append(RIG_BLOCKED)
        elif kind == RETEST_DECLARED:
            state["retest_declarations"].append(dict(payload))
        elif kind == SUPERSEDED:
            key = payload.get("cell")
            cell_record(key)["superseded_by"] = payload.get("by")

    if orphans:
        for offset, orphan in enumerate(orphans):
            if orphan.get("adopt") and orphan.get("cells"):
                for key in orphan["cells"]:
                    cell_record(key)
                    loose.append({
                        "cell": key, "engine": orphan.get("engine"),
                        "outcome": orphan.get("outcome"),
                        "reason": orphan.get("criterion") or "",
                        "attempt_no": orphan.get("attempt_no"),
                        "index": len(events) + offset,
                        "rep_id": orphan.get("rep_id")})
            else:
                state["quarantined"].append(dict(orphan))
                for key in orphan.get("cells") or []:
                    cell_record(key)

    effects = list(loose)
    for attempt in attempts.values():
        if attempt["status"] != "interrupted":
            effects.extend(attempt["contribs"])
    for item in effects:
        record = cell_record(item["cell"])
        outcome = item["outcome"]
        engine = item["engine"]
        if outcome == "VALID":
            _add(record["valid"], engine)
        elif outcome == "VOID":
            record["voids"] += 1
        elif outcome == "INVALID":
            if item["reason"] == "host_unfit":
                record["host_unfit"] = True
                record["inconclusive"] += 1
            elif item["reason"] == "inconclusive":
                record["inconclusive"] += 1
            else:
                _add(record["invalid"], engine)
                record["invalid_reasons"].append(item["reason"])
        elif outcome == "ERROR":
            record["errors"].append(item["reason"] or "error")
        elif outcome == "ENGINE_DIED":
            record["engine_died"].append(engine)

    max_void = spec.raw("common.void.max_per_cell")
    max_inconclusive = spec.raw(
        "common.void.criteria.host_load_sample.inconclusive_max_per_cell")
    max_invalid = spec.raw(
        "common.memory_sampler.invalid_reps_max_per_cell")
    max_calib = spec.raw("cells.G15.load_calibration_max_per_cell")
    max_interruptions = spec.raw("common.void.interruption_max_per_run")

    if state["interruption_count"] > max_interruptions:
        state["stop_run"] = True
        state["stop_reason"] = "interruptions"

    for key in cells:
        record = cells[key]
        if record["voids"] > max_void:
            record["state"] = "RIG_BROKEN"
            state["stop_run"] = True
            state["stop_reason"] = "voids"
        elif record["calibration_failures"] > max_calib:
            record["state"] = "RIG_BROKEN"
            state["stop_run"] = True
            state["stop_reason"] = "calibration"
        elif record["host_unfit"] \
                or record["inconclusive"] > max_inconclusive:
            record["state"] = "HOST_UNFIT"
            state["stop_run"] = True
            state["stop_reason"] = HOST_UNFIT
        elif any(count > max_invalid for count in record["invalid"].values()):
            record["state"] = "RIG_BLOCKED"
        elif record["errors"]:
            record["state"] = "ERROR"
        elif record["engine_died"]:
            record["state"] = ("ERROR" if "valkey" in record["engine_died"]
                               else "FAIL")
        elif state["stop_run"]:
            record["state"] = "RIG_BROKEN"
        else:
            record["state"] = _cell_progress(key, attempts, spec, state)

    if state["integrity"]:
        for record in cells.values():
            record["state"] = "ERROR"

    for attempt in attempts.values():
        state["attempts"].append({
            "attempt_no": attempt["attempt_no"],
            "purpose": attempt["purpose"],
            "retest_id": attempt["retest_id"],
            "status": attempt["status"],
            "cells": attempt["cells"],
            "order_swapped": attempt["order_swapped"],
        })
    state["attempts"].sort(key=lambda item: item["attempt_no"] or 0)
    state["cells"] = cells
    return state


def _cell_progress(key, attempts, spec, state):
    relevant = [a for a in attempts.values() if key in a["cells"]]
    retests = [r for r in state["retest_declarations"]
               if key in (r.get("cells") or [])]
    if retests:
        latest = retests[-1]
        retest_id = latest.get("retest_id")
        done = [a for a in relevant if a["status"] == "complete"
                and a["retest_id"] == retest_id]
        if done:
            return "RETEST_COMPLETE"
        return "RETEST_RUNNING"
    non_retest = [a for a in relevant if a["status"] == "complete"
                  and not a["retest_id"]]
    if len(non_retest) > 1:
        state["integrity"].append(
            f"{key}: second complete attempt")
        first = non_retest[0]
        second = non_retest[1]
        if first["attempt_no"] != second["attempt_no"]:
            return "ERROR"
    if non_retest:
        attempt = non_retest[0]
        if _attempt_satisfied(attempt, key, spec):
            return "COMPLETE"
        state["integrity"].append(f"{key}: rep_count")
        return "ERROR"
    if any(a["status"] == "open" for a in relevant):
        return "RUNNING"
    return "PENDING"


def retest_allowed(failing_cells, spec):
    return (len(failing_cells) <= spec.raw("common.retest.max_cells")
            and spec.raw("common.retest.max_retests") >= 1)


def retest_reps(reps, spec):
    return reps * spec.raw("common.retest.reps_multiplier")


def _fsync_dir(path):
    fd = os.open(str(path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _boot_id():
    try:
        return Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    except OSError:
        return ""


class CellStore:
    """One group's on-disk event log and rep directory (design §1.6)."""

    def __init__(self, root, spec, run_id="run", group_id="group",
                 boot_id=None, pid=None, clock=None):
        self.root = Path(root)
        self.spec = spec
        self.dir = self.root / "run" / run_id / "groups" / group_id
        self.reps_dir = self.dir / "reps"
        self.events_path = self.dir / "events.jsonl"
        self.head_path = self.dir / "events.head"
        self.dir.mkdir(parents=True, exist_ok=True)
        self.reps_dir.mkdir(parents=True, exist_ok=True)
        self.boot_id = _boot_id() if boot_id is None else boot_id
        self.pid = os.getpid() if pid is None else pid
        self.clock = time.monotonic_ns if clock is None else clock

    def _raw_events(self):
        if not self.events_path.exists():
            return []
        events = []
        for index, line in enumerate(self.events_path.read_bytes().splitlines()):
            if not line.strip():
                raise IntegrityError(f"event {index + 1}: blank line")
            try:
                events.append(json.loads(line))
            except ValueError as exc:
                raise IntegrityError(
                    f"event {index + 1}: invalid JSON: {exc}") from exc
        return events

    def _write_head(self, seq, sha256):
        target = self.head_path
        temp = target.with_name(
            f".{target.name}.{os.getpid()}.{time.time_ns()}.tmp")
        payload = canonical_json({"seq": seq, "sha256": sha256}) + b"\n"
        with open(temp, "wb") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp, target)
        _fsync_dir(self.dir)

    def _read_head(self):
        if not self.head_path.exists():
            return None
        try:
            document = json.loads(self.head_path.read_bytes())
        except ValueError as exc:
            raise IntegrityError(f"events.head: invalid JSON: {exc}") from exc
        if not isinstance(document, dict) \
                or "seq" not in document or "sha256" not in document:
            raise IntegrityError("events.head: missing seq/sha256")
        return document["seq"], document["sha256"]

    def load_events(self):
        events = self._raw_events()
        head = verify_chain(events)
        anchor = self._read_head()
        if anchor is not None:
            seq, sha256 = anchor
            if not isinstance(seq, int) or seq < 1 or seq > len(events):
                raise IntegrityError(
                    f"events.head: seq {seq!r} is outside the log")
            if event_digest(events[seq - 1]) != sha256:
                raise IntegrityError(
                    f"event {seq}: sha256 does not match events.head")
            if seq < len(events):
                self._write_head(len(events), head)
        elif events:
            self._write_head(len(events), head)
        return events

    def append(self, kind, payload):
        if kind not in EVENT_TYPES:
            raise ValueError(f"unknown event type {kind!r}")
        events = self.load_events()
        previous = event_digest(events[-1]) if events else GENESIS
        event = {
            "seq": len(events) + 1,
            "ts_ns": int(self.clock()),
            "boot_id": self.boot_id,
            "pid": self.pid,
            "type": kind,
            "payload": payload,
            "prev_sha256": previous,
        }
        data = canonical_json(event) + b"\n"
        fd = os.open(str(self.events_path),
                     os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
        try:
            os.write(fd, data)
            os.fsync(fd)
        finally:
            os.close(fd)
        self._write_head(event["seq"], event_digest(event))
        return event

    def write_rep(self, rep_id, record):
        data = record if isinstance(record, bytes) else canonical_json(record)
        target = self.reps_dir / f"{rep_id}.json"
        temp = self.reps_dir / (
            f".{rep_id}.{os.getpid()}.{time.time_ns()}.tmp")
        with open(temp, "wb") as handle:
            handle.write(data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temp, target)
        _fsync_dir(self.reps_dir)
        return sha256_bytes(data)

    def rep_done(self, rep_id, sha256, outcome, *, cells=(), engine=None,
                 attempt_no=None, criterion=None, reasons=None):
        payload = {"rep_id": rep_id, "sha256": sha256, "outcome": outcome,
                   "cells": list(cells), "engine": engine,
                   "attempt_no": attempt_no, "criterion": criterion}
        if reasons is not None:
            payload["reasons"] = list(reasons)
        return self.append(REP_DONE, payload)

    def attempt_start(self, cells, engines=(), reps=1, purpose="gate",
                      order_swapped=False, retest_id=None, required=None,
                      attempt_no=None):
        if attempt_no is None:
            existing = [event["payload"].get("attempt_no")
                        for event in self.load_events()
                        if event["type"] == ATTEMPT_START]
            attempt_no = max([n for n in existing if isinstance(n, int)],
                             default=0) + 1
        payload = {"attempt_no": attempt_no, "purpose": purpose,
                   "reps": reps, "order_swapped": order_swapped,
                   "retest_id": retest_id, "cells": list(cells),
                   "engines": list(engines), "required": required}
        return self.append(ATTEMPT_START, payload)

    def complete_attempt(self, attempt_no):
        return self.append(ATTEMPT_COMPLETE, {"attempt_no": attempt_no})

    def open_attempt(self, events=None):
        events = self.load_events() if events is None else events
        attempts = {}
        for event in events:
            payload = event.get("payload") or {}
            if event["type"] == ATTEMPT_START:
                attempts[payload.get("attempt_no")] = {
                    "attempt_no": payload.get("attempt_no"),
                    "boot_id": event.get("boot_id"),
                    "cells": payload.get("cells") or [],
                    "last_heartbeat_ns": None, "last_rep_id": None}
            elif event["type"] == HEARTBEAT:
                for attempt in attempts.values():
                    attempt["last_heartbeat_ns"] = event.get("ts_ns")
            elif event["type"] == REP_DONE:
                number = payload.get("attempt_no")
                if number in attempts:
                    attempts[number]["last_rep_id"] = payload.get("rep_id")
            elif event["type"] in (ATTEMPT_COMPLETE, ATTEMPT_INTERRUPTED):
                attempts.pop(payload.get("attempt_no"), None)
        return list(attempts.values())[-1] if attempts else None

    def interrupt_open_attempt(self, current_boot_id=None, events=None):
        events = self.load_events() if events is None else events
        attempt = self.open_attempt(events)
        if attempt is None:
            return None
        new_boot = self.boot_id if current_boot_id is None else current_boot_id
        old_boot = attempt["boot_id"]
        kind = POWER_EVENT if old_boot != new_boot else SAME_BOOT_ABORT
        payload = {
            "attempt_no": attempt["attempt_no"],
            "kind": kind,
            "evidence": {"old_boot_id": old_boot, "new_boot_id": new_boot,
                         "last_heartbeat_ns": attempt["last_heartbeat_ns"],
                         "last_rep_id": attempt["last_rep_id"]},
        }
        return self.append(ATTEMPT_INTERRUPTED, payload)

    def _orphans(self, events):
        accounted = set()
        for event in events:
            payload = event.get("payload") or {}
            if event["type"] in (REP_DONE, REP_QUARANTINED):
                if payload.get("rep_id"):
                    accounted.add(payload["rep_id"])
        orphans = []
        for path in sorted(self.reps_dir.glob("*.json")):
            rep_id = path.stem
            if rep_id in accounted:
                continue
            data = path.read_bytes()
            orphans.append({"rep_id": rep_id, "path": str(path),
                            "sha256": sha256_bytes(data), "data": data})
        return orphans

    def recover_orphans(self, resolver=None):
        events = self.load_events()
        recovered = []
        for orphan in self._orphans(events):
            meta = resolver(orphan["rep_id"]) if resolver else None
            adopted = None
            if meta:
                try:
                    record = json.loads(orphan["data"])
                except ValueError:
                    record = None
                record_class = record.get("class") \
                    if isinstance(record, dict) else None
                if isinstance(record_class, dict) \
                        and "outcome" in record_class and meta.get("cells"):
                    engine = meta.get("engine")
                    if not engine and isinstance(record.get("id"), dict):
                        engine = record["id"].get("engine")
                    adopted = {
                        "rep_id": orphan["rep_id"],
                        "sha256": orphan["sha256"],
                        "outcome": record_class["outcome"],
                        "criterion": record_class.get("criterion"),
                        "reasons": record_class.get("reasons"),
                        "engine": engine,
                        "cells": list(meta["cells"]),
                        "attempt_no": meta.get("attempt_no"),
                        "adopt": True,
                    }
            if adopted is not None:
                self.append(REP_DONE, adopted)
                recovered.append(adopted)
            else:
                quarantined = {"rep_id": orphan["rep_id"],
                               "sha256": orphan["sha256"],
                               "reason": "orphan_without_rep_done",
                               "cells": list((meta or {}).get("cells") or [])}
                self.append(REP_QUARANTINED, quarantined)
                recovered.append(quarantined)
        return recovered

    def startup(self, current_boot_id=None):
        """Driver start: interrupt an open attempt, then recover orphans."""
        interrupted = self.interrupt_open_attempt(current_boot_id)
        recovered = self.recover_orphans()
        return interrupted, recovered

    def fold(self):
        events = self.load_events()
        # A rep written just before a crash has no event yet.  The pure fold
        # reports it deterministically as quarantined; `recover_orphans`
        # either adopts it (with a caller-supplied cell mapping) or records
        # the quarantine.
        orphans = [{"rep_id": orphan["rep_id"],
                    "sha256": orphan["sha256"], "adopt": False, "cells": []}
                   for orphan in self._orphans(events)]
        return fold(events, self.spec, orphans=orphans)
