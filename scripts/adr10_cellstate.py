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
- the read path never rewrites or truncates the event log.  A final line with
  no trailing newline is accepted when it parses as a complete event (the next
  append writes the missing newline first).  A final line that is torn (invalid
  JSON) raises `IntegrityError("torn_tail")` and writes nothing; damage on any
  other line is likewise an integrity error.  Only an explicit
  `repair_torn_tail(path)` (driver startup in dev mode, or an operator) writes
  a **new** `events.repaired-<seq>-<n>` file (never overwriting a prior
  repair) with the valid prefix plus a `repair` event; the original log is
  left byte-for-byte untouched.  In gate mode `CellStore.startup` returns the
  folded state with the cell `RIG_BROKEN` and writes nothing;
  `CellStore.load_events` is read-only and only `append` or the explicit
  `advance_anchor()` advances `events.head`;
- a crash between the rep write and the event append leaves an orphan rep.
  `recover_orphans` adopts it only when the public
  `records.verify_stored(raw, spec, ctx).usable` is true, and then appends an
  `orphan_adopted` event carrying the rep_id, its sha256 and the **derived**
  class; a faithful ERROR is quarantined with its reason and an inconsistent
  file as `tampered`.  Gate and dev modes behave the same.  `fold` never
  adopts from a caller-supplied descriptor: it re-verifies the rep file of an
  `orphan_adopted` event (existence and sha256) and reports an integrity error
  otherwise.  `startup` is the only production recovery path.  A `rep_done`
  whose outcome disagrees with the derived class of the rep file it names, or
  which names a rep file that does not exist, is an integrity error
  (`rep_done_outcome_mismatch` / `rep_done_missing_rep`).

The log assumes one driver per group: `append` still takes an exclusive
`fcntl.flock` on `events.lock` so a second writer cannot silently lose an event.

A tampered line breaks the hash chain (or the head anchor) and the fold reports
a run-level integrity error.  `fold` verifies the anchor itself, so a
self-consistent rebuild of an anchored line is still an integrity error.
"""
import hashlib
import json
import os
import sys
import time
from pathlib import Path

_here = str(Path(__file__).resolve().parent)
if _here not in sys.path:
    sys.path.insert(0, _here)

try:
    import fcntl
except ImportError:  # pragma: no cover - non-Linux platforms raise in _boot_id
    fcntl = None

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
REPAIR = "repair"
ORPHAN_ADOPTED = "orphan_adopted"

EVENT_TYPES = frozenset({
    ATTEMPT_START, HEARTBEAT, REP_DONE, REP_QUARANTINED, ORPHAN_ADOPTED,
    ATTEMPT_COMPLETE, ATTEMPT_INTERRUPTED, CALIBRATION_FAIL, RIG_BROKEN,
    HOST_UNFIT, RIG_BLOCKED, RETEST_DECLARED, SUPERSEDED, REPAIR,
})

OUTCOMES = frozenset({"VALID", "VOID", "INVALID", "ERROR", "ENGINE_DIED"})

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


def _records():
    """The public r2b rep-record API (`verify_stored` and friends)."""
    import adr10_records
    return adr10_records


def _verify_raw(raw, spec, ctx):
    """Return `records.verify_stored(raw, spec, ctx)` or None when unverifiable.

    A missing ctx means the caller cannot validate (the r3 tests' stubs); that
    is not "tampered", it is simply not adopted.  The verifier itself never
    raises, but a missing/broken records module degrades to None rather than
    taking the cell-state fold down.
    """
    if ctx is None:
        return None
    try:
        return _records().verify_stored(raw, spec, ctx)
    except Exception:  # pragma: no cover - verify_stored is total
        return None


def _orphan_reason(verdict):
    """The quarantine reason for an orphan that is not adopted."""
    if verdict is None:
        return "orphan_without_rep_done"
    if not verdict.consistent:
        return "tampered"
    if not verdict.usable:
        derived = getattr(verdict, "derived_class", None)
        if isinstance(derived, dict):
            reason = _reason(derived)
            if reason:
                return reason
        return "unusable_record"
    return "orphan_without_rep_done"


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
        try:
            previous = event_digest(event)
        except (TypeError, ValueError, RecursionError) as exc:
            raise IntegrityError(
                f"event {index + 1}: not canonical JSON: {exc}") from exc
    return previous


def verify_anchor(events, head):
    """Raise IntegrityError unless `head` anchors `events`.

    Only the anchored line's seq and digest are checked.  The former
    tail-link check was redundant: `verify_chain` already requires
    `events[seq].prev_sha256 == digest(events[seq - 1])`, which is exactly the
    anchored digest, so a chain-consistent tail always links to the anchor.
    """
    if head is None:
        return
    seq, sha256 = head
    if not _is_int(seq) or seq < 1 or seq > len(events):
        raise IntegrityError(
            f"events.head: seq {seq!r} is outside the log")
    try:
        digest = event_digest(events[seq - 1])
    except (TypeError, ValueError, RecursionError) as exc:
        raise IntegrityError(
            f"event {seq}: not canonical JSON: {exc}") from exc
    if digest != sha256:
        raise IntegrityError(
            f"event {seq}: sha256 does not match events.head")


def _is_int(value):
    return isinstance(value, int) and not isinstance(value, bool)


def _is_positive_int(value):
    return _is_int(value) and value > 0


def _is_str(value):
    return isinstance(value, str) and bool(value)


def _is_str_list(value):
    return isinstance(value, list) and all(isinstance(item, str)
                                           for item in value)


def _is_required_map(value):
    """True for {cell: {engine: count}} with string keys and counts >= 0."""
    if not isinstance(value, dict):
        return False
    for cell, engines in value.items():
        if not _is_str(cell) or not isinstance(engines, dict):
            return False
        for engine, needed in engines.items():
            if not _is_str(engine):
                return False
            if not _is_int(needed) or needed < 0:
                return False
    return True


def _parse_events_bytes(data):
    """Parse event-log bytes without ever writing.

    Returns `(events, torn)`.  A final line without a trailing newline is
    accepted when it parses as JSON; `torn` is `None` in that case.  A final
    line that is not valid JSON is excluded from `events` and reported in
    `torn` (the caller decides whether to raise or repair).  Invalid JSON,
    blank lines, and non-object lines anywhere else raise IntegrityError.
    """
    if not data:
        return [], None
    terminated = data.endswith(b"\n")
    raw_lines = data.split(b"\n")
    if terminated:
        raw_lines = raw_lines[:-1]
    events = []
    torn = None
    for index, raw in enumerate(raw_lines):
        last = index == len(raw_lines) - 1
        if not raw.strip():
            raise IntegrityError(f"event {index + 1}: blank line")
        try:
            event = json.loads(raw)
        except (ValueError, RecursionError) as exc:
            if not last:
                raise IntegrityError(
                    f"event {index + 1}: invalid JSON: {exc}") from exc
            torn = {"dropped_bytes": len(raw),
                    "dropped_sha256": sha256_bytes(raw),
                    "reason": "torn_tail"}
            break
        if not isinstance(event, dict):
            raise IntegrityError(f"event {index + 1}: not an object")
        events.append(event)
    return events, torn


def _write_all(fd, data):
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        if written <= 0:
            raise OSError("short write")
        view = view[written:]


def repair_torn_tail(events_path, *, boot_id=None, pid=None, clock=None):
    """Write `events.repaired-<seq>-<n>` from the valid prefix plus a repair event.

    This is the only path that turns a torn tail into something loadable.  It
    never modifies the original file, and it never overwrites an earlier
    repair: the valid prefix and the new `repair` event are written to
    ``events.repaired-<seq>-<n>``, created exclusively (``O_EXCL``) with the
    next free ``n``.  Call it only from the driver's startup in dev mode, or
    as an operator.
    """
    path = Path(events_path)
    if not path.exists():
        return None
    events, torn = _parse_events_bytes(path.read_bytes())
    if torn is None:
        return None
    verify_chain(events)
    head_path = path.with_name("events.head")
    if head_path.exists():
        try:
            document = json.loads(head_path.read_bytes())
        except (ValueError, RecursionError) as exc:
            raise IntegrityError(
                f"events.head: invalid JSON: {exc}") from exc
        if not isinstance(document, dict) \
                or "seq" not in document or "sha256" not in document:
            raise IntegrityError("events.head: missing seq/sha256")
        verify_anchor(events, (document["seq"], document["sha256"]))
    seq = len(events) + 1
    previous = event_digest(events[-1]) if events else GENESIS
    repair_event = {
        "seq": seq,
        "ts_ns": int((time.monotonic_ns if clock is None else clock)()),
        "boot_id": _boot_id() if boot_id is None else boot_id,
        "pid": os.getpid() if pid is None else pid,
        "type": REPAIR,
        "payload": torn,
        "prev_sha256": previous,
    }
    payload = b"".join(canonical_json(event) + b"\n"
                       for event in events + [repair_event])
    # Never overwrite an earlier repair: pick the next free index and create
    # it with O_EXCL so a concurrent operator cannot clobber it either.
    index = 1
    while True:
        new_path = path.with_name(f"events.repaired-{seq}-{index}")
        try:
            fd = os.open(str(new_path),
                         os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o644)
        except FileExistsError:
            index += 1
            continue
        break
    try:
        _write_all(fd, payload)
        os.fsync(fd)
    finally:
        os.close(fd)
    _fsync_dir(new_path.parent)
    return new_path


def _empty_counters():
    return {"valid": {}, "invalid": {}, "voids": 0, "inconclusive": 0,
            "host_unfit": False, "rig_blocked": False,
            "calibration_failures": 0, "errors": [], "engine_died": [],
            "invalid_reasons": []}


def _reason_and_error(payload):
    """Return `(reason, error)` for a contribution payload; never raise.

    `criterion` is either absent/None or a string.  `reasons` is either absent
    or a list of strings.  Anything else is malformed and yields an error
    string for the caller to record as an integrity entry.
    """
    criterion = payload.get("criterion")
    if criterion is not None and not isinstance(criterion, str):
        return "", "criterion is not a string"
    reasons = payload.get("reasons")
    if "reasons" in payload and not _is_str_list(reasons):
        return "", "reasons must be a list of strings"
    if criterion:
        return criterion, None
    if reasons:
        return reasons[0], None
    return "", None


def _reason(payload):
    """The contribution reason, or "" when the payload has none/is malformed."""
    return _reason_and_error(payload)[0]


def _add(mapping, key, amount=1):
    mapping[key] = mapping.get(key, 0) + amount


def _attempt_required(attempt, cell, spec):
    reps = attempt.get("reps")
    base = reps if _is_positive_int(reps) else 0
    retest = bool(attempt.get("retest_id"))
    if retest:
        base = base * spec.raw("common.retest.reps_multiplier")
    declared = attempt.get("required")
    if isinstance(declared, dict) and cell in declared:
        override = declared[cell]
        if not isinstance(override, dict):
            return {}
        if not retest:
            return dict(override)
        # On a retest a declared `required` can raise the count but never
        # lower `reps x reps_multiplier`; take the max per engine.
        required = {engine: base for engine in attempt.get("engines", [])}
        for engine, needed in override.items():
            required[engine] = max(required.get(engine, 0), needed)
        return required
    return {engine: base for engine in attempt.get("engines", [])}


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


def fold(events, spec, orphans=None, head=None, ctx=None,
         rep_blobs=None):
    """Fold `events` (already parsed) into the derived state.

    Pure: it never touches the filesystem.  `orphans` is an optional list of
    rep descriptors reported under `quarantined`; a descriptor is never
    adopted (adoption lives in an `orphan_adopted` event).  `head` is the
    `(seq, sha256)` anchor from `events.head`; when supplied the fold verifies
    it, so a self-consistent rebuild of an anchored line is still an integrity
    error.  `rep_blobs` maps a rep_id to the raw bytes of its stored record;
    a `rep_done` must name an existing blob (`rep_done_missing_rep`) and its
    outcome is cross-checked against the derived class from the public
    `records.verify_stored`.  An `orphan_adopted` event is re-verified against
    the same blob map (existence and sha256).  Malformed event fields are
    reported as integrity errors, never raised.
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
    if head is not None:
        try:
            verify_anchor(events, head)
        except (TypeError, ValueError, RecursionError):
            state["integrity"].append("events.head: malformed anchor")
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
        if not isinstance(event, dict):
            state["integrity"].append(f"event {index + 1}: not an object")
            continue
        kind = event.get("type")
        payload = event.get("payload")
        if not isinstance(kind, str) or kind not in EVENT_TYPES:
            state["integrity"].append(f"event {index + 1}: unknown type {kind!r}")
            continue
        if not isinstance(payload, dict):
            state["integrity"].append(
                f"event {index + 1}: payload is not an object")
            continue
        if kind == ATTEMPT_START:
            number = payload.get("attempt_no")
            if not _is_int(number) or number < 1:
                state["integrity"].append(
                    f"event {index + 1}: attempt_start without a valid "
                    f"attempt_no")
                continue
            if number in attempts:
                state["integrity"].append(
                    f"event {index + 1}: duplicate attempt_start {number}")
                continue
            reps = payload.get("reps")
            if not _is_positive_int(reps):
                state["integrity"].append(
                    f"event {index + 1}: attempt {number} reps must be a "
                    f"positive integer")
                continue
            cells_value = payload.get("cells") or []
            engines_value = payload.get("engines") or []
            if not _is_str_list(cells_value):
                state["integrity"].append(
                    f"event {index + 1}: attempt {number} cells must be a "
                    f"list of strings")
                continue
            if not _is_str_list(engines_value):
                state["integrity"].append(
                    f"event {index + 1}: attempt {number} engines must be a "
                    f"list of strings")
                continue
            required = payload.get("required")
            if required is not None and not _is_required_map(required):
                state["integrity"].append(
                    f"event {index + 1}: attempt {number} required must map "
                    f"cells to engines with non-negative integer counts")
                continue
            retest_id = payload.get("retest_id")
            if retest_id is not None and not _is_str(retest_id):
                state["integrity"].append(
                    f"event {index + 1}: attempt {number} retest_id is not a "
                    f"string")
                continue
            attempt = {
                "attempt_no": number,
                "purpose": payload.get("purpose"),
                "reps": reps,
                "required": required,
                "order_swapped": bool(payload.get("order_swapped")),
                "retest_id": retest_id,
                "engines": list(engines_value),
                "cells": list(cells_value),
                "boot_id": event.get("boot_id"),
                "status": "open",
                "contribs": [],
                "start_index": index,
            }
            attempts[number] = attempt
            note_cells(attempt["cells"])
        elif kind == REP_DONE:
            outcome = payload.get("outcome")
            if not isinstance(outcome, str) or outcome not in OUTCOMES:
                state["integrity"].append(
                    f"event {index + 1}: unknown outcome {outcome!r}")
                continue
            number = payload.get("attempt_no")
            if number is not None and not _is_int(number):
                state["integrity"].append(
                    f"event {index + 1}: rep_done attempt_no is not an integer")
                continue
            declared_cells = payload.get("cells")
            if declared_cells is not None \
                    and not _is_str_list(declared_cells):
                state["integrity"].append(
                    f"event {index + 1}: rep_done cells must be a list of "
                    f"strings")
                continue
            engine = payload.get("engine")
            if engine is not None and not isinstance(engine, str):
                state["integrity"].append(
                    f"event {index + 1}: rep_done engine is not a string")
                continue
            rep_id = payload.get("rep_id")
            if rep_id is not None and not isinstance(rep_id, str):
                state["integrity"].append(
                    f"event {index + 1}: rep_done rep_id is not a string")
                continue
            reason, reason_error = _reason_and_error(payload)
            if reason_error is not None:
                state["integrity"].append(
                    f"event {index + 1}: rep_done {reason_error}")
                continue
            if rep_id is not None and rep_blobs is not None:
                blob = rep_blobs.get(rep_id)
                if blob is None:
                    state["integrity"].append(
                        f"rep_done_missing_rep:{rep_id}")
                elif ctx is not None:
                    verdict = _verify_raw(blob, spec, ctx)
                    if verdict is None or not verdict.consistent \
                            or verdict.derived_class.get("outcome") != outcome:
                        state["integrity"].append(
                            f"rep_done_outcome_mismatch:{rep_id}")
            attempt = attempts.get(number)
            if attempt is None:
                open_attempts = [a for a in attempts.values()
                                 if a["status"] == "open"]
                attempt = open_attempts[-1] if open_attempts else None
            keys = list(declared_cells or
                        (attempt["cells"] if attempt else []))
            contribution = {
                "cell": None, "engine": engine,
                "outcome": outcome,
                "reason": reason,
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
        elif kind == ORPHAN_ADOPTED:
            rep_id = payload.get("rep_id")
            recorded_sha = payload.get("sha256")
            derived = payload.get("class")
            if not _is_str(rep_id) or not _is_str(recorded_sha) \
                    or not isinstance(derived, dict):
                state["integrity"].append(
                    f"event {index + 1}: malformed orphan_adopted")
                continue
            adopted_outcome = derived.get("outcome")
            if not isinstance(adopted_outcome, str) \
                    or adopted_outcome not in OUTCOMES:
                state["integrity"].append(
                    f"event {index + 1}: orphan_adopted unknown outcome "
                    f"{adopted_outcome!r}")
                continue
            class_error = None
            criterion = derived.get("criterion")
            if criterion is not None and not isinstance(criterion, str):
                class_error = "class criterion is not a string"
            for field in ("reasons", "missing_fields", "voided_clauses"):
                if class_error is None and not _is_str_list(derived.get(field)):
                    class_error = (
                        f"class {field} must be a list of strings")
            if class_error is not None:
                state["integrity"].append(
                    f"event {index + 1}: orphan_adopted {class_error}")
                continue
            adopted_reason = _reason(derived)
            engine = payload.get("engine")
            if engine is not None and not isinstance(engine, str):
                state["integrity"].append(
                    f"event {index + 1}: orphan_adopted engine is not a "
                    f"string")
                continue
            keys = payload.get("cells")
            if not _is_str_list(keys) or not keys:
                state["integrity"].append(
                    f"event {index + 1}: orphan_adopted cells must be a "
                    f"non-empty list of strings")
                continue
            number = payload.get("attempt_no")
            if number is not None and not _is_int(number):
                state["integrity"].append(
                    f"event {index + 1}: orphan_adopted attempt_no is not an "
                    f"integer")
                continue
            blob = None if rep_blobs is None else rep_blobs.get(rep_id)
            if blob is None:
                state["integrity"].append(
                    f"orphan_adopted_missing_rep:{rep_id}")
                continue
            if not isinstance(blob, (bytes, bytearray)) \
                    or sha256_bytes(bytes(blob)) != recorded_sha:
                state["integrity"].append(
                    f"orphan_adopted_sha256_mismatch:{rep_id}")
                continue
            attempt = attempts.get(number)
            if attempt is None:
                open_attempts = [a for a in attempts.values()
                                 if a["status"] == "open"]
                attempt = open_attempts[-1] if open_attempts else None
            contribution = {
                "engine": engine,
                "outcome": adopted_outcome,
                "reason": adopted_reason,
                "attempt_no": attempt["attempt_no"] if attempt else None,
                "index": index,
                "rep_id": rep_id,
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
            quarantined_cells = payload.get("cells")
            if quarantined_cells is not None \
                    and not _is_str_list(quarantined_cells):
                state["integrity"].append(
                    f"event {index + 1}: rep_quarantined cells must be a list "
                    f"of strings")
                continue
            state["quarantined"].append(dict(payload))
            for key in quarantined_cells or []:
                cell_record(key)
        elif kind == ATTEMPT_COMPLETE:
            number = payload.get("attempt_no")
            if not _is_int(number):
                state["integrity"].append(
                    f"event {index + 1}: attempt_complete without a valid "
                    f"attempt_no")
                continue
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
            if not _is_int(number):
                state["integrity"].append(
                    f"event {index + 1}: attempt_interrupted without a valid "
                    f"attempt_no")
                continue
            interrupt_kind = payload.get("kind")
            if interrupt_kind not in (POWER_EVENT, SAME_BOOT_ABORT):
                state["integrity"].append(
                    f"event {index + 1}: unknown interruption kind "
                    f"{interrupt_kind!r}")
                continue
            attempt = attempts.get(number)
            if attempt is not None:
                attempt["status"] = "interrupted"
                attempt["interrupt_kind"] = interrupt_kind
                note_cells(attempt["cells"])
                if interrupt_kind == POWER_EVENT:
                    for key in attempt["cells"]:
                        loose.append({
                            "cell": key, "engine": None, "outcome": "VOID",
                            "reason": POWER_EVENT, "attempt_no": None,
                            "index": index, "rep_id": None})
            state["interruption_count"] += 1
            state["interruption_kinds"].append(interrupt_kind)
            state["interruptions"].append(dict(payload))
        elif kind == CALIBRATION_FAIL:
            key = payload.get("cell")
            if not _is_str(key):
                state["integrity"].append(
                    f"event {index + 1}: calibration_fail without a cell")
                continue
            cell_record(key)["calibration_failures"] += 1
        elif kind == RIG_BROKEN:
            state["stop_run"] = True
            state["stop_reason"] = payload.get("reason", RIG_BROKEN)
        elif kind == HOST_UNFIT:
            unfit_cells = payload.get("cells")
            if unfit_cells is not None and not _is_str_list(unfit_cells):
                state["integrity"].append(
                    f"event {index + 1}: host_unfit cells must be a list of "
                    f"strings")
                continue
            state["stop_run"] = True
            state["stop_reason"] = HOST_UNFIT
            for key in unfit_cells or []:
                cell_record(key)["host_unfit"] = True
        elif kind == RIG_BLOCKED:
            if not _is_str(payload.get("who")):
                state["integrity"].append(
                    f"event {index + 1}: rig_blocked without who")
                continue
            keys = payload.get("cells")
            if not _is_str_list(keys) or not keys:
                state["integrity"].append(
                    f"event {index + 1}: rig_blocked without cells")
                continue
            for key in keys:
                cell_record(key)["rig_blocked"] = True
        elif kind == RETEST_DECLARED:
            retest_id = payload.get("retest_id")
            retest_cells = payload.get("cells")
            if not _is_str(retest_id) \
                    or not _is_str_list(retest_cells) or not retest_cells:
                state["integrity"].append(
                    f"event {index + 1}: malformed retest_declared")
                continue
            state["retest_declarations"].append(dict(payload))
        elif kind == SUPERSEDED:
            key = payload.get("cell")
            if not _is_str(key):
                state["integrity"].append(
                    f"event {index + 1}: superseded without a cell")
                continue
            cell_record(key)["superseded_by"] = payload.get("by")

    if orphans:
        for offset, orphan in enumerate(orphans):
            if not isinstance(orphan, dict):
                state["integrity"].append(
                    f"orphan {offset + 1}: descriptor is not an object")
                continue
            state["quarantined"].append(dict(orphan))
            orphan_cells = orphan.get("cells")
            if _is_str_list(orphan_cells):
                for key in orphan_cells:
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

    # A second COMPLETE for the same (cell, retest_key) is an integrity error
    # no matter which state path the cell later takes (void/calibration cap,
    # an error, another cell's stop_run, or a retest declaration).
    completed = {}
    for attempt in attempts.values():
        if attempt["status"] != "complete":
            continue
        for key in attempt["cells"]:
            completed.setdefault((key, attempt["retest_id"]),
                                 []).append(attempt)
    for (key, _retest), group in completed.items():
        if len(group) > 1:
            state["integrity"].append(f"{key}: second complete attempt")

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
        elif record["rig_blocked"]:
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
        # The retest attempt must satisfy reps x reps_multiplier, exactly like
        # a non-retest COMPLETE; a completed-but-short retest is an error.
        if any(_attempt_satisfied(a, key, spec) for a in done):
            return "RETEST_COMPLETE"
        if done:
            state["integrity"].append(f"{key}: retest rep_count")
            return "ERROR"
        return "RETEST_RUNNING"
    non_retest = [a for a in relevant if a["status"] == "complete"
                  and not a["retest_id"]]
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
    """The Linux boot id, or NotImplementedError off Linux.

    Never a constant fallback: an unavailable boot id must not be silently
    equated with another unavailable one, because that turns a power event
    into a same-boot abort (design §8).  Windows must derive the boot time
    from WMI or the event log, not from GetTickCount64.
    """
    if sys.platform.startswith("linux"):
        try:
            value = Path(
                "/proc/sys/kernel/random/boot_id").read_text().strip()
        except OSError as exc:
            raise RuntimeError("cannot read the Linux boot_id") from exc
        if not value:
            raise RuntimeError("the Linux boot_id is empty")
        return value
    raise NotImplementedError(
        "boot_id is implemented only on Linux; Windows needs the system "
        "boot time from WMI or the event log, never a constant")


class CellStore:
    """One group's on-disk event log and rep directory (design §1.6).

    Only one driver writes a group.  `append` additionally takes an exclusive
    `fcntl.flock` on `events.lock` as a backstop against a second writer.
    """

    def __init__(self, root, spec, run_id="run", group_id="group",
                 boot_id=None, pid=None, clock=None, *, ctx):
        if ctx is None:
            raise TypeError(
                "CellStore requires ctx (the run context); the rep_done "
                "cross-check is never optional")
        self.root = Path(root)
        self.spec = spec
        self.ctx = ctx
        self.dir = self.root / "run" / run_id / "groups" / group_id
        self.reps_dir = self.dir / "reps"
        self.events_path = self.dir / "events.jsonl"
        self.head_path = self.dir / "events.head"
        self.lock_path = self.dir / "events.lock"
        self.dir.mkdir(parents=True, exist_ok=True)
        self.reps_dir.mkdir(parents=True, exist_ok=True)
        self.boot_id = _boot_id() if boot_id is None else boot_id
        self.pid = os.getpid() if pid is None else pid
        self.clock = time.monotonic_ns if clock is None else clock

    def _raw_events(self):
        """Return `(events, torn)` by parsing the log; never writes.

        A final line without a trailing newline is accepted when it parses as
        a complete event; the next append writes the missing newline.  A final
        line that is torn (invalid JSON) is excluded and reported in `torn`.
        Invalid JSON or a blank line anywhere else raises IntegrityError.
        """
        if not self.events_path.exists():
            return [], None
        return _parse_events_bytes(self.events_path.read_bytes())

    def repair_torn_tail(self):
        """Write `events.repaired-<seq>` and leave the original untouched."""
        return repair_torn_tail(self.events_path, boot_id=self.boot_id,
                                pid=self.pid, clock=self.clock)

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
        except (ValueError, RecursionError) as exc:
            raise IntegrityError(f"events.head: invalid JSON: {exc}") from exc
        if not isinstance(document, dict) \
                or "seq" not in document or "sha256" not in document:
            raise IntegrityError("events.head: missing seq/sha256")
        return document["seq"], document["sha256"]

    def _verify_anchor(self, events, head):
        verify_anchor(events, head)

    def _new_event(self, kind, payload, events):
        previous = event_digest(events[-1]) if events else GENESIS
        return {
            "seq": len(events) + 1,
            "ts_ns": int(self.clock()),
            "boot_id": self.boot_id,
            "pid": self.pid,
            "type": kind,
            "payload": payload,
            "prev_sha256": previous,
        }

    def _write_event(self, event):
        data = canonical_json(event) + b"\n"
        fd = os.open(str(self.events_path),
                     os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o644)
        try:
            size = os.fstat(fd).st_size
            if size and os.pread(fd, 1, size - 1) != b"\n":
                # A complete final event was accepted without its newline.
                _write_all(fd, b"\n")
            _write_all(fd, data)
            os.fsync(fd)
        finally:
            os.close(fd)
        self._write_head(event["seq"], event_digest(event))

    def _load_checked(self):
        events, torn = self._raw_events()
        head = self._read_head()
        # Verify the chain and the anchor before deciding anything about the
        # tail, so a torn tail can never hide an anchor mismatch.
        verify_chain(events)
        self._verify_anchor(events, head)
        if torn is not None:
            raise IntegrityError("torn_tail")
        return events

    def load_events(self):
        """Verify the log and anchor; read-only, never writes any file."""
        return self._load_checked()

    def read_events(self):
        """Verify the log and anchor; never writes anything."""
        return self._load_checked()

    def advance_anchor(self):
        """Advance `events.head` to the last verified event.

        This is the only explicit writer besides `append`; `load_events` and
        `read_events` leave every file byte-for-byte and inode-for-inode
        unchanged.
        """
        events = self._load_checked()
        if events:
            self._write_head(len(events), event_digest(events[-1]))
        return events

    def _lock(self):
        if fcntl is None:  # pragma: no cover - non-Linux
            raise NotImplementedError("append locking requires fcntl")
        fd = os.open(str(self.lock_path), os.O_RDWR | os.O_CREAT, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
        except Exception:
            os.close(fd)
            raise
        return fd

    @staticmethod
    def _unlock(fd):
        try:
            fcntl.flock(fd, fcntl.LOCK_UN)
        finally:
            os.close(fd)

    def append(self, kind, payload):
        if kind not in EVENT_TYPES:
            raise ValueError(f"unknown event type {kind!r}")
        lock = self._lock()
        try:
            events = self.load_events()
            event = self._new_event(kind, payload, events)
            self._write_event(event)
            return event
        finally:
            self._unlock(lock)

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
            if not isinstance(event, dict):
                continue
            payload = event.get("payload")
            if not isinstance(payload, dict):
                continue
            if event.get("type") in (REP_DONE, REP_QUARANTINED,
                                     ORPHAN_ADOPTED):
                rep_id = payload.get("rep_id")
                if isinstance(rep_id, str) and rep_id:
                    accounted.add(rep_id)
        orphans = []
        for path in sorted(self.reps_dir.glob("*.json")):
            rep_id = path.stem
            if rep_id in accounted:
                continue
            data = path.read_bytes()
            orphans.append({"rep_id": rep_id, "path": str(path),
                            "sha256": sha256_bytes(data), "data": data})
        return orphans

    def _rep_blobs(self, events):
        """Raw bytes of every rep named by an event, keyed by rep_id.

        Total: a non-object event or payload, a non-string/unhashable rep_id,
        and a path that cannot be read are skipped, never raised.  `fold`
        reports a `rep_done` whose id is absent from this map as
        `rep_done_missing_rep`.
        """
        rep_ids = set()
        for event in events:
            if not isinstance(event, dict):
                continue
            payload = event.get("payload")
            if not isinstance(payload, dict):
                continue
            if event.get("type") in (REP_DONE, ORPHAN_ADOPTED):
                rep_id = payload.get("rep_id")
                if isinstance(rep_id, str) and rep_id:
                    rep_ids.add(rep_id)
        blobs = {}
        for rep_id in rep_ids:
            try:
                if Path(rep_id).name != rep_id:
                    continue
                path = self.reps_dir / f"{rep_id}.json"
                if path.is_file():
                    blobs[rep_id] = path.read_bytes()
            except (OSError, TypeError, ValueError):
                continue
        return blobs

    def recover_orphans(self, resolver=None, *, gate_mode=True):
        """Reconcile rep files with no `rep_done` event.

        A rep is adopted only when the public
        `records.verify_stored(raw, spec, ctx).usable` is true; the resulting
        `orphan_adopted` event carries the rep_id, its sha256 and the
        **derived** class, never the stored one.  `fold` re-verifies that the
        file still exists and matches that sha256.  A
        consistent-but-unusable record (a faithful ERROR) is quarantined with
        its own reason, an inconsistent one as ``tampered``.  Gate and dev
        modes behave the same; `gate_mode` is accepted for the startup call
        site and does not change adoption.
        """
        events = self.load_events()
        recovered = []
        for orphan in self._orphans(events):
            meta = resolver(orphan["rep_id"]) if resolver else None
            cells_meta = meta.get("cells") if isinstance(meta, dict) else None
            if not isinstance(cells_meta, list):
                cells_meta = []
            verdict = _verify_raw(orphan["data"], self.spec, self.ctx)
            adopted = None
            if verdict is not None and verdict.usable and cells_meta:
                derived = verdict.derived_class
                engine = meta.get("engine")
                if not engine:
                    try:
                        record = json.loads(orphan["data"])
                    except (ValueError, RecursionError):
                        record = None
                    if isinstance(record, dict) \
                            and isinstance(record.get("id"), dict):
                        engine = record["id"].get("engine")
                adopted = {
                    "rep_id": orphan["rep_id"],
                    "sha256": orphan["sha256"],
                    "class": derived,
                    "engine": engine,
                    "cells": list(cells_meta),
                    "attempt_no": meta.get("attempt_no"),
                }
            if adopted is not None:
                self.append(ORPHAN_ADOPTED, adopted)
                recovered.append(dict(
                    adopted, outcome=derived["outcome"],
                    criterion=derived.get("criterion"),
                    reasons=derived.get("reasons"), adopt=True))
            else:
                quarantined = {"rep_id": orphan["rep_id"],
                               "sha256": orphan["sha256"],
                               "reason": _orphan_reason(verdict),
                               "cells": list(cells_meta)}
                self.append(REP_QUARANTINED, quarantined)
                recovered.append(quarantined)
        return recovered

    def startup(self, current_boot_id=None, resolver=None, *, gate_mode=True):
        """Driver start: interrupt an open attempt, then recover orphans.

        This is the only production recovery path.  Orphans are adopted only
        when `records.verify_stored` calls them consistent and usable (see
        :meth:`recover_orphans`), in gate and dev mode alike.  A torn tail in
        gate mode does
        not raise: it returns the folded state with the cell ``RIG_BROKEN``
        and writes nothing.  In dev mode (``gate_mode=False``) a torn tail is
        first copied into a fresh ``events.repaired-<seq>-<n>`` file by
        :func:`repair_torn_tail` (never overwriting an earlier repair); the
        original log is never touched, and the call returns ``(None, [])``.
        """
        _, torn = self._raw_events()
        if torn is not None:
            if gate_mode:
                return self.fold()
            self.repair_torn_tail()
            return None, []
        interrupted = self.interrupt_open_attempt(current_boot_id)
        recovered = self.recover_orphans(resolver, gate_mode=gate_mode)
        return interrupted, recovered

    def fold(self):
        # Read (and verify the anchor) without advancing it: a plain fold must
        # not bless a tampered tail.  A rep written just before a crash has no
        # event yet, so the pure fold reports it as quarantined;
        # `recover_orphans` records the quarantine or adopts it after the
        # public verify_stored check.  A torn tail is a rig fault, so the cell
        # becomes RIG_BROKEN in gate mode instead of a generic ERROR.
        events, torn = self._raw_events()
        head = self._read_head()
        if torn is None:
            # No torn tail: verify exactly like read_events, and never write.
            # The pure fold records a verification failure as an integrity
            # entry, so a malformed chain must not escape this method either.
            try:
                verify_chain(events)
                self._verify_anchor(events, head)
            except IntegrityError:
                pass
        orphans = [{"rep_id": orphan["rep_id"],
                    "sha256": orphan["sha256"], "adopt": False, "cells": []}
                   for orphan in self._orphans(events)]
        state = fold(events, self.spec, orphans=orphans, head=head,
                     ctx=self.ctx, rep_blobs=self._rep_blobs(events))
        if torn is not None:
            state["torn_tail"] = True
            state["stop_run"] = True
            state["stop_reason"] = "torn_tail"
            for record in state["cells"].values():
                record["state"] = "RIG_BROKEN"
        return state
