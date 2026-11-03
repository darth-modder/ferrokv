#!/usr/bin/env python3
"""Gate parameter guard (H3): gate sensitivity cannot be loosened silently.

- PERF_ARGS may only carry CPU-pinning (--server-cpus, --client-cpus) and
  port (--port-lo, --port-hi) options: no --threshold/--reps/--scale,
  no --reanalyse/--resume.
- perf gate.json meta must pin threshold == 0.95 and reps >= 5.
- MUT_FLOOR >= 0.90 and MUT_MIN >= 100, else the run is refused.
Standard library only; run with python3 -I. Each check prints
"yes" or "no: <reason>" (mirroring the phase1-gate.sh *_OK idiom) and
exits 0/1.
"""
import argparse
import json
import math
import sys

PERF_ALLOWED = frozenset({'--server-cpus', '--client-cpus', '--port-lo', '--port-hi'})
FORBIDDEN_CHARS = ("'", '"', '\\', '*', '?', '[', '$', '`')
PIN_THRESHOLD = 0.95
MIN_REPS = 5
MIN_FLOOR = 0.90
MIN_MUTANTS = 100


def check_perf_args(words):
    """(ok, note): every --option in words must be CPU-pinning or ports.

    words is the word list bash passes to perf_gate (IFS splitting, no
    quote removal). The caller must expand ${PERF_ARGS:-} unquoted so the
    checker sees exactly the words the runner hands to perf_gate.
    """
    if words is None:
        words = []
    if isinstance(words, str):
        words = words.split() if words.strip() else []
    toks = [t for t in words if t != '--']
    for w in toks:
        for c in FORBIDDEN_CHARS:
            if c in w:
                return False, (f"refusing PERF_ARGS with forbidden character {c!r} "
                               f"in {w!r}: {' '.join(toks)[:200]}")
    for w in toks:
        if '--reanalyse' in w or '--resume' in w:
            return False, (f'PERF_ARGS must not contain --reanalyse or --resume '
                           f'(run fresh): {" ".join(toks)[:200]}')
    bad = sorted({t.split('=')[0] for t in toks if t.startswith('--')} - PERF_ALLOWED)
    if bad:
        return False, (f'PERF_ARGS options {bad} not allowed '
                       f'(only {sorted(PERF_ALLOWED)}): {" ".join(toks)[:200]}')
    return True, 'PERF_ARGS only sets CPU-pinning/ports'


def check_mutation(floor_text, min_text):
    """(ok, note): refuse a loosened mutation floor/minimum."""
    try:
        floor, mmin = float(floor_text), int(min_text)
    except (ValueError, TypeError):
        return False, f'non-numeric MUT_FLOOR={floor_text!r} MUT_MIN={min_text!r}'
    if not math.isfinite(floor):
        return False, f'refusing non-finite MUT_FLOOR={floor_text!r}'
    if floor < MIN_FLOOR or mmin < MIN_MUTANTS:
        return False, (f'refusing MUT_FLOOR={floor} (min {MIN_FLOOR}) '
                       f'or MUT_MIN={mmin} (min {MIN_MUTANTS})')
    return True, f'MUT_FLOOR={floor} MUT_MIN={mmin}'


def check_gate_meta(path):
    """(ok, note): the perf verdict must run at the pinned sensitivity."""
    try:
        meta = json.load(open(path)).get('meta', {})
    except (OSError, ValueError) as e:
        return False, f'unreadable gate.json {path}: {e}'
    th, reps = meta.get('threshold'), meta.get('reps')
    if th != PIN_THRESHOLD or not isinstance(reps, int) or reps < MIN_REPS:
        return False, (f'gate.json meta not pinned '
                       f'(threshold={th!r} want {PIN_THRESHOLD}, reps={reps!r} want >= {MIN_REPS})')
    return True, f'threshold={th} reps={reps}'


def self_test():
    ok, _ = check_perf_args([])
    assert ok
    ok, _ = check_perf_args(['--server-cpus', '0', '--client-cpus', '4,6',
                             '--port-lo', '16850', '--port-hi', '16870'])
    assert ok
    ok, _ = check_perf_args(['--server-cpus=0'])
    assert ok
    for bad in (['--threshold', '0.5'], ['--reps', '1'], ['--reanalyse', 'x'], ['--resume'],
                ['--only', 'foo'], ['--scale', '2'], ['--max-load', '0.5']):
        ok, note = check_perf_args(bad)
        assert not ok, (bad, note)
    # Quoted bypass (bash IFS words, no quote removal): shlex saw one
    # --server-cpus token and passed, bash hands --reanalyse to perf_gate.
    bypass = ["--server-cpus='x", '--reanalyse=/old/records.json',
              "--client-cpus=y'", '--server-cpus=0', '--client-cpus=1']
    ok, note = check_perf_args(bypass)
    assert not ok, (bypass, note)
    # Each forbidden character is refused.
    for c in FORBIDDEN_CHARS:
        ok, note = check_perf_args([f'--server-cpus=0{c}'])
        assert not ok, (c, note)
        ok, note = check_perf_args([f'x{c}y'])
        assert not ok, (c, note)
    # N11 substring guard: --reanalyse/--resume anywhere, even embedded.
    for bad in (['x--reanalyse'], ['x--resumey'], ['--server-cpus=--reanalyse'],
                ['--server-cpus=0', 'foo--resume-bar']):
        ok, note = check_perf_args(bad)
        assert not ok, (bad, note)
    ok, _ = check_mutation('0.90', '100')
    assert ok
    ok, _ = check_mutation('0.95', '200')
    assert ok
    for f, m in (('0.5', '100'), ('0.90', '10'), ('0.89', '100'), ('x', '100'),
                 ('nan', '100'), ('inf', '100'), ('-inf', '100')):
        ok, note = check_mutation(f, m)
        assert not ok, (f, m, note)
    import tempfile
    from pathlib import Path
    d = Path(tempfile.mkdtemp())
    g = d / 'gate.json'
    g.write_text(json.dumps({'meta': {'threshold': 0.95, 'reps': 5}}))
    assert check_gate_meta(str(g))[0]
    g.write_text(json.dumps({'meta': {'threshold': 0.95, 'reps': 7}}))
    assert check_gate_meta(str(g))[0]
    g.write_text(json.dumps({'meta': {'threshold': 0.8, 'reps': 5}}))
    assert not check_gate_meta(str(g))[0]
    g.write_text(json.dumps({'meta': {'threshold': 0.95, 'reps': 2}}))
    assert not check_gate_meta(str(g))[0]
    print('self-test ok')


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--check-perf-args', nargs=argparse.REMAINDER, default=None)
    ap.add_argument('--check-mutation', nargs=2, metavar=('FLOOR', 'MIN'), default=None)
    ap.add_argument('--check-gate-meta', default=None)
    ap.add_argument('--self-test', action='store_true')
    # argparse treats a bare `--` as end-of-options (not part of REMAINDER),
    # so `... --check-perf-args -- <words>` would parse as empty + extras.
    # Drop that one separator up front; REMAINDER already captures
    # option-like words without it.
    argv = list(sys.argv[1:])
    if '--check-perf-args' in argv:
        i = argv.index('--check-perf-args')
        if i + 1 < len(argv) and argv[i + 1] == '--':
            argv.pop(i + 1)
    a = ap.parse_args(argv)
    if a.self_test:
        return self_test()
    if a.check_perf_args is not None:
        ok, note = check_perf_args(a.check_perf_args)
        print('yes' if ok else f'no: {note}')
        return 0 if ok else 1
    if a.check_mutation is not None:
        ok, note = check_mutation(*a.check_mutation)
        print('yes' if ok else f'no: {note}')
        return 0 if ok else 1
    if a.check_gate_meta is not None:
        ok, note = check_gate_meta(a.check_gate_meta)
        print('yes' if ok else f'no: {note}')
        return 0 if ok else 1
    ap.error('one of --check-perf-args, --check-mutation, --check-gate-meta, --self-test is required')


if __name__ == '__main__':
    sys.exit(main())
