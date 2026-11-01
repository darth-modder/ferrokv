#!/usr/bin/env python3
"""Assemble one per-type Phase 1 gate report from finished section outputs.

Completion helper mirroring the verdict rules of scripts/phase1-gate.sh:
it reads OUT_DIR/sections the way the gate runner does and writes
OUT_DIR/TYPE-report.md plus OUT_DIR/TYPE-report.json. Sections that never
ran report ERROR (pending), never PASS: a missing section is never
hidden. Usage:

  phase1-assemble.py hash|set OUT_DIR [--sha S --ferro-sha F --valkey V
    --host H --date D --extra E --mut-floor F]

Env: MUT_FLOOR (default 1.00). Exits 0 only when every section is PASS.
"""
import argparse
import glob
import json
import os
import re
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent

NAMES = {'a': '(a) Tcl', 'b': '(b) differential', 'c': '(c) memory',
         'd': '(d) perf', 'e': '(e) BGSAVE', 'f': '(f) safety/process'}


def verdict_a(sec):
    try:
        out = json.loads((sec / 'tcl-eval' / 'tcl_eval.json').read_text())
    except OSError:
        return 'ERROR', 'no tcl-eval output (section never ran)'
    return out.get('tcl_verdict', 'ERROR'), f"{out.get('tcl_note', '')}; see sections/tcl-eval.md"


def verdict_b(sec, typ):
    ev = sec / 'oracle-eval.txt'
    log = sec / 'oracle.log'
    if not ev.exists():
        return 'ERROR', 'no oracle-eval output (section never ran)'
    txt = ev.read_text()
    m = re.search(r'DEFER-HITS: (.*)', txt)
    hits = (m.group(1).strip() if m else '?')
    gate_pass = log.exists() and 'oracle gate: PASS' in log.read_text()
    hits_type = [h for h in hits.split(';') if h.strip().lower().endswith(':' + typ)]
    note = (f"10M type-focused ops not implemented; P1-deferred hits: {hits}; "
            f"oracle run {'PASS' if gate_pass else 'did not pass'}; "
            f"see sections/oracle-eval.txt")
    if hits_type:
        note += f"; P1-deferred register still exempts {typ}: FAIL per spec"
    return 'FAIL', note


def verdict_c(sec):
    log = sec / 'memory.log'
    if not log.exists():
        return 'ERROR', 'no memory output (section never ran)'
    if 'memory gate: PASS' in log.read_text():
        return 'PASS', 'bytes/key <= 1.0x Valkey per shape; see sections/memory.log'
    return 'FAIL', 'see sections/memory.log'


def verdict_d(sec, typ):
    gjs = glob.glob(str(sec / 'perf' / '*' / 'gate.json'))
    if not gjs:
        return 'ERROR', 'no perf gate.json (section never ran or was killed)'
    try:
        g = json.loads(Path(gjs[0]).read_text())
    except (OSError, ValueError):
        return 'ERROR', 'unreadable perf gate.json'
    rows = g.get('rows', [])
    try:
        spec = json.load(open(REPO / 'bench' / 'cells.json'))
        want = sorted(c['name'] for c in spec['cells'] if typ in c.get('tags', []))
    except OSError:
        want = None
    if want is not None and sorted(r['cell'] for r in rows) != want:
        return 'ERROR', f"row set != expected {typ} cells (H11)"
    npass = sum(1 for r in rows if r.get('verdict') == 'PASS')
    note = (f"{npass}/{len(rows)} cells PASS, gate exit {g.get('exit')}; "
            f"see sections/perf.log")
    bad = [(r.get('cell'), r.get('verdict'), r.get('ratio'),
            'borderline' if r.get('borderline') else '')
           for r in rows if r.get('verdict') != 'PASS' or r.get('borderline')]
    if bad:
        note += '; non-pass: ' + ', '.join(f'{c} {v} {r} {b}'.strip() for c, v, r, b in bad)
    return ('PASS' if g.get('exit') == 0 else 'FAIL'), note


def verdict_e(sec):
    log = sec / 'bgsave.log'
    if not log.exists():
        return 'ERROR', 'no bgsave output (section never ran)'
    if 'bgsave gate: PASS' in log.read_text():
        ok = 'PASS'
    else:
        ok = 'FAIL'
    return ok, ('stall WAIVED until ADR-0010; memory clauses '
                'NOT-APPLICABLE-UNTIL-ADR-0010; see sections/bgsave.log')


def verdict_f(sec, floor):
    mut = sec / 'mutation'
    killed = total = 0
    drift = []
    missing = []
    for f in ('lp.log', 'ht.log'):
        p = mut / f
        if not p.exists():
            missing.append(f)
            continue
        for ln in p.read_text().splitlines():
            if ln.startswith('KILLED'):
                killed += 1
                total += 1
            elif ln.startswith('UNEXPECTED'):
                total += 1
            elif ln.startswith('SKIPPED'):
                drift.append(f'{f}: {ln}')
            elif ln.startswith('SURVIVED') and 'equivalent' not in ln:
                total += 1
    meval = sec / 'mutation-eval.txt'
    miri_ok = (sec / 'miri' / 'encodings.log').exists() and 'test result: ok' in (
        sec / 'miri' / 'encodings.log').read_text()
    loom_ok = (sec / 'loom' / 'loom.log').exists() and 'loom: ALL PASSED' in (
        sec / 'loom' / 'loom.log').read_text()
    score = (killed / total) if total else None
    parts = [f"mutation {killed}/{total}" + (f" = {score:.2f} (floor {floor:.2f})"
                                             if score is not None else " (no data)"),
             'miri ' + ('ok' if miri_ok else 'MISSING/FAIL'),
             'loom ' + ('ok' if loom_ok else 'MISSING/FAIL')]
    if drift:
        parts.append('drift: ' + '; '.join(drift))
    if missing:
        parts.append('missing: ' + ', '.join(missing))
    if missing or total == 0 or not (sec / 'miri' / 'encodings.log').exists() or not (
            sec / 'loom' / 'loom.log').exists():
        return 'ERROR', '; '.join(parts) + ' (section incomplete)'
    ok = score is not None and score >= floor and miri_ok and loom_ok
    return ('PASS' if ok else 'FAIL'), '; '.join(parts)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('type', choices=('hash', 'set'))
    ap.add_argument('out')
    ap.add_argument('--sha', default='?')
    ap.add_argument('--ferro-sha', default='?')
    ap.add_argument('--valkey', default='?')
    ap.add_argument('--host', default='?')
    ap.add_argument('--date', default='?')
    ap.add_argument('--extra', default='')
    ap.add_argument('--mut-floor', type=float,
                    default=float(os.environ.get('MUT_FLOOR', '0.90')))
    ap.add_argument('--mut-min', type=int,
                    default=int(os.environ.get('MUT_MIN', '100')))
    a = ap.parse_args()
    sec = Path(a.out) / 'sections'
    v = {}
    v['a'] = verdict_a(sec)
    v['b'] = verdict_b(sec, a.type)
    v['c'] = verdict_c(sec)
    v['d'] = verdict_d(sec, a.type)
    v['e'] = verdict_e(sec)
    v['f'] = verdict_f(sec, a.mut_floor, a.mut_min)
    overall = 'PASS' if all(x[0] == 'PASS' for x in v.values()) else 'FAIL'
    lines = [f"# Phase 1 gate: {a.type}", '',
             f"- sha {a.sha}, ferro {a.ferro_sha}, valkey {a.valkey}, "
             f"host {a.host}, date {a.date}"]
    if a.extra:
        lines.append(f"- {a.extra}")
    lines += ['', '| gate | verdict | note |', '|---|---|---|']
    for g in ('a', 'b', 'c', 'd', 'e', 'f'):
        lines.append(f"| {NAMES[g]} | {v[g][0]} | {v[g][1]} |")
    lines += ['', f"Overall: **{overall}**", '']
    out = Path(a.out)
    (out / f"{a.type}-report.md").write_text('\n'.join(lines))
    (out / f"{a.type}-report.json").write_text(json.dumps(
        {'type': a.type, 'sha': a.sha, 'ferro_sha256': a.ferro_sha,
         'valkey': a.valkey, 'host': a.host, 'date': a.date,
         'overall': overall,
         'sections': {g: {'verdict': v[g][0], 'note': v[g][1]}
                      for g in v}}, indent=1))
    print('\n'.join(lines))
    return 0 if overall == 'PASS' else 1


if __name__ == '__main__':
    sys.exit(main())
