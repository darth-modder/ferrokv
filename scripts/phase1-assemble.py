#!/usr/bin/env python3
"""Assemble one per-type Phase 1 gate report from finished section outputs.

Recovery/completion helper that mirrors the report block of
scripts/phase1-gate.sh without re-running any section: verdicts and notes
are passed explicitly (the caller derives them from the section logs with
the same checks the gate runner uses), and this script only formats the
markdown + JSON report. Usage:

  phase1-assemble.py TYPE OUT_DIR --sha S --ferro-sha F --valkey V --host H
    --date D --extra E --verdict a:FAIL --note a:"..." ... (one pair per gate)

Writes OUT_DIR/TYPE-report.md and OUT_DIR/TYPE-report.json. Exits 0 only
when every section verdict is PASS (a failing baseline still writes the
complete report).
"""
import argparse
import json
import sys
from pathlib import Path

GATES = ['a', 'b', 'c', 'd', 'e', 'f']
NAMES = {'a': '(a) Tcl', 'b': '(b) differential', 'c': '(c) memory',
         'd': '(d) perf', 'e': '(e) BGSAVE', 'f': '(f) safety/process'}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('type')
    ap.add_argument('out')
    ap.add_argument('--sha', default='?')
    ap.add_argument('--ferro-sha', default='?')
    ap.add_argument('--valkey', default='?')
    ap.add_argument('--host', default='?')
    ap.add_argument('--date', default='?')
    ap.add_argument('--extra', default='')
    ap.add_argument('--verdict', action='append', default=[])
    ap.add_argument('--note', action='append', default=[])
    a = ap.parse_args()
    verdict = dict(v.split(':', 1) for v in a.verdict)
    note = dict(v.split(':', 1) for v in a.note)
    for g in GATES:
        verdict.setdefault(g, 'ERROR')
        note.setdefault(g, 'not reported')
    overall = 'PASS' if all(verdict[g] == 'PASS' for g in GATES) else 'FAIL'
    lines = [f"# Phase 1 gate: {a.type}", '',
             f"- sha {a.sha}, ferro {a.ferro_sha}, valkey {a.valkey}, "
             f"host {a.host}, date {a.date}"]
    if a.extra:
        lines.append(f"- {a.extra}")
    lines += ['', '| gate | verdict | note |', '|---|---|---|']
    for g in GATES:
        lines.append(f"| {NAMES[g]} | {verdict[g]} | {note[g]} |")
    lines += ['', f"Overall: **{overall}**", '']
    out = Path(a.out)
    (out / f"{a.type}-report.md").write_text('\n'.join(lines))
    (out / f"{a.type}-report.json").write_text(json.dumps(
        {'type': a.type, 'sha': a.sha, 'ferro_sha256': a.ferro_sha,
         'valkey': a.valkey, 'host': a.host, 'date': a.date,
         'overall': overall,
         'sections': {g: {'verdict': verdict[g], 'note': note[g]}
                      for g in GATES}}, indent=1))
    print('\n'.join(lines))
    return 0 if overall == 'PASS' else 1


if __name__ == '__main__':
    sys.exit(main())
