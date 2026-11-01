#!/usr/bin/env python3
"""Mutation gate (H4): cargo-mutants over the crates the feature touches.

Scope (default): the changed modules — crates/keyspace/src/set.rs,
crates/server/src/set_cmds.rs — plus the encodings structures sets are
built on (listpack, hashtable, entry). Floor: >= 90% of non-equivalent
mutants killed AND an absolute minimum of 100 mutants. Baseline failure,
skipped mutants, missing output, or fewer than 100 mutants => ERROR
(never PASS). Absolute numbers are recorded.

Usage: mutation_gate.py OUT_DIR [--scope REGEX...] [--min-mutants N]
  [--floor F]
Runs cargo-mutants from the repo root, writes OUT_DIR/mutation-eval.json,
prints the summary. Exits 0 iff the floor is met. Standard library only;
run with python3 -I. Env: MUT_TIMEOUT (per-mutant cargo-mutants timeout),
MUT_JOBS (build/test jobs).
"""
import json
import os
import re
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
DEFAULT_SCOPE = [
    r'crates/keyspace/src/set\.rs$',
    r'crates/server/src/set_cmds\.rs$',
    r'crates/encodings/src/(listpack|hashtable|entry)\.rs$',
]
TEST_ARGS = ['--release', '-p', 'keyspace', '--lib', '-p', 'server', '--bin', 'server',
             '-p', 'encodings', '-p', 'encodings-oracle',
             '-E', 'not test(fuzz_one_million_ops) & not test(huge_entry)']
SUMMARY = re.compile(
    r'(?P<tested>\d+)\s+mutants?\s+tested.*?'
    r'(?P<caught>\d+)\s+caught|'
    r'caught:\s*(?P<caught2>\d+).*?missed:\s*(?P<missed>\d+)',
    re.S)
SKIP_RE = re.compile(r'(\d+)\s+skipped', re.I)


def run_mutants(out, scope):
    cmd = (['cargo', 'mutants', '--test-tool', 'nextest', '--output', str(out / 'mutants.out')]
           + [a for pat in scope for a in ('--file', pat)]
           + ['--timeout', os.environ.get('MUT_TIMEOUT', '1200'),
              '--jobs', os.environ.get('MUT_JOBS', '8')]
           + ['--'] + TEST_ARGS)
    print('+ ' + ' '.join(cmd), flush=True)
    p = subprocess.run(cmd, cwd=str(REPO), stdout=subprocess.PIPE,
                       stderr=subprocess.STDOUT, text=True)
    (out / 'cargo-mutants.log').write_text(p.stdout)
    return p.returncode, p.stdout


def parse_summary(text):
    """(tested, caught, missed, unviable, timeout, skipped) or None."""
    tested = caught = missed = unviable = timeout = skipped = None
    m = re.search(r'(\d+)\s+mutants?\s+tested', text)
    if m:
        tested = int(m.group(1))
    for name, var in (('caught', 'caught'), ('missed', 'missed'),
                      ('unviable', 'unviable'), ('timeout', 'timeout'),
                      ('skipped', 'skipped')):
        mm = re.search(r'(\d+)\s+' + name, text)
        if mm:
            if name == 'caught':
                caught = int(mm.group(1))
            elif name == 'missed':
                missed = int(mm.group(1))
            elif name == 'unviable':
                unviable = int(mm.group(1))
            elif name == 'timeout':
                timeout = int(mm.group(1))
            else:
                skipped = int(mm.group(1))
    if tested is None:
        return None
    return tested, caught or 0, missed or 0, unviable or 0, timeout or 0, skipped or 0


def main():
    ap = __import__('argparse').ArgumentParser()
    ap.add_argument('out', nargs='?')
    ap.add_argument('--scope', action='append', default=[])
    ap.add_argument('--min-mutants', type=int, default=100)
    ap.add_argument('--floor', type=float, default=0.90)
    ap.add_argument('--self-test', action='store_true')
    a = ap.parse_args()
    if a.self_test:
        good = '120 mutants tested in 10m: 108 caught, 5 missed, 4 unviable, 3 timeout'
        assert parse_summary(good) == (120, 108, 5, 4, 3, 0), parse_summary(good)
        assert parse_summary('no mutants here') is None
        print('self-test ok')
        return 0
    if not a.out:
        ap.error('OUT_DIR is required')
    out = Path(a.out)
    out.mkdir(parents=True, exist_ok=True)
    scope = a.scope or DEFAULT_SCOPE
    rc, text = run_mutants(out, scope)
    print(text[-3000:])
    parsed = parse_summary(text)
    result = {'scope': scope, 'cargo_mutants_rc': rc, 'parsed': parsed,
              'floor': a.floor, 'min_mutants': a.min_mutants}
    verdict = 'ERROR'
    note = ''
    if parsed is None:
        note = 'no parseable cargo-mutants summary (missing output)'
    else:
        tested, caught, missed, unviable, timeout, skipped = parsed
        non_equiv = tested - unviable
        rate = (caught / non_equiv) if non_equiv else 0.0
        result.update(tested=tested, caught=caught, missed=missed,
                      unviable=unviable, timeout=timeout, skipped=skipped,
                      non_equivalent=non_equiv, kill_rate=round(rate, 4))
        if rc != 0 and 'baseline' in text.lower():
            note = 'cargo-mutants baseline failed'
        elif skipped:
            note = f'{skipped} skipped mutant(s)'
        elif tested < a.min_mutants:
            note = f'only {tested} mutants (< {a.min_mutants} absolute minimum)'
        elif unviable or timeout:
            note = f'{unviable} unviable + {timeout} timeout (not clean kills)'
        elif rate >= a.floor:
            verdict = 'PASS'
            note = f'{caught}/{non_equiv} = {rate:.3f} >= {a.floor}'
        else:
            verdict = 'FAIL'
            note = f'{caught}/{non_equiv} = {rate:.3f} < floor {a.floor}'
    result.update(verdict=verdict, note=note)
    (out / 'mutation-eval.json').write_text(json.dumps(result, indent=1))
    print(f'mutation gate: {verdict} ({note})')
    return 0 if verdict == 'PASS' else 1


if __name__ == '__main__':
    sys.exit(main())
