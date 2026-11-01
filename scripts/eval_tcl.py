#!/usr/bin/env python3
"""Evaluate Phase 1 gate (a) for one type from a tcl_gate.py output directory.

Reads every tcl*/raw.log under TCL_OUT via testkit/valkey-suite/parse-results.py,
applies testkit/valkey-suite/valkey-9.1.2/exclusions/<suite>.txt, and reports
per-suite pass/fail/skip per suite and per test, enforcing:
  - every applicable (non-excluded, non-harness-skipped) test must be ok,
  - an exclusion file may cover at most 10% of its suite,
  - zero known-bug exclusions (the reason field is scanned for bug words),
  - Phase 1 features (RESP3, pub/sub, MULTI/WATCH) are flagged as
    "expires at Phase 1 close".

Usage: eval_tcl.py --type hash|set --tcl-out DIR --exclusions DIR
         [--valkey-tree DIR] [--out DIR] [--self-test]
Exits 0 when the type's suites pass, 1 otherwise. Always writes JSON (and
prints markdown) so a failing baseline is still a complete report.
"""
import argparse
import importlib.util
import json
import re
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
SUITE = REPO / 'testkit/valkey-suite'

# Type suites first, then the shared suites whose whole-suite numbers stand in
# for the type-relevant tests (tcl_gate.py has no per-test type slicing; the
# report says so). unit/scan and the rdb/aof integration suites are NOT run by
# tcl_gate.py and are reported as NOT COVERED.
TYPE_SUITES = {
    'hash': ['unit/type/hash', 'unit/hashexpire',
             'integration/convert-ziplist-hash-on-load',
             'integration/convert-zipmap-hash-on-load'],
    'set': ['unit/type/set'],
}
SHARED_SUITES = ['unit/keyspace', 'unit/expire', 'unit/dump']
NOT_COVERED = ['unit/scan', 'integration/rdb', 'integration/aof']
EXCLUSION_FILE = {
    'unit/type/hash': 'hash.txt',
    'unit/hashexpire': 'hashexpire.txt',
    'integration/convert-ziplist-hash-on-load': 'convert-hash.txt',
    'integration/convert-zipmap-hash-on-load': 'convert-hash.txt',
    'unit/type/set': 'set.txt',
    'unit/keyspace': 'keyspace.txt',
    'unit/expire': 'expire.txt',
    'unit/dump': 'dump.txt',
}
# e-debug individual tests seen (pass + skip) from
# testkit/valkey-suite/valkey-9.1.2/summary.md: the suite-size denominator for
# the 10% rule when the Valkey tree is unavailable for a direct count.
SUMMARY_SIZES = {
    'unit/type/hash': 85, 'unit/hashexpire': 244, 'unit/type/set': 119,
    'unit/keyspace': 60, 'unit/expire': 78, 'unit/dump': 31, 'unit/scan': 25,
}
TCL_FILE = {
    'unit/type/hash': 'tests/unit/type/hash.tcl',
    'unit/hashexpire': 'tests/unit/hashexpire.tcl',
    'unit/type/set': 'tests/unit/set.tcl',
    'unit/keyspace': 'tests/unit/keyspace.tcl',
    'unit/expire': 'tests/unit/expire.tcl',
    'unit/dump': 'tests/unit/dump.tcl',
    'unit/scan': 'tests/unit/scan.tcl',
    'integration/convert-ziplist-hash-on-load':
        'tests/integration/convert-ziplist-hash-on-load.tcl',
    'integration/convert-zipmap-hash-on-load':
        'tests/integration/convert-zipmap-hash-on-load.tcl',
}
BUG_WORDS = re.compile(
    r'bug|wrong|crash|incorrect|broken|fail|diverge|regress|panic|corrupt|leak|hang|assert',
    re.I)
# Features inside the Phase 1 scope: these exclusions expire at Phase 1 close.
P1_FEATURES = re.compile(r'resp3|pub.?sub|multi|watch', re.I)


def load_parser():
    spec = importlib.util.spec_from_file_location('parse_results', SUITE / 'parse-results.py')
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


# The exclusion-file reader is shared with the skipfile generator so the
# format has one definition (scripts/gen_skipfile.py, loaded by path: -I
# runs do not put the script directory on sys.path).
def _load_gen():
    spec = importlib.util.spec_from_file_location(
        'gen_skipfile', Path(__file__).resolve().parent / 'gen_skipfile.py')
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


read_exclusions = _load_gen().read_exclusions


def suite_size(unit, tree):
    """(size, source): direct `test {` count from the Valkey tree when
    available, else the summary.md e-debug census, else None."""
    if tree is not None and unit in TCL_FILE:
        p = Path(tree) / TCL_FILE[unit]
        if p.exists():
            n = sum(1 for ln in p.read_text(errors='replace').splitlines()
                    if re.match(r'^\s*test\s*\{', ln))
            if n:
                return n, f'{TCL_FILE[unit]} test-block count'
    if unit in SUMMARY_SIZES:
        return SUMMARY_SIZES[unit], 'summary.md e-debug census (pass+skip)'
    return None, 'unknown (no tree, no census)'


def evaluate(records, suites, excl_dir, tree):
    pr_suites = {}
    for unit in suites:
        recs = [r for r in records if r['unit'] == unit]
        excl_path = excl_dir / EXCLUSION_FILE[unit] if unit in EXCLUSION_FILE else None
        excl = read_exclusions(excl_path) if excl_path is not None and excl_path.exists() else []
        by_name = {}
        for t, f, k in excl:
            by_name.setdefault(t, []).append((f, k))
        size, size_src = suite_size(unit, tree)
        excluded_names = set(by_name)
        passed, failed, xskip, hskip, stale_pass = [], [], [], [], []
        for r in recs:
            if r['scope'] == 'block':
                hskip.append(r)
            elif r['result'] in ('err', 'exception', 'timeout'):
                # A failing test is always a failure, even when named in the
                # exclusion file (a stale exclusion hides nothing).
                failed.append(r)
            elif r['test'] in excluded_names and r['result'] == 'skip':
                xskip.append(r)
            elif r['result'] == 'ok':
                passed.append(r)
                if r['test'] in excluded_names:
                    stale_pass.append(r['test'])
            else:
                hskip.append(r)
        # Excluded names that never appeared in the run (fully skipped by the
        # runner's skipfile, so no record exists) still count as excluded.
        seen = {r['test'] for r in recs}
        silent = sorted(n for n in excluded_names if n not in seen)
        nexcl = len(excluded_names)
        pct = (100.0 * nexcl / size) if size else None
        bug_lines = [(t, f, k) for t, fs in by_name.items() for f, k in fs if BUG_WORDS.search(f)]
        expiring = [(t, f, k) for t, fs in by_name.items() for f, k in fs if P1_FEATURES.search(f)]
        verdict = 'PASS'
        reasons = []
        if failed:
            verdict = 'FAIL'
            reasons.append(f"{len(failed)} applicable test(s) not ok")
        if bug_lines:
            verdict = 'FAIL'
            reasons.append(f"{len(bug_lines)} exclusion line(s) name a bug, not a missing feature")
        if size is None:
            verdict = 'INCOMPLETE' if verdict == 'PASS' else verdict
            reasons.append('suite size unknown: 10% rule unenforceable')
        elif pct is not None and pct > 10.0:
            verdict = 'FAIL'
            reasons.append(f'exclusions cover {pct:.1f}% of the suite (> 10%)')
        if not recs:
            verdict = 'INCOMPLETE' if verdict == 'PASS' else verdict
            reasons.append('suite did not run (no records)')
        pr_suites[unit] = {
            'records': len(recs), 'pass': len(passed),
            'fail': [(r['test'], r['result'], r['detail'][:200]) for r in failed],
            'fail_stale_excluded': sorted({r['test'] for r in failed} & excluded_names),
            'pass_despite_excluded': sorted(set(stale_pass)),
            'excluded_skip': len(xskip), 'harness_skip': len(hskip),
            'exclusion_names': nexcl, 'excluded_silent': silent,
            'suite_size': size, 'suite_size_src': size_src,
            'excluded_pct': round(pct, 2) if pct is not None else None,
            'bug_lines': bug_lines, 'expires_at_phase1_close': expiring,
            'verdict': verdict, 'reasons': reasons,
        }
    return pr_suites


def self_test():
    import tempfile
    d = Path(tempfile.mkdtemp())
    (d / 'e.txt').write_text('Some test | RESP3 | Phase-1b\nBuggy test | wrong reply (bug) | #1\n')
    ex = read_exclusions(d / 'e.txt')
    assert len(ex) == 2
    try:
        (d / 'bad.txt').write_text('no pipes here\n')
        read_exclusions(d / 'bad.txt')
        raise SystemExit('accepted a bad exclusion line')
    except ValueError:
        pass
    # Integration raw logs need the directory-derived default unit, as in
    # main(): parse-results.py only auto-attributes unit/ suites.
    idir = d / 'tcl-convert-ziplist-hash-on-load'
    idir.mkdir()
    (idir / 'raw.log').write_text(
        'Testing integration/convert-ziplist-hash-on-load\n'
        '[ok]: RDB load ziplist hash: converts to listpack (1 ms)\n')
    pr = load_parser()
    got = pr.parse(idir / 'raw.log', default_unit='integration/convert-ziplist-hash-on-load')
    assert len(got) == 1 and got[0]['unit'] == 'integration/convert-ziplist-hash-on-load', got
    plain = pr.parse(idir / 'raw.log')
    assert len(plain) == 1 and plain[0]['unit'] == '', plain
    recs = [
        {'unit': 'unit/type/set', 'test': 'Some test', 'result': 'skip',
         'scope': 'test', 'detail': 'x', 'occurrence': 1},
        {'unit': 'unit/type/set', 'test': 'Real test', 'result': 'ok',
         'scope': 'test', 'detail': 'x', 'occurrence': 1},
        {'unit': 'unit/type/set', 'test': 'Broken test', 'result': 'err',
         'scope': 'test', 'detail': 'boom', 'occurrence': 1},
        {'unit': 'unit/type/set', 'test': 'Stale fail', 'result': 'err',
         'scope': 'test', 'detail': 'boom', 'occurrence': 1},
        {'unit': 'unit/type/set', 'test': 'Stale pass', 'result': 'ok',
         'scope': 'test', 'detail': 'x', 'occurrence': 1},
    ]
    (d / 'set.txt').write_text('Some test | RESP3 | Phase-1b\nStale fail | RESP3 | P1:RESP3\nStale pass | RESP3 | P1:RESP3\n')
    got = evaluate(recs, ['unit/type/set'], d, None)
    s = got['unit/type/set']
    assert s['pass'] == 2 and len(s['fail']) == 2 and s['verdict'] == 'FAIL', s
    assert s['fail_stale_excluded'] == ['Stale fail'], s
    assert s['pass_despite_excluded'] == ['Stale pass'], s
    assert s['suite_size'] == 119 and s['suite_size_src'].startswith('summary.md'), s
    assert s['expires_at_phase1_close'][0][0] == 'Some test', s
    (d / 'set.txt').write_text('Some test | RESP3 | Phase-1b\nBroken test | crash on load (bug) | #2\n')
    got = evaluate(recs, ['unit/type/set'], d, None)
    assert got['unit/type/set']['verdict'] == 'FAIL'
    assert len(got['unit/type/set']['bug_lines']) == 1
    print('self-test ok')


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--type', required=False, default=None, choices=('hash', 'set'))
    ap.add_argument('--tcl-out', required=False, default=None)
    ap.add_argument('--exclusions', required=False, default=None)
    ap.add_argument('--valkey-tree', default=None)
    ap.add_argument('--out', default=None)
    ap.add_argument('--self-test', action='store_true')
    a = ap.parse_args()
    if a.self_test:
        return self_test()
    if not (a.type and a.tcl_out and a.exclusions):
        ap.error('--type, --tcl-out and --exclusions are required')
    pr = load_parser()
    tcl_out, excl_dir = Path(a.tcl_out), Path(a.exclusions)
    records = []
    for raw in sorted(tcl_out.glob('tcl*/raw.log')):
        # parse-results.py only auto-attributes unit/ suites from the log's
        # own "Testing ..." lines; the integration suites tcl_gate.py runs
        # in their own invocations need the explicit default, mirroring
        # tcl_gate.py's run_corrupt_dump/run_convert_hash callers.
        stem = raw.parent.name
        default = ''
        if stem.startswith('tcl-convert-') or stem == 'tcl-corrupt-dump':
            default = 'integration/' + stem.removeprefix('tcl-')
        records += pr.parse(raw, default_unit=default)
    suites = TYPE_SUITES[a.type] + SHARED_SUITES
    by_suite = evaluate(records, suites, excl_dir, a.valkey_tree)
    by_suite['NOT_COVERED'] = {
        'suites': NOT_COVERED,
        'note': 'tcl_gate.py does not run unit/scan or the rdb/aof integration suites; '
                'gate (a) cannot pass for the type until they are covered.',
    }
    verdict = 'PASS'
    if any(s.get('verdict') == 'FAIL' for s in by_suite.values() if isinstance(s, dict) and 'verdict' in s):
        verdict = 'FAIL'
    elif any(s.get('verdict') == 'INCOMPLETE' for s in by_suite.values() if isinstance(s, dict) and 'verdict' in s):
        verdict = 'INCOMPLETE'
    # unit/scan and the rdb/aof integration suites are not run by tcl_gate.py,
    # so gate (a) cannot pass yet even when every run suite is green.
    out = {'type': a.type, 'suites': by_suite, 'tcl_verdict': 'FAIL',
           'tcl_note': ('suite verdicts: ' + verdict + '; gate (a) FAILs until unit/scan '
                        'and the rdb/aof integration suites are covered')}
    lines = [f"# Tcl gate (a): {a.type}", '']
    for unit in suites:
        s = by_suite[unit]
        lines.append(f"## {unit}: {s['verdict']}")
        lines.append(f"- records {s['records']}: pass {s['pass']}, fail {len(s['fail'])}, "
                     f"excluded-skip {s['excluded_skip']}, harness-skip {s['harness_skip']}")
        lines.append(f"- exclusions {s['exclusion_names']}/{s['suite_size']} "
                     f"({s['excluded_pct']}%) [{s['suite_size_src']}]")
        for t, r, det in s['fail'][:10]:
            lines.append(f"- FAIL {r}: {t} ({det})")
        for t in s['fail_stale_excluded']:
            lines.append(f"- FAIL despite exclusion (stale exclusion): {t}")
        for t in s['pass_despite_excluded'][:10]:
            lines.append(f"- passes despite exclusion (drop the line): {t}")
        for t, f, k in s['bug_lines']:
            lines.append(f"- BUG-EXCLUSION: {t} | {f} | {k}")
        for t, f, k in s['expires_at_phase1_close']:
            lines.append(f"- expires at Phase 1 close: {t} | {f} | {k}")
        if s['reasons']:
            lines.append('- ' + '; '.join(s['reasons']))
        lines.append('')
    lines.append(f"Overall (a): **{out['tcl_verdict']}** ({out['tcl_note']})")
    md = '\n'.join(lines) + '\n'
    if a.out:
        o = Path(a.out)
        o.mkdir(parents=True, exist_ok=True)
        (o / 'tcl_eval.json').write_text(json.dumps(out, indent=1))
        (o / 'tcl_eval.md').write_text(md)
    print(md)
    return 1  # gate (a) cannot pass before scan/rdb/aof coverage exists


if __name__ == '__main__':
    sys.exit(main())
