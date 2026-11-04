#!/usr/bin/env python3
"""Evaluate Phase 1 gate (a) for one type from a tcl_gate.py output directory.

Reads every tcl*/raw.log under TCL_OUT via testkit/valkey-suite/parse-results.py,
loads the control applicable lists
(testkit/valkey-suite/valkey-9.1.2/applicable-debug.txt for unit suites
plus applicable-integration-debug.txt for the integration suites —
each a `unit<TAB>occurrence<TAB>name` row per Valkey control run, N2/N6),
and applies testkit/valkey-suite/valkey-9.1.2/exclusions/<suite>.txt.
Verdict rules (gate C1/C3, findings M4-M8):

- every applicable occurrence must be `ok` or be covered by an exclusion
  line (coverage counts occurrences, denominator = applicable occurrences);
- a suite in the Phase 1 set with no control census FAILs and never
  PASSes (N2);
- a record with err/exception/timeout, a harness/tag skip of an applicable
  test that is not excluded, a bug-class or replication-class exclusion
  line, an expiring (Phase 1 scope) line, an orphan exclusion line, or
  coverage > 10% makes the suite FAIL;
- an applicable occurrence with no record, or skipped for a pure harness
  reason (external server, large memory, other server, harness block),
  makes the suite INCOMPLETE;
- otherwise the suite PASSes. Gate (a) PASSes only when every suite —
  including unit/scan and the rdb/aof integration suites — PASSes
  (H1: data-driven, never hardcoded).

Usage: eval_tcl.py --type hash|set --tcl-out DIR --exclusions DIR [--out DIR]
    [--self-test]
Exits 0 when the type's gate (a) passes, 1 otherwise. Always writes JSON
(and prints markdown) so a failing baseline is still a complete report.
"""
import argparse
import importlib.util
import json
import re
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
SUITE = REPO / 'testkit/valkey-suite'
VER = SUITE / 'valkey-9.1.2'

# Type suites first, then the shared suites whose whole-suite numbers stand in
# for the type-relevant tests (tcl_gate.py has no per-test type slicing; the
# report says so). unit/scan and the rdb/aof integration suites are NOT run by
# tcl_gate.py; they are evaluated as NOT COVERED (data-driven INCOMPLETE)
# until the runner covers them.
TYPE_SUITES = {
    'hash': ['unit/type/hash', 'unit/hashexpire',
             'integration/convert-ziplist-hash-on-load',
             'integration/convert-zipmap-hash-on-load'],
    'set': ['unit/type/set'],
}
SHARED_SUITES = ['unit/keyspace', 'unit/expire', 'unit/dump', 'unit/multi',
                 'integration/corrupt-dump']
NOT_COVERED = ['unit/scan', 'integration/rdb', 'integration/aof']
EXCLUSION_FILE = {
    'unit/type/hash': 'hash.txt',
    'unit/hashexpire': 'hashexpire.txt',
    'unit/type/set': 'set.txt',
    'unit/keyspace': 'keyspace.txt',
    'unit/expire': 'expire.txt',
    'unit/dump': 'dump.txt',
    'unit/multi': 'multi.txt',
    'unit/scan': 'scan.txt',
    'integration/corrupt-dump': 'corrupt-dump.txt',
    'integration/convert-ziplist-hash-on-load': 'convert-ziplist-hash-on-load.txt',
    'integration/convert-zipmap-hash-on-load': 'convert-zipmap-hash-on-load.txt',
    'integration/rdb': 'rdb.txt',
    'integration/aof': 'aof.txt',
}
APPLICABLE = VER / 'applicable-debug.txt'
# Control census for the integration suites tcl_gate.py runs with their own
# servers (N2/N6): produced by a Valkey control run like any other suite
# (unit rows stay in applicable-debug.txt).
APPLICABLE_INT = VER / 'applicable-integration-debug.txt'

BUG_WORDS = re.compile(
    r'\b(bug|wrong|crash|incorrect|broken|fail\w*|diverge|regress|panic|corrupt|leak|hang|assert|unskip|inspect|verify on PC)\b',
    re.I)
# Reasons that name a missing feature even though they contain a bug word.
BENIGN_REASONS = ('RDB corrupt-payload validation',)
# Exclusion lines whose reason mentions replication/propagation are rejected,
# except the replica-side tests kept by gate (a) C2. A test that ABORTS its
# suite under the new runner (client exception kills runtest, the file's tail
# never runs) is still excludable: the line is valid when its reason names
# the REAL missing feature/command (runtime AOF toggle, PUBLISH, scripting,
# streams, ...) rather than the replication stream itself. Such abort lines
# carry no replication/propagation word in the reason, so this check accepts
# them unchanged; the self-test pins that acceptance test by test.
REPLICATION_WORDS = re.compile(r'replicat|propagat', re.I)
REPLICA_OK = frozenset({
    'MULTI / EXEC with REPLICAOF',
    'exec with write commands and state change',
    'exec with read commands and stale replica state change',
})
# Phase 1 scope (exit gates page): an exclusion line in this set is reported
# as expiring and FAILs the Phase 1 gate (C3). Lua is NOT in the set.
P1_EXPIRE_TICKET = re.compile(r'^P1:')
P1_EXPIRE_FEATURE = re.compile(r'\b(resp3|pub.?sub|multi|watch(?!dog)|zset)\b', re.I)
# Harness conditions: the harness could not run the test at all (as opposed
# to a tag denial the gate chose, or a failure). Missing/INCOMPLETE, not FAIL.
HARNESS_REASONS = ('Not supported on external server', 'large memory flag not provided',
                   'Other server path not provided')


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


def load_applicable(path):
    """{unit: [(occurrence, name)]} from the control applicable list."""
    out = {}
    for ln, line in enumerate(Path(path).read_text().splitlines(), 1):
        if not line.strip():
            continue
        fields = line.split('\t')
        if len(fields) != 3:
            raise ValueError(f'{path}:{ln}: expected unit<TAB>occurrence<TAB>name')
        unit, occ, name = fields[0], int(fields[1]), fields[2]
        out.setdefault(unit, []).append((occ, name))
    return out


def load_all_applicable():
    """Unit rows plus the integration census (N2/N6). A missing integration
    census file is not silently empty: the suites then have no census and
    FAIL per the no-census rule in evaluate()."""
    out = load_applicable(APPLICABLE)
    if APPLICABLE_INT.exists():
        for unit, occs in load_applicable(APPLICABLE_INT).items():
            out.setdefault(unit, []).extend(occs)
    return out


def is_expiring(feature, ticket):
    return bool(P1_EXPIRE_TICKET.match(ticket) or P1_EXPIRE_FEATURE.search(feature))


def is_bug(reason):
    return bool(BUG_WORDS.search(reason)) and not reason.startswith(BENIGN_REASONS)


def is_replication_violation(test, reason):
    return bool(REPLICATION_WORDS.search(reason)) and test not in REPLICA_OK


def evaluate(records, suites, excl_dir, applicable):
    pr_suites = {}
    by_unit_name = {}
    for r in records:
        by_unit_name.setdefault((r['unit'], r['test']), []).append(r)
    for unit in suites:
        appl = applicable.get(unit, [])
        excl_name = EXCLUSION_FILE.get(unit)
        if excl_name is not None:
            excl_path = excl_dir / excl_name
            if not excl_path.exists():
                raise ValueError(f'missing exclusion file for {unit}: {excl_path} (M7: not skipped silently)')
            excl = read_exclusions(excl_path)
        else:
            excl = []
        by_name = {}
        for t, f, k in excl:
            by_name.setdefault(t, []).append((f, k))
        excluded_names = set(by_name)

        ctl_occs = {}
        for occ, name in appl:
            ctl_occs.setdefault(name, []).append(occ)
        # M5: every exclusion line must match an applicable occurrence or a
        # run record; otherwise it names nothing and is rejected.
        orphans = sorted(t for t in excluded_names
                         if t not in ctl_occs and (unit, t) not in by_unit_name)
        # Coverage counts occurrences (M5): excluded applicable occurrences
        # over all applicable occurrences (M4: control denominator).
        nexcl_occ = sum(len(occs) for name, occs in ctl_occs.items() if name in excluded_names)
        nappl_occ = sum(len(occs) for occs in ctl_occs.values())
        pct = (100.0 * nexcl_occ / nappl_occ) if nappl_occ else None

        passed, failed, xskip, hskip = [], [], [], []
        missing, extra_ok, extra_skip, extra_fail = [], [], [], []
        stale_fail, stale_pass = [], []
        ctl_names = set(ctl_occs)
        run_names = {t for (u, t) in by_unit_name if u == unit}
        for name in sorted(ctl_names | run_names):
            recs = sorted(by_unit_name.get((unit, name), []), key=lambda r: r['occurrence'])
            if name in excluded_names:
                xskip.extend(r for r in recs if r['result'] == 'skip')
                hskip.extend(r for r in recs if r['result'] not in ('skip', 'ok')
                            and r['result'] not in ('err', 'exception', 'timeout'))
                for r in recs:
                    if r['result'] in ('err', 'exception', 'timeout'):
                        failed.append(r)
                        stale_fail.append(name)
                    elif r['result'] == 'ok':
                        passed.append(r)
                        stale_pass.append(name)
                continue
            if name not in ctl_occs:
                # Newer than the control census: ok is bonus, err is honest.
                for r in recs:
                    if r['result'] == 'ok':
                        extra_ok.append(r)
                    elif r['result'] in ('err', 'exception', 'timeout'):
                        failed.append(r)
                        extra_fail.append(name)
                    else:
                        extra_skip.append(r)
                continue
            want = sorted(ctl_occs[name])
            have_ok = sorted(r['occurrence'] for r in recs if r['result'] == 'ok')
            have_bad = [r for r in recs if r['result'] in ('err', 'exception', 'timeout')]
            have_skip = [r for r in recs if r['result'] == 'skip' or r['scope'] == 'block']
            have_any = {r['occurrence'] for r in recs}
            missing_occs = sorted(set(want) - have_any)
            if have_bad:
                failed.extend(have_bad)
            if have_skip:
                # C-1: every wanted occurrence must be ok. Any present
                # skip/block record over an applicable test fails the
                # covered occurrence even when no occurrence is missing:
                # a pure harness skip leaves it INCOMPLETE, a gate-chosen
                # tag denial FAILs it.
                harness = all(
                    r['scope'] == 'block'
                    or r.get('tag') in ('external:skip', 'large-memory', 'needs:other-server')
                    or r.get('reason') in HARNESS_REASONS
                    or r['detail'] in HARNESS_REASONS for r in have_skip)
                if harness:
                    hskip.extend(have_skip)
                else:
                    failed.extend(have_skip)
            if missing_occs:
                missing.append((name, missing_occs))
            passed.extend(r for r in recs if r['result'] == 'ok')

        bug_lines = [(t, f, k) for t, fs in by_name.items() for f, k in fs if is_bug(f)]
        repl_lines = [(t, f, k) for t, fs in by_name.items() for f, k in fs
                      if is_replication_violation(t, f)]
        expiring = [(t, f, k) for t, fs in by_name.items() for f, k in fs if is_expiring(f, k)]
        verdict = 'PASS'
        reasons = []
        if failed or extra_fail:
            verdict = 'FAIL'
            reasons.append(f"{len(failed)} applicable test occurrence(s) not ok")
        if bug_lines:
            verdict = 'FAIL'
            reasons.append(f"{len(bug_lines)} exclusion line(s) name a bug, not a missing feature")
        if repl_lines:
            verdict = 'FAIL'
            reasons.append(f"{len(repl_lines)} exclusion line(s) mention replication/propagation outside the 3 replica-side tests")
        if expiring:
            verdict = 'FAIL'
            reasons.append(f"{len(expiring)} exclusion line(s) expire at Phase 1 close (Phase 1 scope)")
        if orphans:
            verdict = 'FAIL'
            reasons.append(f"{len(orphans)} exclusion line(s) match no applicable test and no run record")
        if pct is not None and pct > 10.0:
            verdict = 'FAIL'
            reasons.append(f'exclusions cover {pct:.1f}% of applicable occurrences (> 10%)')
        if verdict == 'PASS' and (missing or hskip):
            verdict = 'INCOMPLETE'
            bits = []
            if missing:
                n = sum(len(o) for _, o in missing)
                bits.append(f'{n} applicable occurrence(s) with no record')
            if hskip:
                bits.append(f'{len(hskip)} applicable occurrence(s) skipped by the harness')
            reasons.append('; '.join(bits))
        if verdict == 'PASS' and not nappl_occ and not run_names:
            verdict = 'INCOMPLETE'
            reasons.append('suite did not run (no records, no applicable list)')
        # N2: a suite in the Phase 1 set with no control census FAILs; it
        # never PASSes (without a census the <=10% rule cannot be applied
        # and "fully ran" is unverifiable).
        if not appl:
            if verdict != 'FAIL':
                verdict = 'FAIL'
            reasons.append('no control census for this suite (N2: never PASSes without one)')
        pr_suites[unit] = {
            'records': sum(len(v) for (u, _), v in by_unit_name.items() if u == unit),
            'pass': len(passed) + len(extra_ok),
            'fail': [(r['test'], r['result'], r['detail'][:200]) for r in failed],
            'fail_stale_excluded': sorted(set(stale_fail)),
            'pass_despite_excluded': sorted(set(stale_pass)),
            'excluded_skip': len(xskip), 'harness_skip': len(hskip),
            'missing': [(t, o) for t, o in missing],
            'extra_ok': len(extra_ok), 'extra_skip': len(extra_skip),
            'exclusion_names': len(excluded_names),
            'excluded_occurrences': nexcl_occ,
            'applicable_occurrences': nappl_occ,
            'excluded_pct': round(pct, 2) if pct is not None else None,
            'bug_lines': bug_lines, 'replication_lines': repl_lines,
            'expires_at_phase1_close': expiring,
            'orphan_lines': orphans,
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

    # H1 fixture: an all-green run over every suite (including NOT_COVERED)
    # must evaluate to PASS, proving the verdict path is data-driven.
    allo = TYPE_SUITES['hash'] + TYPE_SUITES['set'] + SHARED_SUITES + NOT_COVERED
    applicable = {}
    recs = []
    occ = 1
    for unit in allo:
        applicable[unit] = [(occ, f'{unit} green test')]
        recs.append({'unit': unit, 'test': f'{unit} green test', 'result': 'ok',
                     'scope': 'test', 'detail': 'x', 'reason': '', 'tag': '',
                     'occurrence': occ})
    exdir = d / 'excl'
    exdir.mkdir()
    for fn in set(EXCLUSION_FILE.values()):
        (exdir / fn).write_text('')
    out = evaluate(recs, allo, exdir, applicable)
    assert all(s['verdict'] == 'PASS' for s in out.values()), out
    assert all(s['reasons'] == [] for s in out.values()), out

    # C1: every applicable occurrence must be ok or excluded.
    applicable = {'unit/type/set': [(1, 'Real test'), (1, 'Skipped test'), (2, 'Skipped test'),
                                    (1, 'Missing test'), (1, 'Err test')]}

    def rec(test, result, occurrence=1, scope='test', reason='', tag='', detail='x'):
        return {'unit': 'unit/type/set', 'test': test, 'result': result,
                'scope': scope, 'detail': detail, 'reason': reason, 'tag': tag,
                'occurrence': occurrence}
    recs = [rec('Real test', 'ok'),
            rec('Skipped test', 'skip', occurrence=1),
            rec('Err test', 'err', detail='boom')]
    (exdir / 'set.txt').write_text('')
    out = evaluate(recs, ['unit/type/set'], exdir, applicable)
    s = out['unit/type/set']
    assert s['verdict'] == 'FAIL', s  # err record fails the suite
    assert s['missing'] == [('Missing test', [1]), ('Skipped test', [2])], s
    # Excluding the skipped name covers all its occurrences (M5).
    (exdir / 'set.txt').write_text('Skipped test | streams (missing type) | P1b:streams\n')
    out = evaluate(recs, ['unit/type/set'], exdir, applicable)
    s = out['unit/type/set']
    assert [t for t, _ in s['missing']] == ['Missing test'], s
    assert s['excluded_occurrences'] == 2 and s['applicable_occurrences'] == 5, s
    assert s['excluded_pct'] == 40.0, s
    # An orphan exclusion line fails the suite (M5).
    (exdir / 'set.txt').write_text('Skipped test | streams (missing type) | P1b:streams\nNo such test | streams | P1b:streams\n')
    out = evaluate(recs, ['unit/type/set'], exdir, applicable)
    assert out['unit/type/set']['verdict'] == 'FAIL', out
    assert out['unit/type/set']['orphan_lines'] == ['No such test'], out
    # A bug-class reason fails the suite ('failure', 'inspect', 'unskip'
    # and 'verify on PC' all count: they describe a failure to look at).
    (exdir / 'set.txt').write_text('Skipped test | copy failed here (bug) | #9\n')
    out = evaluate(recs, ['unit/type/set'], exdir, applicable)
    assert len(out['unit/type/set']['bug_lines']) == 1, out
    (exdir / 'set.txt').write_text('Skipped test | inspect the failure | post-P1:copy\n')
    out = evaluate(recs, ['unit/type/set'], exdir, applicable)
    assert len(out['unit/type/set']['bug_lines']) == 1, out
    # H2: the SPOP/COPY "verify on PC ... unskip and inspect" lines are
    # bug-class, and the MULTI guard lines expire at Phase 1 close.
    assert is_bug('MULTI+SPOP interaction (verify on PC: SPOP exists, unskip and inspect the failure)')
    assert is_bug('COPY for listpack hash encoding (verify on PC: COPY exists, unskip and inspect the failure)')
    assert is_expiring('MULTI CMD_NO_MULTI guard for SAVE', 'post-P1:multi-strictness')
    assert is_expiring('CLIENT REPLY command plus MULTI guards', 'post-P1:multi-strictness')
    # A replication reason outside the 3 replica-side tests fails (C2).
    (exdir / 'set.txt').write_text('Skipped test | replication stream | post-P1:replication\n')
    out = evaluate(recs, ['unit/type/set'], exdir, applicable)
    assert len(out['unit/type/set']['replication_lines']) == 1, out
    # C2 abort exclusions: every suite-aborting test re-added with a REAL
    # missing-feature reason (no replication/propagation word) is accepted
    # by the check — present in its exclusion file, bug-free, not expiring,
    # not a replication line — while a bare replication-stream reason for
    # the same tests still fails.
    abort_lines = [
        ('expire.txt', 'SET - use KEEPTTL option, TTL should not be removed after loadaof'),
        ('expire.txt', 'GETEX use of PERSIST option should remove TTL after loadaof'),
        ('expire.txt', 'Import mode should forbid lazy expiration'),
        ('expire.txt', 'Active expiration triggers hashtable shrink'),
        ('multi.txt', 'MULTI propagation of PUBLISH'),
        ('multi.txt', 'MULTI propagation of SCRIPT LOAD'),
        ('multi.txt', 'MULTI propagation of EVAL'),
        ('multi.txt', 'MULTI propagation of SCRIPT FLUSH'),
        ('multi.txt', 'MULTI propagation of XREADGROUP'),
    ]
    by_file = {}
    for fn, test in abort_lines:
        by_file.setdefault(fn, []).append(test)
    for fn, tests in by_file.items():
        excl = {t: (f, k) for t, f, k in read_exclusions(
            REPO / 'testkit/valkey-suite/valkey-9.1.2/exclusions' / fn)}
        for t in tests:
            assert t in excl, (fn, t)
            f, k = excl[t]
            assert not is_bug(f), (fn, t, f)
            # pub/sub is Phase 1 scope: its abort line must expire (C3);
            # the other aborters name post-P1 features and do not.
            if t == 'MULTI propagation of PUBLISH':
                assert is_expiring(f, k), (fn, t, f, k)
            else:
                assert not is_expiring(f, k), (fn, t, f, k)
            assert not is_replication_violation(t, f), (fn, t, f)
    for t in by_file['multi.txt']:
        assert is_replication_violation(t, 'replication stream'), (t,)
    # A Phase 1 scope reason expires and fails the Phase 1 gate (C3).
    (exdir / 'set.txt').write_text('Skipped test | zset commands (missing type) | P1:zset\n')
    out = evaluate(recs, ['unit/type/set'], exdir, applicable)
    s = out['unit/type/set']
    assert len(s['expires_at_phase1_close']) == 1 and s['verdict'] == 'FAIL', s
    # C-1: a same-occurrence skip of an applicable test is never a PASS:
    # a tag-denial skip FAILs, a harness skip is INCOMPLETE.
    for tag, reason, want_verdict in (
            ('', 'denied by tag', 'FAIL'),
            ('external:skip', '', 'INCOMPLETE')):
        a1 = {'unit/type/set': [(1, 'X')]}
        r1 = [rec('X', 'skip', occurrence=1, tag=tag, reason=reason)]
        (exdir / 'set.txt').write_text('')
        o1 = evaluate(r1, ['unit/type/set'], exdir, a1)
        assert o1['unit/type/set']['verdict'] == want_verdict, (tag, o1)
    # N2: a suite with no control census FAILs and never PASSes — even
    # with an all-ok run log (the <=10% rule cannot be applied).
    a2 = {'unit/type/set': [(1, 'Real test')]}
    r2 = [rec('Real test', 'ok')]
    o2 = evaluate(r2, ['unit/type/set'], exdir, {})
    assert o2['unit/type/set']['verdict'] == 'FAIL', o2
    assert any('no control census' in x for x in o2['unit/type/set']['reasons']), o2
    # ... and with no records at all (not INCOMPLETE).
    o2b = evaluate([], ['unit/type/set'], exdir, {})
    assert o2b['unit/type/set']['verdict'] == 'FAIL', o2b
    # M-A: multi.txt carries no replication/propagation exclusion outside
    # the 3 replica-side P4 lines (the evaluator's REPLICA_OK set).
    multi_excl = REPO / 'testkit/valkey-suite/valkey-9.1.2/exclusions/multi.txt'
    if multi_excl.exists():
        repl_tests = {t for t, f, k in read_exclusions(multi_excl)
                      if is_replication_violation(t, f)}
        assert not repl_tests, repl_tests
        p4 = [t for t, f, k in read_exclusions(multi_excl)
              if REPLICATION_WORDS.search(f)]
        assert sorted(p4) == sorted(REPLICA_OK), p4
    print('self-test ok')


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--type', required=False, default=None, choices=('hash', 'set'))
    ap.add_argument('--tcl-out', required=False, default=None)
    ap.add_argument('--exclusions', required=False, default=None)
    ap.add_argument('--out', default=None)
    ap.add_argument('--self-test', action='store_true')
    a = ap.parse_args()
    if a.self_test:
        return self_test()
    if not (a.type and a.tcl_out and a.exclusions):
        ap.error('--type, --tcl-out and --exclusions are required')
    pr = load_parser()
    applicable = load_all_applicable()
    tcl_out, excl_dir = Path(a.tcl_out), Path(a.exclusions)
    records = []
    for raw in sorted(tcl_out.glob('tcl*/raw.log')):
        # parse-results.py only auto-attributes unit/ suites from the log's
        # own "Testing ..." lines; the integration suites tcl_gate.py runs
        # in their own invocations need the explicit default, mirroring
        # tcl_gate.py's run_corrupt_dump/run_convert_hash callers.
        stem = raw.parent.name
        default = ''
        if stem.startswith('tcl-convert-') or stem in ('tcl-corrupt-dump', 'tcl-rdb', 'tcl-aof'):
            default = 'integration/' + stem.removeprefix('tcl-')
        records += pr.parse(raw, default_unit=default)
    suites = TYPE_SUITES[a.type] + SHARED_SUITES
    by_suite = evaluate(records, suites, excl_dir, applicable)
    by_suite['NOT_COVERED'] = {
        'suites': NOT_COVERED,
        'note': 'overall (a) counts these suites once tcl_gate.py runs them; '
                'until then they stay INCOMPLETE here.',
    }
    by_suite['NOT_COVERED'].update(evaluate(records, NOT_COVERED, excl_dir, applicable))
    verdict = 'PASS'
    flat = [s for s in by_suite.values() if isinstance(s, dict) and 'verdict' in s]
    flat += [s for s in by_suite['NOT_COVERED'].values() if isinstance(s, dict) and 'verdict' in s]
    if any(s['verdict'] == 'FAIL' for s in flat):
        verdict = 'FAIL'
    elif any(s['verdict'] == 'INCOMPLETE' for s in flat):
        verdict = 'INCOMPLETE'
    out = {'type': a.type, 'suites': by_suite, 'tcl_verdict': verdict,
           'tcl_note': 'suite verdicts: ' + verdict}
    lines = [f"# Tcl gate (a): {a.type}", '']
    for unit in suites + NOT_COVERED:
        s = by_suite[unit] if unit in by_suite else None
        if s is None:
            s = by_suite['NOT_COVERED'][unit]
        lines.append(f"## {unit}: {s['verdict']}")
        lines.append(f"- records {s['records']}: pass {s['pass']}, fail {len(s['fail'])}, "
                     f"excluded-skip {s['excluded_skip']}, harness-skip {s['harness_skip']}")
        if s['applicable_occurrences']:
            lines.append(f"- exclusions {s['exclusion_names']} names, "
                         f"{s['excluded_occurrences']}/{s['applicable_occurrences']} occurrences "
                         f"({s['excluded_pct']}%)")
        else:
            lines.append('- no control applicable list (records-only evaluation)')
        for t, r, det in s['fail'][:10]:
            lines.append(f"- FAIL {r}: {t} ({det})")
        for t, o in s['missing'][:10]:
            lines.append(f"- MISSING occurrence(s) {o}: {t}")
        for t in s['fail_stale_excluded']:
            lines.append(f"- FAIL despite exclusion (stale exclusion): {t}")
        for t in s['pass_despite_excluded'][:10]:
            lines.append(f"- passes despite exclusion (drop the line): {t}")
        for t, f, k in s['bug_lines']:
            lines.append(f"- BUG-EXCLUSION (fails gate): {t} | {f} | {k}")
        for t, f, k in s['replication_lines']:
            lines.append(f"- REPLICATION-EXCLUSION (fails gate): {t} | {f} | {k}")
        for t, f, k in s['expires_at_phase1_close']:
            lines.append(f"- expires at Phase 1 close (fails gate): {t} | {f} | {k}")
        for t in s['orphan_lines'][:10]:
            lines.append(f"- ORPHAN exclusion line (fails gate): {t}")
        if s['extra_ok'] or s['extra_skip']:
            lines.append(f"- extra run records beyond the applicable list: {s['extra_ok']} ok, {s['extra_skip']} skip")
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
    return 0 if verdict == 'PASS' else 1


if __name__ == '__main__':
    sys.exit(main())
