#!/usr/bin/env python3
"""Mutation gate (H4/H-A): cargo-mutants over the crates the feature touches.

Groups (files, test command) default to the type's own modules (set:
keyspace/src/set.rs + server/src/set_cmds.rs; hash: keyspace/src/hash.rs +
server/src/hash_cmds.rs) plus the encodings structures sets/hashes are
built on (listpack/hashtable/entry), with fast covering tests so the gate
fits the time. No sharding: every mutant in scope runs (H-A). Each group
runs cargo-mutants from the repo root; its mutants.out/ is moved under
OUT_DIR/<group>/ (never left in the repo).
Floor: >= 90% of non-equivalent mutants killed AND an absolute minimum of
100 non-equivalent mutants per type gate (M-G). Baseline failure, skipped
mutants, any timeout, a summary/txt count mismatch, missing output,
full != tested or a missing group (N7), fewer than 100 non-equivalent
mutants, or an rc/summary cross-check mismatch => ERROR (never PASS).
cargo-mutants exits 2 for missed and 3 for timeout (N3), so a non-zero rc
with missed/timeout mutants is the normal FAIL path, not ERROR.
Absolute numbers are recorded, both the full in-scope count (mutants.out
outcome files) and the summary tested count.

Usage: mutation_gate.py OUT_DIR --type hash|set [--min-mutants N] [--floor F]
Env: MUT_TIMEOUT (per-cargo-command cap, default 1200).
Standard library only; run with python3 -I. Exits 0 iff the floor is met.
"""
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent

# -f takes globs (a slash-containing glob matches the entire path), so the
# scope entries are plain relative paths, not regexes.
ENCODINGS_FILES = ['crates/encodings/src/listpack.rs',
                   'crates/encodings/src/hashtable.rs',
                   'crates/encodings/src/entry.rs']
ENCODINGS_TESTS = ['--release', '-p', 'encodings', '-p', 'encodings-oracle',
                   '-E', 'not test(fuzz_one_million_ops) & not test(huge_entry)']
TYPE_SCOPE = {
    'set': [('keyspace-set', ['crates/keyspace/src/set.rs'],
             ['--release', '-p', 'keyspace', '--lib']),
            ('server-set_cmds', ['crates/server/src/set_cmds.rs'],
             ['--release', '-p', 'server', '--bin', 'server'])],
    'hash': [('keyspace-hash', ['crates/keyspace/src/hash.rs'],
              ['--release', '-p', 'keyspace', '--lib']),
             ('server-hash_cmds', ['crates/server/src/hash_cmds.rs'],
              ['--release', '-p', 'server', '--bin', 'server'])],
}

SUMMARY_TESTED = re.compile(r'(\d+)\s+mutants?\s+tested')
SUMMARY_PART = re.compile(r'(\d+)\s+(caught|missed|unviable|timeouts?|skipped)\b')


def run_baseline(gdir, test_args):
    """Run the unmutated baseline directly (up to 2 attempts: a twice-failing
    baseline is a real ERROR, a once-failing one may be load flake)."""
    cmd = ['cargo', 'nextest', 'run'] + test_args
    for attempt in (1, 2):
        print('+ [baseline try %d] %s' % (attempt, ' '.join(cmd)), flush=True)
        p = subprocess.run(cmd, cwd=str(REPO), stdout=subprocess.PIPE,
                           stderr=subprocess.STDOUT, text=True)
        (gdir / f'baseline-attempt{attempt}.log').write_text(p.stdout)
        print(p.stdout[-800:])
        if p.returncode == 0:
            return True
    return False


def run_group(out, name, patterns, test_args):
    """Run one cargo-mutants group (all mutants in scope, no sharding); returns (summary_dict, raw_stdout)."""
    gdir = out / name
    gdir.mkdir(parents=True, exist_ok=True)
    # Baseline first, by hand: a twice-failing baseline is a real ERROR.
    # cargo-mutants then runs with --baseline skip (its own baseline would
    # abort the whole group on any load flake).
    if not run_baseline(gdir, test_args):
        return {'error': 'baseline failed twice (see baseline-attempt*.log)'}, ''
    # --in-place: mutate in the worktree (a fresh pc-run copy per gate run)
    # so tests that need the untracked reference/ symlink keep working; the
    # default scratch copy lacks it and the baseline fails. The tree must be
    # clean (checked below) so every mutation is restored on completion.
    cmd = (['cargo', 'mutants', '--test-tool', 'nextest', '--in-place',
            '--baseline', 'skip',
            '--timeout', os.environ.get('MUT_TIMEOUT', '1200')]
           + [a for pat in patterns for a in ('-f', pat)]
           + ['--'] + test_args)
    print('+ [group %s] %s' % (name, ' '.join(cmd)), flush=True)
    p = subprocess.run(cmd, cwd=str(REPO), stdout=subprocess.PIPE,
                       stderr=subprocess.STDOUT, text=True)
    text = p.stdout
    (gdir / 'mutation.log').write_text(text)
    # mutants.out/ lands in the repo checkout: file it under OUT (mv, same
    # filesystem rename when possible) so the repo stays clean for pc-run.
    src = REPO / 'mutants.out'
    dst = gdir / 'mutants.out'
    if dst.exists():
        return {'error': 'stale mutants.out dir (refusing to reuse)'}, text
    if src.exists():
        shutil.move(str(src), str(dst))
    summary = parse_summary(text)
    counts = count_txts(dst)
    result = {'rc': p.returncode, 'summary': summary, 'txt_counts': counts,
              'files': patterns, 'test_args': test_args}
    return result, text


def parse_summary(text):
    """(tested, {caught, missed, unviable, timeout, skipped}) or (None, {}).
    cargo-mutants prints "1 timeouts"/"2 timeouts" (plural even for one),
    so both singular and plural map to "timeout" (H-B)."""
    m = SUMMARY_TESTED.search(text)
    if not m:
        return None, {}
    parts = {}
    for num, kind in SUMMARY_PART.findall(text):
        kind = 'timeout' if kind.startswith('timeout') else kind
        parts[kind] = parts.get(kind, 0) + int(num)
    return int(m.group(1)), parts


def count_txts(mutants_out):
    """Cross-check counts from mutants.out/*.txt when present."""
    counts = {}
    for kind in ('caught', 'missed', 'unviable', 'timeout', 'skipped'):
        p = mutants_out / f'{kind}.txt'
        if p.exists():
            counts[kind] = sum(1 for _ in p.read_text(errors='replace').splitlines())
    return counts


def tree_status():
    """git status --porcelain, fail closed: a git error returns non-empty
    text so both callers treat it as a dirty tree, never as clean (M2)."""
    try:
        p = subprocess.run(['git', '-C', str(REPO), 'status', '--porcelain'],
                           capture_output=True, text=True)
    except OSError as e:
        return f'git status failed: {e}'
    if p.returncode != 0:
        return f'git status rc={p.returncode}: {(p.stderr or "").strip()[:200]}'
    return p.stdout.strip()


def judge(tested, parts, min_mutants, floor, rc, txt_ok):
    """Verdict over one gate run. Classification is from parts (N3):
    skipped/timeout => ERROR, then the absolute minimum on non-equivalent
    mutants (tested - unviable) (M-G), then the kill rate => PASS/FAIL.
    cargo-mutants exits 2 for missed and 3 for timeout, so rc is only a
    cross-check: rc == 0 must coincide with missed == 0 and timeout == 0,
    else ERROR. A summary/txt mismatch is ERROR (M-G)."""
    caught = parts.get('caught', 0)
    missed = parts.get('missed', 0)
    unviable = parts.get('unviable', 0)
    timeout = parts.get('timeout', 0)
    skipped = parts.get('skipped', 0)
    non_equiv = tested - unviable
    rate = (caught / non_equiv) if non_equiv else 0.0
    if not txt_ok:
        return 'ERROR', 'summary/txt outcome counts disagree (see mutants.out)', rate, non_equiv
    expect_zero = (missed == 0 and timeout == 0)
    if (rc == 0) != expect_zero:
        return 'ERROR', (f'rc {rc} disagrees with summary '
                         f'(missed={missed} timeout={timeout}; see mutation.log)'), rate, non_equiv
    if skipped:
        return 'ERROR', f'{skipped} skipped mutant(s)', rate, non_equiv
    if timeout:
        return 'ERROR', f'{timeout} timed-out mutant(s): not killed in budget', rate, non_equiv
    if non_equiv < min_mutants:
        return 'ERROR', f'only {non_equiv} non-equivalent mutants (< {min_mutants} absolute minimum)', rate, non_equiv
    if rate >= floor:
        return 'PASS', f'{caught}/{non_equiv} = {rate:.3f} >= {floor}', rate, non_equiv
    return 'FAIL', f'{caught}/{non_equiv} = {rate:.3f} < floor {floor}', rate, non_equiv


def main():
    ap = __import__('argparse').ArgumentParser()
    ap.add_argument('out', nargs='?')
    ap.add_argument('--type', choices=('hash', 'set'), default=None)
    ap.add_argument('--min-mutants', type=int, default=100)
    ap.add_argument('--floor', type=float, default=0.90)
    ap.add_argument('--self-test', action='store_true')
    a = ap.parse_args()
    if a.self_test:
        t, parts = parse_summary('158 mutants tested in 21m: 60 missed, 89 caught, 9 unviable')
        assert (t, parts) == (158, {'missed': 60, 'caught': 89, 'unviable': 9}), (t, parts)
        t, parts = parse_summary('8 mutants tested in 2m: 4 missed, 4 caught')
        assert (t, parts) == (8, {'caught': 4, 'missed': 4}), (t, parts)
        # H-B: singular and plural timeouts both parse, and any timeout
        # is ERROR even when the kill rate clears the floor.
        t, parts = parse_summary('10 mutants tested in 1m: 9 caught, 1 timeout')
        assert (t, parts) == (10, {'caught': 9, 'timeout': 1}), (t, parts)
        t, parts = parse_summary('10 mutants tested in 1m: 8 caught, 2 timeouts')
        assert (t, parts) == (10, {'caught': 8, 'timeout': 2}), (t, parts)
        t, parts = parse_summary('208 mutants tested in 60m: 121 caught, 73 missed, 7 unviable, 7 timeouts')
        assert (t, parts) == (208, {'caught': 121, 'missed': 73, 'unviable': 7, 'timeout': 7}), (t, parts)
        assert parse_summary('no mutants here') == (None, {})
        # N3: rc is only a cross-check (exit 2 = missed, 3 = timeout).
        # A sub-floor run with rc=2 is FAIL, not ERROR.
        v, n, _, _ = judge(10, {'caught': 9, 'timeout': 1}, 100, 0.90, 3, True)
        assert (v, n) == ('ERROR', '1 timed-out mutant(s): not killed in budget'), (v, n)
        v, n, _, _ = judge(108, {'caught': 60, 'missed': 41, 'unviable': 7}, 100, 0.90, 2, True)
        assert v == 'FAIL' and '0.594' in n, (v, n)
        v, n, _, _ = judge(108, {'caught': 101, 'unviable': 7}, 100, 0.90, 0, True)
        assert v == 'PASS', (v, n)
        # rc disagreeing with the summary is ERROR.
        v, n, _, _ = judge(108, {'caught': 60, 'missed': 41, 'unviable': 7}, 100, 0.90, 0, True)
        assert v == 'ERROR' and 'disagrees' in n, (v, n)
        v, n, _, _ = judge(108, {'caught': 101, 'unviable': 7}, 100, 0.90, 2, True)
        assert v == 'ERROR' and 'disagrees' in n, (v, n)
        v, n, _, _ = judge(10, {'caught': 9, 'skipped': 1}, 100, 0.90, 0, True)
        assert v == 'ERROR' and 'skipped' in n, (v, n)
        v, n, _, _ = judge(208, {'caught': 200, 'missed': 1, 'unviable': 7}, 100, 0.90, 2, False)
        assert v == 'ERROR' and 'txt' in n, (v, n)
        v, n, _, ne = judge(108, {'caught': 100, 'missed': 1, 'unviable': 7}, 100, 0.90, 2, True)
        assert v == 'PASS' and ne == 101, (v, n, ne)
        v, n, _, ne = judge(106, {'caught': 100, 'missed': 0, 'unviable': 7}, 100, 0.90, 0, True)
        assert v == 'ERROR' and 'non-equivalent' in n and ne == 99, (v, n, ne)
        # M2: a non-zero git status rc fails closed (never reads as clean).
        real_run = subprocess.run
        try:
            subprocess.run = lambda *a, **k: type('P', (), {'returncode': 1, 'stdout': '', 'stderr': 'fatal: test'})()
            assert 'rc=1' in tree_status(), tree_status()
            subprocess.run = lambda *a, **k: type('P', (), {'returncode': 0, 'stdout': ' M x', 'stderr': ''})()
            assert tree_status() == 'M x', tree_status()
            subprocess.run = lambda *a, **k: type('P', (), {'returncode': 0, 'stdout': '', 'stderr': ''})()
            assert tree_status() == '', tree_status()
        finally:
            subprocess.run = real_run
        print('self-test ok')
        return 0
    if not a.out:
        ap.error('OUT_DIR is required')
    if not a.type:
        ap.error('--type hash|set is required (scope is per-type: H-A)')
    groups_spec = TYPE_SCOPE[a.type] + [('encodings-structs', ENCODINGS_FILES, ENCODINGS_TESTS)]
    out = Path(a.out)
    if out.exists() and any(out.iterdir()):
        sys.exit(f'refusing to reuse non-empty OUT (H10: fresh dir per run): {out}')
    out.mkdir(parents=True, exist_ok=True)
    dirty = tree_status()
    if dirty:
        sys.exit(f'refusing --in-place run on a dirty tree: {dirty[:400]}')
    tested = caught = missed = unviable = timeout = skipped = full = 0
    groups = {}
    failed = False
    rcs = []
    for name, patterns, test_args in groups_spec:
        result, text = run_group(out, name, patterns, test_args)
        print(text[-1500:])
        groups[name] = result
        # N13: re-check the tree after each group; a leaked --in-place
        # mutation between groups is an ERROR, not a silent pass.
        dirty_after = tree_status()
        if dirty_after:
            groups[name] = {'error': f'tree dirty after group {name}: {dirty_after[:400]}'}
            failed = True
            continue
        if 'error' in result:
            failed = True
            continue
        s, parts = result['summary']
        if s is None:
            failed = True
            continue
        if result.get('rc') is None:
            failed = True
            continue
        rcs.append(result['rc'])
        tested += s
        for k in ('caught', 'missed', 'unviable', 'timeout', 'skipped'):
            v = parts.get(k, 0)
            if k == 'caught':
                caught += v
            elif k == 'missed':
                missed += v
            elif k == 'unviable':
                unviable += v
            elif k == 'timeout':
                timeout += v
            else:
                skipped += v
        # H-A: the full in-scope count is the independent mutants.out
        # outcome-file inventory; the summary tested count is recorded
        # alongside it. Without sharding the two agree.
        txt = result.get('txt_counts', {})
        g_full = sum(txt.values()) if txt else s
        full += g_full
        result['full'] = g_full
    non_equiv = tested - unviable
    rate = (caught / non_equiv) if non_equiv else 0.0
    # M-G: the .txt inventory cross-checks the parsed summary whenever the
    # outcome files exist.
    txt_ok = True
    any_txt = any((g.get('txt_counts') or {}) for g in groups.values() if 'error' not in g)
    if any_txt:
        for kind, want in (('caught', caught), ('missed', missed), ('unviable', unviable),
                           ('timeout', timeout), ('skipped', skipped)):
            have = sum((g.get('txt_counts', {}) or {}).get(kind, 0)
                       for g in groups.values() if 'error' not in g)
            if have != want:
                txt_ok = False
    # N7: every expected group must be present with a parsed summary, and
    # the independent mutants.out inventory must equal the summary count.
    # Until the architect's scope ruling arrives the scope stays per-type;
    # the enforcement is full == tested with the current scope.
    expected = [n for n, _, _ in groups_spec]
    agg_rc = 0 if (rcs and all(c == 0 for c in rcs) and len(rcs) == len(expected)) else 1
    fail_note = 'incomplete run' if failed else ''
    if not failed:
        if sorted(groups.keys()) != sorted(expected):
            failed = True
            fail_note = f'missing groups: expected {sorted(expected)}, have {sorted(groups.keys())}'
        elif full != tested:
            failed = True
            fail_note = f'full {full} != tested {tested} (scope changed or partial run?)'
    verdict, note, _, _ = judge(tested, {'caught': caught, 'missed': missed,
                                         'unviable': unviable, 'timeout': timeout,
                                         'skipped': skipped},
                                a.min_mutants, a.floor, agg_rc, txt_ok)
    if failed:
        verdict, note = 'ERROR', fail_note
    result = {'groups': {k: {'tested': v.get('summary', (None, {}))[0],
                             'full': v.get('full'),
                             'parts': v.get('summary', (None, {}))[1],
                             'txt_counts': v.get('txt_counts'),
                             'rc': v.get('rc')} for k, v in groups.items()},
              'full': full,
              'tested': tested, 'caught': caught, 'missed': missed,
              'unviable': unviable, 'timeout': timeout, 'skipped': skipped,
              'non_equivalent': non_equiv, 'kill_rate': round(rate, 4),
              'floor': a.floor, 'min_mutants': a.min_mutants, 'type': a.type,
              'verdict': verdict, 'note': note}
    (out / 'mutation-eval.json').write_text(json.dumps(result, indent=1))
    print(f'mutation gate: {verdict} ({note})')
    return 0 if verdict == 'PASS' else 1


if __name__ == '__main__':
    sys.exit(main())
