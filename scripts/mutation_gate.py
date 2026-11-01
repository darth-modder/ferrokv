#!/usr/bin/env python3
"""Mutation gate (H4): cargo-mutants over the crates the feature touches.

Groups (files, test command, shard) default to the changed modules plus the
encodings structures sets are built on, with fast covering tests so the gate
fits the time. Each group runs cargo-mutants from the repo root; its
mutants.out/ is moved under OUT_DIR/<group>/ (never left in the repo).
Floor: >= 90% of non-equivalent mutants killed AND an absolute minimum of
100 mutants per type gate. Baseline failure, skipped mutants, any timeout,
missing output, or fewer than 100 mutants => ERROR (never PASS). Absolute
numbers are recorded.

Usage: mutation_gate.py OUT_DIR [--min-mutants N] [--floor F]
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
GROUPS = [
    ('keyspace-set',
     ['crates/keyspace/src/set.rs'],
     ['--release', '-p', 'keyspace', '--lib'],
     '1/6'),
    ('server-set_cmds',
     ['crates/server/src/set_cmds.rs'],
     ['--release', '-p', 'server', '--bin', 'server'],
     '1/6'),
    ('encodings-structs',
     ['crates/encodings/src/listpack.rs',
      'crates/encodings/src/hashtable.rs',
      'crates/encodings/src/entry.rs'],
     ['--release', '-p', 'encodings', '-p', 'encodings-oracle',
      '-E', 'not test(fuzz_one_million_ops) & not test(huge_entry)'],
     '1/12'),
]

SUMMARY_TESTED = re.compile(r'(\d+)\s+mutants?\s+tested')
SUMMARY_PART = re.compile(r'(\d+)\s+(caught|missed|unviable|timeout|skipped)\b')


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


def run_group(out, name, patterns, test_args, shard):
    """Run one cargo-mutants group; returns (summary_dict, raw_stdout)."""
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
            '--shard', shard, '--sharding', 'round-robin',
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
    """(tested, {caught, missed, unviable, timeout, skipped}) or (None, {})."""
    m = SUMMARY_TESTED.search(text)
    if not m:
        return None, {}
    parts = {}
    for num, kind in SUMMARY_PART.findall(text):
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


def main():
    ap = __import__('argparse').ArgumentParser()
    ap.add_argument('out', nargs='?')
    ap.add_argument('--min-mutants', type=int, default=100)
    ap.add_argument('--floor', type=float, default=0.90)
    ap.add_argument('--self-test', action='store_true')
    a = ap.parse_args()
    if a.self_test:
        t, parts = parse_summary('158 mutants tested in 21m: 60 missed, 89 caught, 9 unviable')
        assert (t, parts) == (158, {'missed': 60, 'caught': 89, 'unviable': 9}), (t, parts)
        t, parts = parse_summary('8 mutants tested in 2m: 4 missed, 4 caught')
        assert (t, parts) == (8, {'missed': 4, 'caught': 4}), (t, parts)
        assert parse_summary('no mutants here') == (None, {})
        print('self-test ok')
        return 0
    if not a.out:
        ap.error('OUT_DIR is required')
    out = Path(a.out)
    if out.exists() and any(out.iterdir()):
        sys.exit(f'refusing to reuse non-empty OUT (H10: fresh dir per run): {out}')
    out.mkdir(parents=True, exist_ok=True)
    dirty = subprocess.run(['git', '-C', str(REPO), 'status', '--porcelain'],
                           capture_output=True, text=True).stdout.strip()
    if dirty:
        sys.exit(f'refusing --in-place run on a dirty tree: {dirty[:400]}')
    tested = caught = missed = unviable = timeout = skipped = 0
    groups = {}
    failed = False
    for name, patterns, test_args, shard in GROUPS:
        result, text = run_group(out, name, patterns, test_args, shard)
        print(text[-1500:])
        groups[name] = result
        if 'error' in result:
            failed = True
            continue
        s, parts = result['summary']
        if s is None:
            failed = True
            continue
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
    non_equiv = tested - unviable
    rate = (caught / non_equiv) if non_equiv else 0.0
    verdict, note = 'ERROR', 'incomplete run'
    if failed:
        pass
    elif tested < a.min_mutants:
        note = f'only {tested} mutants (< {a.min_mutants} absolute minimum)'
    elif skipped:
        note = f'{skipped} skipped mutant(s)'
    elif timeout:
        note = f'{timeout} timed-out mutant(s): test did not catch them in budget'
    elif rate >= a.floor:
        verdict = 'PASS'
        note = f'{caught}/{non_equiv} = {rate:.3f} >= {a.floor}'
    else:
        verdict = 'FAIL'
        note = f'{caught}/{non_equiv} = {rate:.3f} < floor {a.floor}'
    result = {'groups': {k: {'tested': v.get('summary', (None, {}))[0],
                             'parts': v.get('summary', (None, {}))[1],
                             'rc': v.get('rc')} for k, v in groups.items()},
              'tested': tested, 'caught': caught, 'missed': missed,
              'unviable': unviable, 'timeout': timeout, 'skipped': skipped,
              'non_equivalent': non_equiv, 'kill_rate': round(rate, 4),
              'floor': a.floor, 'min_mutants': a.min_mutants,
              'verdict': verdict, 'note': note}
    (out / 'mutation-eval.json').write_text(json.dumps(result, indent=1))
    print(f'mutation gate: {verdict} ({note})')
    return 0 if verdict == 'PASS' else 1


if __name__ == '__main__':
    sys.exit(main())
