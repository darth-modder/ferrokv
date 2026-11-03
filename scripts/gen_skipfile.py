#!/usr/bin/env python3
"""Generate a runtest --skipfile from exclusion files.

Usage: gen_skipfile.py OUT_FILE EXCLUSION_FILE...
The gate's exclusion format is one line per test:
  <test name> | <missing feature> | <ticket or ADR>
runtest --skipfile accepts test names or regexp patterns when the line starts
with '/'. Every name becomes one anchored pattern (/^...$, leading slash only:
like the existing "/script timeout" and "/^AUTH errored" lines, the runner
strips the leading slash and matches the rest as a regexp). Anchoring keeps an
exclusion from over-matching another test the way a substring would ("COPY
basic usage for stream" must not skip "... stream-cgroups").
"""
import re
import sys
from pathlib import Path

SPECIALS = re.compile(r'([\\^$.[\](){}*+?|/])')


def skip_line(name):
    return '/^' + SPECIALS.sub(r'\\\1', name) + '$'


def read_exclusions(path):
    """[(test, feature, ticket)] — raises ValueError on a malformed line."""
    out = []
    for ln, line in enumerate(Path(path).read_text().splitlines(), 1):
        if not line.strip():
            continue
        parts = [p.strip() for p in line.split('|')]
        if len(parts) != 3 or not all(parts):
            raise ValueError(f'{path}:{ln}: expected <test> | <missing feature> | <ticket/ADR>')
        out.append(tuple(parts))
    return out


def write_skipfile(out, excl_files):
    lines = []
    for f in excl_files:
        p = Path(f)
        if not p.exists():
            raise ValueError(f'missing exclusion file: {p} (not skipped silently)')
        for name, _feature, _ticket in read_exclusions(p):
            lines.append(skip_line(name))
    Path(out).write_text('\n'.join(lines) + ('\n' if lines else ''))
    return lines


def self_test():
    assert skip_line('SMISMEMBER requires one or more members') == \
        '/^SMISMEMBER requires one or more members$'
    assert skip_line('HEXPIRE on a non-existent field (should not issue notifications)') == \
        '/^HEXPIRE on a non-existent field \\(should not issue notifications\\)$'
    assert skip_line('CLIENT REPLY OFF/SKIP: multi command') == \
        '/^CLIENT REPLY OFF\\/SKIP: multi command$'
    # Anchored patterns match exactly their own test and nothing else
    # (the runner strips the leading slash; the rest is the regexp).
    for pat, yes, no in (
            ('COPY basic usage for stream',
             'COPY basic usage for stream', 'COPY basic usage for stream-cgroups'),
            ('MULTI / EXEC is propagated correctly (multiple commands)',
             'MULTI / EXEC is propagated correctly (multiple commands)',
             'MULTI / EXEC is propagated correctly (multiple commands with SELECT)')):
        body = skip_line(pat)[1:]
        assert re.match(body + r'\Z', yes), (pat, yes)
        assert not re.match(body + r'\Z', no), (pat, no)
    import tempfile
    d = Path(tempfile.mkdtemp())
    (d / 'a.txt').write_text('Some test | RESP3 | P1:RESP3\n')
    assert write_skipfile(d / 'skip.txt', [d / 'a.txt']) == ['/^Some test$']
    assert (d / 'skip.txt').read_text() == '/^Some test$\n'
    try:
        write_skipfile(d / 'skip.txt', [d / 'a.txt', d / 'missing.txt'])
        raise SystemExit('accepted a missing exclusion file')
    except ValueError:
        pass
    try:
        (d / 'bad.txt').write_text('no pipes\n')
        write_skipfile(d / 'skip.txt', [d / 'bad.txt'])
        raise SystemExit('accepted a bad exclusion line')
    except ValueError:
        pass
    print('self-test ok')


def main():
    if sys.argv[1:] == ['--self-test']:
        return self_test()
    out, files = sys.argv[1], sys.argv[2:]
    lines = write_skipfile(out, files)
    print(f'{out}: {len(lines)} skip patterns from {len(files)} exclusion files')


if __name__ == '__main__':
    sys.exit(main())
