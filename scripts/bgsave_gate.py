#!/usr/bin/env python3
"""BGSAVE gate for one Phase 1 type (hash or set).

A 1 GB dataset of the type with 10% writes during the save. Records, per
cell in bench/cells.json `bgsave_cells`:
  - read p99 during the save vs the idle baseline (gate: <= 2x),
  - write throughput during the save vs baseline (gate: >= 0.8x),
  - the first-write stall after BGSAVE starts (WAIVED per type until
    ADR-0010 merges; reported, never PASS).

Usage: bgsave_gate.py FERRO_BIN VALKEY_SRC OUT_DIR --type hash|set
Standard library only; run with python3 -I.
Env: BGSAVE_TARGET_MB (default 1024, smoke-test override),
     BGSAVE_BASE_PORT (default 17950).
"""
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import time
from pathlib import Path

P99_MAX = 2.0
TPUT_MIN = 0.8
NKEYS_FULL = 4000
NFIELDS = 16
VLEN = 16384
BASELINE_SAMPLES = 1000


def enc(*a):
    out = b'*%d\r\n' % len(a)
    for x in a:
        x = x if isinstance(x, bytes) else str(x).encode()
        out += b'$%d\r\n%s\r\n' % (len(x), x)
    return out


class E(bytes):
    pass


class C:
    def __init__(s, port):
        s.s = socket.create_connection(('127.0.0.1', port))
        s.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        s.f = s.s.makefile('rb')

    def cmd(s, *a):
        s.s.sendall(enc(*a))
        return s.read()

    def read(s):
        l = s.f.readline().rstrip(b'\r\n')
        t, r = l[:1], l[1:]
        if t == b'$':
            n = int(r)
            return None if n < 0 else s.f.read(n + 2)[:-2]
        if t == b'*':
            return None if int(r) < 0 else [s.read() for _ in range(int(r))]
        if t == b':':
            return int(r)
        return E(r) if t == b'-' else r

    def close(s):
        try:
            s.s.close()
        except OSError:
            pass


def err(r):
    return isinstance(r, E)


def used_memory(c):
    for ln in c.cmd('INFO', 'memory').decode(errors='replace').splitlines():
        if ln.startswith('used_memory:'):
            return int(ln.partition(':')[2])
    raise RuntimeError('no used_memory in INFO')


def bgsave_in_progress(c):
    info = c.cmd('INFO', 'persistence')
    info = info if isinstance(info, bytes) else str(info).encode()
    m = re.search(rb'rdb_bgsave_in_progress:(\d)', info)
    return m is not None and m.group(1) == b'1'


def wait_port(port, proc, secs=60):
    t0 = time.time()
    while time.time() - t0 < secs:
        if proc.poll() is not None:
            raise RuntimeError('server exited during start')
        try:
            C(port).close()
            return
        except OSError:
            time.sleep(0.05)
    raise RuntimeError('server did not start')


def start(binpath, port, workdir, is_valkey):
    workdir.mkdir(parents=True, exist_ok=True)
    if is_valkey:
        argv = [str(binpath), '--port', str(port), '--bind', '127.0.0.1',
                '--dir', str(workdir), '--save', '', '--appendonly', 'no',
                '--enable-debug-command', 'yes', '--logfile', str(workdir / 's.log')]
    else:
        argv = [str(binpath), '--port', str(port), '--dir', str(workdir),
                '--enable-debug-command', 'yes']
    p = subprocess.Popen(argv, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    wait_port(port, p)
    return p


def stop(p):
    if p.poll() is None:
        p.terminate()
        try:
            p.wait(30)
        except subprocess.TimeoutExpired:
            p.kill()


def pct(sorted_vals, q):
    if not sorted_vals:
        return 0.0
    i = min(len(sorted_vals) - 1, int(q * len(sorted_vals)))
    return sorted_vals[i]


def key(n):
    return b'bg%06d' % n


def val(prefix, seq, width):
    """Exactly VLEN bytes: a prefix fill plus a zero-padded sequence suffix."""
    suffix = (b'%0' + str(width).encode() + b'd') % seq
    return prefix * (VLEN - len(suffix)) + suffix


def initial_fields():
    return [(b'f%02d' % i, val(b'v', i, 2)) for i in range(NFIELDS)]


def initial_members():
    return [val(b'm', i, 2) for i in range(NFIELDS)]


def build(c, typ, nkeys):
    """Pipeline full-key writes until nkeys keys exist. Returns build seconds."""
    t0 = time.time()
    pend = 0
    for n in range(nkeys):
        if typ == 'hash':
            args = [b'HSET', key(n)]
            for f, v in initial_fields():
                args += [f, v]
        else:
            args = [b'SADD', key(n)] + initial_members()
        c.s.sendall(enc(*args))
        pend += 1
        if pend >= 20:
            for _ in range(pend):
                r = c.read()
                assert not err(r), r
            pend = 0
    for _ in range(pend):
        r = c.read()
        assert not err(r), r
    return time.time() - t0


def rewrite(c, typ, n, seq):
    """One real mutating write to key n: a fresh 16KB field/member."""
    if typ == 'hash':
        return c.cmd(b'HSET', key(n), b'w%06d' % seq, val(b'w', seq, 6))
    return c.cmd(b'SADD', key(n), val(b'w', seq, 6))


def read_key(c, typ, n):
    if typ == 'hash':
        return c.cmd(b'HGETALL', key(n))
    return c.cmd(b'SMEMBERS', key(n))


def timed(fn):
    t = time.time()
    r = fn()
    return r, (time.time() - t) * 1000


def measure_cell(binpath, port, workdir, typ, target_mb, is_valkey):
    nkeys = max(1, NKEYS_FULL * target_mb // 1024)
    required = max(1, int(nkeys * 0.10))
    if workdir.exists():
        shutil.rmtree(workdir)
    proc = start(binpath, port, workdir, is_valkey)
    try:
        c = C(port)
        try:
            build_s = build(c, typ, nkeys)
            dataset = used_memory(c)
            # Idle baseline: read latencies and write throughput.
            base_reads = []
            for i in range(BASELINE_SAMPLES):
                _, ms = timed(lambda: read_key(c, typ, i % nkeys))
                base_reads.append(ms)
            base_reads.sort()
            base_p99 = pct(base_reads, 0.99)
            t0 = time.time()
            nw = 0
            for i in range(200):
                r = rewrite(c, typ, i % nkeys, 900000 + i)
                assert not err(r), r
                nw += 1
            base_write_ops = nw / (time.time() - t0)
            # The save with 10% writes. Two saves keep the two signals clean:
            # save 1 carries the write storm (write throughput + first-write
            # stall), save 2 the read storm (read p99). Both loops poll INFO
            # every 20 ops so the poll cost does not pace the measurement.
            r = c.cmd('BGSAVE')
            assert not err(r) and r in (b'Background saving started', 'OK'), r
            t_first = time.time()
            wr = rewrite(c, typ, 0, 1)
            first_stall_ms = (time.time() - t_first) * 1000
            assert not err(wr), wr
            writes, seq = 1, 2
            t0 = time.time()
            # Bounded wait: a stuck save must not hang the gate.
            while True:
                r = rewrite(c, typ, writes % nkeys, seq)
                assert not err(r), r
                writes += 1
                seq += 1
                if writes % 20 == 0 and not bgsave_in_progress(c):
                    break
                if writes > 200000 or time.time() - t0 > 1800:
                    break
            during_write_s = time.time() - t0
            while bgsave_in_progress(c):
                time.sleep(0.05)
            r = c.cmd('BGSAVE')
            assert not err(r) and r in (b'Background saving started', 'OK'), r
            reads = []
            t0 = time.time()
            while True:
                _, ms = timed(lambda: read_key(c, typ, len(reads) % nkeys))
                reads.append(ms)
                if len(reads) % 20 == 0 and not bgsave_in_progress(c):
                    break
                if len(reads) > 200000 or time.time() - t0 > 1800:
                    break
            during_read_s = time.time() - t0
            while bgsave_in_progress(c):
                time.sleep(0.05)
            reads.sort()
            during_p99 = pct(reads, 0.99)
            write_ops = writes / during_write_s if during_write_s > 0 else 0.0
            p99_ratio = during_p99 / base_p99 if base_p99 > 0 else None
            tput_ratio = write_ops / base_write_ops if base_write_ops > 0 else None
            coverage_ok = writes >= required
            row = {
                'nkeys': nkeys, 'dataset_bytes': dataset,
                'payload_bytes': nkeys * NFIELDS * VLEN,
                'build_s': round(build_s, 1),
                'baseline_p99_ms': round(base_p99, 3), 'during_p99_ms': round(during_p99, 3),
                'p99_ratio': round(p99_ratio, 3) if p99_ratio is not None else None,
                'baseline_write_ops': round(base_write_ops, 1),
                'during_write_ops': round(write_ops, 1),
                'throughput_ratio': round(tput_ratio, 3) if tput_ratio is not None else None,
                'first_write_stall_ms': round(first_stall_ms, 3),
                'writes_during_save': writes, 'writes_required': required,
                'coverage_ok': coverage_ok, 'during_write_s': round(during_write_s, 1),
                'during_read_s': round(during_read_s, 1),
            }
            return row
        finally:
            c.close()
    finally:
        stop(proc)


def decide(row):
    """(p99_verdict, throughput_verdict); ERROR when the 10% coverage missed."""
    if not row['coverage_ok']:
        return 'ERROR', 'ERROR'
    p = 'PASS' if row['p99_ratio'] is not None and row['p99_ratio'] <= P99_MAX else 'FAIL'
    t = 'PASS' if row['throughput_ratio'] is not None and row['throughput_ratio'] >= TPUT_MIN else 'FAIL'
    return p, t


def self_test():
    assert pct(sorted([1.0, 2.0, 3.0, 4.0]), 0.99) == 4.0
    assert pct([], 0.99) == 0.0
    ok = {'p99_ratio': 1.5, 'throughput_ratio': 0.9, 'coverage_ok': True}
    assert decide(ok) == ('PASS', 'PASS')
    assert decide(dict(ok, p99_ratio=2.01)) == ('FAIL', 'PASS')
    assert decide(dict(ok, throughput_ratio=0.79)) == ('PASS', 'FAIL')
    assert decide(dict(ok, coverage_ok=False)) == ('ERROR', 'ERROR')
    assert key(3) == b'bg000003'
    assert len(val(b'v', 7, 2)) == VLEN
    assert len(initial_fields()) == NFIELDS and len(initial_members()) == NFIELDS
    assert len(initial_fields()[0][1]) == VLEN
    assert len(initial_members()[0]) == VLEN
    print('self-test ok')


def main():
    if sys.argv[1:] == ['--self-test']:
        return self_test()
    ferro, vsrc, out = Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3])
    typ = sys.argv[sys.argv.index('--type') + 1]
    assert typ in ('hash', 'set'), typ
    out.mkdir(parents=True, exist_ok=True)
    vbin = vsrc / 'valkey-server'
    assert vbin.exists(), f'missing {vbin}'
    target_mb = int(os.environ.get('BGSAVE_TARGET_MB', '1024'))
    base = int(os.environ.get('BGSAVE_BASE_PORT', '17950'))
    spec = json.load(open(Path(__file__).resolve().parent.parent / 'bench/cells.json'))
    names = [c['name'] for c in spec['bgsave_cells'] if c['type'] == typ]
    rows = []
    for i, name in enumerate(names):
        ferro_row = measure_cell(ferro, base + i * 2, out / f'{name}-ferro', typ, target_mb, False)
        valkey_row = measure_cell(vbin, base + i * 2 + 1, out / f'{name}-valkey', typ, target_mb, True)
        p, t = decide(ferro_row)
        stall_vs = ferro_row['first_write_stall_ms'] - valkey_row['first_write_stall_ms']
        rows.append({
            'cell': name, 'ferro': ferro_row, 'valkey': valkey_row,
            'p99_verdict': p, 'throughput_verdict': t,
            'stall_verdict': 'WAIVED',
            'stall_note': (f"ferro {ferro_row['first_write_stall_ms']} ms vs valkey "
                           f"{valkey_row['first_write_stall_ms']} ms "
                           f"(delta {stall_vs:+.3f} ms; gate ferro <= valkey + 2 ms, "
                           f"WAIVED per type until ADR-0010)"),
        })
        print(f"{name}: p99 {ferro_row['p99_ratio']}x [{p}] "
              f"throughput {ferro_row['throughput_ratio']}x [{t}] "
              f"stall {ferro_row['first_write_stall_ms']} ms [WAIVED]", flush=True)
    (out / 'bgsave_gate.json').write_text(json.dumps(rows, indent=1))
    bad = [r['cell'] for r in rows
           if r['p99_verdict'] not in ('PASS',) or r['throughput_verdict'] not in ('PASS',)
           or r['ferro']['coverage_ok'] is not True]
    print('bgsave gate:', 'FAIL ' + str(bad) if bad else 'PASS (stall WAIVED)')
    return 1 if bad else 0


if __name__ == '__main__':
    sys.exit(main())
