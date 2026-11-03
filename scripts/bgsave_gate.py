#!/usr/bin/env python3
"""BGSAVE gate for one Phase 1 type (hash or set).

One dataset per cell in bench/cells.json `bgsave_cells` (reads
`target_bytes` and `write_fraction` from the cell): N keys x 16 x 16KB,
rewriting exactly int(write_fraction * N) EXISTING fields/members, each on
a distinct key (the first-stall write to key 0 is write 1 of the kwrite
counted writes; no key is written twice): hash rewrites a different
existing field (cycling f00..f15) with a different value of the same size;
set removes one existing member and adds a different member of the same
size, so the bytes actually change.
One save per rep carries a single mixed load (reads + writes interleaved);
p99 and write throughput are measured under that same load, against the
same mixed load on the same engine with no save running (the baseline is
the same engine idle; the Valkey rep is context only, never the ratio
denominator):

  - read p99 during the save vs the idle baseline (gate: every
    non-errored rep <= 2x),
  - write throughput over the write phase on both sides (N4: kwrite /
    time-to-complete-the-writes, so the save tail cannot bias the ratio;
    gate: every non-errored rep >= 0.8x),
  - the first-write stall after BGSAVE starts (WAIVED per type until
    ADR-0010 merges; reported, never PASS),
  - memory clauses (exit-gates row (e) L1-L3): extra memory <= 1x the value
    + L2, transient <= 2x and <= Valkey parent+child in the same scenario,
    drain to <= baseline + L2 (extra <= L2, N5) within 30 s/GB,
    with used_memory sampled every 100 ms around the save.
    ADR-0010 is not implemented, so the gate verdict for these clauses is
    reported as NOT-APPLICABLE-UNTIL-ADR-0010 and gate (e) can never PASS
    (H-C): it is FAIL (or ERROR), never PASS, until the clauses are
    measured and passed — but every clause gets an explicit measured
    per-rep/per-cell verdict in the JSON (N5).

3 reps per engine pair (one Valkey reference rep per rep, recorded as
context). Every wait is bounded; a stuck save or start fails the rep with
ERROR, and an ERROR result reports no medians. 99th percentile below is
the 99.0th percentile (nearest-rank).

Usage: bgsave_gate.py FERRO_BIN VALKEY_SRC OUT_DIR --type hash|set
Standard library only; run with python3 -I.
Env: BGSAVE_TARGET_MB (default 1024, smoke-test override),
     BGSAVE_BASE_PORT (default 17950), BGSAVE_REPS (default 3),
     BGSAVE_SAVE_TIMEOUT (default 1800), BGSAVE_MIN_READS (default 100).
"""
import json
import os
import re
import socket
import subprocess
import sys
import time
from pathlib import Path

P99_MAX = 2.0
TPUT_MIN = 0.8
REPS = int(os.environ.get('BGSAVE_REPS', '3'))
SAVE_TIMEOUT = float(os.environ.get('BGSAVE_SAVE_TIMEOUT', '1800'))
MIN_READS = int(os.environ.get('BGSAVE_MIN_READS', '100'))
NFIELDS = 16
VLEN = 16384
BASELINE_READS = 1000
BASELINE_WRITES = 200
DRAIN_S_PER_GB = 30.0
# Row (e) L1: the stall bound holds for captured non-target payload <= 16 MB.
L1_MAX_PAYLOAD = 16 * 1024 * 1024
# Row (e) L2 floor: 2 MiB plus per-touched-clone <= 64 KiB pending
# (the +1 bit/bucket term needs bucket counts, reported as unmeasured).
L2_BASE = 2 * 1024 * 1024
L2_PER_TOUCHED = 64 * 1024

NOT_APPLICABLE = 'NOT-APPLICABLE-UNTIL-ADR-0010'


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
            time.sleep(.05)
    raise RuntimeError('server did not start')


def start(binpath, port, workdir, is_valkey):
    if workdir.exists():
        raise RuntimeError(f'refusing to reuse workdir (H10: fresh dir per run): {workdir}')
    workdir.mkdir(parents=True)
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
    """Nearest-rank q percentile (q=0.99 is the 99.0th percentile)."""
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


def rewrite_existing(c, typ, n, seq):
    """One real mutating write to an EXISTING field/member (same size).

    Hash: rewrites a different existing field (cycling f00..f15) with a
    different value of the same (VLEN) size. Set: removes one existing
    member and adds a different member of the same (VLEN) size, so the
    bytes actually change (H-D: the old SADD-existing-member write was a
    no-op). Returns the reply of the mutating write."""
    if typ == 'hash':
        return c.cmd(b'HSET', key(n), b'f%02d' % (seq % NFIELDS), val(b'w', seq, 6))
    r = c.cmd(b'SREM', key(n), val(b'm', seq % NFIELDS, 2))
    assert not err(r), r
    return c.cmd(b'SADD', key(n), val(b'w', seq, 6))


def read_key(c, typ, n):
    if typ == 'hash':
        return c.cmd(b'HGETALL', key(n))
    return c.cmd(b'SMEMBERS', key(n))


def timed(fn):
    t = time.time()
    r = fn()
    return r, (time.time() - t) * 1000


def mixed_load(c, typ, nkeys, kwrite, seq0, min_reads=0, until_save_done=False, timeout=SAVE_TIMEOUT,
               start_key=0):
    """Interleaved writes (exactly kwrite distinct-key writes, keys
    start_key..start_key+kwrite-1, one write each) + timed reads.

    Runs until the save is done (polling INFO every op batch) when
    until_save_done, otherwise until min_reads reads are done. Bounded by
    timeout in all cases; raises RuntimeError on timeout or a write error.
    If the save finishes before all kwrite writes have landed, late=True:
    those writes were not "during the save" (lengthen the dataset or
    workload instead of relaxing the rule). Returns (write_ops_per_s over
    the whole window, write_ops_per_s over the write phase only, i.e.
    kwrite / time-to-complete-the-writes (N4), read_ms_list, elapsed_s,
    writes, write_phase_s, peak_used, late).
    """
    reads = []
    writes = 0
    late = False
    seq = seq0
    t0 = time.time()
    write_done_s = None
    peak_used = 0
    last_mem_poll = 0.0
    while True:
        if writes < kwrite:
            if until_save_done and not bgsave_in_progress(c):
                late = True
            r = rewrite_existing(c, typ, start_key + writes, seq)
            if err(r):
                raise RuntimeError(f'write failed: {r}')
            writes += 1
            seq += 1
            if writes >= kwrite:
                write_done_s = time.time() - t0
        for _ in range(9):
            _, ms = timed(lambda: read_key(c, typ, len(reads) % nkeys))
            reads.append(ms)
        now = time.time()
        # N5: sample used_memory every 100 ms around the save so the
        # transient peak is not missed by a 1 s poll.
        if now - last_mem_poll >= 0.1:
            try:
                peak_used = max(peak_used, used_memory(c))
            except RuntimeError:
                pass
            last_mem_poll = now
        if writes >= kwrite:
            if until_save_done:
                if len(reads) >= min_reads and not bgsave_in_progress(c):
                    break
            elif len(reads) >= min_reads:
                break
        if now - t0 > timeout:
            raise RuntimeError(f'mixed load timed out after {timeout}s (save stuck?)')
    el = time.time() - t0
    if write_done_s is None:
        write_done_s = el
    wops_write = (writes / write_done_s) if write_done_s > 0 and writes else 0.0
    return writes / el if el > 0 else 0.0, wops_write, reads, el, writes, write_done_s, peak_used, late


def measure_rep(binpath, port, workdir, typ, nkeys, kwrite, is_valkey):
    """One full rep on a fresh server: build, idle baseline, save + mixed load, drain."""
    if max(len(initial_fields()[0][1]), len(initial_members()[0])) > L1_MAX_PAYLOAD:
        raise RuntimeError('L1: field/member payload exceeds the 16 MB stall bound')
    proc = start(binpath, port, workdir, is_valkey)
    try:
        c = C(port)
        try:
            build_s = build(c, typ, nkeys)
            base_used = used_memory(c)
            dataset = base_used
            # Idle baseline: the same mixed load on the same engine with no
            # save running. The Valkey rep below is context only. The
            # throughput comparison uses the write-phase rate on both sides
            # (N4): kwrite writes with 9 interleaved reads each, so the save
            # tail after the writes land cannot bias the ratio.
            _, base_wops_write, base_reads, _, _, _, _, _ = mixed_load(
                c, typ, nkeys, kwrite, 900000, min_reads=BASELINE_READS)
            base_reads.sort()
            base_p99 = pct(base_reads, 0.99)
            # The save with the mixed load running through it. The
            # first-stall write to key 0 IS write 1 of the kwrite counted
            # writes (N4: no key-0 double write); mixed_load covers keys
            # 1..kwrite-1.
            r = c.cmd('BGSAVE')
            assert not err(r) and r in (b'Background saving started', 'OK'), r
            t_first = time.time()
            wr = rewrite_existing(c, typ, 0, 1)
            first_stall_ms = (time.time() - t_first) * 1000
            assert not err(wr), wr
            rest = kwrite - 1
            if rest > 0:
                _, wops_write, reads, during_s, writes, write_s, peak_used, late = mixed_load(
                    c, typ, nkeys, rest, 2, min_reads=MIN_READS,
                    until_save_done=True, start_key=1)
                writes_total = writes + 1
                write_s_total = first_stall_ms / 1000.0 + write_s
            else:
                # Degenerate kwrite <= 1: the stall write is the whole write
                # phase; still run the read/save-wait tail for p99 + drain.
                _, _, reads, during_s, _, _, peak_used, late = mixed_load(
                    c, typ, nkeys, 0, 2, min_reads=MIN_READS,
                    until_save_done=True, start_key=1)
                writes_total = 1
                write_s_total = first_stall_ms / 1000.0
                late = late or not bgsave_in_progress(c)
            wops_write_total = (kwrite / write_s_total) if write_s_total > 0 else 0.0
            deadline = time.time() + SAVE_TIMEOUT
            while bgsave_in_progress(c):
                if time.time() > deadline:
                    raise RuntimeError('save did not finish within SAVE_TIMEOUT')
                time.sleep(0.05)
            reads.sort()
            during_p99 = pct(reads, 0.99)
            # Drain watch: used_memory back to <= baseline + L2 (extra <= L2,
            # N5) within 30 s/GB, polled every 100 ms (measured; the verdict
            # below stays NOT-APPLICABLE until ADR-0010).
            value_bytes = nkeys * NFIELDS * VLEN
            l2_floor = L2_BASE + kwrite * L2_PER_TOUCHED
            drain_budget = DRAIN_S_PER_GB * max(dataset, 1) / (1024 ** 3)
            drain_t0 = time.time()
            drained_at = None
            cur = used_memory(c)
            while time.time() - drain_t0 <= drain_budget:
                if cur <= base_used + l2_floor:
                    drained_at = time.time() - drain_t0
                    break
                time.sleep(0.1)
                cur = used_memory(c)
            peak_extra = max(0, peak_used - base_used) if peak_used else 0
            # N5: explicit per-clause verdicts per rep (measured; the gate
            # verdict below stays NOT-APPLICABLE until ADR-0010 merges).
            extra_ok = peak_extra <= value_bytes + l2_floor
            transient_2x_ok = (peak_used <= 2 * base_used) if peak_used else False
            return {
                'nkeys': nkeys, 'dataset_bytes': dataset,
                'payload_bytes': value_bytes,
                'build_s': round(build_s, 1),
                'baseline_p99_ms': round(base_p99, 3),
                'during_p99_ms': round(during_p99, 3),
                'p99_ratio': round(during_p99 / base_p99, 3) if base_p99 > 0 else None,
                'baseline_write_ops': round(base_wops_write, 1),
                'during_write_ops': round(wops_write_total, 1),
                'throughput_ratio': round(wops_write_total / base_wops_write, 3) if base_wops_write > 0 else None,
                'write_phase_s': round(write_s_total, 3),
                'first_write_stall_ms': round(first_stall_ms, 3),
                'writes_during_save': writes_total, 'writes_required': kwrite,
                'writes_late': late,
                'coverage_ok': writes_total >= kwrite and not late,
                'during_s': round(during_s, 1),
                'reads_during_save': len(reads),
                'base_used_bytes': base_used,
                'peak_used_bytes': peak_used,
                'peak_extra_bytes': peak_extra,
                'l2_floor_bytes': l2_floor,
                'extra_ok': extra_ok,
                'transient_2x_ok': transient_2x_ok,
                'drain_s': round(drained_at, 1) if drained_at is not None else None,
                'drain_budget_s': round(drain_budget, 1),
                'drained': drained_at is not None,
            }
        finally:
            c.close()
    finally:
        stop(proc)


def outside_repo(path):
    """True unless path resolves inside the engine git checkout."""
    here = Path(__file__).resolve().parent.parent
    try:
        top = Path(subprocess.run(
            ['git', '-C', str(here), 'rev-parse', '--show-toplevel'],
            capture_output=True, text=True, check=True).stdout.strip())
    except (subprocess.CalledProcessError, OSError):
        top = here
    rp = Path(path).resolve()
    return rp != top and top not in rp.parents


def decide(rows):
    """Verdicts over the ferro reps. Every non-errored rep must pass its
    bound (M-B); a rep missing coverage or ratios makes the result ERROR
    (never PASS). Memory clauses are measured but
    NOT-APPLICABLE-UNTIL-ADR-0010 (never PASS): see main, which caps the
    gate at FAIL. Returns (p99_verdict, throughput_verdict, summary|None);
    summary (worst + median) is None on ERROR, and then no medians are
    reported (H-D)."""
    ok_rows = [r for r in rows if r.get('coverage_ok') and r.get('p99_ratio') is not None
               and r.get('throughput_ratio') is not None]
    if len(ok_rows) < len(rows) or not ok_rows:
        return 'ERROR', 'ERROR', None
    import statistics
    ps = sorted(r['p99_ratio'] for r in ok_rows)
    ts = sorted(r['throughput_ratio'] for r in ok_rows)
    summary = {'p99_median': statistics.median(ps), 'p99_worst': max(ps),
               'throughput_median': statistics.median(ts),
               'throughput_worst': min(ts)}
    pv = 'PASS' if all(p <= P99_MAX for p in ps) else 'FAIL'
    tv = 'PASS' if all(t >= TPUT_MIN for t in ts) else 'FAIL'
    return pv, tv, summary


def self_test():
    assert pct(sorted([1.0, 2.0, 3.0, 4.0]), 0.99) == 4.0
    assert pct([], 0.99) == 0.0
    ok = {'p99_ratio': 1.5, 'throughput_ratio': 0.9, 'coverage_ok': True}
    assert decide([ok])[0:2] == ('PASS', 'PASS')
    assert decide([dict(ok, p99_ratio=2.01)])[0:2] == ('FAIL', 'PASS')
    assert decide([dict(ok, throughput_ratio=0.79)])[0:2] == ('PASS', 'FAIL')
    # M-B: one bad rep fails the cell even when the median would pass.
    assert decide([ok, ok, dict(ok, p99_ratio=2.5)])[0:2] == ('FAIL', 'PASS')
    assert decide([dict(ok, coverage_ok=False)])[0:2] == ('ERROR', 'ERROR')
    assert decide([dict(ok, coverage_ok=False)])[2] is None
    assert decide([])[0:2] == ('ERROR', 'ERROR')
    assert key(3) == b'bg000003'
    assert len(val(b'v', 7, 2)) == VLEN
    assert len(initial_fields()) == NFIELDS and len(initial_members()) == NFIELDS
    assert len(initial_fields()[0][1]) == VLEN
    assert len(initial_members()[0]) == VLEN
    assert L2_BASE == 2 * 1024 * 1024
    print('self-test ok')


def main():
    if sys.argv[1:] == ['--self-test']:
        return self_test()
    ferro, vsrc, out = Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3])
    typ = sys.argv[sys.argv.index('--type') + 1]
    assert typ in ('hash', 'set'), typ
    if not outside_repo(out):
        sys.exit(f'refusing OUT inside the repo (H10): {out}')
    if out.exists() and any(out.iterdir()):
        sys.exit(f'refusing to reuse non-empty OUT (H10: fresh dir per run): {out}')
    out.mkdir(parents=True, exist_ok=True)
    vbin = vsrc / 'valkey-server'
    assert vbin.exists(), f'missing {vbin}'
    target_mb = int(os.environ.get('BGSAVE_TARGET_MB', '1024'))
    base = int(os.environ.get('BGSAVE_BASE_PORT', '17950'))
    spec = json.load(open(Path(__file__).resolve().parent.parent / 'bench/cells.json'))
    cells = [c for c in spec['bgsave_cells'] if c['type'] == typ]
    if not cells:
        sys.exit(f'no bgsave_cells for type {typ}')
    rows = []
    for i, cell in enumerate(cells):
        target_bytes = cell['target_bytes'] * target_mb // 1024
        nkeys = max(1, target_bytes // (NFIELDS * VLEN))
        kwrite = max(1, int(cell['write_fraction'] * nkeys))
        ferro_reps = []
        for rep in range(REPS):
            try:
                ferro_reps.append(measure_rep(
                    ferro, base + i * 4 + rep, out / f"{cell['name']}-ferro-r{rep}",
                    typ, nkeys, kwrite, False))
            except (RuntimeError, AssertionError, OSError) as e:
                print(f"{cell['name']} ferro rep {rep}: ERROR {e}", flush=True)
                ferro_reps.append({'rep': rep, 'error': f'{type(e).__name__}: {e}'})
        # One Valkey reference rep per rep, recorded as context only (the
        # ratios use the same-engine idle baseline, never Valkey) (M-B/H-D).
        valkey_reps = []
        for rep in range(REPS):
            try:
                valkey_reps.append(measure_rep(
                    vbin, base + i * 4 + REPS + rep, out / f"{cell['name']}-valkey-r{rep}",
                    typ, nkeys, kwrite, True))
            except (RuntimeError, AssertionError, OSError) as e:
                print(f"{cell['name']} valkey rep {rep}: ERROR {e}", flush=True)
                valkey_reps.append({'rep': rep, 'error': f'{type(e).__name__}: {e}'})
        valkey_rep = next((r for r in valkey_reps if 'error' not in r), {'error': 'all valkey reps failed'})
        p, t, summary = decide(ferro_reps)
        # H-D: on ERROR report no medians.
        p_med = round(summary['p99_median'], 3) if summary else None
        t_med = round(summary['throughput_median'], 3) if summary else None
        p_worst = round(summary['p99_worst'], 3) if summary else None
        t_worst = round(summary['throughput_worst'], 3) if summary else None
        stall_vs = None
        ferro_ok = [r for r in ferro_reps if 'error' not in r]
        if ferro_ok and 'first_write_stall_ms' in valkey_rep:
            stall_vs = ferro_ok[0]['first_write_stall_ms'] - valkey_rep['first_write_stall_ms']
        # N5: explicit per-clause measured verdicts. The gate verdict for
        # the memory clauses stays NOT-APPLICABLE until ADR-0010 (H-C), but
        # each clause is evaluated here so the JSON shows exactly which
        # clause would pass/fail. Drain target is baseline + L2 (extra <=
        # L2, N5), not baseline + 1x value + L2.
        ferro_measured = [r for r in ferro_reps if 'error' not in r]
        valkey_measured = [r for r in valkey_reps if 'error' not in r]
        if ferro_measured:
            extra_v = 'PASS' if all(r.get('extra_ok') for r in ferro_measured) else 'FAIL'
            trans2_v = 'PASS' if all(r.get('transient_2x_ok') for r in ferro_measured) else 'FAIL'
            drain_v = 'PASS' if all(r.get('drained') for r in ferro_measured) else 'FAIL'
        else:
            extra_v = trans2_v = drain_v = 'ERROR'
        if ferro_measured and valkey_measured:
            transV_v = ('PASS' if max(r.get('peak_extra_bytes', 0) for r in ferro_measured)
                         <= max(r.get('peak_extra_bytes', 0) for r in valkey_measured) else 'FAIL')
        elif ferro_measured:
            transV_v = 'ERROR'
        else:
            transV_v = 'ERROR'
        rows.append({
            'cell': cell['name'], 'nkeys': nkeys, 'kwrite': kwrite,
            'target_bytes': target_bytes,
            'ferro_reps': ferro_reps, 'valkey_reps': valkey_reps, 'valkey': valkey_rep,
            'p99_ratio_median': p_med, 'p99_ratio_worst': p_worst,
            'throughput_ratio_median': t_med, 'throughput_ratio_worst': t_worst,
            'p99_verdict': p, 'throughput_verdict': t,
            'stall_verdict': 'WAIVED',
            'stall_note': (f"ferro {[r.get('first_write_stall_ms') for r in ferro_reps]} ms vs valkey "
                           f"{valkey_rep.get('first_write_stall_ms')} ms "
                           f"(delta {stall_vs:+.3f} ms on rep 0; gate ferro <= valkey + 2 ms, "
                           f"WAIVED per type until ADR-0010)" if stall_vs is not None else
                           'WAIVED per type until ADR-0010 (no valkey stall to compare)'),
            'memory_clauses': 'NOT-APPLICABLE-UNTIL-ADR-0010',
            'memory_clause_verdicts': {
                'extra_le_value_plus_l2': extra_v,
                'transient_le_2x': trans2_v,
                'transient_le_valkey': transV_v,
                'drain_to_base_plus_l2': drain_v,
            },
            'memory_note': ('per-rep extra/transient/drain measured (see memory_clause_verdicts); '
                            'gate verdict NOT-APPLICABLE until ADR-0010 merges, '
                            'so (e) never PASSes on these clauses'),
        })
        print(f"{cell['name']}: p99 median {rows[-1]['p99_ratio_median']}x worst {p_worst}x [{p}] "
              f"throughput median {rows[-1]['throughput_ratio_median']}x worst {t_worst}x [{t}] "
              f"valkey peak extras {[r.get('peak_extra_bytes') for r in valkey_reps]} B [context]", flush=True)
    (out / 'bgsave_gate.json').write_text(json.dumps(rows, indent=1))
    # H-C: (e) can never PASS while the L1-L3 memory clauses are
    # NOT-APPLICABLE-UNTIL-ADR-0010. A clean p99/throughput cell is FAIL
    # (not PASS); any errored ferro rep is ERROR (and reports no medians).
    # N12: Valkey reps are context only (the ratios use the same-engine
    # idle baseline), so a failed Valkey rep is noted, never ERROR.
    errors = [r['cell'] for r in rows
              if r['p99_verdict'] == 'ERROR' or r['throughput_verdict'] == 'ERROR'
              or any('error' in fr for fr in r['ferro_reps'])]
    bad = [r['cell'] for r in rows if r['cell'] not in errors
           and (r['p99_verdict'] != 'PASS' or r['throughput_verdict'] != 'PASS')]
    if errors:
        print('bgsave gate: ERROR ' + str(errors) + ' (no medians; memory clauses NOT-APPLICABLE-UNTIL-ADR-0010)')
    else:
        why = bad if bad else [r['cell'] for r in rows]
        print('bgsave gate: FAIL ' + str(why) + ' (stall WAIVED; memory clauses NOT-APPLICABLE-UNTIL-ADR-0010, so (e) cannot PASS)')
    return 1


if __name__ == '__main__':
    sys.exit(main())
