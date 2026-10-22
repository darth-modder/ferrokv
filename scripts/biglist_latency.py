#!/usr/bin/env python3
"""Big-list BGSAVE latency harness (ADR-0008 "Gate"). Standard library only; run with python3 -I.
Every client command is timed from BEFORE BGSAVE until rdb_bgsave_in_progress:0."""
import argparse, json, os, shutil, socket, subprocess, sys, threading, time
from pathlib import Path
ROOT = Path(__file__).resolve().parents[2]
CELLS = ['lpush_rpush', 'pops', 'lset_linsert_lrem_ltrim', 'storm', 'rename', 'move', 'expire_persist',
         'del', 'slow_writer', 'plain_nodes', 'compressed']
DIGEST_CELLS = ('rename', 'move', 'expire_persist')
V = b'v' * 100
def enc(*a):
    out = b'*%d\r\n' % len(a)
    for x in a:
        x = x if isinstance(x, bytes) else str(x).encode()
        out += b'$%d\r\n%s\r\n' % (len(x), x)
    return out
class E(bytes): pass
class C:
    def __init__(s, port):
        s.s = socket.create_connection(('127.0.0.1', port)); s.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1); s.f = s.s.makefile('rb')
    def cmd(s, *a):
        s.s.sendall(enc(*a)); return s.read()
    def read(s):
        l = s.f.readline().rstrip(b'\r\n'); t = l[:1]; r = l[1:]
        if t == b'$':
            n = int(r)
            return None if n < 0 else s.f.read(n + 2)[:-2]
        if t == b'*': return None if int(r) < 0 else [s.read() for _ in range(int(r))]
        if t == b':': return int(r)
        return E(r) if t == b'-' else r
def err(r): return isinstance(r, E)
def info(c):
    d = {}
    for ln in c.cmd('INFO').decode(errors='replace').splitlines():
        k, _, v = ln.partition(':')
        if _: d[k] = v
    return d
def rss_mb(pid): return int(open('/proc/%d/status' % pid).read().split('VmRSS:')[1].split()[0]) / 1024
def digest(c):
    for a in (('DEBUG', 'DIGEST-VALUE', 'big'), ('DEBUG', 'DIGEST')):
        r = c.cmd(*a)
        if not err(r): return repr(r)
    return None
def mixed(elem):
    x = b'x'
    return [('LPUSH', 'big', x), ('RPUSH', 'big', x), ('LPOP', 'big'), ('RPOP', 'big'), ('LMOVE', 'big', 'big', 'LEFT', 'RIGHT'),
            ('LMPOP', 1, 'big', 'LEFT'), ('LSET', 'big', 5, b'y'), ('LINSERT', 'big', 'BEFORE', V, x), ('LREM', 'big', 1, x),
            ('RPUSH', 'big', x), ('LTRIM', 'big', 0, -2), ('LRANGE', 'big', 0, 9), ('LINDEX', 'big', 700000)]
def cell_ops(cell):
    """returns (ops, sleep_s, n_clients)"""
    x = b'x'
    t = {'lpush_rpush': [('LPUSH', 'big', x), ('RPUSH', 'big', x)],
         'pops': [('LPUSH', 'big', x), ('LPOP', 'big'), ('RPOP', 'big'), ('LMOVE', 'big', 'big', 'LEFT', 'RIGHT'), ('LMPOP', 1, 'big', 'LEFT')],
         'lset_linsert_lrem_ltrim': [('LSET', 'big', 5, b'y'), ('LINSERT', 'big', 'BEFORE', V, x), ('LREM', 'big', 1, x),
                                     ('RPUSH', 'big', x), ('LTRIM', 'big', 0, -2)],
         'rename': [('RENAME', 'big', 'big2'), ('RENAME', 'big2', 'big')],
         'move': [('MOVE', 'big', 1), ('SELECT', 1), ('MOVE', 'big', 0), ('SELECT', 0)],
         'expire_persist': [('EXPIRE', 'big', 1000), ('PERSIST', 'big')],
         'del': [('DEL', 'big')]}
    if cell == 'storm': return mixed(0), 0, 2
    return t.get(cell, mixed(0)), 0.002, 1
def stats(v):
    v = sorted(v)
    return {'n': len(v), 'max': v[-1], 'p99': v[int(len(v) * .99)], 'median': v[len(v) // 2]} if v else {'n': 0, 'max': 0, 'p99': 0, 'median': 0}
def fmt(s): return f"n={s['n']} max {s['max']:.1f} p99 {s['p99']:.2f} med {s['median']:.3f}"
def run(a, cell, kind, label, binp, rep, port):
    d = Path(a.workdir) / f'{cell}-{label}-r{rep}'
    shutil.rmtree(d, ignore_errors=True); d.mkdir(parents=True)
    if kind == 'valkey':
        argv = [a.valkey_dir + '/valkey-server', '--port', str(port), '--dir', str(d), '--save', '', '--io-threads', '1', '--logfile', str(d / 'log')]
    else:
        argv = [binp, '--port', str(port), '--dir', str(d)]
    p = subprocess.Popen(argv, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    rec = {'cell': cell, 'server': label, 'rep': rep, 'note': None}
    try:
        c = None
        for _ in range(100):
            try: c = C(port); c.cmd('PING'); break
            except OSError: time.sleep(.1)
        elem = 100000 if cell == 'plain_nodes' else a.elem
        count = int(a.list_mb * 1e6 / elem); batch = max(1, min(500, 5000000 // elem)); val = b'v' * elem
        c.cmd('CONFIG', 'SET', 'list-max-listpack-size', a.fill)
        c.cmd('CONFIG', 'SET', 'list-compress-depth', 1 if cell == 'compressed' else a.compress_depth)
        for i in range(0, count, batch):
            c.cmd('RPUSH', 'big', *[val] * min(batch, count - i))
        if cell == 'slow_writer':
            for i in range(20): c.cmd('RPUSH', f'filler{i}', b'f')
            if err(c.cmd('CONFIG', 'SET', 'rdb-key-save-delay', 100000)):
                rec['note'] = 'SKIP: server does not support rdb-key-save-delay'; return rec
        rss0 = rss_mb(p.pid); d0 = digest(c) if a.digest_check else None
        ops, slp, nthr = cell_ops(cell); allv = []; stop = threading.Event(); errs = [0]
        def loop(k):
            w = C(port)
            while not stop.is_set():
                op = ops[k % len(ops)]; k += 1
                t0 = time.perf_counter(); r = w.cmd(*op); t1 = time.perf_counter()
                allv.append((t0, t1, (t1 - t0) * 1000)); errs[0] += err(r)
                if slp: time.sleep(slp)
        ths = [threading.Thread(target=loop, args=(i * 5,)) for i in range(nthr)]
        for t in ths: t.start()
        time.sleep(0.5)
        poll = C(port); tb0 = time.perf_counter(); c.cmd('BGSAVE'); tb1 = time.perf_counter()
        peak_rss, orph_peak, deadline = rss0, 0, time.time() + 120
        while time.time() < deadline:
            inf = info(poll); peak_rss = max(peak_rss, rss_mb(p.pid))
            orph_peak = max(orph_peak, int(inf.get('snapshot_orphan_bytes_peak', inf.get('snapshot_orphan_bytes', 0)) or 0))
            if inf.get('rdb_bgsave_in_progress') == '0': break
            time.sleep(0.02)
        t_done = time.perf_counter(); stop.set()
        for t in ths: t.join()
        inf = info(poll)
        orph_peak = max(orph_peak, int(inf.get('snapshot_orphan_bytes_peak', 0) or 0))
        ferro = kind != 'valkey'
        rec.update(rss_mb=round(rss0), bgsave_ms=(tb1 - tb0) * 1000, errs=errs[0],
                   gate=stats([x[2] for x in allv if x[0] <= t_done]), old=stats([x[2] for x in allv if x[0] >= tb1]),
                   orphan_peak=int(inf.get('snapshot_orphan_bytes_peak', orph_peak) or orph_peak) if ferro and 'snapshot_orphan_bytes' in inf else None,
                   orphan_final=int(inf['snapshot_orphan_bytes']) if ferro and 'snapshot_orphan_bytes' in inf else None,
                   cow=None if ferro else int(inf.get('rdb_last_cow_size', 0)), rss_delta_mb=round(peak_rss - rss0, 1), list_bytes=count * elem)
        if a.digest_check and cell in DIGEST_CELLS:
            fx = C(port)
            if fx.cmd('EXISTS', 'big2') == 1: fx.cmd('RENAME', 'big2', 'big')
            fx.cmd('SELECT', 1)
            if fx.cmd('EXISTS', 'big') == 1: fx.cmd('MOVE', 'big', 0)
            fx.cmd('SELECT', 0); fx.cmd('PERSIST', 'big'); d1 = digest(fx)
            rec['digest'] = 'n/a' if d0 is None else ('equal' if d0 == d1 else 'DIFFER')
            assert d0 is None or d0 == d1, f'digest changed in {cell} on {label}'
    finally:
        try: C(port).cmd('SHUTDOWN', 'NOSAVE')
        except Exception: pass
        try: p.wait(20)
        except Exception: p.kill()
    return rec
def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--ferro', action='append', default=[], metavar='LABEL=PATH')
    ap.add_argument('--valkey-dir', default=str(ROOT / 'reference/valkey-9.1.2/src'))
    ap.add_argument('--list-mb', type=float, default=100); ap.add_argument('--elem', type=int, default=100)
    ap.add_argument('--fill', default='-2', choices=['-2', '-5']); ap.add_argument('--compress-depth', type=int, default=0, choices=[0, 1])
    ap.add_argument('--reps', type=int, default=3); ap.add_argument('--cells', default='all')
    ap.add_argument('--out', default=None); ap.add_argument('--port-base', type=int, default=16900)
    ap.add_argument('--workdir', required=True); ap.add_argument('--digest-check', action='store_true')
    a = ap.parse_args()
    cells = CELLS if a.cells == 'all' else a.cells.split(',')
    assert all(c in CELLS for c in cells), f'unknown cell; valid: {CELLS}'
    servers = [('valkey', 'valkey', None)] + [('ferro', *s.split('=', 1)[::1]) for s in a.ferro]
    servers = [servers[0]] + [('ferro', l, b) for _, l, b in servers[1:]]
    recs = []; port = a.port_base
    for cell in cells:
        for rep in range(1, a.reps + 1):
            order = servers[::-1] if rep % 2 == 0 else servers
            for kind, label, binp in order:
                port += 1; r = run(a, cell, kind, label, binp, rep, port); recs.append(r)
                if r.get('note'): print(f"{cell} {label} rep{rep}: {r['note']}", flush=True); continue
                print(f"{cell:24s} {label:14s} rep{rep}: rss {r['rss_mb']}MB BGSAVE {r['bgsave_ms']:.1f}ms GATE[{fmt(r['gate'])}] old[{fmt(r['old'])}] "
                      f"orphan peak/final {r['orphan_peak']}/{r['orphan_final']} cow {r['cow']} rssΔ {r['rss_delta_mb']}MB errs {r['errs']}"
                      + (f" digest {r['digest']}" if 'digest' in r else ''), flush=True)
    if a.out: Path(a.out).write_text(json.dumps({'args': vars(a), 'results': recs}, indent=1))
    print('\n== GATE (ADR-0008): ferro max<=5ms and <=valkey max+2ms; BGSAVE reply <= valkey+2ms; worst over reps ==')
    ok = [r for r in recs if not r.get('note')]
    for cell in cells:
        vk = [r for r in ok if r['cell'] == cell and r['server'] == 'valkey']
        if not vk: continue
        vmax = max(r['gate']['max'] for r in vk); vb = max(r['bgsave_ms'] for r in vk)
        for label in sorted({r['server'] for r in ok if r['cell'] == cell} - {'valkey'}):
            fr = [r for r in ok if r['cell'] == cell and r['server'] == label]
            fmx = max(r['gate']['max'] for r in fr); fb = max(r['bgsave_ms'] for r in fr)
            fo = max(r['orphan_final'] or 0 for r in fr); op = max(r['orphan_peak'] or 0 for r in fr)
            cow = max(r['cow'] for r in vk); dl = max(r['rss_delta_mb'] for r in fr) * 1e6
            for name, good, detail in (
                ('max-cmd', fmx <= 5 and fmx <= vmax + 2, f'ferro {fmx:.1f} vs valkey {vmax:.1f} ms'),
                ('bgsave-reply', fb <= vb + 2, f'ferro {fb:.1f} vs valkey {vb:.1f} ms'),
                ('orphan-final-0', fo == 0, f'final {fo}'),
                ('orphan-peak<=1x', op <= fr[0]['list_bytes'], f'peak {op}'),
                ('rss-delta<=cow', dl <= cow, f'delta {dl/1e6:.1f}MB vs cow {cow/1e6:.1f}MB')):
                print(f"{'PASS' if good else 'FAIL'} {cell} {label} {name}: {detail}")
if __name__ == '__main__': main()
