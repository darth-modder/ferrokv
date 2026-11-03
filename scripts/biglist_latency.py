#!/usr/bin/env python3
"""Big-list BGSAVE latency harness (ADR-0008 "Gate"). Standard library only; run with python3 -I.
Every client command is timed from BEFORE BGSAVE until rdb_bgsave_in_progress:0.

Both servers run with --enable-debug-command yes. Correctness is checked on the DUMP: after the
storm the server is shut down, the dump.rdb is loaded into a fresh server of the same kind and its
DEBUG DIGEST must equal the digest taken before BGSAVE. Latency gates apply only to cells where
Valkey's own max is under 5 ms; the others are gated relative to Valkey. The exit status is 1 when
any check fails or any cell is skipped or missing.
"""
import argparse, json, os, shutil, socket, subprocess, sys, threading, time
sys.setswitchinterval(1e-4)  # the default 5 ms GIL slice would be noise in a 5 ms gate
from pathlib import Path


def ensure_fresh_outside_repo(path):
    """H10: work/out dirs must resolve outside the engine checkout and be fresh."""
    here = Path(__file__).resolve().parent.parent
    try:
        top = Path(subprocess.run(
            ['git', '-C', str(here), 'rev-parse', '--show-toplevel'],
            capture_output=True, text=True, check=True).stdout.strip())
    except (subprocess.CalledProcessError, OSError):
        top = here
    rp = Path(path).resolve()
    if rp == top or top in rp.parents:
        sys.exit(f'refusing work/out dir inside the repo (H10): {path}')
    if rp.exists() and any(rp.iterdir()):
        sys.exit(f'refusing to reuse non-empty dir (H10: fresh dir per run): {path}')
ROOT = Path(__file__).resolve().parents[2]
CELLS = ['lpush_rpush', 'pops', 'lset_linsert_lrem_ltrim', 'storm', 'rename', 'move', 'expire_persist',
         'del', 'slow_writer', 'plain_nodes', 'compressed']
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
    """DEBUG DIGEST of the whole dataset, or None when the command is refused."""
    r = c.cmd('DEBUG', 'DIGEST')
    return None if err(r) or r is None else r.decode()
def mixed(elem):
    """Every op is O(1) or O(a few nodes) on a list of 100-byte elements: the pivot V is at the head, so
    LINSERT/LREM find it at once (an O(N) miss would give Valkey itself a 60 ms max)."""
    x = b'x'
    return [('LPUSH', 'big', x), ('RPUSH', 'big', x), ('LPOP', 'big'), ('RPOP', 'big'), ('LMOVE', 'big', 'big', 'LEFT', 'RIGHT'),
            ('LMPOP', 1, 'big', 'LEFT'), ('LSET', 'big', 5, b'y'), ('LINSERT', 'big', 'BEFORE', V, x), ('LREM', 'big', 1, V),
            ('RPUSH', 'big', x), ('LTRIM', 'big', 0, -2), ('LRANGE', 'big', 0, 9), ('LINDEX', 'big', 1000)]
def cell_ops(cell):
    """returns (ops, sleep_s, n_clients)"""
    x = b'x'
    t = {'lpush_rpush': [('LPUSH', 'big', x), ('RPUSH', 'big', x)],
         'pops': [('LPUSH', 'big', x), ('LPOP', 'big'), ('RPOP', 'big'), ('LMOVE', 'big', 'big', 'LEFT', 'RIGHT'), ('LMPOP', 1, 'big', 'LEFT')],
         'lset_linsert_lrem_ltrim': [('LSET', 'big', 5, b'y'), ('LINSERT', 'big', 'BEFORE', V, x), ('LREM', 'big', 1, V),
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
def start(a, kind, binp, d, port):
    d.mkdir(parents=True, exist_ok=True)
    if kind == 'valkey':
        argv = [a.valkey_dir + '/valkey-server', '--port', str(port), '--dir', str(d), '--save', '', '--io-threads', '1',
                '--enable-debug-command', 'yes', '--logfile', str(d / 'log')]
    else:
        argv = [binp, '--port', str(port), '--dir', str(d), '--enable-debug-command', 'yes']
    p = subprocess.Popen(argv, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(300):
        try:
            c = C(port); c.cmd('PING'); return p, c
        except OSError: time.sleep(.1)
    p.kill(); raise RuntimeError('server did not start: %s' % argv)
def stop(p, port):
    try: C(port).cmd('SHUTDOWN', 'NOSAVE')
    except Exception: pass
    try: p.wait(30)
    except Exception: p.kill(); p.wait()
def run(a, cell, kind, label, binp, rep, port):
    # H10: rep dirs are unique per (cell, label, rep) within a fresh workdir
    # and never cleaned; an old dump.rdb in a reused dir would reload.
    d = Path(a.workdir) / f'{cell}-{label}-r{rep}'
    if d.exists():
        raise RuntimeError(f'refusing to reuse run dir (H10: fresh dir per run): {d}')
    d.mkdir(parents=True)
    p, c = start(a, kind, binp, d, port)
    rec = {'cell': cell, 'server': label, 'rep': rep, 'problems': []}
    try:
        elem = 100000 if cell == 'plain_nodes' else a.elem
        count = int(a.list_mb * 1e6 / elem); batch = max(1, min(500, 5000000 // elem)); val = b'v' * elem
        c.cmd('CONFIG', 'SET', 'list-max-listpack-size', a.fill)
        c.cmd('CONFIG', 'SET', 'list-compress-depth', 1 if cell == 'compressed' else a.compress_depth)
        for i in range(0, count, batch):
            c.cmd('RPUSH', 'big', *[val] * min(batch, count - i))
        if cell == 'slow_writer':
            for i in range(20): c.cmd('RPUSH', f'filler{i}', b'f')
            if err(c.cmd('CONFIG', 'SET', 'rdb-key-save-delay', 100000)):
                rec['problems'].append('SKIPPED: the server does not support rdb-key-save-delay'); return rec
        list_mem = c.cmd('MEMORY', 'USAGE', 'big')
        rss0 = rss_mb(p.pid)
        d0 = digest(c) if a.digest_check else None
        if a.digest_check and d0 is None: rec['problems'].append('DEBUG DIGEST refused before BGSAVE')
        ops, slp, nthr = cell_ops(cell); slow_ops = []; allv = []; probe_v = []; stop_ev = threading.Event(); errs = [0]
        go = threading.Event()  # the writers start after the BGSAVE reply, so the dump equals the digest above
        def loop(k):
            w = C(port); go.wait()
            while not stop_ev.is_set():
                op = ops[k % len(ops)]; k += 1
                t0 = time.perf_counter(); r = w.cmd(*op); t1 = time.perf_counter()
                allv.append((t0, t1, (t1 - t0) * 1000)); errs[0] += err(r)
                if (t1 - t0) > 0.003: slow_ops.append((round(t0 - tb0, 3), round((t1 - t0) * 1000, 1), op[0]))
                if slp: time.sleep(slp)
        def probe():
            # A PING client changes no data, so it can run across the BGSAVE call itself: a server that blocks
            # its event loop in BGSAVE shows up as one slow PING.
            w = C(port)
            while not stop_ev.is_set():
                t0 = time.perf_counter(); w.cmd('PING'); t1 = time.perf_counter()
                probe_v.append((t0, t1, (t1 - t0) * 1000)); time.sleep(0.0005)
        ths = [threading.Thread(target=loop, args=(i * 5,)) for i in range(nthr)] + [threading.Thread(target=probe)]
        for t in ths: t.start()
        time.sleep(0.3)
        poll = C(port); tb0 = time.perf_counter(); reply = c.cmd('BGSAVE'); tb1 = time.perf_counter(); go.set()
        if err(reply) or not (isinstance(reply, bytes) and reply.startswith(b'Background saving started')):
            rec['problems'].append('BGSAVE reply: %r' % (reply,))
        peak = [rss0]; sampling = threading.Event()
        def sample():
            while not sampling.is_set():
                peak[0] = max(peak[0], rss_mb(p.pid)); time.sleep(0.005)
        st = threading.Thread(target=sample); st.start()
        orph_peak, deadline, done = 0, time.time() + 180, False
        while time.time() < deadline:
            inf = info(poll)
            orph_peak = max(orph_peak, int(inf.get('snapshot_orphan_bytes_peak', inf.get('snapshot_orphan_bytes', 0)) or 0))
            if inf.get('rdb_bgsave_in_progress') == '0': done = True; break
            time.sleep(0.02)
        t_done = time.perf_counter(); stop_ev.set()
        for t in ths: t.join()
        sampling.set(); st.join()
        if not done: rec['problems'].append('BGSAVE did not finish in 180 s')
        inf = info(poll)
        if inf.get('rdb_last_bgsave_status') not in (None, 'ok'): rec['problems'].append('rdb_last_bgsave_status ' + str(inf.get('rdb_last_bgsave_status')))
        orph_peak = max(orph_peak, int(inf.get('snapshot_orphan_bytes_peak', 0) or 0))
        ferro = kind != 'valkey'
        window = [x for x in allv if tb0 <= x[0] <= t_done]
        allv = allv + probe_v
        rec.update(rss_mb=round(rss0), bgsave_ms=(tb1 - tb0) * 1000, errs=errs[0],
                   gate=stats([x[2] for x in allv if x[0] <= t_done]), old=stats([x[2] for x in allv if x[0] >= tb1]),
                   throughput=len(window) / max(t_done - tb0, 1e-9),
                   orphan_peak=orph_peak if ferro and 'snapshot_orphan_bytes' in inf else None,
                   orphan_final=int(inf['snapshot_orphan_bytes']) if ferro and 'snapshot_orphan_bytes' in inf else None,
                   cow=None if ferro else int(inf.get('rdb_last_cow_size', 0)), rss_delta_mb=round(peak[0] - rss0, 1),
                   slow_ops=sorted(slow_ops, key=lambda x: -x[1])[:5],
                   waits={k: inf.get(k) for k in ('snapshot_limit_waits', 'snapshot_limit_wait_max_us', 'snapshot_sync_records', 'snapshot_retired_peak_bytes')},
                   list_bytes=count * elem, list_mem=list_mem if isinstance(list_mem, int) else None)
        if errs[0]: rec['problems'].append('%d error replies' % errs[0])
        if ferro and rec['orphan_final'] is None: rec['problems'].append('INFO has no snapshot_orphan_bytes')
        stop(p, port); p = None
        if a.digest_check:
            # The dump itself: load it into a fresh server of the same kind, compare its digest with d0.
            fd = Path(a.workdir) / f'{cell}-{label}-r{rep}-load'
            if fd.exists():
                raise RuntimeError(f'refusing to reuse run dir (H10: fresh dir per run): {fd}')
            fd.mkdir(parents=True)
            shutil.copy(d / 'dump.rdb', fd / 'dump.rdb')
            fp, fc = start(a, kind, binp, fd, port + 2000)
            try:
                d1 = digest(fc)
                rec['digest'] = 'n/a' if d0 is None or d1 is None else ('equal' if d0 == d1 else 'DIFFER')
                if rec['digest'] != 'equal': rec['problems'].append('digest of the dump: ' + rec['digest'])
            finally:
                stop(fp, port + 2000)
    finally:
        if p is not None: stop(p, port)
    return rec
def worst(rs, key, f=max):
    return f(r[key] for r in rs)
def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--ferro', action='append', default=[], metavar='LABEL=PATH')
    ap.add_argument('--valkey-dir', default=str(ROOT / 'reference/valkey-9.1.2/src'))
    ap.add_argument('--list-mb', type=float, default=100); ap.add_argument('--elem', type=int, default=100)
    ap.add_argument('--fill', default='-2', choices=['-2', '-5']); ap.add_argument('--compress-depth', type=int, default=0, choices=[0, 1])
    ap.add_argument('--reps', type=int, default=3); ap.add_argument('--cells', default='all')
    ap.add_argument('--out', default=None); ap.add_argument('--port-base', type=int, default=16900)
    ap.add_argument('--workdir', required=True)
    ap.add_argument('--digest-check', action=argparse.BooleanOptionalAction, default=True,
                    help='load every dump into a fresh server and compare DEBUG DIGEST (default on)')
    a = ap.parse_args()
    cells = CELLS if a.cells == 'all' else a.cells.split(',')
    assert all(c in CELLS for c in cells), f'unknown cell; valid: {CELLS}'
    ensure_fresh_outside_repo(a.workdir)
    if a.out:
        ensure_fresh_outside_repo(Path(a.out).parent)
        if Path(a.out).exists():
            sys.exit(f'refusing to overwrite previous output (H10: fresh dir per run): {a.out}')
    servers = [('valkey', 'valkey', None)] + [('ferro', *s.split('=', 1)) for s in a.ferro]
    recs = []; port = a.port_base
    for cell in cells:
        for rep in range(1, a.reps + 1):
            order = servers[::-1] if rep % 2 == 0 else servers
            for kind, label, binp in order:
                port += 1
                try: r = run(a, cell, kind, label, binp, rep, port)
                except Exception as e: r = {'cell': cell, 'server': label, 'rep': rep, 'problems': ['harness error: %r' % (e,)]}
                recs.append(r)
                if 'gate' not in r:
                    print(f"{cell:24s} {label:14s} rep{rep}: {'; '.join(r['problems'])}", flush=True); continue
                print(f"{cell:24s} {label:14s} rep{rep}: rss {r['rss_mb']}MB BGSAVE {r['bgsave_ms']:.1f}ms GATE[{fmt(r['gate'])}] old[{fmt(r['old'])}] "
                      f"{r['throughput']:.0f} ops/s orphan peak/final {r['orphan_peak']}/{r['orphan_final']} cow {r['cow']} rssΔ {r['rss_delta_mb']}MB "
                      f"errs {r['errs']} digest {r.get('digest')}" + (f" slowest(t_s,ms,op) {r['slow_ops']} {r['waits']}" if r['slow_ops'] and r['server'] != 'valkey' else '') + (f" PROBLEMS {r['problems']}" if r['problems'] else ''), flush=True)
    if a.out: Path(a.out).write_text(json.dumps({'args': vars(a), 'results': recs}, indent=1))
    print('\n== GATE (ADR-0008), worst over reps. Cells where Valkey max < 5 ms: ferro max <= 5 ms and <= valkey max + 2 ms;'
          ' other cells: ferro max <= valkey max + 2 ms (REL). BGSAVE reply <= valkey + 2 ms; p99 <= valkey p99 + 2 ms;'
          ' throughput >= 0.95 x valkey; the dump digest equals the pre-snapshot digest ==')
    fails = 0
    def report(good, cell, label, name, detail):
        nonlocal fails
        fails += not good
        print(f"{'PASS' if good else 'FAIL'} {cell} {label} {name}: {detail}")
    for cell in cells:
        cr = [r for r in recs if r['cell'] == cell]
        for r in cr:
            for pr in r['problems']: report(False, cell, r['server'], 'run-rep%d' % r['rep'], pr)
        ok = [r for r in cr if 'gate' in r and not r['problems']]
        vk = [r for r in ok if r['server'] == 'valkey']
        if not vk: report(False, cell, 'valkey', 'baseline', 'no valid Valkey run'); continue
        vmax = max(r['gate']['max'] for r in vk); vb = worst(vk, 'bgsave_ms')
        vp99 = max(r['gate']['p99'] for r in vk); vtp = sum(r['throughput'] for r in vk) / len(vk)
        cow = max(r['cow'] for r in vk); absolute = vmax < 5
        for _, label, _b in servers[1:]:
            fr = [r for r in ok if r['server'] == label]
            if len(fr) < a.reps: report(False, cell, label, 'runs', f'{len(fr)} valid of {a.reps}'); continue
            fmx = max(r['gate']['max'] for r in fr); fb = worst(fr, 'bgsave_ms'); fp99 = max(r['gate']['p99'] for r in fr)
            ftp = sum(r['throughput'] for r in fr) / len(fr)
            fo = max(r['orphan_final'] or 0 for r in fr); op = max(r['orphan_peak'] or 0 for r in fr)
            lm = fr[0]['list_mem'] or fr[0]['list_bytes']; dl = max(r['rss_delta_mb'] for r in fr) * 1e6
            report(fmx <= vmax + 2 and (fmx <= 5 or not absolute), cell, label, 'max-cmd' + (' (ABS)' if absolute else ' (REL)'),
                   f'ferro {fmx:.1f} vs valkey {vmax:.1f} ms')
            report(fb <= vb + 2, cell, label, 'bgsave-reply', f'ferro {fb:.1f} vs valkey {vb:.1f} ms')
            report(fp99 <= vp99 + 2, cell, label, 'p99', f'ferro {fp99:.2f} vs valkey {vp99:.2f} ms')
            report(ftp >= 0.95 * vtp, cell, label, 'throughput', f'ferro {ftp:.0f} vs valkey {vtp:.0f} ops/s')
            report(fo == 0, cell, label, 'orphan-final-0', f'final {fo}')
            report(op <= lm, cell, label, 'orphan-peak<=1x', f'peak {op} vs MEMORY USAGE of the list {lm}')
            report(dl <= cow + 2e6, cell, label, 'rss-delta<=cow+2MB', f'delta {dl/1e6:.1f}MB (sampled every 5 ms) vs cow {cow/1e6:.1f}MB + 2 MB (ADR-0008 step 5b)')
    print('\nBIGLIST', 'FAIL (%d checks failed)' % fails if fails else 'PASS')
    sys.exit(1 if fails else 0)
if __name__ == '__main__': main()
