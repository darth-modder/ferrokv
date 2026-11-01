#!/usr/bin/env python3
"""Hash memory-gate and E6 known-limitation cells (P1-2b report).

Memory gate: per-key used_memory for 1-field (P1) and 16-field (P16) hashes with
short and long fields, on Valkey vs FerroKV (both jemalloc). Ratio Ferro/Valkey
must be <= 1.0 per cell.

E6 cells: BGSAVE reply latency and max command latency during the save for 100 MB
and ~1 GB hashes with tiny and 100 B fields. Numbers are recorded, not gated.

Usage: hash_memory_e6.py FERRO_BIN VALKEY_SRC_DIR OUT_DIR
Standard library only; run with python3 -I.
"""
import json, os, re, socket, subprocess, sys, time
from pathlib import Path


def ensure_fresh_outside_repo(outdir):
    """H10: OUT must resolve outside the engine checkout and be fresh."""
    here = Path(__file__).resolve().parent.parent
    try:
        top = Path(subprocess.run(
            ['git', '-C', str(here), 'rev-parse', '--show-toplevel'],
            capture_output=True, text=True, check=True).stdout.strip())
    except (subprocess.CalledProcessError, OSError):
        top = here
    rp = Path(outdir).resolve()
    if rp == top or top in rp.parents:
        sys.exit(f'refusing OUT inside the repo (H10): {outdir}')
    if rp.exists() and any(rp.iterdir()):
        sys.exit(f'refusing to reuse non-empty OUT (H10: fresh dir per run): {outdir}')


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


def wait_port(port, proc, secs=30):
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


def start(binpath, port, workdir, extra=()):
    workdir.mkdir(parents=True, exist_ok=True)
    p = subprocess.Popen([str(binpath), '--port', str(port), '--dir', str(workdir),
                          '--enable-debug-command', 'yes', *extra],
                         stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    wait_port(port, p)
    return p


def stop(p):
    if p.poll() is None:
        p.terminate()
        try:
            p.wait(15)
        except subprocess.TimeoutExpired:
            p.kill()


def hset_many(c, key, fields, chunk=200, inflight=50):
    """fields: list of (f, v). Pipelined multi-field HSET."""
    pend = []
    it = iter(fields)
    done = False
    while not done:
        while len(pend) < inflight:
            batch = []
            try:
                for _ in range(chunk):
                    batch.append(next(it))
            except StopIteration:
                pass
            if not batch:
                done = True
                break
            args = [b'HSET', key]
            for f, v in batch:
                args += [f, v]
            c.s.sendall(enc(*args))
            pend.append(len(batch))
        # drain one reply per send (count replies by reading; pipelined 1:1)
        while pend:
            r = c.read()
            assert not err(r), r
            pend.pop(0)
            break
    while pend:
        r = c.read()
        assert not err(r), r
        pend.pop()


MEM_CELLS = [
    # (name, nfields, field_len, value_len, ttl)
    ('p1_short', 1, 1, 1, False),
    ('p16_short', 16, 2, 2, False),
    ('p1_long', 1, 8, 100, False),
    ('p16_long', 16, 8, 100, False),
    # E5 step 4: the same P1/P16 shapes with a TTL on every field.
    ('p1_ttl', 1, 8, 100, True),
    ('p16_ttl', 16, 8, 100, True),
]


def mem_cell(binpath, port, workdir, name, nfields, flen, vlen, nkeys=2000, ttl=False):
    """One gate cell on a FRESH server process: FLUSHALL is async on both servers
    (the lazyfree queue still holds the previous dataset when the next cell records
    its baseline), so a shared process undercounts every cell after the first by
    roughly previous_cell_bytes / current_fields (P1-2b review HIGH). The caller
    gives each cell a fresh directory, so no dump is ever reloaded at startup.
    With ttl, every field carries a 10-day expiry (HSETEX): both sides store a
    hashtable hash with a volatile set, so the per-field bytes include the
    entry expiry, the volatile-set tiers and the metadata slot (E5 step 4).
    Returns per-field bytes over a stable used_memory (two consecutive equal reads).
    H10: the caller passes a fresh workdir every run; an existing one is an
    error, never cleaned.
    """
    if workdir.exists():
        raise RuntimeError(f'refusing to reuse workdir (H10: fresh dir per run): {workdir}')
    proc = start(binpath, port, workdir)
    try:
        c = C(port)
        try:
            base = used_memory(c)
            fpfx, vpfx = b'f' * flen, b'v' * vlen
            for k in range(nkeys):
                fields = [(fpfx + str(i).encode(), vpfx + str(i).encode())
                          for i in range(nfields)]
                if ttl:
                    args = [b'HSETEX', f'k{name}{k}'.encode(), b'EX', b'864000',
                            b'FIELDS', str(nfields).encode()]
                    for f, v in fields:
                        args += [f, v]
                else:
                    args = [b'HSET', f'k{name}{k}'.encode()]
                    for f, v in fields:
                        args += [f, v]
                r = c.cmd(*args)
                assert not err(r), (name, r)
            # Settle: the allocator must report the same number twice in a row.
            used = used_memory(c)
            for _ in range(50):
                time.sleep(0.1)
                again = used_memory(c)
                if again == used:
                    break
                used = again
            return (used - base) / (nkeys * nfields)
        finally:
            c.close()
    finally:
        stop(proc)


def memory_cells(ferro_bin, valkey_bin, outdir, base):
    out = {}
    for ci, (name, nf, fl, vl, ttl) in enumerate(MEM_CELLS):
        row = {}
        for si, (label, binary) in enumerate((('ferro', ferro_bin), ('valkey', valkey_bin))):
            port = base + 10 + ci * 2 + si
            f = mem_cell(binary, port, outdir / f'mem-{name}-{label}', name, nf, fl, vl,
                         ttl=ttl)
            row[label] = f
        v = row['valkey']
        out[name] = {'ferro': row['ferro'], 'valkey': v,
                     'ratio': row['ferro'] / v if v else None}
        print(f"mem {name}: ferro/field {row['ferro']:.1f} "
              f"valkey/field {v:.1f} ratio {row['ferro'] / v:.3f}", flush=True)
    return out


E6_CELLS = [
    # (name, target_bytes, field_len, value_len)
    ('h100m_tiny', 100 << 20, 4, 4),
    ('h100m_100b', 100 << 20, 8, 100),
    ('h1g_100b', 1000 << 20, 8, 100),
    ('h1g_tiny', 1000 << 20, 4, 4),
]


def dataset_size(nfields, flen, vlen):
    # entry overhead estimate (field+value bytes plus per-entry overhead)
    return nfields * (flen + vlen + 48)


def e6_cell(c, ctl, name, target, flen, vlen):
    c.cmd('FLUSHALL')
    nfields = max(1000, target * 10 // (10 * (flen + vlen + 48)))
    # unique tiny fields; values sized to vlen
    fields = [(f'f{i}'.encode(), (('v' * vlen) + str(i))[:vlen].encode())
              for i in range(nfields)]
    first_field = fields[0][0]
    t0 = time.time()
    hset_many(c, b'big', fields)
    build_s = time.time() - t0
    n = c.cmd('HLEN', 'big')
    assert n == nfields, (name, n, nfields)
    pre = c.cmd('DEBUG', 'DIGEST')
    assert not err(pre), (name, pre)
    t0 = time.time()
    r = ctl.cmd('BGSAVE')
    bgsave_reply_ms = (time.time() - t0) * 1000
    assert not err(r) and r in (b'Background saving started', 'OK'), (name, r)
    # max command latency while the save runs (HGET samples on a live field)
    max_ms = 0.0
    samples = 0
    while True:
        info = ctl.cmd('INFO', 'persistence')
        m = re.search(rb'rdb_bgsave_in_progress:(\d)', info if isinstance(info, bytes) else str(info).encode())
        if not m or m.group(1) == b'0':
            break
        t = time.time()
        c.cmd('HGET', 'big', first_field)
        d = (time.time() - t) * 1000
        max_ms = max(max_ms, d)
        samples += 1
        if samples > 200000:
            break
    digest = c.cmd('DEBUG', 'DIGEST')
    mem = used_memory(c)
    return {'fields': nfields, 'build_s': round(build_s, 1), 'hlen': n,
            'used_memory_mb': round(mem / (1 << 20), 1),
            'bgsave_reply_ms': round(bgsave_reply_ms, 2), 'max_cmd_ms': round(max_ms, 2),
            'digest_match': digest == pre, 'samples': samples}


def e6_cells(ferro, valkey):
    out = {}
    for name, target, flen, vlen in E6_CELLS:
        for label, port in (('ferro', ferro), ('valkey', valkey)):
            c, ctl = C(port), C(port)
            try:
                r = e6_cell(c, ctl, name, target, flen, vlen)
            finally:
                c.close()
                ctl.close()
            out[f'{name}_{label}'] = r
            print(f'e6 {name} {label}: ' + json.dumps(r), flush=True)
    return out


def main():
    args = sys.argv[1:]
    only = None
    if args and args[0] in ('--memory-only', '--e6-only'):
        only = args.pop(0)
    ferro_bin, vsrc, outdir = Path(args[0]), Path(args[1]), Path(args[2])
    ensure_fresh_outside_repo(outdir)
    outdir.mkdir(parents=True, exist_ok=True)
    vbin = vsrc / 'valkey-server'
    assert vbin.exists(), f'missing {vbin}'
    base = 17881
    vf = start(vbin, base, outdir / 'v')
    ff = start(ferro_bin, base + 1, outdir / 'f')
    try:
        mem = memory_cells(ferro_bin, vbin, outdir, base) if only != '--e6-only' else {}
        e6 = e6_cells(base + 1, base) if only != '--memory-only' else {}
    finally:
        stop(ff)
        stop(vf)
    result = {'memory_per_field': mem, 'e6': e6}
    (outdir / 'hash_memory_e6.json').write_text(json.dumps(result, indent=1))
    print(json.dumps(result, indent=1))
    bad = [k for k, v in mem.items() if v['ratio'] is None or v['ratio'] > 1.0]
    print('memory gate:', 'FAIL ' + str(bad) if bad else 'PASS')
    return 1 if bad else 0


if __name__ == '__main__':
    sys.exit(main())