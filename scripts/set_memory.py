#!/usr/bin/env python3
"""Set memory gate (P1-3a report).

Memory gate: per-member used_memory for intset, listpack and hashtable cells
with short and long members, on Valkey vs FerroKV (both jemalloc, fresh
process per cell). Ratio Ferro/Valkey must be <= 1.0 per cell.

Usage: set_memory.py FERRO_BIN VALKEY_SRC_DIR OUT_DIR
Standard library only; run with python3 -I.
"""
import json, socket, subprocess, sys, time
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


def sadd_many(c, key, members, chunk=200):
    """members: list of bytes. Pipelined multi-member SADD."""
    for i in range(0, len(members), chunk):
        r = c.cmd(b'SADD', key, *members[i:i + chunk])
        assert not err(r), (key, r)


MEM_CELLS = [
    # (name, nmembers, member_fn): encodings follow Valkey's defaults
    # (set-max-intset-entries 512, set-max-listpack-entries 128,
    # set-max-listpack-value 64).
    ('intset_small', 16, lambda i: str(i).encode()),
    ('intset_large', 16, lambda i: str(1_000_000_000 + i).encode()),
    ('listpack_short', 16, lambda i: b'm%02d' % i),
    ('listpack_long', 16, lambda i: (b'm' * 60 + b'%02d' % i)),
    ('hashtable_short', 200, lambda i: b'm%03d' % i),
    ('hashtable_long', 16, lambda i: (b'm' * 100 + b'%02d' % i)),
]


def mem_cell(binpath, port, workdir, name, nmembers, member_fn, nkeys=2000):
    """One gate cell on a FRESH server process (see hash_memory_e6.mem_cell for
    why FLUSHALL on a shared process undercounts). Returns per-member bytes
    over a stable used_memory (two consecutive equal reads). H10: the caller
    passes a fresh workdir every run; an existing one is an error, never
    cleaned."""
    if workdir.exists():
        raise RuntimeError(f'refusing to reuse workdir (H10: fresh dir per run): {workdir}')
    proc = start(binpath, port, workdir)
    try:
        c = C(port)
        try:
            base = used_memory(c)
            for k in range(nkeys):
                members = [member_fn(i) for i in range(nmembers)]
                sadd_many(c, f'k{name}{k}'.encode(), members)
            encodings = set()
            for k in (0, nkeys - 1):
                r = c.cmd('OBJECT', 'ENCODING', f'k{name}{k}'.encode())
                assert not err(r), (name, r)
                encodings.add(r)
            assert len(encodings) == 1, (name, encodings)
            # Settle: the allocator must report the same number twice in a row.
            used = used_memory(c)
            for _ in range(50):
                time.sleep(0.1)
                again = used_memory(c)
                if again == used:
                    break
                used = again
            return (used - base) / (nkeys * nmembers), encodings.pop().decode()
        finally:
            c.close()
    finally:
        stop(proc)


def main():
    ferro_bin, vsrc, outdir = Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3])
    ensure_fresh_outside_repo(outdir)
    outdir.mkdir(parents=True, exist_ok=True)
    vbin = vsrc / 'valkey-server'
    assert vbin.exists(), f'missing {vbin}'
    base = 17891
    out = {}
    for ci, (name, nm, fn) in enumerate(MEM_CELLS):
        row = {}
        for si, (label, binary) in enumerate((('ferro', ferro_bin), ('valkey', vbin))):
            port = base + ci * 2 + si
            f, encoding = mem_cell(binary, port, outdir / f'mem-{name}-{label}',
                                   name, nm, fn)
            row[label] = f
            row[label + '_encoding'] = encoding
        v = row['valkey']
        out[name] = {'ferro': row['ferro'], 'valkey': v,
                     'ratio': row['ferro'] / v if v else None,
                     'ferro_encoding': row['ferro_encoding'],
                     'valkey_encoding': row['valkey_encoding']}
        print(f"mem {name}: ferro/member {row['ferro']:.1f} "
              f"valkey/member {v:.1f} ratio {row['ferro'] / v:.3f} "
              f"enc {row['ferro_encoding']}/{row['valkey_encoding']}", flush=True)
    (outdir / 'set_memory.json').write_text(json.dumps(out, indent=1))
    print(json.dumps(out, indent=1))
    bad = [k for k, v in out.items()
           if v['ratio'] is None or v['ratio'] > 1.0
           or v['ferro_encoding'] != v['valkey_encoding']]
    print('memory gate:', 'FAIL ' + str(bad) if bad else 'PASS')
    return 1 if bad else 0


if __name__ == '__main__':
    sys.exit(main())
