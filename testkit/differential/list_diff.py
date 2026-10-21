#!/usr/bin/env python3
"""Random list-command differential: FerroKV against Valkey 9.1.2, same commands, replies compared
byte for byte, then DEBUG DIGEST-VALUE, OBJECT ENCODING, MEMORY USAGE and TYPE per key.
Usage: list_diff.py FERRO_BIN SEEDS COMMANDS_PER_SEED"""
import os, random, shutil, socket, subprocess, sys, time
R = '/home/gomputer-server/workspace/general/git/valkey-rust-project'
V = R + '/reference/valkey-9.1.2/src'
FERRO, SEEDS, N = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
def enc(*a):
    out = b'*%d\r\n' % len(a)
    for x in a:
        x = x if isinstance(x, bytes) else str(x).encode()
        out += b'$%d\r\n%s\r\n' % (len(x), x)
    return out
class C:
    def __init__(s, port):
        s.s = socket.create_connection(('127.0.0.1', port)); s.f = s.s.makefile('rb')
    def raw(s, *a):
        s.s.sendall(enc(*a)); return s.read()
    def read(s):
        l = s.f.readline(); t = l[:1]; r = l[1:].rstrip(b'\r\n')
        if t in b'+-:': return l
        if t == b'$':
            n = int(r)
            return l if n < 0 else l + s.f.read(n + 2)
        if t == b'*':
            n = int(r)
            return l + b''.join(s.read() for _ in range(max(n, 0)))
        raise Exception(l)
def start(kind, port, d):
    shutil.rmtree(d, ignore_errors=True); os.makedirs(d)
    if kind == 'valkey':
        p = subprocess.Popen([V + '/valkey-server', '--port', str(port), '--dir', d, '--save', '', '--enable-debug-command', 'yes', '--logfile', d + '/log'], stdout=subprocess.DEVNULL)
    else:
        p = subprocess.Popen([FERRO, '--port', str(port), '--dir', d, '--enable-debug-command', 'yes'], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(100):
        try: c = C(port); c.raw('PING'); return p, c
        except OSError: time.sleep(.05)
    raise SystemExit('no start')
KEYS = [b'l1', b'l2', b'l3', b's1', b'nokey']
def val(r):
    k = r.random()
    if k < .35: return str(r.randint(-5, 30)).encode()
    if k < .5: return b'big' * r.randint(100, 900)
    if k < .55: return b''
    return r.choice([b'a', b'b', b'c', b'd', b'hello', b'x' * 40, b'007', b'+5', b'1.5'])
def num(r):
    k = r.random()
    if k < .8: return str(r.randint(-8, 40)).encode()
    return r.choice([b'abc', b'1.5', b'', b'9223372036854775807', b'-9223372036854775808', b'99999999999999999999', b'+3', b' 3', b'0', b'-0'])
def cmd(r):
    key = lambda: r.choice(KEYS)
    k = r.randrange(40)
    side = lambda: r.choice([b'LEFT', b'RIGHT', b'left', b'RIGHT', b'MIDDLE'])
    if k < 5: return [r.choice([b'LPUSH', b'RPUSH']), key()] + [val(r) for _ in range(r.randint(1, 6))]
    if k == 5: return [r.choice([b'LPUSHX', b'RPUSHX']), key()] + [val(r) for _ in range(r.randint(1, 3))]
    if k == 6: return [b'LINSERT', key(), r.choice([b'BEFORE', b'AFTER', b'after', b'x']), val(r), val(r)]
    if k == 7: return [b'LLEN', key()]
    if k == 8: return [b'LINDEX', key(), num(r)]
    if k == 9: return [b'LSET', key(), num(r), val(r)]
    if k < 13: return [r.choice([b'LPOP', b'RPOP']), key()] + ([num(r)] if r.random() < .5 else [])
    if k < 16: return [b'LRANGE', key(), num(r), num(r)]
    if k == 16: return [b'LTRIM', key(), num(r), num(r)]
    if k == 17: return [b'LREM', key(), num(r), val(r)]
    if k == 18:
        c = [b'LPOS', key(), val(r)]
        for _ in range(r.randint(0, 3)): c += [r.choice([b'RANK', b'COUNT', b'MAXLEN', b'rank', b'x']), num(r)]
        return c
    if k < 21: return [b'LMOVE', key(), key(), side(), side()]
    if k == 21: return [b'RPOPLPUSH', key(), key()]
    if k < 24:
        n = r.choice([0, 1, 2, 3, 6, -1])
        c = [b'LMPOP', str(n).encode()] + [key() for _ in range(max(n, 0) if n > 0 else 1)]
        c.append(side())
        if r.random() < .5: c += [b'COUNT', num(r)]
        if r.random() < .1: c += [b'COUNT', b'1']
        return c
    if k == 24: return [b'DEL', key()]
    if k == 25: return [b'SET', b's1', val(r)]
    if k == 26: return [b'TYPE', key()]
    if k == 27: return [b'RENAME', key(), key()]
    if k == 28: return [b'COPY', key(), key(), b'REPLACE']
    if k == 29: return [b'EXISTS', key()]
    if k == 30: return [b'DEBUG', b'QUICKLIST-PACKED-THRESHOLD', r.choice([b'0', b'64', b'1b', b'1kb'])]
    if k == 31: return [b'CONFIG', b'SET', b'list-max-listpack-size', r.choice([b'-2', b'-1', b'-5', b'4', b'1', b'0', b'-3', b'100'])]
    if k == 32: return [b'CONFIG', b'SET', b'list-compress-depth', r.choice([b'0', b'1', b'2'])]
    if k == 33: return [b'RPUSH', key(), b'z' * 5000]
    if k == 34: return [b'EXPIRE', key(), r.choice([b'100', b'1000'])]
    if k == 35: return [b'OBJECT', b'ENCODING', key()]
    if k == 36: return [b'MEMORY', b'USAGE', key()]
    if k == 37: return [b'DEBUG', b'SLEEP', b'0']
    if k == 38: return [b'DEBUG', b'DIGEST-VALUE', key()]
    return [b'LPOP', key(), b'2']
diffs = 0; total = 0; hist = {}
vp, vc = start('valkey', 16860, R + '/artifacts/p1-1c2/ld/v'); fp, fc = start('ferro', 16861, R + '/artifacts/p1-1c2/ld/f')
for seed in range(SEEDS):
    r = random.Random(seed)
    for c in (vc, fc):
        c.raw('FLUSHALL'); c.raw('CONFIG', 'SET', 'list-max-listpack-size', '-2'); c.raw('CONFIG', 'SET', 'list-compress-depth', '0'); c.raw('DEBUG', 'QUICKLIST-PACKED-THRESHOLD', '0')
    hist.clear()
    for i in range(N):
        command = cmd(r)
        for kk in KEYS:
            if kk in command: hist.setdefault(kk, []).append([x[:30] for x in command])
        a, b = vc.raw(*command), fc.raw(*command)
        total += 1
        norm = lambda x: x
        if command[0] == b'MEMORY' and a.startswith(b':') and b.startswith(b':') is False: pass
        if a != b:
            diffs += 1
            if diffs <= 25: print('DIFF seed', seed, 'cmd', i, [x[:40] for x in command], '\n  valkey', a[:200], '\n  ferro ', b[:200], flush=True)
        if i % 50 == 49:
            for key in KEYS:
                for probe in ([b'TYPE', key], [b'OBJECT', b'ENCODING', key], [b'DEBUG', b'DIGEST-VALUE', key], [b'MEMORY', b'USAGE', key], [b'LLEN', key]):
                    a, b = vc.raw(*probe), fc.raw(*probe)
                    total += 1
                    if a != b:
                        diffs += 1
                        if diffs <= 3: print('HISTORY', key, hist.get(key, [])[-12:])
                        if diffs <= 25: print('PROBE DIFF seed', seed, 'cmd', i, probe, vc.raw('TYPE', key), vc.raw('OBJECT', 'ENCODING', key), '\n  valkey', a[:120], '\n  ferro ', b[:120], flush=True)
print('total', total, 'diffs', diffs, flush=True)
for c in (vc, fc):
    try: c.raw('SHUTDOWN', 'NOSAVE')
    except Exception: pass
sys.exit(1 if diffs else 0)
