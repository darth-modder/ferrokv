#!/usr/bin/env python3
"""P1-1a item 6 proof: load a Valkey dump into FerroKV, compare DEBUG DIGEST, and the reverse."""
import os, shutil, socket, subprocess, sys, time
R = '/home/gomputer-server/workspace/general/git/valkey-rust-project'
V = R + '/reference/valkey-9.1.2/src'
FERRO = sys.argv[1]
OUT = R + '/artifacts/p1-1c2/crossload'
shutil.rmtree(OUT, ignore_errors=True)
os.makedirs(OUT)

def enc(*a):
    out = b'*%d\r\n' % len(a)
    for x in a:
        x = x if isinstance(x, bytes) else str(x).encode()
        out += b'$%d\r\n%s\r\n' % (len(x), x)
    return out

class C:
    def __init__(s, port):
        s.s = socket.create_connection(('127.0.0.1', port)); s.f = s.s.makefile('rb')
    def cmd(s, *a):
        s.s.sendall(enc(*a)); return s.read()
    def read(s):
        l = s.f.readline().rstrip(b'\r\n'); t = l[:1]; r = l[1:]
        if t in b'+': return r
        if t == b'-': return ('ERR', r)
        if t == b':': return int(r)
        if t == b'$':
            n = int(r)
            if n < 0: return None
            d = s.f.read(n + 2)[:-2]; return d
        if t == b'*':
            return [s.read() for _ in range(int(r))]
        raise Exception(l)

def start(kind, port, d):
    os.makedirs(d, exist_ok=True)
    if kind == 'valkey':
        p = subprocess.Popen([V + '/valkey-server', '--bind', '127.0.0.1', '--port', str(port), '--dir', d, '--save', '', '--appendonly', 'no', '--enable-debug-command', 'yes', '--logfile', d + '/log'], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    else:
        p = subprocess.Popen([FERRO, '--port', str(port), '--dir', d, '--enable-debug-command', 'yes'], stdout=open(d + '/out', 'wb'), stderr=subprocess.STDOUT)
    for _ in range(200):
        try:
            c = C(port); c.cmd('PING')
            while b'loading:1' in (c.cmd('INFO', 'persistence') or b''): time.sleep(.05)
            return p, c
        except OSError: time.sleep(.05)
    raise SystemExit('no start ' + kind)

def stop(p, c):
    try: c.cmd('SHUTDOWN', 'NOSAVE')
    except Exception: pass
    try: p.wait(10)
    except Exception: p.kill()

def dataset(c):
    big = b'abcdefgh' * 20000
    far = int(time.time() * 1000) + 10**9
    for db in (0, 1, 5):
        c.cmd('SELECT', db)
        c.cmd('SET', 'int', '12345'); c.cmd('SET', 'neg', '-7'); c.cmd('SET', 'i64', '9223372036854775807')
        c.cmd('SET', 'i16', '300'); c.cmd('SET', 'i32', '100000'); c.cmd('SET', 'emb', 'hello world')
        c.cmd('SET', 'raw', b'r' * 300); c.cmd('SET', 'big', big); c.cmd('SET', 'empty', '')
        c.cmd('SET', 'bin', bytes(range(256)) * 3); c.cmd('SET', 'zero', '0'); c.cmd('SET', 'lead', '007')
        c.cmd('SET', 'ttl', 'v', 'PXAT', far + db); c.cmd('SET', 'ttl2', b'w' * 400, 'PXAT', far + 5)
        for i in range(200): c.cmd('SET', 'k%d' % i, 'v%d' % i if i % 3 else str(i * 1000))
    c.cmd('SELECT', 0)
    lists(c)

def lists(c):
    far = int(time.time() * 1000) + 10**9
    for db in (0, 1, 5):
        c.cmd('SELECT', db)
        for fill, depth in ((-2, 0), (4, 0), (3, 1), (-1, 2), (1, 0)):
            c.cmd('CONFIG', 'SET', 'list-max-listpack-size', fill)
            c.cmd('CONFIG', 'SET', 'list-compress-depth', depth)
            t = 'f%dd%d' % (fill, depth)
            c.cmd('RPUSH', 'int-' + t, *range(-3, 40))
            c.cmd('RPUSH', 'str-' + t, *['elem-%d' % i for i in range(20)])
            c.cmd('RPUSH', 'mix-' + t, *([str(i * 100003) if i % 2 else 'v%d' % i for i in range(60)]))
            c.cmd('RPUSH', 'rep-' + t, *[b'y' * 100] * 120)
            c.cmd('RPUSH', 'bin-' + t, *[bytes(range(256))] * 30)
            c.cmd('RPUSH', 'ttl-' + t, 'a', 'b', 'c')
            c.cmd('PEXPIREAT', 'ttl-' + t, far + db)
            c.cmd('RPUSH', 'one-' + t, 'x')
            c.cmd('LPUSH', 'push-' + t, *['p%d' % i for i in range(300)])
            c.cmd('LTRIM', 'push-' + t, 10, 250)
            c.cmd('LREM', 'push-' + t, 0, 'p100')
            c.cmd('LINSERT', 'push-' + t, 'BEFORE', 'p200', 'inserted')
            c.cmd('LSET', 'push-' + t, 5, b'z' * 500)
        c.cmd('CONFIG', 'SET', 'list-max-listpack-size', -2)
        c.cmd('CONFIG', 'SET', 'list-compress-depth', 0)
        c.cmd('DEBUG', 'QUICKLIST-PACKED-THRESHOLD', '64b')
        c.cmd('RPUSH', 'plain', b'p' * 100, 'small', b'q' * 200, b'r' * 5000, 'tail')
        c.cmd('RPUSH', 'plain-big', *[b's' * 70000] * 3)
        c.cmd('DEBUG', 'QUICKLIST-PACKED-THRESHOLD', 0)
        c.cmd('RPUSH', 'huge', *[b'h' * 50000] * 40)
        c.cmd('RPUSH', 'emptied', 'a'); c.cmd('LPOP', 'emptied')
    c.cmd('SELECT', 0)

def snapshot(c):
    keys = {}
    for db in (0, 1, 5):
        c.cmd('SELECT', db)
        ks = sorted(c.cmd('KEYS', '*'))
        keys[db] = {k: (c.cmd('DEBUG', 'DIGEST-VALUE', k)[0], c.cmd('PEXPIRETIME', k), c.cmd('OBJECT', 'ENCODING', k)) for k in ks}
    c.cmd('SELECT', 0)
    return keys, c.cmd('DEBUG', 'DIGEST')

ok = True
def check(name, cond, extra=''):
    global ok
    print(('PASS ' if cond else 'FAIL ') + name, extra, flush=True)
    ok &= bool(cond)

vp, vc = start('valkey', 16820, OUT + '/v1')
dataset(vc)
vkeys, vdig = snapshot(vc)
print('valkey digest', vdig, 'keys', sum(len(x) for x in vkeys.values()))
check('valkey SAVE', vc.cmd('SAVE') == b'OK')
shutil.copy(OUT + '/v1/dump.rdb', OUT + '/valkey-dump.rdb')
stop(vp, vc)

fp, fc = start('ferro', 16821, OUT + '/f1')
shutil.copy(OUT + '/valkey-dump.rdb', OUT + '/f1/dump.rdb')
check('ferro DEBUG RELOAD NOSAVE of a Valkey dump', fc.cmd('DEBUG', 'RELOAD', 'NOSAVE') == b'OK')
fkeys, fdig = snapshot(fc)
check('DEBUG DIGEST equal (valkey dump -> ferro)', fdig == vdig, '%s %s' % (fdig, vdig))
for db in vkeys:
    check('db%d keys, DIGEST-VALUE and expire equal' % db, {k: v[:2] for k, v in fkeys[db].items()} == {k: v[:2] for k, v in vkeys[db].items()})
    check('db%d OBJECT ENCODING equal' % db, {k: v[2] for k, v in fkeys[db].items()} == {k: v[2] for k, v in vkeys[db].items()},
          str({k: (fkeys[db][k][2], vkeys[db][k][2]) for k in fkeys[db] if fkeys[db][k][2] != vkeys[db].get(k, (0, 0, None))[2]})[:300])
check('ferro DEBUG RELOAD (save+load) keeps the digest', fc.cmd('DEBUG', 'RELOAD') == b'OK' and fc.cmd('DEBUG', 'DIGEST') == vdig)
check('ferro SAVE', fc.cmd('SAVE') == b'OK')
shutil.copy(OUT + '/f1/dump.rdb', OUT + '/ferro-dump.rdb')
stop(fp, fc)

r = subprocess.run([V + '/valkey-check-rdb', OUT + '/ferro-dump.rdb'], capture_output=True, text=True)
open(OUT + '/check-rdb.txt', 'w').write(r.stdout + r.stderr)
check('valkey-check-rdb accepts the ferro dump', r.returncode == 0 and 'RDB looks OK' in r.stdout + r.stderr)

os.makedirs(OUT + '/v2')
shutil.copy(OUT + '/ferro-dump.rdb', OUT + '/v2/dump.rdb')
vp, vc = start('valkey', 16822, OUT + '/v2')
vdig2 = vc.cmd('DEBUG', 'DIGEST')
check('valkey loads the ferro dump with the same digest', vdig2 == vdig, '%s %s' % (vdig2, vdig))
vkeys2, _ = snapshot(vc)
check('valkey DIGEST-VALUE per key equal after loading the ferro dump', all({k: v[:2] for k, v in vkeys2[d].items()} == {k: v[:2] for k, v in vkeys[d].items()} for d in vkeys))
stop(vp, vc)
fp, fc = start('ferro', 16823, OUT + '/f3')
dataset(fc)
fk3, fd3 = snapshot(fc)
check('the same commands run on ferro give the same DEBUG DIGEST', fd3 == vdig, '%s %s' % (fd3, vdig))
for db in vkeys:
    strip = lambda m: {k: (v[0], v[2], v[1] > 0) for k, v in m.items()}
    check('db%d native: DIGEST-VALUE, has-expire and OBJECT ENCODING equal' % db, strip(fk3[db]) == strip(vkeys[db]),
          str({k: (fk3[db].get(k), vkeys[db][k]) for k in vkeys[db] if strip({k: fk3[db].get(k, (0, 0, 0))}) != strip({k: vkeys[db][k]})})[:400])
stop(fp, fc)
print('ALL OK' if ok else 'SOME FAILED')
sys.exit(0 if ok else 1)
