#!/usr/bin/env python3
"""Random multi-client blocking differential: FerroKV against Valkey 9.1.2.
Three blocker connections park on random keys with BLPOP/BRPOP/BLMOVE/BRPOPLPUSH/BLMPOP (timeout 0);
an admin connection then pushes, moves, deletes, renames, overwrites, swaps and flushes, unblocks with
CLIENT UNBLOCK, and runs MULTI/EXEC. After every step the replies that arrived on each blocker,
INFO blocked_clients / total_blocking_keys and every key's contents must be identical on both servers.
Usage: blocking_diff.py FERRO_BIN SEEDS STEPS_PER_SEED"""
import os, random, select, shutil, socket, subprocess, sys, time
R = '/home/gomputer-server/workspace/general/git/valkey-rust-project'
V = R + '/reference/valkey-9.1.2/src'
FERRO, SEEDS, N = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
# The two server ports; BLOCKING_DIFF_PORT picks the Valkey one (FerroKV gets the next).
PV = int(os.environ.get('BLOCKING_DIFF_PORT', '17300'))
def enc(*a):
    out = b'*%d\r\n' % len(a)
    for x in a:
        x = x if isinstance(x, bytes) else str(x).encode()
        out += b'$%d\r\n%s\r\n' % (len(x), x)
    return out
class C:
    def __init__(s, port):
        s.s = socket.create_connection(('127.0.0.1', port)); s.buf = b''
    def send(s, *a): s.s.sendall(enc(*a))
    def _fill(s, timeout):
        if not select.select([s.s], [], [], timeout)[0]: return False
        d = s.s.recv(65536)
        if not d: raise SystemExit('closed')
        s.buf += d; return True
    def _parse(s, at):
        i = s.buf.find(b'\r\n', at)
        if i < 0: return None
        l = s.buf[at:i]; t = l[:1]
        if t in b'+-:': return i + 2
        if t == b'$':
            n = int(l[1:])
            if n < 0: return i + 2
            return i + 2 + n + 2 if len(s.buf) >= i + 2 + n + 2 else None
        if t == b'*':
            n = int(l[1:]); at = i + 2
            for _ in range(max(n, 0)):
                at = s._parse(at)
                if at is None: return None
            return at
        raise SystemExit('bad reply %r' % l)
    def replies(s, wait, one=False):
        """Every complete reply that arrives within `wait` seconds."""
        out = []
        end = time.time() + wait
        while True:
            e = s._parse(0) if s.buf else None
            if e is not None:
                out.append(s.buf[:e]); s.buf = s.buf[e:]
                if one: break
                continue
            left = end - time.time()
            if left <= 0 or not s._fill(left): break
        return out
    def call(s, *a):
        s.send(*a); r = s.replies(5, True)
        if not r: raise SystemExit('no reply to %r' % (a,))
        return r[0] if len(r) == 1 else b''.join(r)
def start(kind, port, d):
    shutil.rmtree(d, ignore_errors=True); os.makedirs(d)
    if kind == 'valkey':
        p = subprocess.Popen([V + '/valkey-server', '--port', str(port), '--dir', d, '--save', '', '--enable-debug-command', 'yes', '--logfile', d + '/log'], stdout=subprocess.DEVNULL)
    else:
        p = subprocess.Popen([FERRO, '--port', str(port), '--dir', d, '--enable-debug-command', 'yes'], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for _ in range(100):
        try: C(port).call('PING'); return p
        except OSError: time.sleep(.05)
    raise SystemExit('no start')
KEYS = [b'k1', b'k2', b'k3', b's1']
def val(r): return r.choice([b'a', b'b', b'c', b'7', b'hello', b'x' * 30])
def blocker_cmd(r):
    ks = lambda: [r.choice(KEYS[:3]) for _ in range(r.randint(1, 3))]
    side = lambda: r.choice([b'LEFT', b'RIGHT'])
    k = r.randrange(5)
    if k == 0: return [r.choice([b'BLPOP', b'BRPOP'])] + ks() + [b'0']
    if k == 1: return [b'BLMOVE', r.choice(KEYS[:3]), r.choice(KEYS[:3]), side(), side(), b'0']
    if k == 2: return [b'BRPOPLPUSH', r.choice(KEYS[:3]), r.choice(KEYS[:3]), b'0']
    if k == 3:
        keys = ks(); c = [b'BLMPOP', b'0', str(len(keys)).encode()] + keys + [side()]
        if r.random() < .5: c += [b'COUNT', str(r.randint(1, 3)).encode()]
        return c
    return [b'BLPOP', r.choice(KEYS), b'0']
def admin_cmd(r, blockers):
    side = lambda: r.choice([b'LEFT', b'RIGHT'])
    k = r.randrange(16)
    key = lambda: r.choice(KEYS)
    if k < 5: return [[r.choice([b'LPUSH', b'RPUSH']), key()] + [val(r) for _ in range(r.randint(1, 4))]]
    if k == 5: return [[b'LMOVE', key(), key(), side(), side()]]
    if k == 6: return [[b'DEL', key()]]
    if k == 7: return [[b'SET', key(), val(r)]]
    if k == 8: return [[b'RENAME', key(), key()]]
    if k == 9: return [[b'SWAPDB', b'0', b'1']]
    if k == 10: return [[r.choice([b'FLUSHALL', b'FLUSHDB'])]]
    if k == 11: return [[b'MULTI']] + [[r.choice([b'LPUSH', b'RPUSH']), key(), val(r)] for _ in range(r.randint(1, 3))] + [[b'EXEC']]
    if k == 12: return [[b'UNBLOCK', str(r.randrange(len(blockers))).encode(), r.choice([b'TIMEOUT', b'ERROR'])]]
    if k == 13: return [[b'RPOPLPUSH', key(), key()]]
    if k == 14: return [[b'COPY', key(), key(), b'REPLACE']]
    return [[b'LPOP', key()]]
def snapshot(c):
    out = []
    for k in KEYS:
        out.append((k, c.call(b'TYPE', k), c.call(b'LRANGE', k, 0, -1)))
    info = c.call(b'INFO', b'clients')
    keep = [l for l in info.split(b'\r\n') if l.startswith((b'blocked_clients', b'total_blocking_keys:', b'clients_in_timeout_table'))]
    return out, keep
def main():
    fails = 0
    for seed in range(SEEDS):
        r = random.Random(seed)
        pv = start('valkey', PV, '/home/gomputer-server/workspace/general/git/valkey-rust-project/artifacts/p1-1c3/bd/v')
        pf = start('ferro', PV + 1, '/home/gomputer-server/workspace/general/git/valkey-rust-project/artifacts/p1-1c3/bd/f')
        try:
            ports = (PV, PV + 1)
            adm = [C(p) for p in ports]
            bl = [[C(p) for _ in range(3)] for p in ports]
            ids = [[int(b.call(b'CLIENT', b'ID')[1:-2]) for b in side] for side in bl]
            for side in adm: side.call(b'FLUSHALL')
            log = []
            for step in range(N):
                # park a blocker
                if r.random() < .6:
                    i = r.randrange(3); cmd = blocker_cmd(r)
                    log.append(('block', i, cmd))
                    for s in range(2): bl[s][i].send(*cmd)
                else:
                    steps = admin_cmd(r, bl[0]); log.append(('admin', steps))
                    for cmdv in steps:
                        if cmdv[0] == b'UNBLOCK':
                            j = int(cmdv[1])
                            rep = [adm[s].call(b'CLIENT', b'UNBLOCK', str(ids[s][j]).encode(), cmdv[2]) for s in range(2)]
                        else:
                            rep = [adm[s].call(*cmdv) for s in range(2)]
                        if rep[0] != rep[1]:
                            print('seed', seed, 'step', step, 'admin reply diff', cmdv, rep); fails += 1
                time.sleep(.03)
                got = [[b.replies(.02) for b in side] for side in bl]
                if got[0] != got[1]:
                    print('seed', seed, 'step', step, 'blocker reply diff', log[-1], got); fails += 1
                sn = [snapshot(a) for a in adm]
                if sn[0] != sn[1]:
                    print('seed', seed, 'step', step, 'state diff', log[-1], sn); fails += 1
                if fails: break
            if fails: print('LOG', log); break
        finally:
            for p in (pv, pf): p.kill(); p.wait()
    print('blocking differential:', 'FAIL' if fails else 'PASS', SEEDS, 'seeds x', N, 'steps')
    sys.exit(1 if fails else 0)
main()
