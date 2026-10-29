#!/usr/bin/env python3
"""Bisect a keyspace_hits/misses divergence: replay a workload file against
fresh Valkey + FerroKV, comparing INFO stats counters after every command.
Usage: bisect_stats.py VALKEY_CLI FERRO_PORT VALKEY_PORT WORKLOAD_JSON_GZ [MAX]
"""
import gzip, json, socket, subprocess, sys


def enc(*a):
    out = b'*%d\r\n' % len(a)
    for x in a:
        x = x if isinstance(x, bytes) else str(x).encode()
        out += b'$%d\r\n%s\r\n' % (len(x), x)
    return out


class C:
    def __init__(s, port):
        s.s = socket.create_connection(('127.0.0.1', port))
        s.f = s.s.makefile('rb')

    def cmd(s, *a):
        raw = [x if isinstance(x, bytes) else str(x).encode() for x in a]
        s.s.sendall(enc(*raw))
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
        if t == b'-':
            return ('ERR', r)
        return r

    def stats(s):
        info = s.cmd('INFO', 'stats').decode(errors='replace')
        out = {}
        for line in info.splitlines():
            if line.startswith(('keyspace_hits:', 'keyspace_misses:')):
                k, v = line.split(':')
                out[k] = int(v)
        return out


def main():
    valkey_cli, fport, vport, workload = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
    maxn = int(sys.argv[5]) if len(sys.argv) > 5 else 10 ** 9
    f, v = C(fport), C(vport)
    dbs = {}
    n = 0
    with gzip.open(workload, 'rt', encoding='utf-8', errors='replace') as fh:
        for line in fh:
            d = json.loads(line)
            argv = [bytes.fromhex(a['hex']) if isinstance(a, dict) and 'hex' in a else a
                    for a in d['argv']]
            db = d.get('db', 0)
            for side, c in (('F', f), ('V', v)):
                if dbs.get(side) != db:
                    c.cmd('SELECT', db)
                    dbs[side] = db
                try:
                    c.cmd(*argv)
                except Exception as e:
                    print('transport error, stopping', e)
                    return
            fs, vs = f.stats(), v.stats()
            if fs != vs:
                print(f'DIVERGE at index {n} db {db}: {argv[:6]}')
                print(f'  ferro {fs} valkey {vs}')
                return
            n += 1
            if n >= maxn:
                print(f'no divergence in first {n}')
                return
            if n % 500 == 0:
                print(f'... {n} ok', flush=True)


main()
