#!/usr/bin/env python3
"""ADR-0010 r2b derive functions and predicates."""
import hashlib
import json
import ntpath
import posixpath
import re
import sys
from pathlib import Path
_here = str(Path(__file__).resolve().parent)
if _here not in sys.path:
    sys.path.insert(0, _here)
from adr10_records_table import *
PRED = {'retest': (('id.purpose',), lambda r, ph, p, b: r['id']['purpose'] == 'retest'), 'ferrokv': (('id.engine',), lambda r, ph, p, b: r['id']['engine'] in FERRO), 'valkey': (('id.engine',), lambda r, ph, p, b: r['id']['engine'] == 'valkey'), 'gate_mode': (('prov.gate_mode',), lambda r, ph, p, b: r['prov']['gate_mode'] is True), 'linux': (('id.os',), lambda r, ph, p, b: r['id']['os'] == 'linux'), 'gate_linux': (('prov.gate_mode', 'id.os'), lambda r, ph, p, b: r['prov']['gate_mode'] is True and r['id']['os'] == 'linux'), 'expected_cfg': (('id.engine', 'id.purpose'), lambda r, ph, p, b: r['id']['engine'] in FERRO and r['id']['purpose'] in EXPECTED_CONFIG_PURPOSES), 'loadgen': (('phases[*].name',), lambda r, ph, p, b: PHASE_ATTR[ph['name']]['loadgen']), 'open': (('phases[*].name',), lambda r, ph, p, b: PHASE_ATTR[ph['name']]['open']), 'first_write': (('phases[*].name', 'id.row'), lambda r, ph, p, b: r['id']['row'] in PHASE_ATTR[ph['name']]['fw_rows']), 'lcal': (('phases[*].name',), lambda r, ph, p, b: PHASE_ATTR[ph['name']]['lcal']), 'wire': (('phases[*].name', 'id.row'), lambda r, ph, p, b: PHASE_ATTR[ph['name']]['wire'] and r['id']['row'] == 'R8w'), 'r4': (('phases[*].name', 'id.row'), lambda r, ph, p, b: PHASE_ATTR[ph['name']]['r4'] and r['id']['row'] == 'R4'), 'ferrokv_not_del': (('id.engine', 'id.config.type', 'phases[*].name'), lambda r, ph, p, b: _ferrokv_not_del(r, ph, b)), 'wf': (('phases[*].name', 'id.purpose'), lambda r, ph, p, b: PHASE_ATTR[ph['name']]['wf'] and r['id']['purpose'] == 'write_free'), 'aux': (('phases[*].name', 'id.row'), lambda r, ph, p, b: PHASE_ATTR[ph['name']]['aux'] and r['id']['row'] == 'R5'), 'mem_loadgen': (('memory.phases{p}',), lambda r, ph, p, b: PHASE_ATTR[p]['loadgen'])}

def _ferrokv_not_del(r, ph, b):
    try:
        parts = ph['name'].split('_')
        k = int(parts[2]) if len(parts) == 3 and parts[0] == 'R4' and parts[2].isdigit() else None
        ops = b['sv']['wire_ops'][r['id']['config']['type']]
        return r['id']['engine'] in FERRO and k is not None and (k < len(ops)) and (ops[k]['op'].split()[0] != 'DEL')
    except Exception:
        return False

class _DeriveFail(Exception):

    def __init__(self, code):
        self.code = code

class _EvalError(Exception):
    pass

def _fail(code):
    raise _DeriveFail(code)

def _compile_cache(path):
    return _PARSE_CACHE.setdefault(path, _parse(path))
_PARSE_CACHE = {}

def _parse(path):
    if path in _PARSE_CACHE:
        return _PARSE_CACHE[path]
    comps = []
    for part in path.split('.'):
        m = re.match('^([^\\[\\{]+)(.*)$', part)
        if m is None:
            comps.append((part, None))
            continue
        name, rest = (m.group(1), m.group(2))
        marker = None
        if rest.startswith('{') and rest.endswith('}'):
            marker = ('map', rest[1:-1])
        elif rest.startswith('[') and rest.endswith(']'):
            inner = rest[1:-1]
            if inner == '*':
                marker = ('list', None)
            elif inner == '0':
                marker = ('idx', 0)
            elif inner.startswith('name='):
                marker = ('name', inner[5:])
            elif inner.startswith('{'):
                marker = ('map', inner[1:-1])
            else:
                marker = ('list', None)
        comps.append((name, marker))
    return comps

def _lookup(cur, comps, e):
    for idx, (name, marker) in enumerate(comps):
        last = idx == len(comps) - 1
        if marker is None:
            if type(cur) is not dict or name not in cur:
                raise KeyError(name)
            cur = cur[name]
        elif marker[0] == 'list':
            if type(cur) is not dict or name not in cur:
                raise KeyError(name)
            cur = cur[name]
            if type(cur) is not list:
                raise KeyError(name)
            if last:
                return cur
        elif marker[0] == 'name':
            lst = cur[name]
            found = [x for x in lst if type(x) is dict and x.get('name') == marker[1]]
            if len(found) != 1:
                raise KeyError(name)
            cur = found[0]
        elif marker[0] == 'idx':
            cur = cur[name][marker[1]]
        elif marker[0] == 'map':
            cur = cur[name]
            if type(cur) is dict:
                key = e['p'] if marker[1] == 'p' else e['k']
                if key is None or key not in cur:
                    raise KeyError(name)
                cur = cur[key]
            elif type(cur) is list and marker[1] == 'p':
                found = [x for x in cur if type(x) is dict and x.get('name') == e['p']]
                if len(found) != 1:
                    raise KeyError(name)
                cur = found[0]
            else:
                raise KeyError(name)
    return cur

def _nav(rec, concrete):
    cur = rec
    for comp in concrete:
        if type(comp) is int:
            cur = cur[comp]
        else:
            cur = cur[comp]
    return cur

def _eget(e, path):
    if path == '<record>':
        return e['rec']
    if path.startswith('@/'):
        rest = path[2:]
        n = 0
        while rest.startswith('../'):
            n += 1
            rest = rest[3:]
        if rest == '..':
            n += 1
            rest = ''
        lengths = e['lengths']
        keep = len(lengths) - n
        blen = sum(lengths[:keep])
        container = _nav(e['rec'], e['concrete'][:blen])
        if rest == '':
            return container
        return _lookup(container, _compile_cache(rest), e)
    return _lookup(e['rec'], _compile_cache(path), e)

def _rep_id(run_id, row, ck, load, engine, gi, att, retry, purpose):
    payload = json.dumps([run_id, row, ck, load, engine, gi, att, retry, purpose], separators=(',', ':'), ensure_ascii=True)
    return hashlib.sha256(payload.encode('utf-8')).hexdigest()[:16]

def rep_id_for(ident):
    try:
        return _rep_id(ident['run_id'], ident['row'], ident['config_key'], ident['load'], ident['engine'], ident['group_index'], ident['attempt_no'], ident['retry_no'], ident['purpose'])
    except Exception as exc:
        return f'internal_validator_fault:{type(exc).__name__}'

def _row_engines(row, load, sv):
    engines = sv['run_plan_engines'][row]
    if row == 'R5' and load not in sv['r5_valkey_loads']:
        engines = [e for e in engines if e != 'valkey']
    return engines

def _order(row, load, gi, purpose, sv):
    eng = _row_engines(row, load, sv)
    o = eng[gi % len(eng):] + eng[:gi % len(eng)]
    return list(reversed(o)) if purpose == 'retest' else o

def _id(e):
    return e['rec']['id']

def _d_rep_id(e):
    i = _id(e)
    return _rep_id(i['run_id'], i['row'], i['config_key'], i['load'], i['engine'], i['group_index'], i['attempt_no'], i['retry_no'], i['purpose'])

def _d_config_key(e):
    c = _id(e)['config']
    return f"{c['type']}/{c['layout']}/{c['size_mib']}/{c['shape']}"

def _d_order(e):
    i = _id(e)
    return _order(i['row'], i['load'], i['group_index'], i['purpose'], e['sv'])

def _d_position(e):
    i = _id(e)
    order = _order(i['row'], i['load'], i['group_index'], i['purpose'], e['sv'])
    return order.index(i['engine']) if i['engine'] in order else _fail('engine_not_in_order')

def _d_eq(e):
    return _eget(e, e['inputs'][0])

def _d_ge(e):
    return _eget(e, e['inputs'][0]) >= _eget(e, e['inputs'][1])

def _d_half(e):
    return _eget(e, 'memory.grid_ms') / 2

def _d_ms_between(e):
    return (_eget(e, e['inputs'][1]) - _eget(e, e['inputs'][0])) / 1000000.0

def _d_s_between(e):
    return (_eget(e, e['inputs'][1]) - _eget(e, e['inputs'][0])) / 1000000000.0

def _d_end_unc(e):
    first0 = _eget(e, '@/first0_ns')
    last1 = e['ph']['save']['last1_ns']
    send = e['ph']['bgsave']['send_ns']
    return first0 - max(last1 if last1 is not None else send, send)

def _d_seg_bound(e):
    ph = e['ph']
    which = e['inputs'][1]
    send = ph['bgsave']['send_ns']
    table = {'nosave_start': send - ph['nosave_duration_ns'], 'send': send, 'first0': ph['save']['first0_ns'], 'drain_end': ph['drain_end_ns']}
    return table[which]

def _d_tput(e):
    count = _eget(e, '@/count')
    start = _eget(e, '@/start_ns')
    end = _eget(e, '@/end_ns')
    if end > start:
        return count / ((end - start) / 1000000000.0)
    return 0.0 if count == 0 else _fail('segment_ops_in_empty_window')

def _d_lg_mode(e):
    return PHASE_ATTR[e['ph']['name']]['mode']

def _d_lg_rate(e):
    name = e['ph']['name']
    if name != 'B':
        return 0.0
    a = [ph for ph in e['rec']['phases'] if ph.get('name') == 'A']
    if len(a) != 1:
        _fail('phase_A_not_unique')
    return e['sv']['open_loop_frac'] * a[0]['segments']['nosave']['throughput_ops_s']

def _d_probe_cmd(e):
    return FIRST_WRITE_PROBE[_id(e)['config']['type']][0]

def _d_probe_reply(e):
    return FIRST_WRITE_PROBE[_id(e)['config']['type']][1]

def _d_probe_key(e):
    c = _id(e)['config']
    if c['layout'] not in e['sv']['layout_key']:
        _fail('probe_key_layout_undefined')
    return e['sv']['layout_key'][c['layout']].replace('<type>', c['type']).replace('<i>', '0')

def _d_max_latency(e):
    per_key = e['ph']['first_write']['per_key']
    return max((item['latency_ms'] for item in per_key))

def _d_wire_sigma(e):
    return int(e['ph']['name'][1:])

def _d_r4_size(e):
    return int(e['ph']['name'].split('_')[1])

def _d_r4_k(e):
    return int(e['ph']['name'].split('_')[2])

def _d_r4_op_name(e):
    ops = e['sv']['wire_ops'][_id(e)['config']['type']]
    k = _d_r4_k(e)
    return ops[k]['op'].split()[0] if k < len(ops) else _fail('r4_op_index_out_of_range')

def _d_dump_path(e):
    rep_dir = e['rec']['prov']['rep_dir']
    os_ = _id(e)['os']
    name = e['ph']['name']
    return (ntpath if os_ == 'windows' else posixpath).join(rep_dir, f'dump.{name}.rdb')

def _d_valkey_drain_end(e):
    first0 = _eget(e, '@/save.first0_ns')
    grid = _eget(e, 'memory.grid_ms')
    return first0 + e['sv']['valkey_extra_ticks'] * round(grid * 1000000.0)

def _d_t_ms(e):
    pre = _eget(e, '@/cmdstats_pre')
    cd = _eget(e, '@/cmdstats_at_clone_done')
    name = e['ph']['name']
    cmd = e['sv']['long_cmd'][name]
    if cmd not in pre or cmd not in cd:
        _fail(f'cmdstat_missing:{cmd}')
    dc = cd[cmd]['calls'] - pre[cmd]['calls']
    du = cd[cmd]['usec'] - pre[cmd]['usec']
    if dc > 0 and du >= 0:
        return du / dc / 1000
    _fail('cmdstat_delta_nonpositive')

def _d_busy_share(e):
    pre = _eget(e, '@/cmdstats_pre')
    cd = _eget(e, '@/cmdstats_at_clone_done')
    name = e['ph']['name']
    cmd = e['sv']['long_cmd'][name]
    if cmd not in pre or cmd not in cd:
        _fail(f'cmdstat_missing:{cmd}')
    wall = (e['ph']['clone_done_seen_ns'] - e['ph']['cmdstats_pre_ns']) / 1000
    du = cd[cmd]['usec'] - pre[cmd]['usec']
    if wall > 0 and du >= 0:
        return du / wall
    _fail('busy_share_window_nonpositive')

def _d_skew_pct(e):
    return 100.0 * (_eget(e, '@/skewed') + _eget(e, '@/missed')) / _eget(e, '@/ticks')

def _d_drift(e):
    return max(0, _eget(e, '@/nosave_last_rss_bytes') - _eget(e, '@/nosave_first_rss_bytes'))

def _d_max_gap(e):
    gaps = e['rec']['void']['control']['gaps_in_rep_window']
    return max((g['gap_ms'] for g in gaps), default=0.0)

def _d_rep_window_start(e):
    phases = e['rec']['phases']
    return min((ph['segments']['nosave']['start_ns'] if PHASE_ATTR[ph['name']]['loadgen'] else ph['bgsave']['send_ns'] for ph in phases))

def _d_rep_window_end(e):
    return max((ph['drain_end_ns'] for ph in e['rec']['phases']))
DERIVE = {'rep_id': _d_rep_id, 'config_key': _d_config_key, 'order': _d_order, 'position': _d_position, 'eq': _d_eq, 'ge': _d_ge, 'half': _d_half, 'ms_between': _d_ms_between, 's_between': _d_s_between, 'end_unc': _d_end_unc, 'seg_bound': _d_seg_bound, 'tput': _d_tput, 'lg_mode': _d_lg_mode, 'lg_rate': _d_lg_rate, 'probe_cmd': _d_probe_cmd, 'probe_reply': _d_probe_reply, 'probe_key': _d_probe_key, 'max_latency': _d_max_latency, 'wire_sigma': _d_wire_sigma, 'r4_size': _d_r4_size, 'r4_k': _d_r4_k, 'r4_op_name': _d_r4_op_name, 'dump_path': _d_dump_path, 'valkey_drain_end': _d_valkey_drain_end, 't_ms': _d_t_ms, 'busy_share': _d_busy_share, 'skew_pct': _d_skew_pct, 'drift': _d_drift, 'max_gap': _d_max_gap, 'rep_window_start': _d_rep_window_start, 'rep_window_end': _d_rep_window_end}

def _phase(rec, name):
    return next((ph for ph in rec.get('phases', []) if ph.get('name') == name), None)

def _pred(name, rec, ph, p, b):
    try:
        return bool(PRED[name][1](rec, ph, p, b))
    except Exception:
        return False

