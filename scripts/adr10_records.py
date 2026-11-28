#!/usr/bin/env python3
"""ADR-0010 (c) step 4e-2a r2b: the staged rep-record validator engine.

The declarative FIELDS/CONSTRAINTS/PHASES_FOR/PHASE_ATTR/CTX_TABLE/GATE_REQ
table lives in ``adr10_records_table`` and is re-exported here.  Every public
entry has exactly one ``except Exception`` guard: the classifier/validator
entries yield ``internal_validator_fault:<type>``; ``rederive`` returns the
record unchanged on an internal fault.
"""
import importlib.util
import json
import math
import re
import sys
from pathlib import Path
_here = str(Path(__file__).resolve().parent)
if _here not in sys.path:
    sys.path.insert(0, _here)
from adr10_records_table import *
from adr10_records_derive import (DERIVE, PRED, _DeriveFail, _EvalError,
                                  _pred, _phase, _nav, _parse, rep_id_for)
from adr10_records_constraints import _structural, _constraints, VIOLATE

_MISSING = object()


def _load_mechanics():
    try:
        return __import__("adr10_mechanics")
    except Exception:
        path = Path(__file__).with_name("adr10_mechanics.py")
        spec = importlib.util.spec_from_file_location("adr10_mechanics", path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module


MECHANICS = _load_mechanics()


def _num(t, v):
    if type(v) not in t or isinstance(v, bool):
        return False
    try:
        return math.isfinite(v)
    except OverflowError:
        return False


class _NS:

    def __init__(self, d):
        self.__dict__.update(d)


def _bound(expr, ctx):
    if expr is None:
        return None
    if isinstance(expr, (int, float)):
        return expr
    return eval(expr, {'__builtins__': {}}, {'ctx': _NS(ctx), 'U63': U63})


def kind_error(kind, value, ctx):
    if isinstance(kind, tuple):
        tag = kind[0]
        if tag == 'const':
            return None if type(value) is type(kind[1]) and value == kind[1] else 'not the constant'
        if tag == 'enum':
            vals = ENUMS[kind[1]]
            return None if isinstance(value, str) and value in vals else f'not one of {list(vals)}'
        if tag == 'list':
            _, item, lo, hi, unique = kind
            if type(value) is not list:
                return 'expected a list'
            if not lo <= len(value) <= hi:
                return f'list length {len(value)} outside [{lo}, {hi}]'
            if unique:
                canon = [json.dumps(x, sort_keys=True, separators=(',', ':')) for x in value]
                if len(set(canon)) != len(canon):
                    return 'duplicate list items'
            if isinstance(item, list):
                for x in value:
                    if type(x) is not dict:
                        return 'expected an object item'
            else:
                for x in value:
                    err = kind_error(item, x, ctx)
                    if err:
                        return err
            return None
        if tag == 'map':
            _, key_kind, val_kind, lo, hi = kind
            if type(value) is not dict:
                return 'expected an object'
            if not lo <= len(value) <= hi:
                return f'map length {len(value)} outside [{lo}, {hi}]'
            for key, val in value.items():
                err = kind_error(key_kind, key, ctx)
                if err:
                    return f'key {key!r}: {err}'
                if isinstance(val_kind, list):
                    if type(val) is not dict:
                        return f'value {key!r}: expected an object'
                else:
                    err = kind_error(val_kind, val, ctx)
                    if err:
                        return f'value {key!r}: {err}'
            return None
        return 'unknown kind'
    if kind == OBJ:
        return None if type(value) is dict else 'expected an object'
    if kind in KINDS:
        spec = KINDS[kind]
        t = spec['t']
        if t == 'bool':
            return None if type(value) is bool else 'expected a bool'
        if t == 'int':
            if type(value) is not int:
                return 'expected an integer'
            lo = _bound(spec['lo'], ctx)
            hi = _bound(spec['hi'], ctx)
            if lo is not None and value < lo:
                return 'below the lower bound'
            if hi is not None and value > hi:
                return 'above the upper bound'
            return None
        if not _num((int, float), value):
            return 'expected a finite number'
        lo = _bound(spec['lo'], ctx)
        hi = _bound(spec['hi'], ctx)
        if lo is not None and value < lo:
            return 'below the lower bound'
        if hi is not None and value > hi:
            return 'above the upper bound'
        return None
    if kind == 'json_scalar':
        if value is None or type(value) is bool:
            return None
        if type(value) is int:
            return None if -U63 < value < U63 else 'integer out of range'
        if type(value) is float:
            return None if math.isfinite(value) else 'non-finite float'
        if type(value) is str:
            return None if len(value) <= int('4096') else 'string too long'
        return 'not a JSON scalar'
    if kind in STR_KINDS:
        if type(value) is not str:
            return 'expected a string'
        if re.fullmatch(STR_KINDS[kind], value) is None:
            return f'does not match {kind}'
        if kind == 'config_uint_str' and int(value) > U63 - 1:
            return 'above the upper bound'
        return None
    return f'unknown kind {kind!r}'

def _lg_params(spec):
    cl = lambda base: (spec.raw(base + '.clients'), spec.raw(base + '.pipeline'), spec.raw(base + '.read_pct'))
    g3 = cl('cells.G3.closed_loop')
    out = {p: g3 for p in ('A', 'L8', 'W16', 'W8', 'W4') + R4_PHASES}
    out['B'] = (None, 1, g3[READ_PCT_INDEX])
    out['S'], out['M'] = (cl('cells.G15.loads.S'), cl('cells.G15.loads.M'))
    for L in ('L10', 'L25', 'L50', 'L100'):
        out[L] = cl(f'cells.G15.loads.{L}.extra')
    return out
_BIND_CACHE = {}

def bind(spec, mechanics=None):
    key = (spec, mechanics)
    cached = _BIND_CACHE.get(key)
    if cached is not None:
        return cached
    _ms = spec.resolve('common.memory_sampler')
    grids = tuple(sorted((float(k.rsplit('_', 1)[1]) for k in _ms if k.startswith('interval_selection_p99_ms_max_for_'))))
    sv = {'save_poll_ms': spec.num('common.save_poll_ms') * 1000, 'grid_ms_ferrokv': spec.num('common.memory_sampler.interval_ms') * 1000, 'valkey_grids_ms': grids, 'valkey_extra_ticks': spec.raw('common.reference.valkey_window_extra_ticks'), 'memavail_min_bytes': spec.num('common.void.criteria.memavailable.min_bytes'), 'gap_s': spec.num('common.void.criteria.control_gap.gap_ms'), 'cpu_max_frac': spec.num('common.void.criteria.host_load_sample.other_process_cpu_max_pct_of_core'), 'bracket_min_s': spec.num('common.void.criteria.host_load_sample.bracket_min_s'), 'host_fit_frac': spec.num('common.void.idle_calibration.host_fit_max_other_pct_of_core'), 'skew_fail_frac': spec.num('common.memory_sampler.skew_fail_pct'), 'skew_floor_bytes': spec.num('common.memory_sampler.skew_error_bound_mib'), 'skew_pct_of_s': spec.num('common.memory_sampler.skew_error_bound_pct_of_s'), 'open_loop_frac': spec.num('cells.G3.open_loop_capacity_pct'), 'warmup_s': spec.num('common.loadgen_warmup_s'), 'nosave_min_s': spec.num('cells.G3.no_save_window_min_s'), 'steady_min_s': spec.num('cells.G15.steady_state_min_s'), 'T_band': (spec.num('cells.G15.T_band_lo'), spec.num('cells.G15.T_band_hi')), 'busy_min': spec.num('cells.G15.busy_share_min'), 'T_nom_s': {L: spec.num(f'cells.G15.loads.{L}.T_ms') for L in ('L10', 'L25', 'L50', 'L100')}, 'long_cmd': {L: spec.str(f'cells.G15.loads.{L}.long_cmd').lower() for L in ('L10', 'L25', 'L50', 'L100')}, 'tp_threshold_us': spec.raw('common.void.criteria.thread_preempt.threshold_us'), 'tp_requires_trigger': True, 'g10_trigger_us': spec.raw('cells.G10.copy_step_ceiling_trigger_us'), 'g10_ceiling_us': spec.raw('cells.G10.ceiling_us'), 'g10_invariant_us': spec.raw('cells.G10.invariant_max_us'), 'dev_cap_pct': spec.raw('common.dataset_off_band_cap_pct'), 'dev_tol_pct': spec.raw('common.dataset_size_tolerance_pct'), 'wire_ladder_mib': list(spec.resolve('cells.G2b.over_the_wire.sigma_ladder_mib')), 'wire_sizes_mib': list(spec.resolve('cells.G10.wire_ops.sizes_mib')), 'wire_ops': {t: spec.resolve(f'cells.G10.wire_ops.{t}') for t in ('hash', 'set')}, 'valkey_io_threads': str(spec.raw('common.reference.valkey_io_threads')), 'valkey_save': spec.str('common.reference.valkey_save'), 'valkey_version': spec.str('common.reference.valkey_version'), 'shipped_str': {k: str(v) for k, v in spec.resolve('shipped_defaults').items()}, 'void_criteria': tuple(spec.resolve('common.void.criteria').keys()), 'layout_key': {L: spec.str(f'common.dataset_layouts.{L}.key') for L in ('one', '10k100k', '16k65k')}, 'run_plan_engines': {row: [spec.resolve('run_plan.engines')[x] for x in spec.resolve(f'run_plan.rows.{row}.engines')] for row in ENUMS['ROWS'] if row in spec.resolve('run_plan.rows')}, 'run_plan_gates': {row: list(spec.resolve(f'run_plan.rows.{row}.gates')) for row in ENUMS['ROWS'] if row in spec.resolve('run_plan.rows')}, 'r5_valkey_loads': list(spec.resolve('run_plan.rows.R5.valkey_loads')), 'lg_params': _lg_params(spec), 'aux_clients': spec.raw('cells.G15.g2_g3_under_S_M.probe.clients'), 'aux_pipeline': spec.raw('cells.G15.g2_g3_under_S_M.probe.pipeline'), 'aux_rate': float(spec.raw('cells.G15.g2_g3_under_S_M.probe.rate_ops_s')), 'aux_read_pct': spec.raw('cells.G15.g2_g3_under_S_M.probe.read_pct'), 'info_rtt_invalid_s': spec.num('common.memory_sampler.info_rtt_invalid_ms')}
    if spec.num('common.void.criteria.memavailable.min_gb') != spec.num('common.void.criteria.memavailable.min_bytes'):
        raise ValueError('memavailable min_gb != min_bytes')
    if not grids or sv['grid_ms_ferrokv'] not in grids:
        raise ValueError('valkey_grids_ms does not contain grid_ms_ferrokv')
    for t in ('hash', 'set'):
        for k, op in enumerate(sv['wire_ops'][t]):
            if op['k'] != k:
                raise ValueError('wire_ops key binding')
    probe = spec.resolve('common.void.criteria.thread_preempt')
    if 'requires_trigger' in probe:
        if spec.bool('common.void.criteria.thread_preempt.requires_trigger') is not True:
            raise ValueError('thread_preempt requires_trigger is false')
    hs = spec.str('cells.G2.first_write_probe.hash')
    ss = spec.str('cells.G2.first_write_probe.set')
    if not (hs.startswith('HSET ') and hs.endswith('reply :0')):
        raise ValueError('hash first_write_probe')
    if not (ss.startswith('SREM ') and ss.endswith('reply :1')):
        raise ValueError('set first_write_probe')
    b = {'sv': sv, 'mech': mechanics if mechanics is not None else MECHANICS}
    _BIND_CACHE[key] = b
    return b

def _node():
    return {'row': None, 'value_row': None, 'children': {}, 'item': None, 'value': None, 'mapkind': None, 'closed': False, 'name': None}

def _expand(prefix, table, base, out):
    for entry in table:
        if isinstance(entry, Field):
            out.append((prefix + _parse(entry.path), entry, base))
        else:
            sub = prefix + _parse(entry.prefix)
            _expand(sub, entry.table, sub, out)
EXPANDED = []
_expand([], FIELDS, [], EXPANDED)

def _build_tree():
    root = _node()
    root['closed'] = True
    for comps, row, base in EXPANDED:
        node = root
        for idx, (name, marker) in enumerate(comps):
            child = node['children'].setdefault(name, _node())
            child['name'] = name
            if idx == len(comps) - 1:
                if marker is not None and marker[0] == 'map':
                    child['value_row'] = (row, base)
                    child['mapkind'] = marker[1]
                else:
                    child['row'] = (row, base)
                    if row.kind == OBJ:
                        child['closed'] = True
            elif marker is not None and marker[0] == 'list':
                if child['item'] is None:
                    child['item'] = _node()
                child['item']['closed'] = True
                node = child['item']
            elif marker is not None and marker[0] == 'map':
                if child['value'] is None:
                    child['value'] = _node()
                child['mapkind'] = marker[1]
                child['value']['closed'] = True
                node = child['value']
            else:
                node = child
    return root
ROOT = _build_tree()

def _pstr(concrete):
    out = ''
    for comp in concrete:
        if type(comp) is int:
            out += f'[{comp}]'
        elif out:
            out += '.' + str(comp)
        else:
            out += str(comp)
    return out or '<root>'

def _req_state(req):
    if req is R:
        return 'R'
    if req is O:
        return 'O'
    if req is N:
        return 'N'
    if req is STORED:
        return 'STORED'
    if isinstance(req, tuple):
        if req[0] == 'C':
            return ('C', req[1])
        if req[0] == 'ONEOF':
            return 'O'
    return 'O'

def _check(row, value, base, concrete, ph, p, k, out, b, ctx, stored_mode, rec):
    path = _pstr(concrete)
    state = _req_state(row.req)
    present = value is not _MISSING
    if state == 'R':
        if not present or value is None:
            out['missing'].append(path)
            return
    elif state == 'O':
        if not present:
            return
        if value is None:
            out['invalid'].append(f'{path}: null')
            return
    elif state == 'N':
        if not present:
            out['missing'].append(path)
            return
        if value is None:
            return
    elif state == 'STORED':
        if stored_mode:
            if not present or value is None:
                out['missing'].append(path)
                return
        else:
            if present:
                out['invalid'].append(f'unexpected_conditional:{path}')
            return
    elif isinstance(state, tuple) and state[0] == 'C':
        if _pred(state[1], rec, ph, p, b):
            if not present or value is None:
                out['missing'].append(path)
                return
        else:
            if present:
                out['invalid'].append(f'unexpected_conditional:{path}')
            if not present:
                return
    err = kind_error(row.kind, value, ctx)
    if err:
        out['invalid'].append(f'{path}: {err}')

def _sv_get(expr, b, e):
    if expr.startswith('lg_params[name]'):
        return b['sv']['lg_params'][e['ph']['name']][int(expr[expr.rindex('[') + 1])]
    if expr.startswith('shipped_str['):
        return b['sv']['shipped_str'][expr[len('shipped_str['):-1]]
    return b['sv'][expr]

def _ctx_or_get(expr, fallback, ctx, e, b):
    try:
        return _ctx_get(expr, ctx, e)
    except _EvalError as exc:
        if not str(exc).startswith('ctx_key_missing:'):
            raise
    if fallback[0] == 'SPEC':
        return _sv_get(fallback[1], b, e)
    if fallback[0] == 'K':
        return fallback[1]
    raise _EvalError('bad_ctx_or_fallback')


def _ctx_get(expr, ctx, e):
    rec = e['rec']
    if '[id.engine]' in expr:
        expr = expr.replace('[id.engine]', f"[{rec['id']['engine']}]")
    if '[id.config_key]' in expr:
        expr = expr.replace('[id.config_key]', f"[{rec['id']['config_key']}]")
    if '{role}' in expr:
        concrete = e['concrete']
        role = concrete[concrete.index('affinity') + 1] if 'affinity' in concrete else None
        expr = expr.replace('{role}', str(role))
    if '{k}' in expr:
        expr = expr.replace('{k}', str(e['k']))
    cur = ctx
    for part in expr.split('.'):
        m = re.match('^([^\\[]+)\\[([^\\]]*)\\]$', part)
        if m is None:
            if type(cur) is not dict or part not in cur:
                raise _EvalError('ctx_key_missing:' + part)
            cur = cur[part]
            continue
        base, key = m.groups()
        if type(cur) is not dict or base not in cur:
            raise _EvalError('ctx_key_missing:' + base)
        node = cur[base]
        if node is None:
            if base == 'expected_config':
                raise _EvalError('expected_config_absent_for_purpose')
            raise _EvalError('ctx_null:' + base)
        if type(node) is not dict:
            raise _EvalError('ctx_not_map:' + base)
        if key not in node:
            if base == 'manifests':
                raise _EvalError('config_not_in_run_plan')
            if base == 'engine_bin_sha256':
                raise _EvalError('engine_binary_not_pinned')
            raise _EvalError('ctx_key_missing:' + part)
        cur = node[key]
    return cur

def _cmp(kind, stored, derived, path, out):
    if isinstance(derived, float) or kind in FLOAT_KINDS:
        ok = isinstance(stored, (int, float)) and (not isinstance(stored, bool)) and math.isclose(stored, derived, rel_tol=ISCLOSE, abs_tol=ISCLOSE)
    else:
        ok = type(stored) is type(derived) and stored == derived
    if not ok:
        out['invalid'].append(f'{path}: does not equal the derived value')

def _active(src, rec, ph, p, b):
    if src[0] == 'SW':
        _, pred, on_true, on_false = src
        return on_true if _pred(pred, rec, ph, p, b) else on_false
    return src

def _derive_row(row, value, base, concrete, ph, p, k, out, b, ctx, rec, write=None):
    if _pstr(concrete).startswith('class'):
        return
    src = _active(row.src, rec, ph, p, b)
    if src[0] not in ('D', 'SPEC', 'CTX', 'CTX_OR'):
        return
    path = _pstr(concrete)
    e = {'rec': rec, 'ph': ph, 'p': p, 'k': k, 'concrete': concrete, 'base': base, 'lengths': [WILDCARD_LEN if m else 1 for _, m in base], 'sv': b['sv'], 'inputs': (), 'ctx': ctx, 'b': b}
    try:
        if src[0] == 'D':
            if src[1] == 'classify':
                return
            e['inputs'] = src[-1]
            derived = DERIVE[src[1]](e)
        elif src[0] == 'SPEC':
            derived = _sv_get(src[1], b, e)
        elif src[0] == 'CTX_OR':
            derived = _ctx_or_get(src[1], src[-1], ctx, e, b)
        else:
            derived = _ctx_get(src[1], ctx, e)
    except _DeriveFail as exc:
        out['invalid'].append(f'{path}: {exc.code}')
        return
    except _EvalError as exc:
        out['invalid'].append(f'{path}: {exc}')
        return
    except Exception as exc:
        out['invalid'].append(f'{path}: derive_error:{type(exc).__name__}')
        return
    if write is None:
        _cmp(row.kind, value, derived, path, out)
        return
    parent = concrete[:-1]
    key = concrete[-1]
    container = _nav(rec, parent)
    container[key] = derived

def _visit(node, value, concrete, ph, p, k, out, mode, stored_mode, pathname, b, ctx, rec):
    entry = node.get('row')
    if entry is not None and (not (pathname and pathname[0] == 'class')):
        row, base = entry
        if mode == 'S2':
            _check(row, value, base, concrete, ph, p, k, out, b, ctx, stored_mode, rec)
        elif value is not _MISSING and value is not None:
            _derive_row(row, value, base, concrete, ph, p, k, out, b, ctx, rec)
    if value is _MISSING or value is None:
        return
    name = node.get('name')
    if isinstance(value, list):
        if node.get('item') is not None:
            for i, item in enumerate(value):
                nph = item if name == 'phases' and type(item) is dict else ph
                _visit(node['item'], item, concrete + [i], nph, p, k, out, mode, stored_mode, pathname + ('*',), b, ctx, rec)
        return
    if not isinstance(value, dict):
        return
    if node.get('value') is not None:
        mk = node.get('mapkind')
        for key, val in value.items():
            _visit(node['value'], val, concrete + [key], ph, key if mk == 'p' else p, key if mk == 'k' else k, out, mode, stored_mode, pathname + ('{k}',), b, ctx, rec)
        for cname, child in node['children'].items():
            _visit(child, value.get(cname, _MISSING), concrete + [cname], ph, p, k, out, mode, stored_mode, pathname + (cname,), b, ctx, rec)
        return
    if node.get('closed') and node.get('value_row') is None:
        allowed = set(node['children'])
        for key in value:
            if key not in allowed:
                out['invalid'].append(f'{_pstr(concrete + [key])}: unexpected key')
    for cname, child in node['children'].items():
        if pathname == () and cname == 'class':
            continue
        _visit(child, value.get(cname, _MISSING), concrete + [cname], ph, p, k, out, mode, stored_mode, pathname + (cname,), b, ctx, rec)
    vr = node.get('value_row')
    if vr is not None:
        row, base = vr
        for key, val in value.items():
            if key in node['children']:
                continue
            if mode == 'S2':
                _check(row, val, base, concrete + [key], ph, p, k, out, b, ctx, stored_mode, rec)
            elif val is not _MISSING and val is not None:
                _derive_row(row, val, base, concrete + [key], ph, p, k, out, b, ctx, rec)

def _walk(rec, b, ctx, mode, out=None, stored_mode=False):
    out = out if out is not None else {'missing': [], 'invalid': []}
    _visit(ROOT, rec, [], None, None, None, out, mode, stored_mode, (), b, ctx, rec)
    return out

def _pass1(rec, ctx):
    errs = []
    if type(rec) is not dict:
        return ['<root>: expected an object']
    ident = rec.get('id')
    if type(ident) is not dict:
        return ['id: required']
    for key, name in (('row', 'ROWS'), ('load', 'LOADS'), ('engine', 'ENGINES'), ('purpose', 'PURPOSES'), ('os', 'OSES')):
        val = ident.get(key)
        if type(val) is not str or val not in ENUMS[name]:
            errs.append(f'id.{key}: not a {name} value')
    cfg = ident.get('config')
    if type(cfg) is not dict:
        errs.append('id.config: required')
    else:
        val = cfg.get('type')
        if type(val) is not str or val not in ENUMS['TYPES']:
            errs.append('id.config.type: not a TYPES value')
    prov = rec.get('prov')
    if type(prov) is not dict:
        errs.append('prov: required')
    elif type(prov.get('gate_mode')) is not bool:
        errs.append('prov.gate_mode: expected a bool')
    phases = rec.get('phases')
    if type(phases) is not list or not phases:
        errs.append('phases: required non-empty list')
    else:
        for i, ph in enumerate(phases):
            if type(ph) is not dict:
                errs.append(f'phases[{i}]: expected an object')
                continue
            name = ph.get('name')
            if type(name) is not str or name not in ENUMS['PHASES']:
                errs.append(f'phases[{i}].name: not a PHASES value')
    memory = rec.get('memory')
    if memory is not None:
        if type(memory) is not dict:
            errs.append('memory: expected an object')
        else:
            mp = memory.get('phases')
            if mp is not None:
                if type(mp) is not dict:
                    errs.append('memory.phases: expected an object')
                else:
                    for key in mp:
                        if key not in ENUMS['PHASES']:
                            errs.append(f'memory.phases.{key}: not a phase')
    return errs

def _class(outcome, criterion, reasons, missing, voided=()):
    return {'outcome': outcome, 'criterion': criterion, 'reasons': list(reasons), 'missing_fields': list(missing), 'voided_clauses': list(voided)}

def _evaluate(rec, b, ctx, stored_mode=False):
    p1 = _pass1(rec, ctx)
    if p1:
        return {'ok': False, 'missing': [], 'invalid': p1, 'p1': True}
    s2 = _walk(rec, b, ctx, 'S2', stored_mode=stored_mode)
    if s2['missing'] or s2['invalid']:
        return {'ok': False, 'missing': s2['missing'], 'invalid': s2['invalid'], 'p1': False}
    st = _structural(rec, b, ctx)
    if st:
        return {'ok': False, 'missing': [], 'invalid': st, 'p1': False}
    s3 = _walk(rec, b, ctx, 'S3', stored_mode=stored_mode)
    if s3['missing'] or s3['invalid']:
        return {'ok': False, 'missing': s3['missing'], 'invalid': s3['invalid'], 'p1': False}
    s4 = _constraints(rec, b, ctx, b['mech'])
    return {'ok': not s4, 'missing': [], 'invalid': s4, 'p1': False}

def _exit_s2_ok(rec, b, ctx):
    ex = rec.get('exit')
    t = rec.get('t')
    if type(ex) is not dict or type(t) is not dict:
        return False
    if type(ex.get('expected')) is not bool:
        return False
    if kind_error('instant', t.get('engine_stop'), ctx):
        return False
    if kind_error('instant', t.get('engine_exit'), ctx):
        return False
    rc, sig = (ex.get('returncode'), ex.get('signal'))
    if rc is None and sig is None:
        return False
    if rc is not None and kind_error('exit_rc', rc, ctx):
        return False
    if sig is not None and kind_error('signal', sig, ctx):
        return False
    return True

def _thread_preempt(rec, b):
    if rec['id']['os'] != 'linux' or rec['id']['engine'] not in FERRO:
        return False
    sv = b['sv']
    (wall_k, cpu_k, nvcsw_k, nivcsw_k, unpreempted_k, step_k) = (
        'snapshot_copy_step_max_pump_wall_us',
        'snapshot_copy_step_max_pump_cpu_us',
        'snapshot_copy_step_max_pump_nvcsw',
        'snapshot_copy_step_max_pump_nivcsw',
        'snapshot_copy_step_max_unpreempted_us',
        'snapshot_copy_step_max_us')
    for ph in rec['phases']:
        f = ph.get('info_post', {}).get('fields', {})
        if not all((k in f for k in (wall_k, cpu_k, nvcsw_k, nivcsw_k, unpreempted_k, step_k))):
            continue
        w, c = (f[wall_k], f[cpu_k])
        step = f[step_k]
        if w - c <= sv['tp_threshold_us']:
            continue
        if step - (w - c) > sv['g10_trigger_us']:
            continue
        if f[nvcsw_k] != 0 or f[nivcsw_k] < 1:
            continue
        if f[unpreempted_k] > sv['g10_trigger_us']:
            continue
        if sv['tp_requires_trigger'] and (not (step > sv['g10_trigger_us'] or sv['g10_ceiling_us'] + step > sv['g10_invariant_us'])):
            continue
        return True
    return False

def _wire_invalid(rec, b):
    sv = b['sv']
    for ph in rec['phases']:
        op = ph.get('wire_op')
        if op is not None:
            if op['reply'] != ':0':
                return True
            if rec['id']['engine'] in FERRO:
                if op['l1_pre_capture_bytes'] != 0 or op['l1_pre_capture_entries'] != 0:
                    return True
                if op['l1_post_capture_bytes'] < op['sigma_mib'] * MIB:
                    return True
        op = ph.get('r4_op')
        if op is not None:
            ops = sv['wire_ops'][rec['id']['config']['type']]
            k = op['key_index']
            expected = ops[k]['reply'] if k < len(ops) else None
            if op['reply'] != expected:
                return True
            if rec['id']['engine'] in FERRO:
                if op['l1_pre_capture_bytes'] != 0 or op['l1_pre_capture_entries'] != 0:
                    return True
                if op['op'] != 'DEL' and op['l1_post_capture_bytes'] < op['size_mib'] * MIB:
                    return True
    return False

def _calibration_invalid(rec, b):
    sv = b['sv']
    for ph in rec['phases']:
        if not PHASE_ATTR[ph['name']]['lcal']:
            continue
        name = ph['name']
        nominal = sv['T_nom_s'][name]
        if not sv['T_band'][0] * nominal <= ph['t_ms'] / 1000.0 <= sv['T_band'][1] * nominal:
            return True
        if ph['busy_share'] < sv['busy_min']:
            return True
    return False

def _g15_invalid(rec):
    if rec['id']['engine'] not in FERRO:
        return False
    for ph in rec['phases']:
        if not PHASE_ATTR[ph['name']]['g15']:
            continue
        f = ph.get('info_post', {}).get('fields', {})
        attached = f.get('snapshot_last_clones_attached')
        done = f.get('snapshot_clone_done_us')
        kills = f.get('snapshot_hard_expand_kills')
        if attached == 0 or done == 0 or (kills is not None and kills > 0):
            return True
    return False

def _void_class(criterion, b, voided=()):
    if criterion not in b['sv']['void_criteria']:
        return _class('ERROR', None, ['reject_unknown_criterion'], [], [])
    return _class('VOID', criterion, [criterion], [], voided)

def _classify_impl(rec, b, ctx):
    p1 = _pass1(rec, ctx)
    if p1:
        return _class('ERROR', None, p1, [], [])
    died = False
    if _exit_s2_ok(rec, b, ctx):
        ex, t = (rec['exit'], rec['t'])
        died = ex['expected'] is False or t['engine_exit'] < t['engine_stop']
    ev = _evaluate(rec, b, ctx)
    reasons = list(ev['invalid']) + [f'{m}: missing' for m in ev['missing']]
    if died:
        return _class('ENGINE_DIED', None, ['engine_died'] + reasons, [], [])
    if not ev['ok']:
        return _class('ERROR', None, reasons, ev['missing'], [])
    ident = rec['id']
    br = rec['void'].get('bracket')
    if br is not None and br['outcome'] == 'refused':
        return _class('ERROR', None, ['bracket_refused'], [], [])
    if rec['host']['boot_id_start'] != rec['host']['boot_id_end']:
        return _void_class('power_event', b)
    if rec['void']['memavailable']['ok'] is not True:
        return _void_class('memavailable', b)
    if ident['os'] == 'linux' and br is not None and (br['outcome'] == 'void'):
        return _void_class('host_load_sample', b)
    if rec['void']['control']['max_gap_ms'] / 1000.0 > b['sv']['gap_s']:
        return _void_class('control_gap', b)
    if _thread_preempt(rec, b):
        return _void_class('thread_preempt', b, ('G10.step', 'G10.ceiling_trigger'))
    if ident['os'] == 'linux' and br is not None:
        if br['outcome'] == 'invalid_rerun':
            return _class('INVALID', None, ['inconclusive'], [], [])
        if br['outcome'] == 'host_unfit':
            return _class('INVALID', None, ['host_unfit'], [], [])
    if ident['os'] == 'linux' \
            and rec['memory']['info_rtt_idle_ms'] / 1000.0 \
            > b['sv']['info_rtt_invalid_s']:
        return _class('INVALID', None, ['rig_perturbed'], [], [])
    if ident['os'] == 'linux' and br is not None:
        for window in rec['memory']['phases'].values():
            if window['skewed_or_missed_pct'] / 100.0 > b['sv']['skew_fail_frac']:
                return _class('INVALID', None, ['sampler_skew'], [], [])
        if ident['engine'] == 'valkey':
            bound = max(b['sv']['skew_floor_bytes'], b['sv']['skew_pct_of_s'] * rec['prov']['dataset']['S_bytes'])
            for window in rec['memory']['phases'].values():
                if window['skew_error_bound_bytes'] > bound:
                    return _class('INVALID', None, ['skew_bound'], [], [])
    if _g15_invalid(rec):
        return _class('INVALID', None, ['g15_window'], [], [])
    if _calibration_invalid(rec, b):
        return _class('INVALID', None, ['load_calibration'], [], [])
    if _wire_invalid(rec, b):
        return _class('INVALID', None, ['wire_validity'], [], [])
    if br is not None and br['outcome'] == 'conclusive_by_bound':
        return _class('VALID', None, ['valid_by_bound'], [], [])
    return _class('VALID', None, [], [], [])

class RecordError(Exception):
    """A malformed call (bad ctx or gate), never a malformed record."""

def _select_phases(selector, rec):
    phases = rec.get('phases', [])
    if selector in ('A', 'B', 'L8'):
        ph = _phase(rec, selector)
        return [ph] if ph is not None else []
    if selector == 'load':
        ph = _phase(rec, rec['id']['load'])
        return [ph] if ph is not None else []
    if selector == 'load_SM':
        if rec['id']['row'] == 'R5' and rec['id']['load'] in ('S', 'M'):
            ph = _phase(rec, rec['id']['load'])
            return [ph] if ph is not None else []
        return []
    if selector == 'every':
        return list(phases)
    if selector == 'wire':
        return [ph for ph in phases if PHASE_ATTR[ph['name']]['wire']]
    if selector == 'r4':
        return [ph for ph in phases if PHASE_ATTR[ph['name']]['r4']]
    return []

def _engine_match(selector, engine):
    if selector == 'ANY':
        return True
    if selector == 'FERRO':
        return engine in FERRO
    if selector == 'VALKEY':
        return engine == 'valkey'
    return engine == selector

def _dig(node, path):
    cur = node
    for part in path.split('.'):
        if type(cur) is not dict or part not in cur:
            return _MISSING
        cur = cur[part]
    return cur

def _gate_impl(rec, gate, b):
    if gate not in GATE_REQ:
        raise RecordError(f'unknown gate {gate!r}')
    engine = rec['id']['engine']
    missing, invalid = ([], [])
    for selector, psel, path, extra in GATE_REQ[gate]:
        if not _engine_match(selector, engine):
            continue
        for ph in _select_phases(psel, rec):
            val = _dig(ph, path)
            full = f"phases[{ph['name']}].{path}"
            if val is _MISSING:
                if extra == 'ni_if_absent':
                    missing.append('not_implemented:' + full)
                else:
                    missing.append(full)
            elif extra == 'gt0' and (not (isinstance(val, (int, float)) and (not isinstance(val, bool)) and (val > 0))):
                invalid.append(full + ': not positive')
    return (not (missing or invalid), missing, invalid)

def _reject_const(text):
    raise ValueError('non-finite JSON constant ' + text)

def _reject_dups(pairs):
    out = {}
    for key, value in pairs:
        if key in out:
            raise ValueError('duplicate JSON key ' + repr(key))
        out[key] = value
    return out

def _s0_stored(raw):
    if not isinstance(raw, (bytes, bytearray)):
        raise ValueError('stored mode requires bytes')
    if len(raw) > STORED_MAX_BYTES:
        raise ValueError('stored record exceeds 64 MiB')
    text = bytes(raw).decode('utf-8')
    return json.loads(text, parse_constant=_reject_const, object_pairs_hook=_reject_dups)
Verdict = __import__('collections').namedtuple('Verdict', 'consistent derived_class stored_class usable')

def verify_stored(raw_bytes, spec, ctx, mechanics=None):
    try:
        rec = _s0_stored(raw_bytes)
    except Exception as exc:
        derived = _class('ERROR', None, [f's0:{type(exc).__name__}'], [], [])
        return Verdict(False, derived, None, False)
    try:
        b = bind(spec, mechanics)
        derived = _classify_impl(rec, b, ctx)
        stored = rec.get('class') if isinstance(rec, dict) else None
        consistent = isinstance(stored, dict) and stored == derived
        usable = consistent and derived['outcome'] in ('VALID', 'VOID', 'INVALID', 'ENGINE_DIED')
        return Verdict(consistent, derived, stored, usable)
    except Exception as exc:
        derived = _class('ERROR', None, [f'internal_validator_fault:{type(exc).__name__}'], [], [])
        return Verdict(False, derived, None, False)

def classify_rep(rec, spec, ctx, mechanics=None):
    try:
        b = bind(spec, mechanics)
        return _classify_impl(rec, b, ctx)
    except Exception as exc:
        return _class('ERROR', None, [f'internal_validator_fault:{type(exc).__name__}'], [], [])

def validate_gate(rec, gate, spec, ctx, mechanics=None):
    try:
        b = bind(spec, mechanics)
        return _gate_impl(rec, gate, b)
    except RecordError:
        raise
    except Exception as exc:
        return (False, [], [f'internal_validator_fault:{type(exc).__name__}'])

def validate(rec, spec, ctx, mechanics=None, mode='assembled'):
    try:
        if mode not in ('assembled', 'stored'):
            raise RecordError(f'unknown validate mode {mode!r}')
        b = bind(spec, mechanics)
        if mode == 'assembled' and 'class' in rec:
            return (False, [], ['unexpected_conditional:class'])
        if mode == 'stored' and not isinstance(rec.get('class'), dict):
            return (False, ['class'], [])
        ev = _evaluate(rec, b, ctx, stored_mode=(mode == 'stored'))
        if mode == 'stored':
            derived = _classify_impl(rec, b, ctx)
            if rec['class'] != derived:
                return (False, [], ['stored_class_mismatch'])
        if mode == 'assembled' and ev['ok']:
            derived = _classify_impl(rec, b, ctx)
            if derived['outcome'] in ('VALID', 'VOID', 'INVALID', 'ENGINE_DIED'):
                assembled = json.loads(json.dumps(rec))
                assembled['class'] = derived
                raw = json.dumps(assembled, separators=(',', ':'),
                                 ensure_ascii=True).encode()
                verdict = verify_stored(raw, spec, ctx, mechanics)
                if not (verdict.consistent and verdict.usable):
                    ev = {'ok': False, 'missing': [],
                          'invalid': ['assembled_roundtrip_mismatch']}
        return (ev['ok'], ev['missing'], ev['invalid'])
    except RecordError:
        raise
    except Exception as exc:
        return (False, [], [f'internal_validator_fault:{type(exc).__name__}'])

RESIDUAL_TRUST = ('t.engine_exit', 'host.boot_id_end', 'host.memavailable_bytes_start', 'phases[*].dump.check_rdb.rc', 'phases[*].dump.valkey_load.rc', 'phases[*].dump.valkey_load.dbsize', 'phases[*].digest_pre', 'phases[*].wire_op.l1_post_capture_bytes', 'phases[*].r4_op.l1_post_capture_bytes', 'id.attempt_no', 'id.retry_no', 'id.config.type', 'id.config.layout', 'id.config.size_mib', 'id.config.shape', 'phases[*].cmdstats_pre_ns', 'phases[*].wire_op.reply', 'phases[*].r4_op.reply', 'phases[*].wire_op.l1_pre_capture_bytes', 'phases[*].wire_op.l1_pre_capture_entries', 'phases[*].r4_op.l1_pre_capture_bytes', 'phases[*].r4_op.l1_pre_capture_entries', 'phases[*].drain_end_reason')


def _visit_write(node, value, concrete, ph, p, k, b, ctx, rec):
    entry = node.get('row')
    if entry is not None and not (concrete and concrete[0] == 'class'):
        row, base = entry
        if value is not _MISSING and value is not None:
            out = {'missing': [], 'invalid': []}
            _derive_row(row, value, base, concrete, ph, p, k, out, b, ctx, rec,
                        write=True)
    if value is _MISSING or value is None:
        return
    name = node.get('name')
    if isinstance(value, list):
        if node.get('item') is not None:
            for i, item in enumerate(value):
                nph = item if (name == 'phases' and type(item) is dict) else ph
                _visit_write(node['item'], item, concrete + [i], nph, p, k, b,
                             ctx, rec)
        return
    if not isinstance(value, dict):
        return
    if node.get('value') is not None:
        mk = node.get('mapkind')
        for key, val in value.items():
            _visit_write(node['value'], val, concrete + [key], ph,
                         key if mk == 'p' else p, key if mk == 'k' else k, b,
                         ctx, rec)
        for cname, child in node['children'].items():
            _visit_write(child, value.get(cname, _MISSING), concrete + [cname],
                         ph, p, k, b, ctx, rec)
        return
    for cname, child in node['children'].items():
        if not concrete and cname == 'class':
            continue
        _visit_write(child, value.get(cname, _MISSING), concrete + [cname], ph,
                     p, k, b, ctx, rec)
    vr = node.get('value_row')
    if vr is not None:
        row, base = vr
        for key, val in value.items():
            if key in node['children']:
                continue
            _visit_write(row, val, concrete + [key], ph, p, k, b, ctx, rec)


def rederive(rec, spec, ctx, mechanics=None, passes=DEFAULT_PASSES):
    try:
        b = bind(spec, mechanics)
        for _ in range(passes):
            _visit_write(ROOT, rec, [], None, None, None, b, ctx, rec)
        return rec
    except Exception:
        return rec
