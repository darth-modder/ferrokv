#!/usr/bin/env python3
"""ADR-0010 r2b structural and post-derive constraints."""
import fnmatch
import math
import ntpath
import posixpath
import sys
from pathlib import Path
_here = str(Path(__file__).resolve().parent)
if _here not in sys.path:
    sys.path.insert(0, _here)
from adr10_records_table import *
from adr10_records_derive import _pred, _row_engines
def _structural(rec, b, ctx):
    errs = []
    ident = rec['id']
    expected = PHASES_FOR(ident['row'], ident['purpose'], ident['load'], ident['group_index'], ident['config']['type'], b['sv'])
    names = [ph['name'] for ph in rec['phases']]
    if expected is None:
        errs.append('phase_set_undefined:%s/%s/%s' % (ident['row'], ident['purpose'], ident['load']))
    elif names != expected:
        errs.append('C6: phase sequence %r != %r' % (names, expected))
    if ident['os'] == 'linux' and type(rec.get('memory')) is dict:
        mp = rec['memory'].get('phases')
        if type(mp) is dict and set(mp) != set(names):
            errs.append('C7: memory.phases key set != phase names')
    exit = rec.get('exit')
    if type(exit) is dict:
        rc = exit.get('returncode')
        sig = exit.get('signal')
        if (rc is None) == (sig is None):
            errs.append('C29a: exactly one of exit.returncode/exit.signal')
    return errs

def _pairs(argv):
    return set(zip(argv, argv[1:]))

def _constraints(rec, b, ctx, mech):
    sv = b['sv']
    errs = []
    bad = errs.append
    t = rec['t']
    rw = rec['void']['rep_window']
    chain = [t['engine_spawn'], t['engine_ready'], t['load_verified'], t['input_renamed']]
    if t.get('sampler_ready') is not None:
        chain.append(t['sampler_ready'])
    chain.append(t['control_ready'])
    if t.get('bracket_ready') is not None:
        chain.append(t['bracket_ready'])
    chain.append(rw['start_ns'])
    if any((a > z for a, z in zip(chain, chain[1:]))):
        bad('C1: t chain is not monotone')
    chain2 = [rw['end_ns']]
    if t.get('bracket_end') is not None:
        chain2.append(t['bracket_end'])
    chain2.append(t['engine_stop'])
    if any((a > z for a, z in zip(chain2, chain2[1:]))):
        bad('C1: rep_window/bracket/stop is not monotone')
    for ph in rec['phases']:
        bg, save = (ph['bgsave'], ph['save'])
        if not bg['send_ns'] <= bg['reply_ns'] <= save['first0_ns'] <= ph['drain_end_ns']:
            bad('C2: phase save order')
        lg = ph.get('loadgen')
        if lg is not None:
            ns = ph['segments']['nosave']
            if not ns['start_ns'] < ns['end_ns']:
                bad('C2: nosave window not increasing')
            if ph['drain_end_ns'] > lg['stop_ns']:
                bad('C2: drain_end > loadgen.stop_ns')
        aux = ph.get('aux_loadgen')
        if aux is not None and ph['drain_end_ns'] > aux['stop_ns']:
            bad('C2: drain_end > aux_loadgen.stop_ns')
        f1, l1 = (save.get('first1_ns'), save.get('last1_ns'))
        if (f1 is None) != (l1 is None):
            bad('C3: first1/last1 presence')
        elif f1 is not None and (not bg['send_ns'] <= f1 <= l1 <= save['first0_ns']):
            bad('C3: save poll order')
        if rec['id']['engine'] in FERRO:
            clone = ph.get('clone_done_seen_ns')
            if not bg['send_ns'] <= clone <= ph['drain_end_ns']:
                bad('C4: clone_done outside [send, drain_end]')
            d = ph['info_post']['fields'].get('snapshot_clone_done_us')
            if type(d) is int and d > 0 and (clone < bg['send_ns'] + d * 1000):
                bad('C4: clone_done before send + snapshot_clone_done_us')
        fw = ph.get('first_write')
        if fw is not None:
            probe, per_key = (fw['probe'], fw['per_key'])
            if probe['send_ns'] < bg['reply_ns']:
                bad('C5: probe.send_ns < bgsave.reply_ns')
            if probe['reply_ns'] < probe['send_ns']:
                bad('C5: probe.reply_ns < probe.send_ns')
            idx = [pk['key_index'] for pk in per_key]
            if len(set(idx)) != len(idx):
                bad('C5: duplicate key_index')
            for pk in per_key:
                if pk['send_ns'] < bg['reply_ns']:
                    bad('C5: per_key send < bgsave.reply_ns')
                if pk['key_index'] >= rec['prov']['dataset']['K']:
                    bad('C5: key_index >= K')
            zero = [pk for pk in per_key if pk['key_index'] == 0]
            if not zero or zero[0]['send_ns'] > probe['send_ns']:
                bad('C5: key_index 0 entry')
            probes = [pk for pk in per_key if pk['src'] == 'probe']
            if len(probes) > 1:
                bad('C5: more than one src==probe')
            for pk in probes:
                if pk['key_index'] != 0 or pk['send_ns'] != probe['send_ns'] or (not math.isclose(pk['latency_ms'], probe['latency_ms'], rel_tol=1e-09, abs_tol=1e-09)):
                    bad('C5: src==probe entry mismatch')
    ident = rec['id']
    if ident['os'] == 'linux' and rec.get('host', {}).get('affinity'):
        aff = rec['host']['affinity']
        for role, entry in aff.items():
            for obs in entry['observed_per_tid'].values():
                if sorted(obs) != sorted(entry['requested']):
                    bad(f'C8: {role} observed != requested')
        for a, c in DISJOINT_PAIRS:
            if set(aff[a]['requested']) & set(aff[c]['requested']):
                bad(f'C8: {a}/{c} overlap')
        if sorted(aff['bracket']['requested']) != sorted(aff['sampler']['requested']):
            bad('C8: bracket != sampler')
    if (ident['os'] == 'windows') != (ident['host_class'] == 'pc-win'):
        bad('C9: os/host_class')
    if rec['prov']['gate_mode'] and ident['host_class'] == 'laptop':
        bad('C9: laptop in gate mode')
    if ident['order'][ident['position']] != ident['engine']:
        bad('C10: order[position] != engine')
    prov = rec['prov']
    if prov['gate_mode']:
        if prov['overrides'] != {}:
            bad('C11: overrides in gate mode')
        if prov['rig_dirty'] is not False:
            bad('C11: dirty rig in gate mode')
        argv = prov['argv']
        if ('--mode', 'gate') not in _pairs(argv) and '--mode=gate' not in argv:
            bad('C11: --mode gate missing')
        specpair = ('--spec-sha256', ctx['spec_sha256'])
        if specpair not in _pairs(argv) and f"--spec-sha256={ctx['spec_sha256']}" not in argv:
            bad('C11: --spec-sha256 pin missing')
        flags = tuple(getattr(mech, 'FORBIDDEN_GATE_FLAGS', ()))
        pats = tuple(getattr(mech, 'FORBIDDEN_GATE_FLAG_PATTERNS', ()))
        for tok in argv:
            head = tok.split('=', 1)[0]
            if tok in flags or head in flags:
                bad(f'C11: forbidden gate flag {tok}')
            for pat in pats:
                if fnmatch.fnmatch(head, pat):
                    bad(f'C11: forbidden gate flag pattern {tok}')
    if prov['hooks_present'] and ident['purpose'] not in ('negproof_control', 'negproof_mutant'):
        bad('C11: hooks outside a negproof')
    ds = prov['dataset']
    if not ds['copy_sha256'] == ds['input_sha256_after'] == ds['rdb_cache_sha256']:
        bad('C12: dataset copy/input/cache shas')
    dumps = [ph['dump'] for ph in rec['phases']]
    for d in dumps:
        if d['inode'] == d['input_inode']:
            bad('C13: dump inode == input inode')
    if len({d['input_inode'] for d in dumps}) != 1:
        bad('C13: input_inode differs across phases')
    if len({d['inode'] for d in dumps}) != len(dumps):
        bad('C13: dump inode reused')
    bracket = rec['void'].get('bracket')
    if bracket is not None:
        c14 = [t['control_ready'], bracket['start_ns'], bracket['ready_ns'], rw['start_ns']]
        if any((a > z for a, z in zip(c14, c14[1:]))):
            bad('C14: bracket start chain')
        c14b = [rw['end_ns'], bracket['end_ns']]
        if t.get('bracket_end') is not None:
            c14b.append(t['bracket_end'])
        if any((a > z for a, z in zip(c14b, c14b[1:]))):
            bad('C14: bracket end chain')
    if prov['server_pid_info'] != prov['spawned_pid']:
        bad('C15: server pid != spawned pid')
    ncpu = rec['host']['ncpu']
    pcts = []
    if bracket is not None:
        pcts += [bracket.get(x) for x in ('other_pct_of_core', 'unseen_bound_pct_of_core', 'kthread_pct_of_core', 'irq_pct_of_core', 'softirq_pct_of_core', 'steal_pct_of_core')]
    host = rec.get('host', {})
    pcts += [host.get(f'idle_{x}_pct_of_core') for x in ('other', 'irq', 'softirq', 'kthread', 'steal')]
    for value in pcts:
        if value is not None and value > 100 * ncpu:
            bad('C16: pct_of_core above 100*ncpu')
    if ident['engine'] not in _row_engines(ident['row'], ident['load'], sv):
        bad('C17: engine not in the row')
    for ph in rec['phases']:
        name = ph['name']
        lower = t['bracket_ready'] if t.get('bracket_ready') is not None else t['control_ready']
        for key in ('loadgen', 'aux_loadgen'):
            lg = ph.get(key)
            if lg is None:
                continue
            if not lower <= lg['start_file_ns'] <= lg['measure_start_ns']:
                bad(f'C18: {name}.{key} start_file/measure order')
            if lg['measure_start_ns'] - lg['start_file_ns'] < sv['warmup_s'] * 1000000000.0:
                bad(f'C18: {name}.{key} warm-up')
            dur = ph['nosave_duration_ns']
            if ph['bgsave']['send_ns'] < lg['measure_start_ns'] + dur:
                bad(f'C18: {name}.{key} measure + nosave')
        dur = ph.get('nosave_duration_ns')
        if dur is not None:
            if dur <= 0:
                bad(f'C18: {name} nosave_duration_ns <= 0')
            if dur < sv['nosave_min_s'] * 1000000000.0:
                bad(f'C18: {name} nosave_duration_ns floor')
    dev = ds['deviation_pct']
    flag = ds['size_flag']
    if abs(dev) > sv['dev_cap_pct']:
        bad('C19: deviation over cap')
    if flag == 'ok' and abs(dev) > sv['dev_tol_pct']:
        bad('C19: ok outside tolerance')
    if flag == 'off_band' and (not abs(dev) > sv['dev_tol_pct']):
        bad('C19: off_band within tolerance')
    if flag == 'attach_bound' and ident['config']['layout'] not in ('10k100k', '16k65k'):
        bad('C19: attach_bound layout')
    phase_list = rec['phases']
    for i in range(len(phase_list) - 1):
        cur, nxt = (phase_list[i], phase_list[i + 1])
        nxt_start = nxt['segments']['nosave']['start_ns'] if nxt.get('loadgen') is not None else nxt['bgsave']['send_ns']
        if cur['drain_end_ns'] > nxt_start:
            bad('C20: drain_end after next start')
        if ident['os'] == 'linux' and type(rec.get('memory')) is dict and (cur['name'] in rec['memory']['phases']):
            end = rec['memory']['phases'][cur['name']]['window']['end_ns']
            if end > nxt['bgsave']['send_ns']:
                bad('C20: memory window end after next send')
        if cur.get('loadgen') is not None and nxt.get('loadgen') is not None:
            if cur['loadgen']['stop_ns'] > nxt['loadgen']['start_file_ns']:
                bad('C20: loadgen stop after next start_file')
    if bracket is not None:
        o = bracket['other_pct_of_core'] / 100.0
        u = bracket['unseen_bound_pct_of_core'] / 100.0
        thr = sv['cpu_max_frac']
        out = bracket['outcome']
        if out != 'refused' and (out == 'void') != (o > thr):
            bad('C21: void <=> other > threshold')
        if out == 'pass' and (bracket['inconclusive'] or o > thr):
            bad('C21: pass with a high share')
        if out == 'conclusive_by_bound' and (not (bracket['inconclusive'] and o <= thr and (o + u <= thr))):
            bad('C21: conclusive_by_bound bounds')
        if out in ('invalid_rerun', 'host_unfit') and (not (bracket['inconclusive'] and o <= thr < o + u)):
            bad('C21: unrunnable bounds')
    eargv = prov['engine_argv']
    pairs = _pairs(eargv)
    want = [('--dir', prov['rep_dir']), ('--dbfilename', 'dump.rdb'), ('--save', ''), ('--appendonly', 'no'), ('--enable-debug-command', 'local')]
    for pair in want:
        if pair not in pairs:
            bad(f'C21b: missing engine pair {pair!r}')
    if ident['engine'] == 'valkey':
        if ('--io-threads', sv['valkey_io_threads']) not in pairs:
            bad('C21b: valkey io-threads')
    else:
        expected = set(ctx.get('expected_config') or {})
        for tok in eargv:
            if tok.startswith('--snapshot-') and tok[2:] not in expected:
                bad(f'C21b: snapshot flag {tok} not expected')
    if bracket is not None:
        if bracket['bracket_s'] < sv['bracket_min_s']:
            bad('C22: bracket too short')
        if not bracket['inconclusive'] and (bracket['U'] or bracket['H'] or bracket['unseen_bound_pct_of_core'] != 0):
            bad('C22: conclusive with exclusions')
        if (bracket['U'] or bracket['H']) and (not bracket['inconclusive']):
            bad('C22: exclusions without inconclusive')
    gaps = rec['void']['control']['gaps_in_rep_window']
    prev = None
    for g in gaps:
        if not (g['start_ns'] < g['end_ns'] and g['start_ns'] < rw['end_ns'] and (g['end_ns'] > rw['start_ns'])):
            bad('C23: gap outside the rep window')
        if prev is not None and (g['start_ns'] < prev['start_ns'] or prev['end_ns'] > g['start_ns']):
            bad('C23: gaps unsorted or overlapping')
        prev = g
    for ph in rec['phases']:
        if ident['engine'] in FERRO and ph['drain_end_reason'] == 'drained':
            f = ph['info_post']['fields']
            for key in ('snapshot_clone_bytes', 'snapshot_clone_pin_bytes', 'snapshot_clones_open'):
                if f.get(key) != 0:
                    bad(f"C24: {ph['name']}.{key} != 0 at drain")
        if ph['save']['status_at_end'] != 'ok':
            bad('C25: save status != ok')
        if ph['rdb_saves_after'] != ph['rdb_saves_before'] + 1:
            bad('C25: rdb_saves after != before + 1')
        if ident['row'] in ('R1', 'R2', 'R3', 'R5', 'R8w') and ident['config']['layout'] in ('one', '10k100k', '16k65k'):
            if ph['dump']['expected_dbsize'] != ds['K']:
                bad('C26: expected_dbsize != K')
    if prov['gate_mode'] and ident['os'] == 'linux':
        host = rec.get('host', {})
        other = host.get('idle_other_pct_of_core')
        if other is not None and other / 100.0 > sv['host_fit_frac']:
            bad('C27: idle_other over host fit')
    rep_dir = prov['rep_dir']
    norm = ntpath.normpath if ident['os'] == 'windows' else posixpath.normpath
    if not (norm(rep_dir) == rep_dir and (posixpath.isabs(rep_dir) if ident['os'] == 'linux' else ntpath.isabs(rep_dir))):
        bad('C28: rep_dir is not a stable absolute path')
    if ident['purpose'] == 'writer_bound_tmpfs' and prov['rep_dir_fstype'] != 'tmpfs':
        bad('C28: writer_bound_tmpfs on a non-tmpfs')
    exit = rec['exit']
    if exit['expected']:
        if exit.get('returncode') != 0:
            bad('C29: expected exit with returncode != 0')
    if exit.get('signal') is not None and exit['expected']:
        bad('C29: signal on an expected exit')
    if exit['oom_kill_delta'] > 0:
        bad('C29: oom_kill_during_rep')
    if ident['engine'] == 'valkey' and (not prov['mem_allocator'].startswith('jemalloc')):
        bad('C30: valkey mem_allocator is not jemalloc')
    for ph in rec['phases']:
        for key, segset in (('segments', ph.get('segments')), ('aux_segments', ph.get('aux_segments'))):
            if segset is None:
                continue
            for s in ('nosave', 'save', 'drain'):
                seg = segset.get(s)
                if seg is None:
                    continue
                if seg['count'] > 0:
                    if not seg['p50_ms'] <= seg['p99_ms'] <= seg['max_ms']:
                        bad(f"C31: {ph['name']}.{key}.{s} percentiles")
                elif not seg['p50_ms'] == seg['p99_ms'] == seg['max_ms'] == 0.0:
                    bad(f"C31: {ph['name']}.{key}.{s} zeros")
                if seg['over_threshold_count'] > seg['count']:
                    bad(f"C31: {ph['name']}.{key}.{s} over_threshold")
        if ph.get('segments') is not None and ph.get('loadgen') is not None:
            total = sum((ph['segments'][s]['count'] for s in ('nosave', 'save', 'drain')))
            if total > ph['loadgen']['requests']:
                bad('C31: segments exceed requests')
        if ph.get('aux_segments') is not None and ph.get('aux_loadgen') is not None:
            total = sum((ph['aux_segments'][s]['count'] for s in ('nosave', 'save')))
            if total > ph['aux_loadgen']['requests']:
                bad('C31: aux segments exceed requests')
    if type(rec.get('memory')) is dict:
        grid = rec['memory']['grid_ms']
        for w in rec['memory']['phases'].values():
            if w['skewed'] + w['missed'] > w['ticks']:
                bad('C32: skewed+missed > ticks')
            steps = (w['window']['end_ns'] - w['window']['start_ns']) / (grid * 1000000.0)
            if abs(w['ticks'] - steps) > 1:
                bad('C32: ticks vs window')
            if w['pd_decrease_ticks'] > w['ticks']:
                bad('C32: pd_decrease > ticks')
            if not w['span_p50_ms'] <= w['span_p99_ms'] <= w['span_max_ms']:
                bad('C32: span order')
            if w['pair_peak_bytes'] < w['rss_peak_bytes']:
                bad('C32: pair peak < rss peak')
        if ident['engine'] == 'valkey' and (grid not in sv['valkey_grids_ms'] or grid < sv['grid_ms_ferrokv']):
            bad('C32: valkey grid')
    for ph in rec['phases']:
        if PHASE_ATTR[ph['name']]['lcal']:
            pre, cd = (ph['cmdstats_pre'], ph['cmdstats_at_clone_done'])
            if ph['cmdstats_pre_ns'] > ph['bgsave']['send_ns']:
                bad('C33: cmdstats_pre_ns after send')
            for cmd, val in pre.items():
                if cmd not in cd:
                    bad(f'C33: {cmd} missing at clone_done')
                    continue
                if cd[cmd]['calls'] < val['calls'] or cd[cmd]['usec'] < val['usec']:
                    bad(f'C33: {cmd} counters decrease')
        if ph.get('loadgen') is not None and ph['loadgen']['reply_errors'] != 0:
            bad('C34: loadgen reply_errors')
        if ph.get('aux_loadgen') is not None and ph['aux_loadgen']['reply_errors'] != 0:
            bad('C34: aux reply_errors')
    config = prov['engine_config']
    if ident['engine'] == 'valkey':
        if set(config) != set(COMMON_CONFIG):
            bad('C35: valkey engine_config keyset')
    else:
        allowed = set(COMMON_CONFIG) | set(sv['shipped_str'])
        if _pred('expected_cfg', rec, None, None, b):
            allowed |= set(ctx.get('expected_config') or {})
        if set(config) != allowed:
            bad('C35: ferrokv engine_config keyset')
    for ph in rec['phases']:
        for key in ('wire_op', 'r4_op'):
            op = ph.get(key)
            if op is None:
                continue
            if op['send_ns'] < ph['bgsave']['reply_ns']:
                bad(f'C36: {key}.send_ns < bgsave.reply_ns')
            if op['reply_ns'] < op['send_ns']:
                bad(f'C36: {key}.reply_ns < send_ns')
    for ph in rec['phases']:
        if PHASE_ATTR[ph['name']]['g15']:
            lg = ph['loadgen']
            if ph['bgsave']['send_ns'] - lg['measure_start_ns'] < sv['steady_min_s'] * 1000000000.0:
                bad('C37: g15 steady state too short')
            if ident['engine'] in FERRO and lg['stop_ns'] <= ph['clone_done_seen_ns'] + sv['save_poll_ms'] * 1000000.0:
                bad('C37: g15 stop not after clone_done')
    return errs


def _copy(rec, ctx):
    import copy
    return copy.deepcopy(rec), copy.deepcopy(ctx)


def _c1(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['t']['load_verified'] = rec['t']['engine_ready'] - 1
    return rec, ctx


def _c2(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    ph = rec['phases'][0]
    ph['loadgen']['stop_ns'] = ph['drain_end_ns'] - 1
    return rec, ctx


def _c3(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    ph = rec['phases'][0]
    ph['save']['last1_ns'] = ph['save']['first1_ns'] - 1
    ph['save']['end_uncertainty_ns'] = ph['save']['first0_ns'] - ph['bgsave']['send_ns']
    return rec, ctx


def _c4(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['phases'][0]['clone_done_seen_ns'] = rec['phases'][0]['bgsave']['send_ns'] + 1
    return rec, ctx


def _c5(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['phases'][0]['first_write']['per_key'][0]['send_ns'] = rec['phases'][0]['bgsave']['reply_ns'] - 1
    return rec, ctx


def _c6(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    dropped = rec['phases'].pop(1)['name']
    memory = rec.get('memory')
    if type(memory) is dict and type(memory.get('phases')) is dict:
        memory['phases'].pop(dropped, None)
    return rec, ctx


def _c7(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    if 'memory' in rec:
        mp = rec['memory']['phases']
        src = next(iter(mp))
        loadgen = PHASE_ATTR[src]['loadgen']
        spare = next((name for name in ENUMS['PHASES']
                      if name not in mp
                      and PHASE_ATTR[name]['loadgen'] == loadgen), None)
        if spare is not None:
            mp[spare] = _copy(mp[src], ctx)[0]
    return rec, ctx


def _c8(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    ctx['taskset']['control'] = list(ctx['taskset']['engine'])
    rec['host']['affinity']['control']['requested'] = list(ctx['taskset']['control'])
    return rec, ctx


def _c9(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    ctx['host_class'] = 'laptop'
    rec['id']['host_class'] = 'laptop'
    return rec, ctx


def _c10(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['id']['position'] = (rec['id']['position'] + 1) % len(rec['id']['order'])
    return rec, ctx


def _c11(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['prov']['overrides'] = {'reps': 1}
    return rec, ctx


def _c12(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['prov']['dataset']['copy_sha256'] = '0' * 64
    return rec, ctx


def _c13(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['phases'][0]['dump']['inode'] = rec['phases'][0]['dump']['input_inode']
    return rec, ctx


def _c14(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    br = rec['void']['bracket']
    br['start_ns'] = rec['t']['control_ready'] - 1
    br['bracket_s'] = (br['end_ns'] - br['start_ns']) / 1e9
    return rec, ctx


def _c15(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['prov']['server_pid_info'] += 1
    return rec, ctx


def _c16(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    if 'bracket' in rec['void']:
        rec['void']['bracket']['irq_pct_of_core'] = 100 * rec['host']['ncpu'] + 1
    return rec, ctx


def _c17(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['id']['engine'] = 'ferrokv-thread'
    return rec, ctx


def _c18(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    ph = rec['phases'][0]
    ph['loadgen']['measure_start_ns'] = (
        ph['loadgen']['start_file_ns']
        + int(b['sv']['warmup_s'] * 1000000000.0) - 1)
    return rec, ctx


def _c19(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['prov']['dataset']['size_flag'] = 'off_band'
    return rec, ctx


def _c20(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    if len(rec['phases']) > 1:
        rec['phases'][1]['loadgen']['start_file_ns'] = rec['phases'][0]['loadgen']['stop_ns'] - 1
    return rec, ctx


def _c21(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['void']['bracket']['other_pct_of_core'] = 50.0
    return rec, ctx


def _c21b(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['prov']['engine_argv'].extend(['--snapshot-pump-max-us', '1000'])
    return rec, ctx


def _c22(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    br = rec['void']['bracket']
    br['U'] = [{'pid': 1, 'starttime': 1, 'ppid': None,
                'num_threads': 1, 'gap_s': 0.0}]
    br['inconclusive'] = False
    return rec, ctx


def _c23(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    end = rec['void']['rep_window']['end_ns']
    rec['void']['control']['gaps_in_rep_window'].append({'start_ns': end + 1, 'end_ns': end + 2, 'gap_ms': 1 / 1e6})
    rec['void']['control']['max_gap_ms'] = 1 / 1e6
    return rec, ctx


def _c24(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['phases'][0]['info_post']['fields']['snapshot_clones_open'] = 1
    return rec, ctx


def _c25(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['phases'][0]['save']['status_at_end'] = 'err'
    return rec, ctx


def _c26(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['phases'][0]['dump']['expected_dbsize'] = rec['prov']['dataset']['K'] + 1
    return rec, ctx


def _c27(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['host']['idle_other_pct_of_core'] = 2.5
    return rec, ctx


def _c28(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['prov']['rep_dir'] = rec['prov']['rep_dir'] + '/./x'
    argv = rec['prov']['engine_argv']
    for i in range(len(argv) - 1):
        if argv[i] == '--dir':
            argv[i + 1] = rec['prov']['rep_dir']
    return rec, ctx


def _c29(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['exit']['oom_kill_delta'] = 1
    return rec, ctx


def _c29a(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['exit']['signal'] = 9
    return rec, ctx


def _c30(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['prov']['mem_allocator'] = 'libc'
    rec['id']['engine'] = 'valkey'
    return rec, ctx


def _c31(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    ph = rec['phases'][0]
    ph['segments']['save']['p50_ms'] = ph['segments']['save']['max_ms'] + 1
    return rec, ctx


def _c32(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['memory']['phases'][next(iter(rec['memory']['phases']))]['ticks'] = 20
    return rec, ctx


def _c33(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    for ph in rec['phases']:
        if PHASE_ATTR[ph['name']]['lcal']:
            ph['cmdstats_pre_ns'] = ph['bgsave']['send_ns'] + 1
            break
    return rec, ctx


def _c34(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['phases'][0]['loadgen']['reply_errors'] = 1
    return rec, ctx


def _c35(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['prov']['engine_config']['maxmemory'] = '0'
    return rec, ctx


def _c36(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    for ph in rec['phases']:
        for key in ('wire_op', 'r4_op'):
            if key in ph:
                ph[key]['send_ns'] = ph['bgsave']['reply_ns'] - 1
                ph[key]['latency_ms'] = (ph[key]['reply_ns'] - ph[key]['send_ns']) / 1e6
    return rec, ctx


def _c37(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    ph = rec['phases'][0]
    ph['loadgen']['measure_start_ns'] = ph['bgsave']['send_ns'] - 4_500_000_000
    ph['loadgen']['start_file_ns'] = ph['loadgen']['measure_start_ns'] - 5_000_000_000
    return rec, ctx


def _c38(rec, ctx, b):
    rec, ctx = _copy(rec, ctx)
    rec['class'] = {'outcome': 'VALID', 'criterion': None, 'reasons': ['tampered'], 'missing_fields': [], 'voided_clauses': []}
    return rec, ctx


VIOLATE = {'C1': _c1, 'C2': _c2, 'C3': _c3, 'C4': _c4, 'C5': _c5, 'C6': _c6, 'C7': _c7, 'C8': _c8, 'C9': _c9, 'C10': _c10, 'C11': _c11, 'C12': _c12, 'C13': _c13, 'C14': _c14, 'C15': _c15, 'C16': _c16, 'C17': _c17, 'C18': _c18, 'C19': _c19, 'C20': _c20, 'C21': _c21, 'C21b': _c21b, 'C22': _c22, 'C23': _c23, 'C24': _c24, 'C25': _c25, 'C26': _c26, 'C27': _c27, 'C28': _c28, 'C29': _c29, 'C29a': _c29a, 'C30': _c30, 'C31': _c31, 'C32': _c32, 'C33': _c33, 'C34': _c34, 'C35': _c35, 'C36': _c36, 'C37': _c37, 'C38': _c38}
