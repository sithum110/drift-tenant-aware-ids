"""Runs the deployment experiments against the four tenant services and writes results/ + results/summary.md.

A  drift     : tenant-specific drift stream (only tenant D shifts). Per-tenant F1/FPR, ADWIN alarms, refits,
               request latency, and agreement with an offline run of the same detector code.
B1 ramp      : all four tenants send at the same rate, rate doubled step by step. Latency percentiles,
               achieved throughput, CPU and memory per pod, saturation point.
B2 noisy     : tenants B-D at a fixed rate; tenant A first at the same rate, then 10x. Does A's load change the
               latency of B-D? (tenant isolation through per-pod CPU/memory limits)
"""
import argparse
import asyncio
import json
import os
import time

import httpx
import joblib
import numpy as np
import pandas as pd

from ids.detector import TenantDetector

TENANTS = ['tenant-a', 'tenant-b', 'tenant-c', 'tenant-d']
K8S_TARGETS = [f'http://ids.{t}.svc.cluster.local:8000' for t in TENANTS]
PROFILES = {
    'quick': dict(ramp_rates=[25, 50, 100, 200], ramp_s=10, ramp_batch=25,
                  noisy_rate=25, noisy_s=15, drift_batch=100),
    'full': dict(ramp_rates=[50, 100, 200, 400, 800], ramp_s=30, ramp_batch=25,
                 noisy_rate=100, noisy_s=60, drift_batch=100),
}


def log(*a):
    print(time.strftime('%H:%M:%S'), *a, flush=True)


def rates(y, p, thr=0.5):
    pred = p >= thr
    tp = int(((y == 1) & pred).sum()); fp = int(((y == 0) & pred).sum())
    fn = int(((y == 1) & ~pred).sum()); tn = int(((y == 0) & ~pred).sum())
    return {'n': int(len(y)), 'attack_share': float(y.mean()) if len(y) else np.nan,
            'F1': 2 * tp / max(2 * tp + fp + fn, 1), 'Recall': tp / max(tp + fn, 1), 'FPR': fp / max(fp + tn, 1)}


def pct(v, q):
    return float(np.percentile(v, q)) if len(v) else np.nan


# ------------------------------------------------------------------ resource sampler
class Sampler:
    def __init__(self, client, targets, period=1.0):
        self.client, self.targets, self.period = client, targets, period
        self.rows, self.phase, self._stop = [], 'idle', False

    async def run(self):
        while not self._stop:
            t0 = time.time()
            for t, url in zip(TENANTS, self.targets):
                try:
                    m = (await self.client.get(url + '/metrics', timeout=5)).json()
                    self.rows.append({'phase': self.phase, 'tenant': t, 'wall': m['wall'],
                                      'cpu_usage_usec': m['cpu_usage_usec'], 'memory_bytes': m['memory_bytes'],
                                      'peak_rss_bytes': m['peak_rss_bytes']})
                except Exception:
                    pass
            await asyncio.sleep(max(0.0, self.period - (time.time() - t0)))

    def stop(self):
        self._stop = True

    def usage(self, phase):
        d = pd.DataFrame(self.rows)
        out = {}
        if d.empty:
            return out
        for t in TENANTS:
            g = d[(d.phase == phase) & (d.tenant == t)].sort_values('wall')
            if len(g) < 2:
                continue
            mc = np.diff(g.cpu_usage_usec.values) / np.maximum(np.diff(g.wall.values), 1e-6) / 1000   # millicores
            out[t] = {'cpu_mean_mcores': float(mc.mean()), 'cpu_max_mcores': float(mc.max()),
                      'mem_max_mb': float(g.memory_bytes.max() / 1e6)}
        return out


async def reset_all(client, targets):
    for url in targets:
        r = await client.post(url + '/reset', timeout=60)
        r.raise_for_status()


# ------------------------------------------------------------------ A: drift + adaptation
async def exp_drift(client, targets, B, prof, sampler):
    X, y, ten, src, warm = B['X'], B['y'], B['tenant'], B['src'], int(B['warm_n'])
    bs = prof['drift_batch']
    await reset_all(client, targets)
    sampler.phase = 'drift'
    p_pod = np.full(len(y), np.nan)
    lat = []

    async def tenant_loop(k):
        idx = np.where(ten == k)[0]
        for s in range(0, len(idx), bs):
            sel = idx[s:s + bs]
            t0 = time.perf_counter()
            r = (await client.post(targets[k] + '/predict', json={'ids': sel.tolist(), 'X': X[sel].tolist()},
                                   timeout=120)).json()
            t1 = time.perf_counter()
            p_pod[sel] = r['p']
            l = (await client.post(targets[k] + '/label', json={'ids': sel.tolist(), 'y': y[sel].tolist()},
                                   timeout=120)).json()
            t2 = time.perf_counter()
            lat.append({'tenant': TENANTS[k], 'flows': len(sel), 'predict_ms': (t1 - t0) * 1e3,
                        'predict_server_ms': r['server_ms'], 'label_ms': (t2 - t1) * 1e3,
                        'label_server_ms': l['server_ms'], 'refit': l['refit'] is not None})

    t0 = time.time()
    await asyncio.gather(*[tenant_loop(k) for k in range(4)])
    wall = time.time() - t0
    states = [(await client.get(u + '/metrics', timeout=30)).json() for u in targets]
    log(f'A drift: {len(y)} flows replayed in {wall:.0f}s')
    return p_pod, pd.DataFrame(lat), states, wall


def offline_reference(B, models_dir, bs):
    base = {'rf': joblib.load(os.path.join(models_dir, 'rf_static.joblib'))}
    with open(os.path.join(models_dir, 'arf_pre.pkl'), 'rb') as f:
        base['arf_bytes'] = f.read()
    reh = np.load(os.path.join(models_dir, 'rehearsal.npz'))
    base['reh_X'], base['reh_y'] = reh['X'], reh['y']
    X, y, ten = B['X'], B['y'], B['tenant']
    p = np.full(len(y), np.nan); states = []
    for k in range(4):
        d = TenantDetector(base, tenant=TENANTS[k])
        idx = np.where(ten == k)[0]
        for s in range(0, len(idx), bs):
            sel = idx[s:s + bs]
            p[sel] = d.predict(sel, X[sel])
            d.learn(sel, y[sel])
        states.append(d.state())
    return p, states


def summarize_drift(B, p_pod, p_ref, lat, states, ref_states, wall):
    y, ten, src, warm = B['y'], B['tenant'], B['src'], int(B['warm_n'])
    post = np.arange(len(y)) >= warm
    rows = []
    for k, t in enumerate(TENANTS):
        m = post & (ten == k)
        st = states[k]
        deg = [a['flow'] for a in st['alarms'] if a['degrade'] and a['flow'] >= warm]
        deg_ref = [a['flow'] for a in ref_states[k]['alarms'] if a['degrade'] and a['flow'] >= warm]
        row = {'tenant': t, 'shifted_share': float(src[m].mean()), **rates(y[m], p_pod[m]),
               'alarms_after_warmup': len(deg), 'first_alarm_flows_after_warmup': (min(deg) - warm) if deg else None,
               'refits': len(st['refits']), 'refit_s_total': float(sum(r['seconds'] for r in st['refits'])),
               'alarms_offline': len(deg_ref)}
        rows.append(row)
    tab = pd.DataFrame(rows).set_index('tenant')
    ok = ~np.isnan(p_pod) & ~np.isnan(p_ref)
    agree = {'decision_agreement': float(((p_pod[ok] >= .5) == (p_ref[ok] >= .5)).mean()),
             'max_abs_prob_diff': float(np.abs(p_pod[ok] - p_ref[ok]).max()),
             'flows_compared': int(ok.sum())}
    latd = {'predict_ms_p50': pct(lat.predict_ms, 50), 'predict_ms_p95': pct(lat.predict_ms, 95),
            'predict_ms_p99': pct(lat.predict_ms, 99), 'server_ms_per_flow_p50': pct(lat.predict_server_ms / lat.flows, 50),
            'label_ms_p50': pct(lat.label_ms, 50), 'label_ms_max_with_refit': float(lat[lat.refit].label_ms.max()) if lat.refit.any() else None,
            'batch_flows': int(lat.flows.max()), 'replay_wall_s': wall, 'flows_per_s_total': len(y) / wall}
    return tab, agree, latd


# ------------------------------------------------------------------ B: load
async def tenant_load(client, url, k, B, rate, dur, bs, out, ctr, max_inflight=64, timeout=10.0):
    X, y, ten = B['X'], B['y'], B['tenant']
    pool = np.where(ten == k)[0]
    period = bs / rate
    inflight, tasks = [0], []
    t_start = time.perf_counter()

    async def one(sel, ids):
        inflight[0] += 1
        try:
            t0 = time.perf_counter()
            r = await client.post(url + '/predict', json={'ids': ids, 'X': X[sel].tolist()}, timeout=timeout)
            r.raise_for_status()
            t1 = time.perf_counter()
            await client.post(url + '/label', json={'ids': ids, 'y': y[sel].tolist()}, timeout=timeout)
            out.append({'tenant': TENANTS[k], 'ok': True, 'flows': len(ids), 'latency_ms': (t1 - t0) * 1e3,
                        'server_ms': r.json()['server_ms'], 't': t0 - t_start})
        except Exception as e:
            out.append({'tenant': TENANTS[k], 'ok': False, 'flows': len(ids), 'error': type(e).__name__,
                        't': time.perf_counter() - t_start})
        finally:
            inflight[0] -= 1

    n = 0
    while True:
        due = t_start + n * period
        if due - t_start >= dur:
            break
        await asyncio.sleep(max(0.0, due - time.perf_counter()))
        pos = (ctr[k] + np.arange(bs)) % len(pool)
        sel = pool[pos]
        ids = (k * 10**9 + ctr[k] + np.arange(bs)).tolist()       # unique ids per tenant
        ctr[k] += bs
        if inflight[0] >= max_inflight:
            out.append({'tenant': TENANTS[k], 'ok': False, 'flows': bs, 'error': 'dropped_overload',
                        't': time.perf_counter() - t_start})
        else:
            tasks.append(asyncio.create_task(one(sel, ids)))
        n += 1
    if tasks:
        await asyncio.gather(*tasks)
    return time.perf_counter() - t_start


def load_stats(recs, tenants, offered, dur):
    d = pd.DataFrame(recs)
    d = d[d.tenant.isin(tenants)]
    ok = d[d.ok] if 'ok' in d else d.iloc[0:0]
    lat = ok.latency_ms.values if len(ok) else np.array([])
    return {'offered_flows_s': offered, 'achieved_flows_s': float(ok.flows.sum() / dur) if len(ok) else 0.0,
            'p50_ms': pct(lat, 50), 'p95_ms': pct(lat, 95), 'p99_ms': pct(lat, 99),
            'server_ms_p50': pct(ok.server_ms.values, 50) if len(ok) else np.nan,
            'failed_or_dropped_batches': int((~d.ok).sum()) if len(d) else 0}


async def exp_ramp(client, targets, B, prof, sampler):
    rows, all_recs = [], []
    for r in prof['ramp_rates']:
        await reset_all(client, targets)
        ph = f'ramp_{r}'
        sampler.phase = ph
        recs, ctr = [], {k: 0 for k in range(4)}
        await asyncio.gather(*[tenant_load(client, targets[k], k, B, r, prof['ramp_s'], prof['ramp_batch'], recs, ctr)
                               for k in range(4)])
        sampler.phase = 'idle'
        await asyncio.sleep(1.5)
        st = load_stats(recs, TENANTS, 4 * r, prof['ramp_s'])
        use = sampler.usage(ph)
        st.update({'rate_per_tenant': r, 'batch_flows': prof['ramp_batch'],
                   'cpu_mean_mcores_per_pod': float(np.mean([u['cpu_mean_mcores'] for u in use.values()])) if use else np.nan,
                   'cpu_max_mcores_any_pod': float(max(u['cpu_max_mcores'] for u in use.values())) if use else np.nan,
                   'mem_max_mb_any_pod': float(max(u['mem_max_mb'] for u in use.values())) if use else np.nan})
        rows.append(st)
        for x in recs:
            x['rate_per_tenant'] = r
        all_recs += recs
        log(f"B1 ramp {r}/s per tenant: achieved {st['achieved_flows_s']:.0f}/{4 * r} flows/s, p99 {st['p99_ms']:.0f} ms, "
            f"failed {st['failed_or_dropped_batches']}")
    return pd.DataFrame(rows).set_index('rate_per_tenant'), pd.DataFrame(all_recs)


async def exp_noisy(client, targets, B, prof, sampler):
    r0, dur, bs = prof['noisy_rate'], prof['noisy_s'], prof['ramp_batch']
    await reset_all(client, targets)
    rows, all_recs = [], []
    ctr = {k: 0 for k in range(4)}
    for ph, ra in [('baseline', r0), ('A x10', 10 * r0)]:
        sampler.phase = 'noisy_' + ph
        recs = []
        await asyncio.gather(*[tenant_load(client, targets[k], k, B, ra if k == 0 else r0, dur, bs, recs, ctr)
                               for k in range(4)])
        sampler.phase = 'idle'
        await asyncio.sleep(1.5)
        use = sampler.usage('noisy_' + ph)
        bcd = load_stats(recs, TENANTS[1:], 3 * r0, dur)
        a = load_stats(recs, TENANTS[:1], ra, dur)
        rows.append({'phase': ph, 'A_offered_flows_s': ra, 'A_achieved_flows_s': a['achieved_flows_s'],
                     'A_p99_ms': a['p99_ms'], 'A_cpu_mean_mcores': use.get('tenant-a', {}).get('cpu_mean_mcores', np.nan),
                     'BCD_p50_ms': bcd['p50_ms'], 'BCD_p95_ms': bcd['p95_ms'], 'BCD_p99_ms': bcd['p99_ms'],
                     'BCD_achieved_flows_s': bcd['achieved_flows_s'], 'BCD_failed_batches': bcd['failed_or_dropped_batches'],
                     'BCD_cpu_mean_mcores': float(np.mean([use[t]['cpu_mean_mcores'] for t in TENANTS[1:] if t in use]))
                     if use else np.nan})
        for x in recs:
            x['phase'] = ph
        all_recs += recs
        log(f"B2 noisy '{ph}': B-D p99 {rows[-1]['BCD_p99_ms']:.0f} ms, A achieved {a['achieved_flows_s']:.0f}/{ra} flows/s")
    return pd.DataFrame(rows).set_index('phase'), pd.DataFrame(all_recs)


# ------------------------------------------------------------------ report
def fmt(df, nd=3):
    d = df.copy()
    for c in d.columns:                       # whole-number columns as integers, missing values blank
        v = pd.to_numeric(d[c], errors='coerce')
        if v.notna().any() and (v.dropna() % 1 == 0).all():
            d[c] = [('' if pd.isna(x) else str(int(x))) for x in v]
    return d.to_markdown(floatfmt=f'.{nd}f')


def write_summary(out, B, meta, res):
    L = [f"# Kubernetes evaluation of FW-RF ({meta['profile']} profile)", '',
         f"Data: **{meta['data']}**  ", f"Run: {meta['started']} | targets: {meta['targets_kind']}", '']
    if 'drift' in res:
        tab, agree, latd = res['drift']
        L += ['## A. Tenant-specific drift and adaptation (only tenant D shifts)', '',
              'Metrics on the flows after the warm-up. `first_alarm` = flows after the warm-up until the first ADWIN '
              'degradation alarm of that tenant pod.', '', fmt(tab), '',
              f"Agreement with an offline run of the same detector code: decisions {agree['decision_agreement']:.4%}, "
              f"max |Δp| {agree['max_abs_prob_diff']:.2e} over {agree['flows_compared']} flows.", '',
              f"Replay: {latd['replay_wall_s']:.0f} s, {latd['flows_per_s_total']:.0f} flows/s in total, batches of "
              f"{latd['batch_flows']} flows. Predict request latency p50/p95/p99 = {latd['predict_ms_p50']:.1f} / "
              f"{latd['predict_ms_p95']:.1f} / {latd['predict_ms_p99']:.1f} ms; server time per flow (p50) "
              f"{latd['server_ms_per_flow_p50']:.2f} ms; label request p50 {latd['label_ms_p50']:.1f} ms, "
              f"slowest label request (contains a refit) {latd['label_ms_max_with_refit'] or 0:.0f} ms.", '']
    if 'ramp' in res:
        L += ['## B1. Throughput ramp (all four tenants at the same rate)', '',
              'Latency = one predict request of `batch_flows` flows, measured by the load generator inside the cluster. '
              'Learning is on (labels sent right after each prediction).', '', fmt(res['ramp'], 1), '']
        rt = res['ramp']
        okr = rt[(rt.achieved_flows_s >= 0.95 * rt.offered_flows_s) & (rt.failed_or_dropped_batches == 0) & (rt.p99_ms < 1000)]
        L += [f"Highest rate sustained (≥95% achieved, no failures, p99 < 1 s): "
              f"{int(okr.index.max()) if len(okr) else 'none'} flows/s per tenant "
              f"({int(okr.offered_flows_s.max()) if len(okr) else 0} flows/s in total).", '']
    if 'noisy' in res:
        L += ['## B2. Noisy neighbour (tenant isolation)', '',
              'Tenants B-D send at a fixed rate in both phases; tenant A sends at the same rate, then 10x.', '',
              fmt(res['noisy'], 1), '']
    L += ['## Settings', '', '```', json.dumps(meta, indent=1, default=str), '```']
    with open(os.path.join(out, 'summary.md'), 'w') as f:
        f.write('\n'.join(L))
    log('wrote', os.path.join(out, 'summary.md'))


# ------------------------------------------------------------------ main
async def main(a):
    prof = PROFILES[a.profile]
    targets = a.targets.split(',') if a.targets else K8S_TARGETS
    os.makedirs(a.out, exist_ok=True)
    B = dict(np.load(a.bundle, allow_pickle=False))
    meta = {'profile': a.profile, 'data': str(B.get('source', 'unknown')), 'started': time.strftime('%Y-%m-%d %H:%M:%S'),
            'targets_kind': 'kubernetes services' if not a.targets else 'custom', 'targets': targets,
            'stream_flows': int(len(B['y'])), 'warm_n': int(B['warm_n']), **prof,
            'experiments': a.experiments, 'pod_limits': os.environ.get('POD_LIMITS', 'see k8s/tenants.yaml')}
    res = {}
    lim = httpx.Limits(max_connections=400, max_keepalive_connections=100)
    async with httpx.AsyncClient(limits=lim) as client:
        for url in targets:
            for _ in range(120):
                try:
                    if (await client.get(url + '/healthz', timeout=3)).status_code == 200:
                        break
                except Exception:
                    await asyncio.sleep(2)
            else:
                raise SystemExit(f'service not reachable: {url}')
        log('all four tenant services are up')
        sampler = Sampler(client, targets)
        st = asyncio.create_task(sampler.run())
        if 'drift' in a.experiments:
            p_pod, lat, states, wall = await exp_drift(client, targets, B, prof, sampler)
            log('A: offline reference run of the same code ...')
            p_ref, ref_states = offline_reference(B, a.models, prof['drift_batch'])
            tab, agree, latd = summarize_drift(B, p_pod, p_ref, lat, states, ref_states, wall)
            res['drift'] = (tab, agree, latd)
            tab.to_csv(os.path.join(a.out, 'A_drift_per_tenant.csv'))
            lat.to_csv(os.path.join(a.out, 'A_drift_requests.csv'), index=False)
            pd.DataFrame({'flow': np.arange(len(B['y'])), 'tenant': B['tenant'], 'y': B['y'], 'shifted': B['src'],
                          'p_pod': p_pod, 'p_offline': p_ref}).to_csv(os.path.join(a.out, 'A_drift_flows.csv.gz'), index=False)
            with open(os.path.join(a.out, 'A_drift_state.json'), 'w') as f:
                json.dump({'pods': states, 'offline': ref_states, 'agreement': agree, 'latency': latd}, f, indent=1, default=str)
            log(tab.to_string())
        if 'ramp' in a.experiments:
            res['ramp'], recs = await exp_ramp(client, targets, B, prof, sampler)
            res['ramp'].to_csv(os.path.join(a.out, 'B1_ramp.csv')); recs.to_csv(os.path.join(a.out, 'B1_ramp_requests.csv.gz'), index=False)
        if 'noisy' in a.experiments:
            res['noisy'], recs = await exp_noisy(client, targets, B, prof, sampler)
            res['noisy'].to_csv(os.path.join(a.out, 'B2_noisy.csv')); recs.to_csv(os.path.join(a.out, 'B2_noisy_requests.csv.gz'), index=False)
        sampler.stop(); await st
        pd.DataFrame(sampler.rows).to_csv(os.path.join(a.out, 'resource_samples.csv'), index=False)
    write_summary(a.out, B, meta, res)
    open(os.path.join(a.out, 'DONE'), 'w').write(time.strftime('%Y-%m-%d %H:%M:%S'))


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--bundle', default='/app/data/bundle.npz')
    ap.add_argument('--models', default='/app/models')
    ap.add_argument('--out', default='/results')
    ap.add_argument('--targets', default='', help='comma-separated base URLs (default: the four Kubernetes services)')
    ap.add_argument('--profile', choices=list(PROFILES), default='quick')
    ap.add_argument('--experiments', default='drift,ramp,noisy')
    asyncio.run(main(ap.parse_args()))
