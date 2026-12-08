"""FW-RF tenant detector: the per-tenant part of the framework in Section IV of the paper.

One instance serves ONE tenant (one Kubernetes pod per tenant). It holds
  * its own copy of the pre-trained online random forest (ARF),
  * the tenant model M_k: the static source RF until the first alarm, then a forest refitted on alarm,
  * the per-tenant fusion weights, ADWIN detector and buffer of recent labelled flows.
The same class is used by the server (in the pod) and by the offline reference run (agreement check),
so any difference between the two comes from the deployment, not from the code.
"""
import copy
import pickle
import time
from collections import deque

import numpy as np
from river import drift
from sklearn.ensemble import RandomForestClassifier

FEAT_KEYS = [f'f{i}' for i in range(12)]

DEFAULTS = dict(
    THR=0.5, EMA_A=0.01, FUSION_BETA=10.0, ADWIN_DELTA=0.002,
    BUFFER=5000, REHEARSAL_N=1000, MIN_FT=300, RF_VARIANT_TREES=50, SEED=42,
)


class TenantDetector:
    def __init__(self, base, cfg=None, tenant='tenant-a'):
        self.cfg = dict(DEFAULTS, **(cfg or {}))
        self.tenant = tenant
        # own copy of the pre-trained forest: rebuilt from its pickled bytes, so only one live copy is in memory
        self.arf = pickle.loads(base['arf_bytes']) if 'arf_bytes' in base else copy.deepcopy(base['arf'])
        self.rf_static = base['rf']
        self.model = None                               # refitted tenant RF (None = use the static RF)
        self.reh_X, self.reh_y = base['reh_X'], base['reh_y']
        self.rng = np.random.RandomState(self.cfg['SEED'])
        self.adwin = drift.ADWIN(delta=self.cfg['ADWIN_DELTA'])
        self.ema_t = 0.2                                # recent error of tenant model / forest
        self.ema_f = 0.2
        self.buf_X = deque(maxlen=self.cfg['BUFFER'])
        self.buf_y = deque(maxlen=self.cfg['BUFFER'])
        self.pending = {}                               # flow id -> (x, p_tenant, p_forest, p_fused)
        self.alarms, self.refits = [], []               # alarm / refit events (flow id, time, ...)
        self.n_pred = self.n_label = 0

    # ---------------------------------------------------------------- predict
    def predict(self, ids, X):
        X = np.asarray(X, dtype=np.float32)
        tm = self.model if self.model is not None else self.rf_static
        p_t = tm.predict_proba(X)[:, 1] if len(tm.classes_) == 2 else np.full(len(X), float(tm.classes_[0]))
        wt = np.exp(-self.cfg['FUSION_BETA'] * self.ema_t)
        wf = np.exp(-self.cfg['FUSION_BETA'] * self.ema_f)
        out = np.empty(len(X))
        for j, (fid, x) in enumerate(zip(ids, X)):
            d = dict(zip(FEAT_KEYS, x.tolist()))
            p_f = self.arf.predict_proba_one(d).get(1, 0.0)
            out[j] = (wt * p_t[j] + wf * p_f) / (wt + wf)
            self.pending[int(fid)] = (d, x, float(p_t[j]), float(p_f), float(out[j]))
        self.n_pred += len(X)
        return out

    # ---------------------------------------------------------------- labels
    def learn(self, ids, y):
        thr, a = self.cfg['THR'], self.cfg['EMA_A']
        degrade_at = None
        for fid, yy in zip(ids, y):
            item = self.pending.pop(int(fid), None)
            if item is None:
                continue                                 # unknown or already labelled flow
            d, x, p_t, p_f, p_fu = item
            yy = int(yy)
            self.ema_t = (1 - a) * self.ema_t + a * float((p_t >= thr) != yy)
            self.ema_f = (1 - a) * self.ema_f + a * float((p_f >= thr) != yy)
            self.arf.learn_one(d, yy)
            self.buf_X.append(x); self.buf_y.append(yy)
            before = self.adwin.estimation
            self.adwin.update(float((p_fu >= thr) != yy))
            if self.adwin.drift_detected:
                degrade = self.adwin.estimation > before
                self.alarms.append({'flow': int(fid), 'degrade': bool(degrade), 't': time.time()})
                if degrade:
                    degrade_at = int(fid)
            self.n_label += 1
        refit = None
        if degrade_at is not None and len(self.buf_y) >= self.cfg['MIN_FT']:
            refit = self._refit(degrade_at)
        return {'alarm': degrade_at is not None, 'refit': refit}

    def _refit(self, fid):
        Xb, yb = np.array(self.buf_X), np.array(self.buf_y)
        n = min(self.cfg['REHEARSAL_N'], len(self.reh_y))
        rh = self.rng.choice(len(self.reh_y), size=n, replace=False)
        Xf = np.vstack([Xb, self.reh_X[rh]]); yf = np.concatenate([yb, self.reh_y[rh]])
        if len(np.unique(yf)) < 2:
            return None
        t0 = time.time()
        self.model = RandomForestClassifier(n_estimators=self.cfg['RF_VARIANT_TREES'], class_weight='balanced',
                                            random_state=self.cfg['SEED'], n_jobs=1).fit(Xf, yf)
        ev = {'flow': fid, 'seconds': time.time() - t0, 'rows': int(len(yf)), 't': time.time()}
        self.refits.append(ev)
        return ev

    def state(self):
        return {'tenant': self.tenant, 'n_pred': self.n_pred, 'n_label': self.n_label,
                'pending': len(self.pending), 'alarms': self.alarms, 'refits': self.refits,
                'ema_tenant_model': self.ema_t, 'ema_forest': self.ema_f}
