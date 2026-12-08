"""Trains the base models from data/bundle.npz (runs once, inside `docker build`).

Writes models/rf_static.joblib, models/arf_pre.pkl and models/rehearsal.npz.
The base RF is smaller than the notebook's (BASE_RF_TREES trees on BASE_RF_ROWS rows, min_samples_leaf=2)
so that a pod fits in its memory limit; this is reported as a deployment setting.
"""
import argparse
import os
import pickle
import time

import joblib
import numpy as np
from river import forest
from sklearn.ensemble import RandomForestClassifier

from ids.detector import FEAT_KEYS

ap = argparse.ArgumentParser()
ap.add_argument('--bundle', default='data/bundle.npz')
ap.add_argument('--out', default='models')
ap.add_argument('--seed', type=int, default=42)
ap.add_argument('--rf-trees', type=int, default=int(os.environ.get('BASE_RF_TREES', 50)))
ap.add_argument('--rf-rows', type=int, default=int(os.environ.get('BASE_RF_ROWS', 100_000)))
ap.add_argument('--arf-rows', type=int, default=int(os.environ.get('ARF_PRETRAIN_ROWS', 100_000)))
ap.add_argument('--rehearsal-rows', type=int, default=20_000)
a = ap.parse_args()

os.makedirs(a.out, exist_ok=True)
b = np.load(a.bundle, allow_pickle=False)
Xtr, ytr = b['Xtr'].astype(np.float32), b['ytr'].astype(int)
rng = np.random.RandomState(a.seed)
print(f'source training rows available: {len(ytr)} (attack share {ytr.mean():.3f})')

t0 = time.time()
idx = rng.permutation(len(ytr))[:a.rf_rows]
rf = RandomForestClassifier(n_estimators=a.rf_trees, min_samples_leaf=2, random_state=a.seed,
                            n_jobs=-1).fit(Xtr[idx], ytr[idx])
rf.set_params(n_jobs=1)                          # one core per pod at prediction time
joblib.dump(rf, os.path.join(a.out, 'rf_static.joblib'), compress=3)
print(f'static RF: {a.rf_trees} trees on {len(idx)} rows in {time.time() - t0:.0f}s')

t0 = time.time()
arf = forest.ARFClassifier(n_models=10, seed=a.seed)
for c, i in enumerate(rng.permutation(len(ytr))[:a.arf_rows], 1):
    arf.learn_one(dict(zip(FEAT_KEYS, Xtr[i].tolist())), int(ytr[i]))
    if c % 25_000 == 0:
        print(f'  ARF pre-training {c}')
with open(os.path.join(a.out, 'arf_pre.pkl'), 'wb') as f:
    pickle.dump(arf, f)
print(f'ARF: pre-trained on {min(a.arf_rows, len(ytr))} rows in {time.time() - t0:.0f}s')

rh = rng.choice(len(ytr), size=min(a.rehearsal_rows, len(ytr)), replace=False)
np.savez_compressed(os.path.join(a.out, 'rehearsal.npz'), X=Xtr[rh], y=ytr[rh])
for f in sorted(os.listdir(a.out)):
    print(f'  {f}: {os.path.getsize(os.path.join(a.out, f)) / 1e6:.1f} MB')
