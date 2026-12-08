"""Synthetic stand-in for the real bundle, so the whole Kubernetes test can run before exporting real data.

Same layout as the bundle exported from Colab: a source training set and a tenant-specific drift stream
(source warm-up for all tenants, then only tenant D switches to a shifted target distribution).
The numbers it produces only show that the pipeline works; they are not results for the paper.
"""
import argparse
import numpy as np

ap = argparse.ArgumentParser()
ap.add_argument('--out', default='data/bundle.npz')
ap.add_argument('--train', type=int, default=60_000)
ap.add_argument('--warm', type=int, default=3_000)
ap.add_argument('--post', type=int, default=24_000)
ap.add_argument('--seed', type=int, default=42)
a = ap.parse_args()
r = np.random.RandomState(a.seed)
F = 12


def source(n, attack_share):
    y = (r.rand(n) < attack_share).astype(int)
    X = r.normal(0, 1, (n, F))
    X[y == 1, :6] += 1.6                       # source attacks: high on features 0-5
    return X.astype(np.float32), y


def target(n, attack_share):
    y = (r.rand(n) < attack_share).astype(int)
    X = r.normal(0, 1, (n, F)) + 0.3
    X[y == 1, 6:] += 2.0                       # target attacks look benign on 0-5, differ on 6-11
    X[y == 1, :6] -= 0.3
    return X.astype(np.float32), y


Xtr, ytr = source(a.train, 0.19)
Xw, yw = source(a.warm, 0.19)
tw = r.randint(0, 4, a.warm)
nD = a.post // 4
XD, yD = target(nD, 0.30)                      # tenant D: shifted traffic, benign heavy
XA, yA = source(a.post - nD, 0.78)             # tenants A-C: unchanged source traffic
tA = r.randint(0, 3, a.post - nD)
Xp = np.vstack([XD, XA]); yp = np.concatenate([yD, yA])
tp = np.concatenate([np.full(nD, 3), tA]); sp = np.concatenate([np.ones(nD, int), np.zeros(a.post - nD, int)])
o = r.permutation(a.post)
np.savez_compressed(a.out, Xtr=Xtr, ytr=ytr,
                    X=np.vstack([Xw, Xp[o]]), y=np.concatenate([yw, yp[o]]),
                    tenant=np.concatenate([tw, tp[o]]), src=np.concatenate([np.zeros(a.warm, int), sp[o]]),
                    warm_n=a.warm, source=np.array('SYNTHETIC (pipeline test only, not paper results)'))
print(f'wrote {a.out}: train {len(ytr)}, stream {a.warm + a.post} (warm-up {a.warm}, tenant D shifted flows {nD})')
