# ===== Export the real data for the Kubernetes test (k8s_ids_eval) =====
# 1. In adaptive_ids_pipeline_camera_ready.ipynb run sections 1-6 only (setup, loaders, CIC, UNSW, KS check,
#    "Scaling and stream construction"). No model training is needed, so this takes a few minutes.
# 2. Paste this cell after section 6 and run it.
# 3. Download k8s_bundle.npz from RESULTS_DIR and save it as k8s_ids_eval/data/real_bundle.npz on the Mac.
#
# It builds the same tenant-specific drift stream as section 17 ('tenant_D'): the CIC warm-up for all tenants,
# then all UNSW flows of tenant D mixed with unseen CIC test flows for tenants A-C.
import os
import numpy as np

r = np.random.RandomState(SEED + 100)
cic_pool = r.permutation(np.setdiff1d(np.arange(len(Xte)), warm_idx))   # CIC test flows not used in the warm-up
iD = np.where(tenant_unsw == 3)[0]                                      # UNSW flows of tenant D only
nc = int(min(len(Xun) - len(iD), len(cic_pool)))
Lp = len(iD) + nc
is_u = np.zeros(Lp, bool)
is_u[r.choice(Lp, len(iD), replace=False)] = True
c_idx = np.sort(cic_pool[:nc])
Xp = np.empty((Lp, Xun.shape[1]), np.float32); yp = np.empty(Lp, int); tp = np.empty(Lp, int)
Xp[is_u], yp[is_u], tp[is_u] = Xun[iD], y_unsw[iD], 3
Xp[~is_u], yp[~is_u], tp[~is_u] = Xte[c_idx], y_te[c_idx], r.randint(0, 3, size=nc)

X_k8s = np.vstack([Xte[warm_idx], Xp]).astype(np.float32)
y_k8s = np.concatenate([y_te[warm_idx], yp]).astype(np.int8)
t_k8s = np.concatenate([r.randint(0, N_TENANTS, size=warm_n), tp]).astype(np.int8)
s_k8s = np.concatenate([np.zeros(warm_n, int), is_u.astype(int)]).astype(np.int8)
tr = np.sort(r.choice(len(Xtr), size=min(len(Xtr), 200_000), replace=False))   # source training sample

path = os.path.join(RESULTS_DIR, 'k8s_bundle.npz')
np.savez_compressed(path, Xtr=Xtr[tr].astype(np.float32), ytr=y_tr[tr].astype(np.int8),
                    X=X_k8s, y=y_k8s, tenant=t_k8s, src=s_k8s, warm_n=warm_n,
                    source=np.array(f'CSE-CIC-IDS2018 -> UNSW-NB15, tenant-specific drift (tenant D), seed {SEED}'))
print(f'wrote {path} ({os.path.getsize(path) / 1e6:.1f} MB): stream {len(y_k8s)} flows, warm-up {warm_n}, '
      f'tenant D UNSW flows {len(iD)}, tenants A-C CIC flows {nc}, source training rows {len(tr)}')
