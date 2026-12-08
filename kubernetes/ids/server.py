"""HTTP service for one tenant (one pod).

POST /predict {"ids": [...], "X": [[12 floats], ...]}   -> {"p": [...], "server_ms": ...}
POST /label   {"ids": [...], "y": [0/1, ...]}           -> {"alarm": bool, "refit": {...}|null, "server_ms": ...}
POST /reset                                             -> fresh detector (used between experiments)
GET  /metrics                                           -> detector state + CPU and memory of this container
GET  /healthz
"""
import ctypes
import gc
import os
import resource
import threading
import time

import joblib
import numpy as np
from fastapi import FastAPI
from pydantic import BaseModel

from ids.detector import TenantDetector

MODEL_DIR = os.environ.get('MODEL_DIR', '/app/models')
TENANT = os.environ.get('TENANT', 'tenant-a')

BASE = {'rf': joblib.load(os.path.join(MODEL_DIR, 'rf_static.joblib'))}
with open(os.path.join(MODEL_DIR, 'arf_pre.pkl'), 'rb') as f:
    BASE['arf_bytes'] = f.read()                 # unpickled per detector (one live copy, fresh on /reset)
_reh = np.load(os.path.join(MODEL_DIR, 'rehearsal.npz'))
BASE['reh_X'], BASE['reh_y'] = _reh['X'], _reh['y']



def release_memory():
    # unpickling the forest creates many short-lived objects; return their memory to the OS
    # (effective with PYTHONMALLOC=malloc, which the image sets)
    gc.collect()
    try:
        ctypes.CDLL('libc.so.6').malloc_trim(0)
    except OSError:
        pass


app = FastAPI()
lock = threading.Lock()
det = TenantDetector(BASE, tenant=TENANT)
release_memory()
started = time.time()


class PredictReq(BaseModel):
    ids: list[int]
    X: list[list[float]]


class LabelReq(BaseModel):
    ids: list[int]
    y: list[int]


def _read(path):
    try:
        with open(path) as f:
            return f.read().strip()
    except OSError:
        return None


def container_usage():
    # cgroup v2 (Kubernetes / Docker); falls back to this process when not in a container
    cpu = _read('/sys/fs/cgroup/cpu.stat')
    mem = _read('/sys/fs/cgroup/memory.current') or _read('/sys/fs/cgroup/memory/memory.usage_in_bytes')   # v2 / v1
    cpu_v1 = _read('/sys/fs/cgroup/cpuacct/cpuacct.usage')                                                  # ns
    out = {}
    if cpu:
        stats = dict(line.split() for line in cpu.splitlines())
        out['cpu_usage_usec'] = int(stats.get('usage_usec', 0))
    elif cpu_v1 and cpu_v1.isdigit():
        out['cpu_usage_usec'] = int(cpu_v1) // 1000
    else:
        ru = resource.getrusage(resource.RUSAGE_SELF)
        out['cpu_usage_usec'] = int((ru.ru_utime + ru.ru_stime) * 1e6)
    if mem and mem.isdigit():
        out['memory_bytes'] = int(mem)
    else:
        status = _read('/proc/self/status') or ''
        rss = [l for l in status.splitlines() if l.startswith('VmRSS')]
        out['memory_bytes'] = int(rss[0].split()[1]) * 1024 if rss else None
    out['peak_rss_bytes'] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024   # Linux: kB
    out['wall'] = time.time()
    return out


@app.get('/healthz')
def healthz():
    return {'ok': True, 'tenant': TENANT}


@app.post('/predict')
def predict(r: PredictReq):
    t0 = time.perf_counter()
    with lock:
        p = det.predict(r.ids, r.X)
    return {'p': p.tolist(), 'server_ms': (time.perf_counter() - t0) * 1000}


@app.post('/label')
def label(r: LabelReq):
    t0 = time.perf_counter()
    with lock:
        res = det.learn(r.ids, r.y)
    res['server_ms'] = (time.perf_counter() - t0) * 1000
    return res


@app.post('/reset')
def reset():
    global det
    with lock:
        det = None
        release_memory()                         # free the old forest before building the new one
        det = TenantDetector(BASE, tenant=TENANT)
        release_memory()
    return {'ok': True}


@app.get('/metrics')
def metrics():
    with lock:
        s = det.state()
    s.update(container_usage())
    s['uptime_s'] = time.time() - started
    return s
