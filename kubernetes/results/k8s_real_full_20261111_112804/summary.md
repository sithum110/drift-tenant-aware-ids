# Kubernetes evaluation of FW-RF (full profile)

Data: **CSE-CIC-IDS2018 -> UNSW-NB15, tenant-specific drift (tenant D), seed 42**  
Run: 2026-11-11 05:51:23 | targets: kubernetes services

## A. Tenant-specific drift and adaptation (only tenant D shifts)

Metrics on the flows after the warm-up. `first_alarm` = flows after the warm-up until the first ADWIN degradation alarm of that tenant pod.

| tenant   |   shifted_share |     n |   attack_share |    F1 |   Recall |   FPR |   alarms_after_warmup |   first_alarm_flows_after_warmup |   refits |   refit_s_total |   alarms_offline |
|:---------|----------------:|------:|---------------:|------:|---------:|------:|----------------------:|---------------------------------:|---------:|----------------:|-----------------:|
| tenant-a |               0 | 14479 |          0.198 | 0.960 |    0.951 | 0.007 |                     2 |                            12995 |        2 |           1.347 |                2 |
| tenant-b |               0 | 14357 |          0.196 | 0.972 |    0.969 | 0.006 |                     1 |                            40313 |        1 |           0.578 |                1 |
| tenant-c |               0 | 14388 |          0.195 | 0.956 |    0.938 | 0.006 |                     3 |                            16520 |        3 |           1.644 |                3 |
| tenant-d |               1 | 16776 |          0.292 | 0.832 |    0.739 | 0.015 |                     1 |                              219 |        2 |           0.822 |                1 |

Agreement with an offline run of the same detector code: decisions 100.0000%, max |Δp| 0.00e+00 over 75000 flows.

Replay: 36 s, 2110 flows/s in total, batches of 100 flows. Predict request latency p50/p95/p99 = 23.1 / 82.4 / 174.6 ms; server time per flow (p50) 0.14 ms; label request p50 94.0 ms, slowest label request (contains a refit) 1154 ms.

## B1. Throughput ramp (all four tenants at the same rate)

Latency = one predict request of `batch_flows` flows, measured by the load generator inside the cluster. Learning is on (labels sent right after each prediction).

|   rate_per_tenant |   offered_flows_s |   achieved_flows_s |   p50_ms |   p95_ms |   p99_ms |   server_ms_p50 |   failed_or_dropped_batches |   batch_flows |   cpu_mean_mcores_per_pod |   cpu_max_mcores_any_pod |   mem_max_mb_any_pod |
|------------------:|------------------:|-------------------:|---------:|---------:|---------:|----------------:|----------------------------:|--------------:|--------------------------:|-------------------------:|---------------------:|
|                50 |               200 |              200.0 |     30.8 |     43.7 |     77.5 |            17.6 |                           0 |            25 |                     100.3 |                    489.4 |                218.0 |
|               100 |               400 |              400.0 |     23.6 |     36.5 |     54.4 |            12.9 |                           0 |            25 |                     151.4 |                    282.2 |                218.5 |
|               200 |               800 |              800.0 |     13.7 |     22.2 |    143.9 |             7.3 |                           0 |            25 |                     210.8 |                    410.9 |                220.7 |
|               400 |              1600 |             1600.0 |      9.9 |    168.0 |    480.9 |             5.3 |                           0 |            25 |                     330.6 |                    541.8 |                230.1 |
|               800 |              3200 |             2347.5 |   1219.4 |   2206.2 |   3108.9 |           720.4 |                        1023 |            25 |                     498.4 |                    513.7 |                249.6 |

Highest rate sustained (≥95% achieved, no failures, p99 < 1 s): 400 flows/s per tenant (1600 flows/s in total).

## B2. Noisy neighbour (tenant isolation)

Tenants B-D send at a fixed rate in both phases; tenant A sends at the same rate, then 10x.

| phase    |   A_offered_flows_s |   A_achieved_flows_s |   A_p99_ms |   A_cpu_mean_mcores |   BCD_p50_ms |   BCD_p95_ms |   BCD_p99_ms |   BCD_achieved_flows_s |   BCD_failed_batches |   BCD_cpu_mean_mcores |
|:---------|--------------------:|---------------------:|-----------:|--------------------:|-------------:|-------------:|-------------:|-----------------------:|---------------------:|----------------------:|
| baseline |                 100 |                100.0 |       98.9 |               148.6 |         22.8 |         37.3 |        108.0 |                    300 |                    0 |                 149.8 |
| A x10    |                1000 |                725.8 |     2181.6 |               499.7 |         11.5 |         23.8 |        215.2 |                    300 |                    0 |                  90.7 |

## Settings

```
{
 "profile": "full",
 "data": "CSE-CIC-IDS2018 -> UNSW-NB15, tenant-specific drift (tenant D), seed 42",
 "started": "2026-11-11 05:51:23",
 "targets_kind": "kubernetes services",
 "targets": [
  "http://ids.tenant-a.svc.cluster.local:8000",
  "http://ids.tenant-b.svc.cluster.local:8000",
  "http://ids.tenant-c.svc.cluster.local:8000",
  "http://ids.tenant-d.svc.cluster.local:8000"
 ],
 "stream_flows": 75000,
 "warm_n": 15000,
 "ramp_rates": [
  50,
  100,
  200,
  400,
  800
 ],
 "ramp_s": 30,
 "ramp_batch": 25,
 "noisy_rate": 100,
 "noisy_s": 60,
 "drift_batch": 100,
 "experiments": "drift,ramp,noisy",
 "pod_limits": "see k8s/tenants.yaml"
}
```
## Cluster

```
minikube profile: ids-eval | v1.38.1 | Kubernetes v1.34.1
node allocatable: 8 CPU, 5036528Ki

pods (RESTARTS > 0 or OOMKilled means a pod crashed during the run):
NAMESPACE   POD                    RESTARTS   LAST_TERMINATION
tenant-a    ids-559847448f-d76kl   0          <none>
tenant-b    ids-6587b555c5-grscp   0          <none>
tenant-c    ids-cc47bb97f-xb645    0          <none>
tenant-d    ids-956b8795b-6v497    0          <none>

kubectl top (metrics-server, may be empty if it is not ready yet):
NAMESPACE     NAME                               CPU(cores)   MEMORY(bytes)   
ids-loadgen   loadgen                            119m         244Mi           
tenant-a      ids-559847448f-d76kl               226m         202Mi           
tenant-b      ids-6587b555c5-grscp               128m         223Mi           
tenant-c      ids-cc47bb97f-xb645                126m         187Mi           
tenant-d      ids-956b8795b-6v497                145m         207Mi           
```
