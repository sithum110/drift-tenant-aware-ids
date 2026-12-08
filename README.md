# Drift- and Tenant-Aware Online Intrusion Detection Under Delayed Labels

Code and results for the paper

> D.S.C. Wijesinghe and K.P.N. Jayasena, "Drift- and Tenant-Aware Online Intrusion Detection Framework Under
> Delayed Labels: Cross-Dataset and Preliminary Kubernetes Evaluation," BuildSEC 2026, Paper ID 1571357074.

The framework scores each network flow with a shared online random forest (ARF) and a per-tenant model, fuses the
two with per-tenant weights, and runs one ADWIN drift detector per tenant on the fused error. When a tenant's error
rises, only that tenant's model is adapted, so a change in one tenant is found quickly and the other tenants are not
retrained. Two variants are evaluated: FW-LSTM (tenant model = LSTM) and FW-RF (tenant model = 50-tree random forest,
refitted on alarm).

## Repository layout

| Path | What |
| --- | --- |
| `notebooks/` | Colab notebook with the software experiments (cross-dataset stream, drift scenarios, delayed labels) |
| `paper_results/` | Result tables reported in the paper (CSV) |
| `kubernetes/` | Kubernetes deployment of FW-RF: one pod per tenant on minikube |
| `kubernetes/ids/` | Detector, per-tenant HTTP service, load generator, base-model training |
| `kubernetes/k8s/` | Tenant namespaces, deployments and services; load-generator pod |
| `kubernetes/scripts/` | `run_k8s.sh` (cluster run), `run_local.sh` (no Kubernetes), `teardown.sh` |
| `kubernetes/colab/` | Colab cell that exports the real data bundle used by the pods |
| `kubernetes/results/k8s_real_full_20261111_112804/` | The Kubernetes run reported in the paper |

## Data

The experiments use two public datasets, which are not redistributed here:

- CSE-CIC-IDS2018 (source / training): https://www.unb.ca/cic/datasets/ids-2018.html
- UNSW-NB15 (shifted target): https://research.unsw.edu.au/projects/unsw-nb15-dataset

Both are mapped to the same 12 flow features with identical formulas (duration; forward and backward packets, bytes
and mean packet size; TCP and UDP flags; bytes/s, packets/s and forward byte ratio). The scaler is fitted on the
CIC training split only.

## Kubernetes experiment

Needs Docker (at least 5 GB memory), minikube, kubectl and about 15 GB of free disk.

```bash
cd kubernetes
bash scripts/run_k8s.sh quick synthetic   # pipeline test with synthetic data
bash scripts/run_k8s.sh full real         # paper run; needs data/real_bundle.npz exported with colab/export_k8s_bundle_cell.py
bash scripts/teardown.sh                  # stop the cluster
```

Results are written to `kubernetes/results/k8s_<data>_<profile>_<time>/summary.md`.

Deployment settings of the reported run: single-node minikube (Kubernetes v1.34.1), four tenant pods, each limited
to 500m CPU and 1 GiB memory; base RF with 50 trees; labels returned after each batch. In the reported run the pods
made the same 75,000 decisions as an offline run of the same code, and tenant D's pod raised its first alarm 219
flows after the shift.

## Citation

```
D.S.C. Wijesinghe and K.P.N. Jayasena, "Drift- and Tenant-Aware Online Intrusion Detection Framework Under Delayed
Labels: Cross-Dataset and Preliminary Kubernetes Evaluation," in Proc. 3rd Int. Conf. on Building a Secure &
Empowered Cyberspace (BuildSEC 2026), Peradeniya, Sri Lanka, 2026.
```
