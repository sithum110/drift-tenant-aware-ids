# Load generator: runs the experiments from inside the cluster, writes /results, then waits so the
# results can be copied out with `kubectl cp`. __PROFILE__ and __EXPERIMENTS__ are filled in by run_k8s.sh.
apiVersion: v1
kind: Namespace
metadata:
  name: ids-loadgen
  labels: {app: ids-eval}
---
apiVersion: v1
kind: Pod
metadata:
  name: loadgen
  namespace: ids-loadgen
spec:
  restartPolicy: Never
  containers:
  - name: loadgen
    image: ids-tenant:eval
    imagePullPolicy: Never
    command: ["sh", "-c"]
    args:
    - python -m ids.loadgen --profile __PROFILE__ --experiments __EXPERIMENTS__ --out /results
      && echo LOADGEN_FINISHED && sleep 7200
    resources:
      requests: {cpu: "1", memory: 1Gi}
      limits:   {cpu: "2", memory: 2Gi}
