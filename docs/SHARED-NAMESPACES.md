# One runtime across two workload namespaces

This opt-in example uses one Manager database and one sandbox-service v0.9.0 runtime. The two namespaces split a budget of 20 live pods. They do not give a workspace a dedicated pool. Keep the controllers, database, proxy and unrelated pods outside both namespaces. Use dedicated namespaces and do not grant other clients access to the runtime.

## Placement and admission

Create the two workload namespaces in an isolated cluster. For each namespace install the service's namespace RBAC, zero-replica owner Deployment and network policies with the same runtime egress file. Use the [company service configuration](../deploy/company/sandbox-service/config.yaml) for the locked template and its dependencies. Verify that the template, service accounts and egress work in **both** namespaces.

```sh
set -euo pipefail
for ns in ns-a ns-b; do
  cap=15
  if [ "$ns" = ns-b ]; then cap=5; fi
  kubectl create namespace "$ns"
  kubectl -n "$ns" create quota sandbox-pods --hard="pods=$cap"
  INSTANCE="$SERVICE_INSTANCE" RUNTIME_EGRESS="multica-locked=$EGRESS_FILE" \
    "$SERVICE_ROOT/deploy/namespace/render.sh" "$ns" "$SERVICE_NAMESPACE" | kubectl apply -f -
done
```

Set `SERVICE_ROOT` to the v0.9.0 checkout, `SERVICE_INSTANCE` to the service's instance name, `SERVICE_NAMESPACE` to its control namespace and `EGRESS_FILE` to the absolute path of the locked runtime's policy. Merge these fields into the service configuration, keeping its template, snapshot and client credentials. Raise `runtimes_version` above the version in Postgres and verify the active set on every replica.

```yaml
namespaces:
  - {name: ns-a, soft_cap: 15, owner: deployment/sandbox-pods}
  - {name: ns-b, soft_cap: 5, owner: deployment/sandbox-pods}
clients:
  sandbox-manager:
    lifecycle_scope_key: sandbox-manager/instance
    runtimes: [multica-locked]
    default_runtime: multica-locked
runtimes:
  multica-locked:
    namespaces: [ns-a, ns-b]
    warm: 0
    max: 20
```

Keep Kubernetes ResourceQuota active in each namespace. The service
tries namespaces in order, skipping unhealthy or full targets. It
coordinates reservations across control replicas and counts terminating
pods against placement limits. A refusal can send the create to the
next eligible namespace. After a refusal the service checks for released
capacity and allows a bounded retry. An uncertain create can hold a slot
until the service reconciles it. Follow the [control cutover](https://github.com/Comet0322/sandbox-service/blob/v0.9.0/docs/DEPLOYMENT.md#pod-admission-upgrade)
when upgrading.

The `pods` ResourceQuota limits nonterminal pods, including Pending pods.
Succeeded and Failed objects may remain visible. Use `count/pods` as
well only if terminal objects must also fit and their cleanup is assured.

## Manager

Leave `SANDBOX_POOLS` unset. Keep the service URL, client key, existing daemon IDs, workspace settings and a unique stable instance per dispatch database. Use the [fenced lifecycle](RUNTIME-POOLS.md) on both replicas.

```sh
export SANDBOX_SERVICE_RUNTIME=multica-locked
export SANDBOX_SERVICE_FENCING=required
export SANDBOX_MAX_PODS=20
export SANDBOX_WARM_PODS=2
```

The Manager targets two bound warm pods **inside** the 20. There are no extra unbound service spares in this example. Starts, running tasks, warm pods, idle pods and live pods being paused consume slots. A paused snapshot alone takes none. An unregistered pod cannot serve a claim. A returning lender may still wait for a running task or a replacement. A service warm target would consume part of the same physical budget.

One pod counts once regardless of container count. In the private test the daemon and execd requested 100m + 20m CPU and 128 + 32 MiB memory. The sequential installer requested 10m and 16 MiB. With no pod overhead, requests therefore totalled 1.8 CPU and 2400 MiB for 15 pods and 0.6 CPU and 800 MiB for five. Recalculate from the rendered production template, including init containers, sidecars, overhead, node capacity and limits. A pod count quota supplies no CPU or memory.

Verify both quotas with `kubectl get resourcequota -A`, service live pods by namespace and Manager `/v1/inventory`. Burst 21 independent jobs into an otherwise empty pool, check that job 21 waits until a completion, then verify recovery across a leader kill and drain. See [ADR 0013](adr/0013-return-guaranteed-capacity-at-dispatch.md) for results and the distinction between saturation and fairness.
