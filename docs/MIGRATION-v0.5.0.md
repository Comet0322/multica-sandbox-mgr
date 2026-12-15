# Upgrading Sandbox Manager from v0.4.0 to v0.5.0

Roll out the manager alone first. Tasks for the same issue in the same
workspace share a sandbox. By default one task runs at a time and the
others wait for it. Keep that limit through the first rollout.

## Before the rollout

- Save the v0.4.0 manager image digest and overlay. Back up the manager's
  Postgres database and payload key together. There are no new store
  migrations. Keep the same database, key and sandbox service instance
  identity so the new leader can recover the dispatch record and pod tokens.
- The tested external [sandbox service](SANDBOX-SERVICE.md) is v0.5.1 with
  the locked runtime and service-managed snapshots. If you already run
  that profile, no service upgrade is required. Keep the existing runtime,
  gateway and Git credential helper.
- Build from a clean checkout of the approved release source. Once tagged,
  use the tag as described in [Releasing a version](RELEASE.md). The
  deployer supplies the image. The [manager Dockerfile](../deploy/Dockerfile.manager)
  uses Go 1.27.5 in its build stage. The deployment host needs no Go install.

From the repository root, set `IMAGE` to a registry-qualified manager image
name with a unique tag for this build. This command builds **locally**.

```sh
docker build -f deploy/Dockerfile.manager \
  --build-arg VERSION=v0.5.0 --build-arg COMMIT="$(git rev-parse --short HEAD)" \
  -t "${IMAGE:?set IMAGE first}" .
```

Publish separately through your registry pipeline or with `docker push "$IMAGE"`.
Use the digest returned by the registry in the existing overlay.

## Roll out and verify

1. Change only the manager image in the overlay. Leave
   `SANDBOX_MAX_CONCURRENT_TASKS_PER_ISSUE` unset or set it to `1`.
2. Sync through GitOps or run `kubectl apply -k "$OVERLAY"` with the path
   to your overlay. For the [company deployment](../deploy/company/README.md),
   run `kubectl -n "$NAMESPACE" rollout status deployment/sandbox-manager`.
3. Check `GET /readyz` on each pod's port 8790. Expect one `ok` leader
   and a `follower` naming it. A degraded leader can return HTTP 200.
   Check the response body before proceeding.
4. Run a locked task on a test issue. Confirm dispatch, gateway authentication,
   Git clone and push to a test branch under `agent/`, and one completion in
   Multica. Compare queued tasks and recent completions across the rollout.

The local upgrade and rollback rehearsal used two manager processes and
preserved the dispatch record. All four tasks completed once. Check the
Deployment rollout separately in your cluster because the rehearsal did
not exercise the Kubernetes Deployment controller.

## Monitor dispatch

Scrape **each replica** with `GET /metrics` on the private admin listener
(default `127.0.0.1:8791`). Keep it off public ingress. The pod API does
not serve metrics. In the [Prometheus example](../deploy/monitoring/prometheus.yml),
replace the local test target with one private target per replica, for
example separate loopback port forwards to individual pods. A load-balanced
Service can hide a leadership change.

Check that every target is up, `sum(sandbox_manager_leader{job="sandbox-manager"})`
is one and `sandbox_manager_healthy` is one. Followers report zero for
leadership and omit dispatch series. Load the [alert rules](../deploy/monitoring/manager.rules.yml)
and verify firing, resolution and your own Alertmanager routing. Local
fault checks covered firing and resolution only.

Compare `sandbox_manager_queued` (upstream) with `sandbox_manager_waiting`
(includes claimed work awaiting handoff). If
`sandbox_manager_oldest_wait_seconds` rises, open the leader's private
`/dispatch` page or read `pool.blocked` and `pool.advice` from
`GET /v1/dispatch`. Match `sandbox_manager_blocked{reason}` to these checks.

| Reason | Check |
| --- | --- |
| `capacity` | Active leases in `/v1/leases`, issue cap, pod budget, Kubernetes quotas and scheduling events |
| `registration` | Daemon startup, registration, heartbeats, workspace and provider match |
| `service` | Service availability, throttling, permissions, `sandbox_manager_service_errors_total` by operation and `sandbox_manager_retry_seconds` for list and create |
| `store` | Postgres connectivity, leadership and `problem` in `/v1/inventory` |

Undelivered work can wait through temporary outages. The manager backs
off failed service calls. After recovery, check that waiting work drains
and the alert clears. Upstream cancellations and timeouts still apply.
The manager does not retry running tasks. See [Dispatch monitoring](../deploy/monitoring/README.md).

## Optional two-task trial

Use `SANDBOX_MAX_CONCURRENT_TASKS_PER_ISSUE=2` only for the tested locked
profile with a **task-token-only** gateway. Each task uses its own
`MULTICA_TOKEN`. If the gateway binds tokens to a sandbox through
`GATEWAY_SANDBOX_RESOLVE_URL`, keep the cap at one. Preserve existing
authentication controls.

Roll out the setting and test on a newly created sandbox. At creation the
manager sets `MULTICA_DAEMON_MAX_CONCURRENT_TASKS` to the cap, overriding
the pod template. Existing sandboxes keep their original daemon slots
across a manager rollout. Before recreating them to change slots, let
tasks finish and save their work.

Run two overlapping tasks on the same issue in one workspace. In
`GET /v1/leases`, look for two active task IDs on one pod ID. Verify
each task can clone and push to its own test branch and completes once.
A third task for the issue should wait until a slot opens.

## Roll back

If you enabled two slots, roll the cap back to one. Let overlapping tasks finish
and preserve their results before reverting to v0.4.0. Recreate two-slot
sandboxes through the usual runtime procedure once drained.

Restore the saved v0.4.0 manager digest and overlay with the default
single-task behavior. Keep Postgres and the payload key in place. Repeat
the rollout status and readiness checks, then reconcile the queue, leases
and completion records with Multica. Check that each task completed once
or is still accounted for. Remove the new manager scrape targets
and rules when reverting. v0.4.0 lacks this metrics endpoint.
