# Several sandbox runtimes on one manager

Use `SANDBOX_POOLS` with `SANDBOX_SERVICE_URL` on v0.6.0 or later. Leave it unset to keep the single service runtime or pod-template settings. One manager Deployment still uses one leader, dispatch database, bot account, service client and instance.

## Example

The first entry preserves both company registrations on the existing ten-pod budget. The second adds a separate image with three slots. The JSON is one environment variable. A shell can quote it across lines.

```sh
export SANDBOX_POOLS='[
  {"runtime":"multica-locked","warm":2,"max":10,"daemons":[
    {"id":"pool","name":"Managed Sandbox","reuse":"pool"},
    {"id":"clean","name":"Managed Sandbox Clean","reuse":"clean"}
  ]},
  {"runtime":"multica-tools","warm":1,"max":3,"daemons":[
    {"id":"tools","name":"Tools","device":"Tools Linux","reuse":"clean"}
  ]}
]'
```

For the company overlay, copy the commented example in [manager.env](../deploy/company/overlays/example/manager.env). Its ConfigMap merges with the base. Set inherited `SANDBOX_SERVICE_RUNTIME`, `SANDBOX_RUNTIMES`, `SANDBOX_WARM_PODS` and `SANDBOX_MAX_PODS` to empty values. Also clear `SANDBOX_MANAGER_NAME`, `SANDBOX_MANAGER_DEVICE_NAME` and their `CLEAN_` variants if set. Startup rejects mixed settings, unknown JSON fields, duplicate runtimes or IDs, empty lists, invalid names, unknown policies and budgets outside `1 <= warm <= max`.

- `runtime` names a service template and a single physical pool. A stable daemon `id` selects that pool, appears in the dispatch record's `kind` column and chooses the upstream daemon identity. Both identifiers start with a lowercase letter and use up to 63 lowercase letters, digits or hyphens. List order does not affect identity.
- The account-derived identity or `SANDBOX_MANAGER_DAEMON_ID` remains the base. `pool` uses it unchanged, including legacy workspace adoption. Every other ID appends a hyphen and the ID, including `-clean`. `name` is the machine title and `device` defaults to it.
- `reuse` selects the existing `pool` or `clean` behavior. The incumbent IDs keep their respective policies. A pooled pod may idle for its workspace. A clean pod never becomes idle for unrelated work. Registrations on the same backing share issue ownership as before. Different service runtimes never share a pod, issue directory or snapshot.
- Providers come from a registering pod of that runtime, filtered by `SANDBOX_PROVIDERS`. Learned model lists are shared only within that service runtime and provider. Explicit `SANDBOX_MODELS` remains a global override for listed providers. Use it only for a common catalog. The daemon protocol and supported capabilities are unchanged.

## Service prerequisites and capacity

Add each runtime to the manager client's allowlist and define its template in the service. Start with the [locked example](../deploy/company/sandbox-service/config.yaml). Use `execd: workload` and `start: on_bind`, a daemon image reaching the same manager URL, its own matching egress rules, and snapshot settings for the daemon home excluding `.multica`. Include gateway resolver access for every locked runtime that needs it. Raise `runtimes_version` and verify all service replicas report the new set first. The service must return `extensions.runtime` on create and list. The dispatch grid also needs the service's client-scoped live-pod endpoint.

Service `warm` keeps unbound pods ready to bind. Manager `warm` targets ready, bound spares, subject to `max`. At least one is needed per runtime to learn registrations from its daemon. Allow room for both reserves, other clients and rollout overlap in service and namespace limits.

Starting, warm, running, idle, lingering and pausing pods take a slot. A paused snapshot alone takes none. A resume reserves its slot before the call. A slot being released by a pause or asynchronous deletion can be promised to a waiting resume, which waits for confirmation. After a list omission, only a client-scoped GET of that ID returning 404 releases a deletion or confirms loss. The manager checks instance metadata and runtime on recovered rows, retries changing offset pages, and retires late unheld spares before replacing them. An uncertain create keeps one reservation until the same nonce is found or its idempotent retry succeeds. Service errors back off independently. Workspace quotas, weights, guarantees and lending remain shared across the sum of the budgets.

A restored placement takes priority over new claims and the warm target. If replay fills its slot, the manager retires a free spare and waits for confirmed removal before resuming the placement.

**Service v0.6.0 limitation.** Treat `max` as a manager admission limit. The service accepts pause and resume by ID and state without an expected generation. A delayed duplicate can cross a successful resume and a later pause, restart a snapshot alongside its replacement spare, and exceed the physical limit. A delayed pause can interrupt a later task. This affects both legacy and explicit registrations, even within one leadership term. Retrying less often or checking the row before POST cannot fence a request already in flight. Deployments requiring strict physical limits must wait for service-side fencing and compatible manager support.

Read `GET /v1/inventory` on the leader's admin listener. `pools[]` reports `runtime`, `warm_target`, `warm`, `starting`, `live_pods` and `max_pods`. Each pod carries its runtime. These lifecycle counts can differ temporarily from physical Pods during transitions. The shared dispatch page uses live Pod UIDs for its grid and totals.

## Migration and rollback

Migration 00004 adds `pending_creates` without rewriting existing rows. Before each create the leader records its nonce and original task slot count under the database leadership fence. The next leader restores that reservation per instance and service runtime before admission. It uses the same client, payload key, request and idempotency key even if demand fell. A matching service row or successful matching POST resolves the intent. No pod ticket is stored. Service v0.6.0 prunes idempotency keys after one day. Keep request delivery and retries inside that window and never replay queued HTTP requests after it. The journal has no delivery deadline. Before restarting after a prolonged outage, stop all senders, drain upstream requests and reconcile outstanding nonces against service records and logs. If delivery inside the retention window cannot be established, keep admission stopped for operator reconciliation. Do not clear reservations based on elapsed time.

1. For the first upgrade stop all old leaders and followers, let in-flight service creates settle and verify there are no outstanding requests at the service or proxy. Old binaries do not record or honor reservations. A mixed-version rollout cannot guarantee the cap. Start v0.6.0 everywhere with the old settings first. Preserve the bot, server URL, daemon base, service instance and client, database and payload key. Verify leader readiness and an incumbent task.
2. Prepare the service templates. Switch both manager replicas to the same explicit config with the incumbent IDs on the original service runtime. Stop old-config replicas before admitting tasks to new registrations. A controlled stop and restart avoids a mixed fleet taking leadership. SIGHUP only reloads workspace settings. Existing sandboxes are identified by service runtime and instance without new labels. Check the incumbent runtime IDs, each pool's registration and inventory before assigning agents.
3. To rename a display label, keep the ID and runtime and restart. To replace a daemon ID, add its successor first, move agents, stop new work on the old ID and drain its queued, placed and running tasks. Wait for lingering, held and idle records to expire. A removed daemon stops heartbeating and appears offline. Moving an ID between runtimes also requires draining first.
4. Before removing a whole backing, stop the manager after draining work and remove only that instance's remaining spares for that runtime through the service. Wait for deletion to finish. Startup refuses outstanding creates for removed runtimes, unconfigured backing sandboxes, mismatched recorded routes and records for removed daemons. Restore the previous configuration to finish draining if refused.
5. To roll back, drain and remove every added backing and daemon as above. Restore legacy variables and unset `SANDBOX_POOLS` on all replicas while still on v0.6.0. Verify legacy adoption. Stop all replicas and check `SELECT instance, runtime FROM pending_creates;` for outstanding reservations. If any remain, restart v0.6.0 with the matching settings to reconcile them and stop again. Once empty, leave the additive table intact and restore the old image. Never run an older leader against a mixed instance. Keep the service allowlist until cleanup finishes.
