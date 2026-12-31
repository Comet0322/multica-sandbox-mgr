# Changelog

All notable changes to the manager. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and versions follow
[Semantic Versioning](https://semver.org/spec/v2.0.0.html): before 1.0.0 a
minor version may change the configuration, the database or the deployment,
and says so here.

Every version lists what it is built from, what deploying it takes, and what
it was checked with:

- **Pins**: the Multica fork commit the pod image's daemon is built from
  (`security/v0.11.0` of the company fork, the `multica` build context of
  `deploy/Dockerfile.pod`) and the Go version (`go.mod` and the Dockerfiles).
- **Migration**: whether the migrations under `internal/store/migrations`
  change. The manager applies them itself at start; a version with a
  migration cannot be rolled back by redeploying the older image alone.
- **Compatibility**: the Multica server version the manager serves and the
  sandbox service versions it was tested with.
- **Deploying**: what an operator changes to roll it out.

Images are tagged with the version: `multica-sandbox-manager:vX.Y.Z` and
`multica-sandbox-pod:vX.Y.Z` (docs/DEPLOYMENT.md, "The images").
`sandbox-manager -version` prints the version and commit of the binary.

## [Unreleased]

## [v0.6.0] - 2027-01-01

### Added

- One deployment can register several Multica daemons through
  `SANDBOX_POOLS`. Each sandbox-service runtime has its own warm target,
  live budget, model cache and issue ownership. Workspace quotas span the
  deployment. Existing single-runtime settings remain supported.
- Operators can route each runtime to selected namespaces or let one
  runtime use several. The [deployment guide (繁體中文)](docs/MIGRATION-v0.6.0.md)
  covers the Multica picker and separate namespace limits of 15 and 5 Pods.
- The inventory adds per-runtime counts in `pools` and identifies each
  pod's runtime. The dispatch grid continues to use physical Pod UIDs.

### Fixed

- Read workspace demand before pod registration when an authorized
  runtime mapping exists. Expire observations within one second and
  recheck queued demand before reclaiming a pod. Task claims still
  require a registered, compatible pod. See [queue observation](docs/queue-observation.md).

- A failed sandbox listing no longer forces a full-pool handback when
  an owner first resumes with spare capacity.
- Background warm replenishment leaves room for a queued resume between
  the donor handback and the capacity check. No configuration or schema change.
- Keep an earlier restore first when its pausing donor also receives
  work. Reuse one confirmed or pending handback and bound replanning
  after a capacity refusal. No configuration or schema changes.

- Keep a shared warm pod available to another eligible workspace when
  the first workspace has a ready alternative in a two-pod pool of
  warm candidates. Preserve fair order.
- Check confirmed resumes awaiting deletion on the same backing before
  renewing a surplus idle pod. Live inventory counts stay unchanged.

- After an idle placement on a periodic tick, check fair order once
  more for a queued task with a ready idle pod. A changed task still
  follows its actual owner. No new configuration or migration is needed.

- Recheck fair order for each pod in a registration batch and each owned
  task completion. Give missing registrations a shared 15 ms deadline
  before assigning a surplus warm slot, and stop new claims on a known
  leadership loss or dispatch record write failure.
- Return surplus idle capacity when anonymous starts still leave weighted
  demand uncovered. Keep running tasks and reservations intact. See
  [ADR 0014](docs/adr/0014-dispatch-after-a-batch-of-pod-events.md).
  No additional manager migration or deployment change is required.
- In fenced pools, keep a warm pod available when a held issue owner can
  reserve a pending pause on the same backing. Reconcile pending resumes
  in placement order before reporting capacity after takeover.
- Account for replacements between retirement and creation. Preserve
  compatible idle capacity for queued work below its share.

### Pins, Migration, Compatibility

- Multica v0.11.0, fork `security/v0.11.0` at
  `738d386698ca0378053a27135e663dfb07de3a54`. Go 1.26.10,
  toolchain go1.27.5, both builds on `golang:1.27.5-alpine`.
- Migration 00004 adds a per-instance, per-runtime create journal.
  A new leader can replay an unanswered service create under its original
  key without spending another slot. Existing kind columns still hold
  daemon IDs. Keep the incumbent `pool` and `clean` identifiers.
- Migration 00005 records the sandbox generation at task handoff. A
  replacement leader can resolve skills for that exact handed task while
  the daemon registers again. Earlier rows still require registration.
- The release pair uses sandbox-service v0.9.0 at
  `05deecdf19b5f4d9eb9dcefb3b41f968c47ee826`. The release archive
  stores the direct and service scenarios under `v0.6.0/template/` and
  `v0.6.0/remote/`. The `head` file identifies the tested revision.
  The annotated tag records the final checks and their scope.
- Earlier manager source `26d5466679d7d8510bad4e8743a086087a8f91c4` passed both
  release suites on Multica v0.11.0. The direct Kubernetes run is in
  `/tmp/pr9rel.5aCeQKkl/template/20261229T052232Z-scenarios/`.
  The fenced single-runtime run used published sandbox-service v0.8.0
  (tag peeled to `15e675d69476de54798649fe249581ef73abbb56`) and is in
  `/tmp/pr9rel.5aCeQKkl/remote-evidence/20261229T052600Z-scenarios/`.
- The release-record revision has separate verification directories on the
  validation host under `/tmp/mgr060docs.rkGe0GFo/2026-12-29/` for
  `template/` and `remote/`. Each timestamped run records the exact
  Manager commit in `head`, the result in `exit-code` and cleanup in
  `leftovers`.
- Earlier HA, locked and company checks paired Manager `b76bb82` with
  service candidate `480ff10` (`/tmp/pair59d1/evidence/b76bb82/`).
  See `/tmp/pair59d1/update.md` for those runs and the legacy client
  checks with sandbox-service v0.6.0 (`05fef15`). Explicit pools require
  v0.8.0 or later with lifecycle fencing.

### Deploying

- Upgrade the service first. Keep namespace ResourceQuotas in place,
  drain pending creates and replace the old control replicas without
  overlap (`Recreate`). Retain service migrations 0008 and 0009 on rollback.
- Stop older manager replicas and settle outstanding service requests before
  starting v0.6.0 with legacy settings. Existing configurations and
  daemon identities still work. To enable `SANDBOX_POOLS`, configure the
  service templates, allowlist and lifecycle scope key first.
  Wait for all service and gateway replicas, then switch all managers together.
  Drain added runtimes before rollback. See [Runtime pools](docs/RUNTIME-POOLS.md).

## [v0.5.1] - 2026-12-22

### Fixed

- The dispatch grid and phase totals now count the same live Pods, including
  lingering holds. Paused snapshots and failed Pods have no square.
- A delayed refresh can no longer restore a deleted Pod or clear a newer
  error. When the inventory expires, the page marks live counts unavailable.

### Pins, Migration, Compatibility

- Multica v0.11.0, fork `security/v0.11.0` at
  `738d386698ca0378053a27135e663dfb07de3a54`. The manager requires Go
  1.26.10 and pins toolchain go1.27.5. Both images use `golang:1.27.5-alpine`.
- No migration from v0.5.0.
- Release scenarios on kind with the stock Multica v0.11.0 backend and
  fork daemon, using the fake Claude agent. Template mode uses Kubernetes
  directly. Remote mode uses the sandbox service v0.6.0 candidate
  `216b1b2` with execd `720eb5f`. Evidence for the tagged v0.5.1 commit
  is in `v0.5.1/template/` and `v0.5.1/remote/` in the release archive.
  Each run's `head` records the exact commit.

### Deploying

- Follow the [upgrade steps](docs/DEPLOYMENT.md#upgrading-from-v050).
  In remote mode, roll out sandbox service v0.6.0 first. Older services
  keep serving tasks but cannot supply the live count. No new manager
  settings, credentials or permissions are needed.

## [v0.4.0] - 2026-12-10

The manager on sandbox service v0.5.1: the locked runtime's holds keep
their files.

### Changed

- **A held locked pod is a paused sandbox, and the key's next task finds
  its files.** Until now the locked runtime (`multica-locked`,
  `multica-company`) kept no `snapshot`, because its pods have no route to
  the object store; the service refused its pauses (409, `keeps no
  snapshot`) and the manager lost every held locked pod, so a key's next
  task started with no files. Sandbox service v0.5.1 moves every snapshot
  byte itself, through execd, so the locked runtime now keeps one (the
  daemon's home: `workspaces`, `.claude`, `.cache`, `.config`; never
  `.multica`), and its holds are paused as ADR 0011 intends. The manager's
  code is unchanged.

### Security

- `golang.org/x/net` v0.64.0 (was v0.62.0): CVE-2026-97044 and
  CVE-2026-97047, excessive CPU in IDNA conversion and in reverse-proxied
  trailers, reached through the Kubernetes client. `golang.org/x/term`
  follows to v0.48.0.

### Pins, Migration, Compatibility

- As v0.3.0: no migration; Multica v0.11.0 (fork `738d38669`); Go
  `go 1.26.10`, images built with `golang:1.27.4-alpine`.
- Sandbox service **v0.5.1**. v0.5.0 is not enough for the locked runtime:
  its restore still fetches a presigned URL from the pod. Earlier versions
  run the `multica` runtime as before.
- The release check: see the tag's message. A locked resume of a
  snapshot near `max_size` took 16 s (median of 5, kind), against the 1m
  `SANDBOX_POD_START_TIMEOUT`; measure in the target cluster before relying
  on it (`.scratch/sandbox-service-v0.5.1/measure-resume.sh`).

### Deploying

- The sandbox service v0.5.1 first, as its CHANGELOG says: control and the
  execd image together, rolled out with `Recreate`.
- The locked runtime's entry in the service's `config.yaml`
  (`deploy/company/sandbox-service/config.yaml`): its `snapshot`, and its
  egress file as `infra_egress`; raise `runtimes_version`. The service runs
  without `egress_proxy` (its `deploy/strict`), so no pod carries a proxy
  variable.
- Render the locked namespace again with `deploy/namespace/render.sh`:
  `EGRESS_PROXY=none`, no `OBJECT_STORE_*` (v0.5.1 refuses them), DNS on,
  `RUNTIME_EGRESS=multica-locked=<egress file>`.
- The manager: nothing to change.

## [v0.3.0] - 2026-12-08

Linger: a pod whose task had a key can stay running for a while before it
is paused, so the key's next task skips the resume.

### Added

- **`SANDBOX_HOLD_LINGER`** (default `0`, unchanged behavior): a pod whose
  task had a key stays running for that long before it is paused and held,
  so the key's next task runs on it at once with no resume. A lingering pod
  counts in the budget and is paused as soon as other work waits for its
  room. The inventory lists it as held.

### Fixed

- **A resume no longer bounces off a pause under way.** With the budget
  full, a resume asked while another pod was still pausing was refused
  (`pool has no room to resume the pod`) and retried every few seconds
  until the pause landed. It now waits for that pause and takes its room;
  the pod reports paused meanwhile, so the budget's count stays exact.

### Pins, Migration, Compatibility

- As v0.2.0: no migration; Multica v0.11.0 (fork `738d38669`); Go
  `go 1.26.10`, images built with `golang:1.27.4-alpine`.
- The release check: see the tag's message. Linger was measured against
  simulated pods with pause and resume (`deploy/fake/simpods`, the
  `s6-linger` load profile): with room in the budget, follow-ups on the
  same issue resumed 7 times instead of 44; with the budget full, 36
  instead of 40. The `linger` scenario against a real sandbox service is
  written (`deploy/k8s/e2e/scenarios.sh`) but did not run for this
  release.

### Deploying

- Nothing to change: `SANDBOX_HOLD_LINGER` defaults to `0`, the behavior
  of v0.2.2. To use it, set it below the hold timeout; each lingering pod
  takes a place in `SANDBOX_MAX_PODS` until it is paused.

## [v0.2.2] - 2026-12-07

Skills and MCP for agents in sandboxes. Skill bundles (`skill_refs` and
`skill-bundles/resolve`) and the agent's own and library MCP servers
(`mcp_config`) already reached pods; plugin MCP servers and plugin hooks
did not.

### Fixed

- **A task's plugin MCP credentials and plugin hooks reach Multica.** The stock
  daemon asks for them with the claim's `remote_mcp_daemon_token`, a daemon
  token for the whole workspace, so the manager refused both calls as an
  unknown pod token: a plugin MCP connection with a sealed credential was
  dropped and every plugin hook call failed. The claim now hands the pod its
  own token there when the task has plugin MCP connections or hook tools, and
  no token otherwise, so both calls are the pod's and are relayed for the task
  it holds, and the workspace's daemon token never enters a pod. The dead
  task-token route is removed.

### Changed

- **The dispatch page shows only pods that run in its grid**, running
  first, then starting, idle, warm and failed, each phase by workspace.
  Held pods, paused sandboxes that take no room, are listed apart under
  "Paused for their key", closed by default and soonest to end first, and
  counted apart in the summary; in creation order they filled the top of
  the grid.

### Pins, Migration, Compatibility

- As v0.2.0: no migration; Multica v0.11.0 and sandbox service v0.3.0.
- Plugin MCP and plugin hooks are behind Multica's `plugins_v1` flag, off
  by default; the release check proves them against a stand-in for Multica,
  not a real server with the flag on.
- The release check: see the tag's message.

### Deploying

- Nothing to change. A pod that should use plugin MCP servers needs egress
  to their hosts, and Connected Apps egress to Multica's public URL
  (deploy/SANDBOX.md, "What a pod reaches for plugins and apps"); a locked
  pod has neither.

## [v0.2.1] - 2026-12-07

### Fixed

- **The inventory and the dispatch page name a workspace by its name in
  Multica.** They showed the manager's runtime name for every workspace
  (the page, with no slug, showed the same name on every row). `name` is now
  the workspace's name, taken from the listing and updated by the next sync
  after a rename; the runtime name is `runtime_name`. Against a server that
  lists no names, `name` is the runtime name.

### Pins, Migration, Compatibility

- As v0.2.0: no migration; Multica v0.11.0 and sandbox service v0.3.0.
- The release check: see the tag's message.

### Deploying

- `/v1/inventory` and `/v1/dispatch`: a workspace's `name` is now its
  name in Multica; whatever read the runtime name from `name` reads
  `runtime_name`.

## [v0.2.0] - 2026-12-07

The manager on the sandbox service v0.3.0 for what it is built for
(`.scratch/v0.2.0-sandbox-service/plan.md`, ADR 0011).

### Changed

- **A held pod is a paused sandbox.** When a task with a key ends, its
  sandbox is paused in the sandbox service (its files kept in the service's
  object storage, its pod deleted) and resumed, the next generation under
  the same ID, for the key's next task. When the hold ends, the sandbox is
  deleted. A pause or resume the service gives up on, or a paused sandbox it
  ends, gives the key a fresh pod; a task placed there runs once. A resume
  has `SANDBOX_POD_START_TIMEOUT` from its call to the service, which waits
  for a pause still under way.
- **An idle pod runs.** A pool task with no key, or in a workspace with no
  hold, leaves its pod idle and running for the workspace's next pool task,
  which takes it before a warm pod. It is deleted when a claim with a queued
  task, or a task waiting for a pod, finds the budget full, or after
  `SANDBOX_POD_MAX_IDLE`. Pausing it
  served no one: the load run `contention` paused 205 such pods and resumed
  none.
- **The budget counts pods that run** (warm, starting, running, idle):
  paused sandboxes take no room. Every pod start, a create or a resume,
  keeps to it under one count, so a resume asked while the budget is full
  is refused and planned again with the budget full. A resume with the budget full takes the place of
  the warm or idle pod its claim was made against. Running pods are never
  deleted for room. Fair sharing counts the same pods.
- **Fair order counts the pod being claimed**: the next claim goes to the
  workspace that would stand lowest beyond its guarantee per unit of weight
  after it (the D'Hondt rule). Compared before the claim, a weight-2
  workspace tied with a weight-1 one at half its excess and lost the tie to
  older tasks, which kept it under its share in the load run `contention`.
- **A pod starting in the room made for a workspace counts for it.** When
  a claim with the budget full deletes an idle pod, the pod that starts in
  its room counts toward that workspace's standing until a pod is acquired,
  and the idle pod that goes is of the workspace that stands highest. A
  burst at 0 pods stayed first in fair order while its pods started, and
  each of its claims deleted another idle pod, some of workspaces under
  their share with tasks queued (load run `contention`).
- **No idle pod is deleted while a pod started for no one is starting**
  (in the room a pause or an ended hold left): it reaches the first claim
  sooner than a pod started then. The idle pod's workspace, with tasks
  queued, waited a fresh start for the pod it had. In `contention`, 45 idle
  pods were deleted for room instead of 63.
- **A task's end claims the next task at once**, on the pending lists the
  last tick read, instead of at the next dispatch tick: a freed pod waited
  0.95 s (median) for it, and the workspace's share showed the gap.
- **`SANDBOX_HOLD_TIMEOUT` defaults to `12h`** (was `10m`): a hold costs
  storage only, and the runtime's `paused_ttl` caps it.
- **Pods bound for the work in sight.** The manager binds as many of the
  service's warm pods as queued tasks could take, in one listing, and lets
  the spares go after a minute; `SANDBOX_WARM_PODS` defaults to `1`.
- **Pod-template mode holds nothing**: it cannot pause, so a task's pod ends
  as one with no key does (a pool pod goes idle, a clean one is deleted),
  whatever the hold timeouts. It stays for kind only.
- **`/v1/dispatch` drops `running_pods`**: a workspace occupies only the
  pods running its tasks or claims, so `occupied_pods` is that number; held
  and idle pods are `holding_pods` and `idle_pods`.

### Added

- **A guarantee lends its idle part** (`lending_limit` in the overrides
  file, 0 by default, ADR 0012). Of a workspace's guarantee, the
  `lending_limit` may be used by other workspaces while it has nothing to
  run; the rest, its reserved part, is always kept. A borrowed pod comes
  back when the borrower's task ends; nothing is preempted. With no
  `lending_limit` the pool behaves as before. `/v1/inventory` lists it.
- **The gateway binds a task token to its sandbox** (`gateway/`, opt-in with
  `GATEWAY_SANDBOX_RESOLVE_URL`): a request is served only from the address
  of the sandbox running the token's task, which the gateway asks the
  sandbox service (`GET /v1/resolve`); the manager writes the task into the
  sandbox's metadata (`sandbox-manager/task`) when its pod picks it up.

### Fixed

- **A replica that stopped refused the calls still sent to it.** Stopped
  (SIGTERM, a rollout, a node drain), a replica handed over and closed its
  listeners at once, while the Service still sent it new connections until
  its endpoints updated; an agent's comment sent then was refused and lost
  (the CLI does not send it again), seen in `e2e.sh failover`. A stopped
  replica is now unready at once and keeps its listeners open for
  `SANDBOX_MANAGER_DRAIN` (5 seconds) from the stop, forwarding what it is
  sent to the next leader; a call that comes while it steps down waits for
  that leader. The handover itself is not delayed. v0.1.0 has the same
  fault.

### Migration

- None. The dispatch record's held pods are read as paused sandboxes (a
  v0.1.0 record's are paused on takeover); its idle pods keep running.

### Pins

- Multica fork: `738d38669` (`security/v0.11.0`), unchanged from v0.1.0.
- Go: `go 1.26.10`, toolchain `go1.27.4`; images built with
  `golang:1.27.4-alpine`. Unchanged from v0.1.0.

### Compatibility

- Multica v0.11.0 backend.
- sandbox service **v0.3.0**: scenarios, failover and company pass against
  it; a held pod is a paused sandbox there, so this version needs the
  sandbox service.
- The release check (docs/RELEASE.md): see the tag's message.
- Security scan of the release (working tree, as the company's scanner):
  `.scratch/v0.2.0-sandbox-service/security-scan-2026-12-07.md`.
- sandbox gateway `gateway/v0.1.0`.

### Deploying

- The manager's runtime in the sandbox service needs a `snapshot` (the
  daemon's home: `workspaces`, `.claude`, `.cache`, `.config`; never
  `.multica`) and no `idle_policy`; size its `warm` for bursts and its
  `paused_ttl` for how long a key keeps its files.
- The manager's pod has `terminationGracePeriodSeconds: 45` (both
  manifests), for the drain after the slowest step-down.

## [v0.1.0] - 2026-12-06

The first version taken into the company, replacing v0.0.1 (which the
company ran with its own patch for Multica v0.11.0; deploy/RUNBOOK.md,
"Replacing v0.0.1 with v0.1.0"). Two manager replicas with a leader, pods
from the sandbox service, the sandbox gateway for locked sandboxes, and the
company's manifests in `deploy/company/`. Two tags cut on the way (v0.1.0
and v0.2.0, never deployed) were withdrawn on 2026-12-06; this v0.1.0 is
not those.

### Added

- Multica v0.11.0: the manager answers the pods' environment reports itself
  and refuses a wake socket handshake that carries an Origin. The model
  picker is answered from `SANDBOX_MODELS`.
- Pod failures classified; when pods cannot start the manager stops claiming
  and reports the pods as broken (`SANDBOX_POD_START_FAILURES`); pods owned
  by a Deployment for Argo CD and cleanup (docs/DEPLOYMENT.md, "Pods and
  their failures", "Pod owner and Argo CD").
- The dispatch record in Postgres (`SANDBOX_DATABASE_URL`, payloads
  encrypted with `SANDBOX_PAYLOAD_KEY_FILE`): a restarted manager knows every
  task it dispatched and its pods; tasks are no longer recovered upstream.
- Two manager replicas, one leader elected in the manager's database (no
  Kubernetes Lease): only the leader talks to Multica and runs the pods.
  Both replicas are Ready and behind the Service: the follower forwards every
  request it gets to the leader (the pods' calls and wake sockets, the
  admin API), at the addresses the leader recorded with its leadership, and
  holds them while nobody leads; so `kubectl rollout status` finishes and
  Argo CD shows the Deployment Healthy. The follower takes over once the
  leader's 15-second lease runs out, or within a second when the leader
  stops. Every write of the dispatch record is fenced by the leader's term.
  `SANDBOX_MANAGER_REPLICA` names a replica (the hostname by default),
  `SANDBOX_MANAGER_REPLICA_HOST` says where the other replica reaches it (the
  pod's IP in the manifests). `deploy/k8s/manager.yaml` runs two replicas
  with `RollingUpdate` 1/0. Measured in kind: 15 s from killing the leader
  outright to the follower leading, under a second for a stop
  (docs/DEPLOYMENT.md, "Two replicas, one leader"; scenarios `failover` and
  `company`).
- `deploy/company/`: what the company applies, a kustomize base and an
  example overlay: the manager (two replicas, pods from the sandbox service,
  `SANDBOX_MODELS` with Claude's three models) and the sandbox gateway (two
  replicas, a PodDisruptionBudget), namespace-scoped objects only and no
  service account token; the SQL of Multica's read-only role and of the
  administrator's key table; for the sandbox service's operators, the
  `multica-locked` runtime with Nexus allowed by `ipBlock` or, in the Istio
  mesh, by hostname, and `check-nexus-egress.py`. Kind deploys the gateway
  from the same base (`deploy/locked/up.sh`) and runs the manager from it in
  the cluster (scenario `company`).
- Pods from the sandbox service (`SANDBOX_SERVICE_URL`,
  `SANDBOX_SERVICE_KEY`, `SANDBOX_SERVICE_RUNTIME`,
  `SANDBOX_SERVICE_INSTANCE`) as an alternative to creating them from
  `SANDBOX_POD_TEMPLATE`. The two modes are exclusive.
- The pod image is `multica-sandbox-pod` (`deploy/Dockerfile.pod`, targets
  `agents`, `fake` and `fake-agents`).
- The sandbox gateway (`gateway/`, its own module and changelog): a task in
  a locked sandbox gets its member's LiteLLM key, git on its issue's
  project's repositories within the member's own GitLab rights (push only
  under `agent/`), and an MCP for merge requests and CI.
- Real agent CLIs in a locked sandbox. The pod image carries what hands the
  task token to them, for a locked runtime's template to name: opencode's
  `opencode-gateway.json` (`OPENCODE_CONFIG`), Claude Code's wrapper
  `claude-gateway` (`MULTICA_CLAUDE_PATH`) and the git credential helper
  `multica-task`, which also serves the daemon's clone behind `multica repo
  checkout` (`deploy/locked/README.md`, "The agent's credential").
- A locked sandbox reaches packages only through a repository mirror, as the
  company does with Nexus, and has no forward proxy: its package managers
  point at the mirror, which serves reads only and refuses `npm publish`.
  Kind runs Verdaccio as the stand-in; `deploy/locked/README.md`, "The
  package mirror", lists what the company's Nexus needs.
- End-to-end scenarios on real pods in kind, in both modes
  (`.claude/skills/verify-sandbox-manager`, `deploy/k8s/e2e`): the
  scenarios, `skills-and-mcp` (a skill and an MCP server bound in Multica
  reach the agent in the pod), `locked` (the locked sandbox behind the
  gateway, LiteLLM's mock model, a real GitLab: `deploy/locked/`,
  `deploy/gitlab/`) and `locked-live` (opt-in: a real model with the
  operator's key).
- This changelog, `docs/RELEASE.md`, and `sandbox-manager -version`.

### Changed

- `SANDBOX_POD_START_TIMEOUT` defaults to `1m` (was `3m`). A pod that does
  not start, an image pull that fails without saying the image is missing
  among them, is now given up after a minute. With pods created from a
  template, a node pulling the pod image for the first time may need more:
  set it there (docs/DEPLOYMENT.md).
- `/readyz` means the replica can serve: 200 on the leader, on a replica
  taking over, and on a follower that reads the leadership from the
  database (`{"status":"follower","leader":...}`); 503 on a follower that
  cannot and while a replica steps down. The leader's problems (no recent workspace
  listing, the dispatch record not written, pods that do not start) no longer
  make it unready, so its pods still reach it; `/readyz` reports them as
  `{"status":"degraded","reason":...}`. The Service no longer publishes
  not-ready addresses.
- The pod tokens of pods from the sandbox service are made with a key of
  their own, derived from `SANDBOX_PAYLOAD_KEY_FILE` (HKDF-SHA256), no
  longer with the payloads' AES key itself. A sandbox an earlier build of
  this version created does not authenticate with this one: delete it
  before upgrading. No release had pods from the sandbox service.

### Fixed

- **A task placed on a pod before a restart or a failover could fail with
  "skill bundle unavailable: ... runtime not found".** A pod that claimed
  before any pod had registered the workspace again with the new manager was
  handed the task, and the daemon's first call for it named a runtime the
  manager did not serve yet. The task now waits until the runtime is served
  (each pod registers again at its next heartbeat). Seen once in
  `restart-before-start`.
- **A task placed on a pod before a restart could fail with "runtime went
  offline before the run started".** Until a pod registers again, the
  restarted manager answers its heartbeat with "runtime not found"; the
  daemon drops that runtime and claims at once for the ones left, and the
  manager handed it the task of the dropped runtime anyway. A claim now gets
  a task only when it names the task's runtime, as from Multica. v0.0.1
  answers claims the same way (inferred from its code; not reproduced on
  it).
- **A short registry outage broke the pods.** A starting pod whose image pull
  failed once (`ErrImagePull`, `ImagePullBackOff`, `RegistryUnavailable`) or
  whose container create failed (`CreateContainerError`) was deleted at once
  and the pods counted as broken, though the kubelet retries both. Such a pod
  now waits for its start timeout; an image that can never be pulled as named
  (`ErrImageNeverPull`, `InvalidImageName`, a pull the runtime answered
  `code = NotFound`) still breaks the pods at once.
- **A task withheld from a pod's claim could fail with that pod.** A claim
  that did not name the task's runtime, or came before the manager served
  it again, got nothing, yet the manager counted the task handed to the
  pod: its lease (at most 2 hours) started, and a pod lost
  then failed a task no daemon had received. The task is now the pod's only
  once a claim carries it; until then a lost pod's task waits for another.
- **On a pod's next task, the daemon's clone through the gateway could use
  the previous task's token and be refused.** The credential helper
  `multica-task` took the token of the newest process that had one, which
  before the agent started (or once a leftover forked again) was a process
  the previous task left running. It now takes only a token of the running
  task: a process whose `TMPDIR` still holds the lock the daemon keeps there
  for the task.
- **A removed workspace could stay draining forever.** Its drain waited for
  every failure report Multica had not taken, which with Multica failing
  them, or with `SANDBOX_POOL_RECONCILE_INTERVAL=0` after one failed send,
  never ended: the workspace's runtime stayed registered. The drain now gives
  up on those reports once its timeout (10 minutes) has passed a second time,
  logs each, and disconnects the workspace.
- **With pods from the sandbox service, one failed listing stayed the pods'
  problem.** The inventory and the dispatch page showed it until a new pod
  got ready, which with every warm pod ready could be never; the next
  listing that succeeds now clears it.

### Pins

- Multica fork: `738d38669` (`security/v0.11.0`, Multica v0.11.0 with the
  company's hardening), the daemon the pod image is built from.
- Go: `go 1.26.10`, toolchain `go1.27.4`; images built with
  `golang:1.27.4-alpine`.
- Test pieces of the locked scenarios: GitLab CE `19.5.8-ce.0` and runner
  `v19.5.2`, LiteLLM `v1.110.2` (`ghcr.io/berriai/litellm-database`),
  Verdaccio `verdaccio/verdaccio:6.11.2` (the package mirror), Claude Code `2.1.330` in the image
  `multica-sandbox-pod:kube-fake-agents`.

### Migration

- `internal/store/migrations`: **00001** (`dispatch_record`: the pods and
  tasks tables), applied at start under an advisory lock. The manager needs
  its own Postgres database and a role that owns it.
- **00002** (`leader`: the one leadership of the replicas, one row).
- **00003** (`leader_addresses`: where the leader is reached, by listener,
  written with each acquisition).

### Compatibility

- Multica v0.11.0 backend.
- sandbox service **v0.3.0**: smoke, scenarios and skills-and-mcp pass
  against it; the `locked` scenarios need its runtime `multica-locked`,
  carried as `deploy/locked/sandbox-service.patch` against v0.3.0.
- The release check (docs/RELEASE.md): see the tag's message.
- Security scan of the release (working tree, as the company's scanner):
  `.scratch/two-services-with-ha/security-scan-2026-12-06.md`.
- sandbox gateway `gateway/v0.1.0`.

### Deploying

- From v0.0.1: see "Upgrading" under v0.0.1 below.
- `deploy/k8s/manager.yaml`: two replicas, `RollingUpdate` with
  `maxSurge: 1` and `maxUnavailable: 0`, readiness every second, the Service
  without `publishNotReadyAddresses`, and `SANDBOX_MANAGER_REPLICA_HOST`
  from `status.podIP`; the replicas reach each other on the pod port 8790.
  The admin API is each pod's loopback: port-forward to the leader's pod. A readiness alert on the manager no
  longer fires for its problems: watch `/readyz`'s `status`, the inventory
  or the dispatch page.
- A locked runtime is opt-in: its template names the image's gateway
  wiring (`deploy/locked/README.md`, "The agent's credential").

## [v0.0.1] - 2026-11-16

Tagged after the fact (2026-12-06) on `733d37f`, the head of `main` before
the stack described under Unreleased, so the first design has a name. The manager
and the pods' sandbox service were one program, with no database and no
high availability.

### What it was

- One process: the manager claims Multica tasks as the one daemon Multica
  sees, and its in-process sandbox service (`internal/sandbox`) creates the
  pods through the Kubernetes API from a pod template (ADR 0009), watches
  them and deletes them. One task per pod; pool and clean runtimes; fair
  sharing, a pod budget, warm pods and idle lifetime in the policy.
- No database: a restarted manager rebuilt its state from the pods
  themselves.
- One replica (`replicas: 1`, `Recreate`): no failover.
- Multica **v0.6.4**, the daemon protocol pinned to it.
- Pod image `multica-sandbox-pool` (`deploy/Dockerfile.pool`); manager image
  `multica-sandbox-manager`; a simulated pod side `devpool` for development.
- Earlier designs (inside the Multica repository, with per-task LiteLLM keys,
  a git/MCP gateway in the manager, GitOps pods and a supervisor) are not in
  this repository's history (ADR 0002, 0005, 0006).

### Pins

- Multica `v0.6.4`; Go `go 1.26.10`, images built with
  `golang:1.27.3-alpine`.

### Upgrading

- Replace it rather than upgrade it: deploy/RUNBOOK.md, "Replacing v0.0.1
  with v0.1.0". What changes: Multica v0.11.0 only; a Postgres database for
  the dispatch record (`SANDBOX_DATABASE_URL`, `SANDBOX_PAYLOAD_KEY_FILE`);
  the pod image `multica-sandbox-pod`; pods from the sandbox service; two
  replicas with a leader; the manifests in `deploy/company/`.

[Unreleased]: https://github.com/Comet0322/multica-sandbox-mgr/compare/v0.6.0...HEAD
[v0.6.0]: https://github.com/Comet0322/multica-sandbox-mgr/compare/v0.5.1...v0.6.0
[v0.5.1]: https://github.com/Comet0322/multica-sandbox-mgr/compare/v0.5.0...v0.5.1
[v0.4.0]: https://github.com/Comet0322/multica-sandbox/compare/v0.3.0...v0.4.0
[v0.3.0]: https://github.com/Comet0322/multica-sandbox/compare/v0.2.2...v0.3.0
[v0.2.2]: https://github.com/Comet0322/multica-sandbox/compare/v0.2.1...v0.2.2
[v0.2.1]: https://github.com/Comet0322/multica-sandbox/compare/v0.2.0...v0.2.1
[v0.2.0]: https://github.com/Comet0322/multica-sandbox/compare/v0.1.0...v0.2.0
[v0.1.0]: https://github.com/Comet0322/multica-sandbox/compare/v0.0.1...v0.1.0
[v0.0.1]: https://github.com/Comet0322/multica-sandbox/releases/tag/v0.0.1
