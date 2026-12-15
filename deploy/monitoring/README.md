# Dispatch monitoring

Scrape **each replica** on its existing private admin listener at
`GET /metrics`. Keep the admin listener and every port forward private.
The pod API has no metrics route. The example uses the local e2e manager
on 127.0.0.1:8797. Run `prometheus --config.file=deploy/monitoring/prometheus.yml --web.listen-address=127.0.0.1:9091`.
For HA, replace the example target with a separate private target per
replica, for example two loopback port forwards to individual pods. A
load-balanced Service hides leadership changes. Use one job per deployment
and update the rule selectors if changing the job name. Route alerts through
your own Alertmanager. Service metrics on :9090 cover the other side of
the API, including quota and pod creation details.

## Reading the signals

All names below have the `sandbox_manager_` prefix.

* `leader` is local. Followers expose zero and omit dispatch series.
  Scrape failures show in Prometheus `up`. Check leadership and database
  connectivity if the sum differs from one for a minute. `healthy`
  reflects workspace sync, dispatch store and broken startup state.
* `queued` counts upstream queued work. `waiting` also includes locally
  claimed work awaiting handoff. `oldest_wait_seconds` uses upstream
  creation or local claim time, whichever describes the current state.
  `leased` includes handed work. A quiet queue has zero age.
* Compare `pod_budget`, `pods_live`, `pods_starting` and `pods_dispatchable`.
  Dispatchable counts warm and idle pods with fresh matching runtimes,
  restricted to waiting workspaces during a backlog. Running issue owners
  may still accept siblings. Quotas and affinity can further limit placement.
* `blocked{reason}` requires waiting work and no ready spare. With a wait
  over two minutes sustained for a minute, inspect `/dispatch`. For
  `capacity`, check occupied slots, per-issue limits, Kubernetes quotas,
  scheduling and sandbox-service events. For `registration`, check daemon
  startup, heartbeat, workspace membership and offered providers. For
  `service`, check API availability, throttling and client permissions.
  For `store`, check Postgres and leadership. Queue age over ten minutes for
  two minutes also alerts with spare supply. Tune for expected task length.
* `service_errors_total{operation}` counts failed calls.
  `retry_seconds{operation}` gives remaining list/create cooldown.
  Successful listing does not clear a create error. Backoff starts at
  two seconds, doubles to one minute and honors longer Retry-After values.
  A failed batch stops immediately. Recovery starts at one create per
  listing and adds one per successful batch. Accepted starts failing before
  registration back off separately. A timed-out create retains its nonce,
  token and payload within the process. A listing can confirm it before
  retry. On restart adoption lists and discards unheld sandboxes. Service
  v0.5.1 keeps client-scoped idempotency records for one day.
* `registration_failures_total` counts rejected or empty registrations.
  Divide the five-minute rate of `registration_seconds_sum` by that of
  `registration_seconds_count` for mean registration request duration.
  A valid token alone never establishes readiness. Each runtime needs
  registration and heartbeat within 60 seconds (four stock intervals).
  A new leader or resumed generation requires registration again.
  Undelivered tasks stay in the dispatch record through outages and are
  reconciled against upstream cancellation. There is no manager-side
  release or retry of a running task. Upstream timeouts still apply.

## Reproduce the fault checks

Use a fresh **disposable** kind cluster named `rel-*` and separate
kubeconfig. These checks remove the local multica runtime's pods and
temporarily limit sbx-a and sbx-b. Never run on a shared cluster.
Install Prometheus 2.53 or later on PATH. Use the repository's fake pod
built from Multica security/v0.11.0, sandbox-service v0.5.1 dev deployment
and the remote scenario settings in ../k8s/e2e/README.md.
With `E2E_ADMIN_KUBECONFIG`, `E2E_ADMIN_CONTEXT`, `E2E_KUBECONFIG`,
`E2E_DEV_STATE` and `E2E_SANDBOX_SERVICE_KEY_FILE` set for that cluster,
forward sandbox-system/svc/sandbox-service to 127.0.0.1:18090 from 8080.
Run from the checkout with the default manager and Multica ports free.

```sh
export E2E_SANDBOX_SERVICE_URL=http://127.0.0.1:18090
export E2E_SANDBOX_SERVICE_RUNTIME=multica
for mode in service registration capacity; do
  deploy/k8s/e2e/reliability.sh "$mode" || exit 1
done
```

The fixture holds daemon pickup until the first task is placed, removes
that sandbox and submits a second issue. It injects a create timeout,
429 and list 503, an unserved workspace on authenticated registration,
or real ResourceQuota. It checks queue ownership, retry spacing, one
execution comment and lease per issue, and restored spare capacity.
It runs local Prometheus on 127.0.0.1:19091 with accelerated evaluation
and alert durations. The query checks firing and resolution without
external notifications. Each run saves blocked.metrics and recovered.metrics
in its printed state directory. Delete the disposable cluster after testing.
