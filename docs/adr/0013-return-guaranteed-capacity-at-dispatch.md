# Return guaranteed capacity at compatible dispatch opportunities

ADR 0012 allows a lender's idle share to run other work. In the company deployment two Manager replicas share one fenced dispatch record and take pods from sandbox-service v0.8.0. A replacement takes time to register. Counting it as service can give a borrower the next usable pod, even on another runtime. Conversely, ignoring it can retire a second idle pod for the same task. Both waste capacity in a full pool.

## Decision

Keep the existing configuration, dispatch record and service API. Apply these rules on the leader.

1. Respect the physical pool and runtime limits. A paused hold preserves its owner and files without using a live slot. A running owner can take compatible siblings up to its task slots. Recheck the actual key and routing after claim. Keep already claimed work and its resume path ahead of new work.
2. Enforce the workspace quota across backings. Scale guarantees to budget as before. A workspace with uncovered work, a task waiting for placement or unread pending lists keeps its effective guarantee. Otherwise it keeps the smaller of the effective guarantee and the configured guarantee less the lending limit. Do not admit new borrowing into that room. A reserved slot is an accounting constraint. Immediate service also needs an available pod registered for that workspace and kind.
3. Put tenants below their effective guarantee first. Within a class, order by increasing `(occupied + attributed starts - guarantee + 1) / weight`, then oldest head and stable tenant and kind order. A CPU replacement must not move a returning lender behind a borrower for a GPU job. The CPU pod itself cannot serve that GPU job.
4. Prefer the eligible owner, then a compatible tenant idle pod for reusable work, then compatible warm supply. Match queued kinds on the physical backing, keeping the selected target first and leaving flexible pods for work with fewer options. Count a shared issue owner once on that backing. Probe the pool before retiring an idle pod, even at the cap. Retry a miss in the same round if fewer pods are starting on that backing. Skip an unregistered target and keep looking.
5. If no usable pod is available, reclaim only for uncovered demand. Pause a lingering pod or retire eligible idle capacity on the same backing. A start without a beneficiary normally defers reclamation. Allow another retirement only when even all those starts together fall short of the smaller of the guarantee gap and usable demand. Leave running tasks alone.
6. A registration with known demand schedules an extra serialized claim round. Coalesce callbacks for 5 ms from the first notification without delaying ticks or completions. Each round rechecks eligibility and flushes the record. Normal ticks continue if the daemon never registers. A failed claim releases its tentative slot. The durable handoff and leadership fences still apply before delivery.

| State | Guarantee and quota | Physical capacity |
|---|---|---|
| Running or placed on a pod | Counts once per occupied pod. A waiting task also consumes quota until placed. | One live pod even with siblings |
| Claim outstanding | Holds the selected pod against guarantee and quota, with no second charge for a running owner | Same live pod |
| Replacement starting | Limits further retirement and affects weighted order. Provides no occupied guarantee or new claim. | One live slot on its own backing |
| Ready and unclaimed | No occupancy. Registration, owner and kind determine whether it can cover a request. | One live slot |

## Evidence and limits

The registration and parallel return regressions failed on `9f670bf`. The cross-backing regression failed before `5527286`. With quota one, a GPU claim in flight blocks a second claim and further reclamation when CPU capacity arrives. An empty GPU result permits another decision.

The paired runs used separate private clusters. Timings include asynchronous service and shared host effects. The fixed `contention` plan has 302 tasks, 9,102.18 pod-seconds, budget 10, warm target 2, 5 s startup and a leader kill at +480 s. Each valid second in [135, 600) with a queue counts. The independent oracle keeps max(reserved, running) for a workspace without a queue, grants effective guarantees to the rest, then distributes remaining capacity by weight up to demand and quota. For each workspace at least 95% of samples must have |occupied − entitlement| ≤ 1 and the absolute signed mean must be ≤ 0.5. Maximum queue-to-claim wait is 360 s except E at 600 s.

| Workspace | Within one at 9f670bf → 5527286 | Candidate mean | Maximum wait in seconds |
|---|---:|---:|---:|
| A | 98.05% → 245/266 (92.11%) | −0.357 | 68.38 → 69.69 |
| B | 93.06% → 377/406 (92.86%) | −0.350 | 512.96 → 512.76 |
| C | 99.10% → 440/440 (100%) | −0.029 | 490.06 → 469.41 |
| D | 93.53% → 162/184 (88.04%) | −0.336 | 57.26 → 61.90 |
| E | 91.87% → 263/282 (93.26%) | −0.125 | 623.57 → 626.21 |

**The original acceptance gate fails.** These are individual runs with the same planned arrivals and durations. Timing varies. A, B, D and E missed the 95% threshold. B, C and E exceeded their maximum waits. All 302 tasks ran exactly once with no failures or interruptions. Live pods peaked at 10 and C peaked at 2. No reserved capacity was breached in 1,097 samples. The last completion was at +1,095.35 s, 447.61 s after the last arrival (limit 480 s). Takeover took 15.70 s (limit 20 s).

The longest wait for a reserved slot was 1.0/30 s (observed/limit). The longest return of a lent slot took 11.0/70 s across ten requests. The longest wait for the next claim while below entitlement was 27.9/90 s.

In the candidate's scoring window, 135 claims succeeded. None of the low samples had unbound warm supply. At +258.983 s B took a sixth pod while A had no queue and C was capped. A's subsequent backlog changed the target at +262 s with all ten busy. At +281 s D needed a pod. C reused its own idle pod at +286.878 s. The replacement became ready at +290.983 s and D requested it 2 ms later. E's first retirement at +305.382 s led to an E claim at +310.993 s. Its seven high samples came from a falling target with no new E claim. Two warm claims went to E before C and B registered on those pods by 0.646 and 0.139 ms. A tick can still race registration. Delaying all ticks would charge every dispatch for a possible future registration.

## What can still be met after +600 s?

Freeze the observed prefix through +600 s. In this one-slot profile each claim consumes a slot through completion, including while waiting to start. Use each task's recorded Multica creation second plus 360 s (B and C) or 600 s (E) as its last allowed claim time. B arrivals span +4 to +647, C +32 to +599 and E is the +300 burst. Include only jobs due by the cutoff being tested. For each such job with planned duration `p` and observed start `s`, give full credit for elapsed service. Assume zero future startup, registration and failover cost.

```text
remaining = max(0, p - max(0, 600 - s))
required = sum(remaining) - sum(the m largest remaining values)
shortfall = required - m * (deadline - 600)
```

At most `m` claims can still be unfinished at that deadline. Dropping the largest remaining jobs gives the most optimistic bound, even if those jobs would have arrived too late to run first.

* All 56 C jobs are due by +959. With quota two, dropping two leaves 847.72 pod-seconds against 2 × 359 = 718, a shortfall of **129.72**.
* By +901, 80 B, 49 C and 50 E jobs are due. A retains at least one of ten slots, so even ignoring D and allowing nine unfinished jobs leaves 2,831.57 pod-seconds against 9 × 301 = 2,709, a shortfall of **122.57**.

The sets overlap. Do not add the deficits. These are necessary conditions for this prefix only. A different schedule must recover service earlier or change the resource or wait contract. Replay found no higher-ranked registered eligible tenant passed over on the selected pod. That does not prove all earlier schedules infeasible. For an earlier-dispatch candidate, rerun the same pinned plan and all original gates, verify the per-issue arrivals and durations with `python3 "$FIXTURE/validate.py" "$BASE_RESULTS" "$RESULTS"`, then recompute both bounds with `python3 "$FIXTURE/deadline.py" "$RESULTS"` against the new start times. A nonpositive bound alone does not establish a pass.

## Alternatives and rollback

A one-second policy model with the same 302 arrivals and service times isolates the choices below. It models registrations together at readiness and omits failover and real hold/resume traffic. It is diagnostic only. Utilization counts planned service overlapping the 465-second window divided by 4,650 pod-seconds.

| Model | Within one in A–E order (%) | Maximum waits in A–E order (s) | Utilization |
|---|---|---|---:|
| Current | 96.17 / 97.73 / 100 / 83.17 / 95 | 70 / 463 / 470 / 66 / 641 | 90.49% |
| Protect one registered warm for D while it occupies none | 86.65 / 91.40 / 100 / 99.44 / 95.33 | 69 / 479 / 462 / 62 / 647 | 89.88% |
| Limit non-guaranteed reclamation while a pod starts | 92.99 / 95.45 / 100 / 89.81 / 92.33 | 67 / 462 / 475 / 63 / 639 | 90.92% |
| Compensate recent use | 94.54 / 96.98 / 99.78 / 94.15 / 97 | 66 / 434 / 469 / 60 / 673 | 91.01% |

The protected pod was held for 172 warm pod-seconds. No additional borrower idle pod qualified for early retirement while D lacked both ready and starting supply. Compensation subtracted the last 60 seconds of queued entitlement less actual service divided by 60, clipped to ±1 pod, from the shared ranking numerator. Empty queues reset credit. This shifted delay to E and would require a recovery policy for history. Neither policy satisfies all gates. Do not silently reserve capacity, increase quotas or preempt work. A change to guaranteed ready headroom needs an explicit lending and capacity decision. Roll back the Manager binary to restore the prior scheduling behavior. No data or configuration migration is required.

## Reproduction

Tested Manager `552728603e6cd49808cf2986b3e7b68b15fc27ff` with sandbox-service `15e675d69476de54798649fe249581ef73abbb56`. With the verification prerequisites and the paired run's external fixture directory in `FIXTURE`, run

```sh
go test -race ./internal/core ./internal/policy -count=10 -run 'ReturningLender|Replacement|WarmCoverage'
V=.claude/skills/verify-sandbox-manager/scripts
"$V/go-checks.sh"
SANDBOX_SERVICE_FENCING=required "$V/e2e.sh" scenarios
E2E_DUAL_RUNTIME=1 SANDBOX_SERVICE_FENCING=required "$V/e2e.sh" failover
bash "$FIXTURE/run-fixed" 552728603e6cd49808cf2986b3e7b68b15fc27ff
```

The Go checks included PostgreSQL. Template smoke and all nine scenarios passed. The required-fencing service suite passed 13/13. The company base took over in 1.63 s and completed six rollout tasks exactly once. Dual-runtime failover took 14.72 s. All nine leases fell within their replica’s leadership across five non-overlapping terms. These private kind runs used the dev fake-agent template for the additional runtimes and tested routing and recovery only. Registration, capacity and service fault checks recovered with one execution per task. The service fault used the fixture’s proxy patch to intercept fenced creates as well as ordinary creates.

The fixed fixture pins duration by issue and follow-up and instruments policy calls in a disposable checkout. Its plan SHA-256 is `395ea658b22002f519fe2b8dfc62da0f6e1b4a92bb1a91574ac2adfcb681567a`. Run `bash "$FIXTURE/rerun-offline"` from the tested checkout for the diagnostic models. The stock `e2e.sh load contention` uses the same profile but does not pin those durations to individual issues.
