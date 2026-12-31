# Return guaranteed capacity at compatible dispatch opportunities

ADR 0012 allows a lender's idle share to run other work. In the company deployment two Manager replicas share one fenced dispatch record and take pods from sandbox-service v0.8.0. A replacement takes time to register. Counting it as service can give a borrower the next usable pod, even on another runtime. Conversely, ignoring it can retire a second idle pod for the same task. Both waste capacity in a full pool.

## Decision

Keep the existing configuration, dispatch record and service API. Apply these rules on the leader.

1. Respect the physical pool and runtime limits. A paused hold preserves its owner and files without using a live slot. A running owner can take compatible siblings up to its task slots. Recheck the actual key and routing after claim. Keep already claimed work and its resume path ahead of new work.
2. Enforce the workspace quota across backings. Scale guarantees to budget as before. A workspace with uncovered work, a task waiting for placement or unread pending lists keeps its effective guarantee. Otherwise it keeps the smaller of the effective guarantee and the configured guarantee less the lending limit. Do not admit new borrowing into that room. A reserved slot is an accounting constraint. Immediate service also needs an available pod registered for that workspace and kind.
3. Put tenants below their effective guarantee first. Within a class, order by increasing `(occupied + attributed starts - guarantee + 1) / weight`, then oldest head and stable tenant and kind order. A CPU replacement must not move a returning lender behind a borrower for a GPU job. The CPU pod itself cannot serve that GPU job.
4. Prefer the eligible owner, then a compatible tenant idle pod for reusable work, then compatible warm supply. Match queued kinds on the physical backing, keeping the selected target first and leaving flexible pods for work with fewer options. Count a shared issue owner once on that backing. Probe the pool before retiring an idle pod, even at the cap. Retry a miss in the same round if fewer pods are starting on that backing. Skip an unregistered target and keep looking.
5. If no usable pod is available, reclaim only for uncovered demand. Pause a lingering pod or retire eligible idle capacity on the same backing. Apply each unassigned start once on its backing, first to guarantees and then to weighted demand. Beyond the guarantee, if unassigned starts still leave a shortfall, retire only surplus idle capacity from another tenant without demand. Protect the donor’s aggregate reserve and match its queued issues to compatible registered pods before selecting a victim. Leave running tasks alone.
6. A registration with known demand schedules an extra serialized claim round. Coalesce callbacks for 5 ms from the first notification without delaying ticks or completions. Each round rechecks eligibility and flushes the record. Normal ticks continue if the daemon never registers. A failed claim releases its tentative slot. The durable handoff and leadership fences still apply before delivery.

| State | Guarantee and quota | Physical capacity |
|---|---|---|
| Running or placed on a pod | Counts once per occupied pod. A waiting task also consumes quota until placed. | One live pod even with siblings |
| Claim outstanding | Holds the selected pod against guarantee and quota, with no second charge for a running owner | Same live pod |
| Replacement starting | Limits further retirement and affects weighted order. Provides no occupied guarantee or new claim. | One live slot on its own backing |
| Ready and unclaimed | No occupancy. Registration, owner and kind determine whether it can cover a request. | One live slot |

## Historical evidence at ten pods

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

## Twenty live pods in two namespaces

The original ten-pod result above remains the historical control. The [20-pod example](../SHARED-NAMESPACES.md) uses one runtime, with ordered soft caps and Kubernetes pod quotas of 15 and 5. The company template uses `multica-locked`. The isolated kind test used the dev `multica` template and fake agent with the same placement and fencing. Neither the defaults nor the release thresholds changed.

At Manager `0efa4fd4747c185b637600d62ef81a42603d841d` with sandbox-service v0.8.0 and required fencing, 21 independent 80-second jobs tested saturation. The first 15 service pod rows were in ns-a, the next five in ns-b. Manager inventory, service live rows and the Kubernetes watch each peaked at 20. Both quotas rejected one more pod in server-side dry runs. There were 53 successful samples with 20 running and one queued. The follower restored 20 tasks after the leader kill and took over in 14.49 seconds. The first release and the 21st claim on that pod were 26.941 ms apart. All 21 finished once.

### Paired results at 20

Each cell reports samples within one pod / qualifying samples, hit rate, signed mean and maximum wait in seconds. Control ran at `0efa4fd`. Reuse ran at `2637728a4af498758a155f44a9f0ca5ff1aaeb03` with observation hooks. Both fixed profiles selected pool only. The later shared-clean guard is inactive in that configuration. The idle-reuse policy was checked against both captured decision streams and in the separate dual-kind service scenarios.

| Workspace | 5 s control | 5 s reuse | Service control | Service reuse |
|---|---:|---:|---:|---:|
| A | 72/104 69.23% / -1.337 / 12.50 | 67/114 58.77% / -1.412 / 22.44 | 59/67 88.06% / -0.927 / 15.25 | 38/57 66.67% / -1.233 / 13.99 |
| B | 142/288 49.31% / -1.311 / 122.45 | 151/286 52.80% / -1.406 / 130.47 | 67/315 21.27% / -2.620 / 242.48 | 62/305 20.33% / -2.943 / 267.07 |
| C | 442/442 100.00% / -0.004 / 309.03 | 442/442 100.00% / -0.004 / 308.61 | 442/442 100.00% / -0.002 / 353.38 | 440/440 100.00% / -0.002 / 313.14 |
| D | 68/81 83.95% / -1.059 / 23.45 | 54/74 72.97% / -1.171 / 19.60 | 48/103 46.60% / -1.286 / 32.80 | 67/97 69.07% / -1.265 / 29.97 |
| E | 167/256 65.23% / -0.162 / 271.50 | 145/264 54.92% / +0.049 / 279.46 | 151/285 52.98% / -1.576 / 340.46 | 136/283 48.06% / -1.182 / 337.87 |

All four runs failed the original share test. Only C passed both share conditions in every run. The other hard gates passed. Each sent 302 arrivals and completed all 302 exactly once with no running job interrupted, manager peak 20, C peak 2 and no reserved-capacity violations. Both service runs also peaked at 15 + 5 in the watch and service records. The 20-pod wait limits are still 360 s for A–D and 600 s for E.

| Seconds except utilization | 5 s control | 5 s reuse | Service control | Service reuse |
|---|---:|---:|---:|---:|
| Reserved / 30 | 0.7 | 0.6 | 0.6 | 1.0 |
| Loan return / 70 | 5.5 | 6.6 | 13.8 | 3.6 |
| Next claim below share / 90 | 28.7 | 29.7 | 55.4 | 52.9 |
| Leader takeover / 20 | 14.4 | 14.4 | 14.2 | 15.7 |
| Drain from last arrival / 480 | 287.06 | 287.20 | 331.59 | 290.71 |
| Running / 20 in scoring window | 75.11% | 75.14% | 66.46% | 66.61% |

In service reuse, C reclaimed idle pods at +709.815, +711.552 and +733.020 s while replacements waited. Neither service run showed this sequence in the scoring window. Do not attribute the change in share scores or the entire reduction in C wait to the fix. In the reuse window, 373 of 398 samples more than one pod below share had starts but no warm or own idle pod. In all seven warm claims below the first eligible queue in the ordering, the first workspace had yet to register on the selected pod. Its registration followed by 0.37–9.30 ms. Waiting for all tenants could stall indefinitely if a daemon never registers.

For the paired contention runs we kept the ten-pod workload, warm target 2, C quota 2, guarantee and lending rules, hold times, leader kill, scoring window and all thresholds. We set the profile budget and independent oracle to 20. The simulated backend has a five-second start. On the real backend the fake agent sleeps for the same duration per issue and follow-up. Pod creation, shutdown, snapshot restore, registration and daemon overhead take actual elapsed time.

### Idle reuse while a previously claimed task waits

In the real control, after the scoring window, C had 16 queued tasks and two registered idle pods of its own at +719.43 s. Three previously claimed tasks awaited replacements. The runtime-wide replacement check skipped C before looking for its idle pods. During drain C had queued work below quota and idle pods for 56 sampled seconds (84 idle pod-seconds). No identical block was observed during the scoring window. That count describes opportunities to check readiness, not guaranteed service saved.

Keep existing placements first. While a replacement waits, allow a confirmed queue to reuse its own compatible idle pod after the quota, reservation, registration and owner checks. Do not take warm or lingering capacity through this exception. A pending key can be missing or change before claim. When the backing also supports clean work and a shared key is possible, an unrelated idle pod cannot safely host every possible result. Keep the previous fallback on that backing. A clean runtime on a different backing does not impose that restriction. The first compatible replacement still goes to waiting work.

The directed test failed on `0efa4fd`. At `a3859ca` two claims could still be stranded on a shared pool/clean backing. The serial core test reproduces this with an issue hint, an omitted key and a changed hint. The fix in `f6c532811f0607436feb7e4a8bd19c0b403ca285` shares the placement eligibility rule. Test with `go test -race ./internal/core ./internal/policy -run 'ReplacementAllowsOnly|IdleWhile|WaitingReplacement' -count=25`.

### Capacity trade-offs

The real control encountered Kubernetes quota refusals during deletion. In v0.8.0 the service skips a namespace for 30 seconds after a refusal. In ns-a quota showed 14/15 at +419 s and the next successful create was at +440.585 s. In ns-b the corresponding events were 4/5 at +439 s and create at +461.577 s. In another case, 30.077 s of a 34.670 s request-to-ready interval elapsed before creation. Service warm replenishment was disabled. A quota-aware retry could reduce this delay but cannot explain the failures with a fixed five-second start.

A separate five-second trial allowed one extra idle retirement for uncovered shared demand while an unattributed start was pending. E improved from 65.23% to 74.12% within one while D fell from 83.95% to 67.69%. A, B and C reached 68.75%, 48.77% and 100%. We discarded that policy. The oracle assigns a share of the entire budget as soon as demand is visible. Replacing a tenant-bound pod takes time and another tenant cannot inherit its files. More ready capacity within 20 would reduce the capacity available for running jobs. No fixed reservation, preemption or threshold change was introduced.

A separate simpods run at `f6c5328` set start and resume delay to 1 ns. During scoring, median time to registration was still 2.009 s on create and 0.004 s on resume. A–E scored 73.03%, 56.04%, 100%, 85.19% and 60.81%. E had 75 samples above share by more than one. Faster supply alone did not pass. Two simultaneous registrations can trigger just one successful claim before the next event. A directed core test reproduced this, but the paired service runs did not establish it as a material contributor. The experiment to add a second claim round remains outside the policy.

### Shared demand when anonymous starts exist

At +350.014745 s in the service reuse trace, the Manager counted 20 live pods. B occupied two and needed eleven more on this backing. Two starts had no assigned tenant. A and D had empty queues and six and two idle pods respectively. The guarantee-only condition stopped at B's guarantee of zero. Even after accounting for both starts there was work within its weighted share. Replaying the same 8,947 events and changing only the decision at event 8,948 in `1158100.jsonl` changed no action to one idle retirement. The replay establishes an opportunity, not the outcome of later events.

The Manager now uses the following rules when deciding whether to retire an idle pod while an unassigned start is in progress.

1. Match active claims, same-backing issue owners and compatible idle and warm supply before counting usable demand. Charge an assigned replacement on that backing once. Earlier queues in the same round consume anonymous starts on that backing once, including when several kinds share it. A start still cannot take a task.
2. Give the guarantee shortfall first priority. For shared work initialize each tenant at the greater of its actual occupied pods (including claims in flight) and the capacity it keeps. Divide only the remainder by the existing weighted order, capping demand at quota. A quota reduction cannot free a running pod. Subtract assigned starts across backings from the tenant's weighted shortfall, while checking local demand on the requested backing. Inventory reports the weighted target without making current excess a continuing entitlement.
3. For this extra shared reclamation take only an unclaimed idle pod from a different tenant with no demand. Do not pause a lingering pod for it. Retain usable idle supply for a tenant's effective kept capacity after subtracting occupancy. A different runtime, an unavailable registration or an unready start cannot substitute for the last compatible idle pod. Normal idle expiry and completion continue.

The initial experiment at `25f0832284716bd8240528f3bcbd03c019f81f20` could allocate A only two slots when it already ran three. With five slots, D keeping one idle and a single start, B could use only the start. The experiment retired D's idle pod. At `83c8bc1686a558f607448eed40145590f74678e3` the regression keeps it for D, B receives the start, and the +350.014745 s case still retires one lendable pod.

The per-kind check at `83c8bc1` could protect D's single reserved slot twice. D had two idle pods, one for p and one for q. B was owed a loan and had a p task. Neither idle pod was released. At `6a604831312827256a282645557a685dba02182b`, match D's known queued work first. A pod can cover only one reservation. To return an uncovered guarantee, a ready pod on another backing may count toward D's aggregate reserve. Only the backing that B can use may supply the retirement. With both on the same backing, keep p and release q unless D has queued q work. With separate backings, return p if D can still use q. If q is unavailable, keep the only ready p.

Counting queue entries directly at `6a60483` could still reserve both p pods for two tasks sharing an issue, at the expense of the only q pod. An active p owner accepting a sibling caused the same error. At `27cf96c3f453f8cb51facf2bab45c5ceac47fe1d`, idle matching and provisioning use the same queued demand calculation. The tenant, physical backing and shared issue identify one demand. An in-flight claim covers the corresponding queue head before matching remaining siblings. A held issue may need resume capacity without needing another idle pod for its files. The idle calculation filters out work that cannot reuse a tenant pod.

At `27cf96c`, choosing a kind before matching an issue could discard its only usable idle pod. For example, an issue queued for p and q could use q on y, while x served only r. A lender requesting r must get x back. At `2e6d56150765b99cd0c00464beb1e62564a38084` a logical demand retains both options until it is matched. An earlier match can move to another eligible pod so that another issue can run. An outstanding claim tracks the expected task by priority, age and ID across list refreshes. The actual claim response determines ownership. A restored waiting task already represents its issue. Two kinds cannot both consume the same idle pod, and the same clean-work restriction applies during matching and placement.

The estimate and the actual claim must agree. At `2e6d561`, if idle x took p and q and idle y took only p, the first p claim could take the newer x. The q claim then retired y. At `7a0bb7f4677efa0bad498d4470d4772f96f2860e` the selected head keeps its kind and the claim uses the compatible matching of idle and warm supply. The first p runs on y and q on x, independent of idle order. A warm match that preserves an idle pod for another issue is honored after the owner checks if the hinted work really arrived. An idle reuse exception cannot consume a warm replacement.

These diagnostic runs use the same units as the paired results. The fixed profile uses only one kind.

| Workspace | 25f0832 simulated | 25f0832 service | 83c8bc1 service | 27cf96c simulated | 27cf96c service | 2e6d561 service | 77d1d9f service |
|---|---:|---:|---:|---:|---:|---:|---:|
| A | 72/106 67.92% / -1.140 / 21.92 | 86/166 51.81% / -1.531 / 26.14 | 91/174 52.30% / -1.536 / 25.99 | 88/113 77.88% / -1.181 / 12.99 | 97/137 70.80% / -1.305 / 21.85 | 73/156 46.79% / -1.553 / 25.18 | 55/165 33.33% / -2.175 / 40.25 |
| B | 149/288 51.74% / -1.299 / 116.95 | 114/314 36.31% / -2.044 / 246.47 | 95/314 30.25% / -2.150 / 215.68 | 156/284 54.93% / -1.256 / 111.71 | 107/311 34.41% / -2.119 / 216.25 | 115/313 36.74% / -1.742 / 234.12 | 69/309 22.33% / -2.317 / 234.41 |
| C | 441/441 100.00% / -0.004 / 310.47 | 441/441 100.00% / -0.002 / 312.67 | 439/439 100.00% / -0.014 / 313.58 | 439/439 100.00% / -0.005 / 310.97 | 441/441 100.00% / +0.000 / 325.17 | 442/442 100.00% / -0.002 / 311.90 | 442/442 100.00% / +0.000 / 329.84 |
| D | 49/60 81.67% / -0.962 / 22.00 | 48/72 66.67% / -1.198 / 21.34 | 77/122 63.11% / -1.366 / 48.04 | 52/66 78.79% / -1.185 / 23.74 | 48/106 45.28% / -1.510 / 19.41 | 72/105 68.57% / -1.241 / 22.83 | 71/136 52.21% / -1.673 / 45.73 |
| E | 190/264 71.97% / +0.056 / 280.06 | 160/284 56.34% / -0.358 / 313.23 | 86/276 31.16% / +0.123 / 294.10 | 185/251 73.71% / +0.184 / 268.79 | 165/283 58.30% / -0.106 / 297.81 | 174/285 61.05% / -0.562 / 329.77 | 71/255 27.84% / +0.424 / 270.19 |

| Manager | Reserved / 30 s | Loan / 70 s | Next / 90 s | HA / 20 s | Drain / 480 s | Running / 20 | Failed checks |
|---|---:|---:|---:|---:|---:|---:|---|
| 25f0832 sim | 1.2 | 5.2 | 24.6 | 13.9 | 287.43 | 76.02% | weighted share |
| 25f0832 | 0.6 | 8.5 | 47.0 | 15.3 | 290.09 | 70.54% | weighted share |
| 83c8bc1 | 1.2 | 7.8 | 60.0 | 15.9 | 291.53 | 70.51% | weighted share |
| 27cf96c sim | 1.0 | 6.7 | 29.6 | 15.6 | 288.51 | 76.23% | weighted share |
| 27cf96c | 1.4 | 17.4 | 55.9 | 14.1 | 300.69 | 71.23% | weighted share |
| 2e6d561 | 0.6 | 18.2 | 39.0 | 14.5 | 289.01 | 70.68% | weighted share |
| 77d1d9f | 1.4 | 24.7 | 58.0 | 14.2 | 304.14 | 69.35% | weighted share |

All seven runs completed 302 of 302 tasks exactly once. On the service runs Manager, service and Kubernetes watch peaks were 20, with 15 in ns-a and five in ns-b. C never exceeded two. No running task was interrupted. On the `2e6d561` recording, `7a0bb7f` agreed through the scoring window (14,593 calls). At +621.514 s it selected a different idle pod of the same donor A. We therefore ran the complete profile again on `77d1d9f`. Replaying its 22,877 recorded policy calls reproduced all decisions.

At `7a0bb7f4677efa0bad498d4470d4772f96f2860e` the standalone saturation test passed again. Creation order was 15 in ns-a, then five in ns-b. Both dry-run admissions above the quotas failed. Manager, service and the watch each peaked at 20. There were 57 samples with 20 running and one queued. The follower restored all 20 after a 13.61 s takeover. The first completed pod claimed job 21 after 15.431 ms. All 21 completed once, with no invalid lease or leftover pod. The 13 required-fencing pool and clean scenarios and Go checks including PostgreSQL also passed. The [deployment guide](../MIGRATION-v0.6.0.md) distinguishes this single shared pool from two physical runtimes.

In the single-kind service profile at `2e6d561`, B and E each triggered seven additional shared retirements with anonymous starts during scoring. B rose from 20.33% in service reuse to 36.74%. D moved from 69.07% to 68.57%, and A fell from 66.67% to 46.79%. These are individual runs with different completion and registration times. They show no reliable gain across all workspaces. Of 379 samples below share by more than one, 328 had starts with no warm or own idle pod. A used its own idle pods in the next decision on both occasions. At +495.843 s, D had two idle pods after failover and received them at +496.494 and +498.492 s. At +590.619 and +590.620 s two pods completed registration for all tenants. D and E requested them at +590.611 and +590.638 s. The first did not need every tenant registered.

Holding the observed queues, oracle targets and running commitments fixed, the most generous instantaneous reassignment still misses at least 175 workspace samples across 145 seconds. The five 95% tests allow 7 + 15 + 22 + 5 + 14 = 63 misses. For each second retain the minimum of leased, running and occupied per workspace. Use the larger of live minus starting and total occupied plus idle and warm as the available supply, allowing every spare pod to serve every workspace. For a queued workspace the additional cost to reach the lower edge is `max(0, ceil(entitlement - 1) - retained)`. Pay these costs smallest first from the remaining supply. Ignore misses above the upper edge and ignore bias. With no retained commitments the lower bound drops to 33. Reproduce with `python3 "$F/../bound.py" "$F/../logical-real"`. Earlier decisions could change queues, targets, running commitments and starts. The bound rules out fixing this history by choosing a different recipient at each sample. It does not rule out other histories.

The original fairness gate remains open. One option to test separately is a bounded service retry after a namespace quota refusal when the deleting pod has disappeared and quota has recovered. Limit this to one probe per namespace before the existing timeout, preserve admission and back off again on refusal. This could shorten supply gaps at the cost of extra API requests. It does not free running capacity or guarantee the fairness score. A ready reserve inside 20 would reduce usable concurrency. Neither change is enabled.

### Final single-runtime measurement at 77d1d9f

The exact 20-pod rerun still failed the original share test. C alone passed both conditions. E's average error was within 0.5, but it was over by more than one in 121 samples and under by more than one in 63. B saw 13 shared retirements with anonymous starts, A five and E two. These are actions, not guaranteed time saved. All six warm claims below the first queue in the recorded order lacked that first workspace's registration on the selected pod. Its first registration followed 0.246–11.194 ms later. Of 473 low samples, 428 had starts with no warm or own idle pod. At +281.474 s B had a warm opportunity and requested it at +282.027 s. At +495.474 s A had an idle opportunity and requested it at +496.264 s. Neither confirmed opportunity was given to a different workspace.

The same fixed-snapshot calculation in `exact77-real` gives at least 301 misses across 209 seconds with current commitments retained. Only 8 + 15 + 22 + 6 + 12 = 63 are allowed. Removing all commitments from the calculation reduces the bound to 38. A scheduling policy would have to change earlier decisions or improve physical readiness to meet the original contract. The two namespace caps do not make the full budget immediately assignable.

### What Multica registered

A separate private kind smoke ran at `77d1d9f14f3e24ddaffb840a5b8d0c8d8be278f9`, which changes only documentation from `7a0bb7f`. The real Multica v0.11.0 backend returned these Claude entries for the same workspace (suffix `acc13ca4`) via `GET /api/runtimes`. The three runtime IDs were unchanged across the second restart. All three had provider `claude` and status `online`. The first read after enabling two pools retained the old names for the incumbent pair.

| Runtime ID suffix | First two-pool read | After restart | Service runtime |
|---|---|---|---|
| 9f14317d | Claude (E2E 00392251) | Claude (Incumbent) | multica |
| 23d8fbdc | Claude (E2E 00392251 Clean) | Claude (Incumbent Clean) | multica |
| da579926 | Claude (Locked) | Claude (Locked) | multica-locked |

The test followed actual leases to `GET /sandboxes/{id}` and checked `extensions.runtime`. Task `17786371` used sandbox `246ddecd` on multica. While it filled that one-slot pool, task `5085ed50` completed on `fc4cffde` on multica-locked, which had its own two slots. After restart the incumbent issue ran again on `43848a43` on multica-locked. These are ID suffixes. The three checks passed with required fencing against sandbox-service v0.8.0. Both physical runtimes used the dev template with a fake agent. The smoke covered the API and routing. Browser presentation, production egress and a real model were outside this test. See the bundle's `pools77` folder for the observation patch, redacted responses and commands.

The clean `77d1d9f` checkout also passed all five dual-runtime failover checks. The second pool retained its ID and completed its task once. Takeover took 14.77 s against the 20 s bound. Six queued or running tasks survived rolling restarts with one execution each. All nine claims fell within five non-overlapping leadership terms. Use `E2E_DUAL_RUNTIME=1 SANDBOX_SERVICE_FENCING=required "$V/e2e.sh" failover` in the two-runtime test environment.

### Verification of the two-namespace experiment

In a fresh private copy of the evidence bundle's `reproduce` directory per run, set `F` to that directory and `S` to the service v0.8.0 checkout. From the Manager repository run `bash "$F/repeat" svc` for saturation and the service control, or `REUSE=1 bash "$F/repeat" svc` for reuse. Use `sim` in place of `svc` for the simulated backend. Inspect each run's `state/criteria.txt` even on a nonzero load exit. The instrumented runs retained the plan hash below.

Replay with `mkdir -p "$F/fixture/check"` then `bash "$F/fixture/run-replay" f6c5328 "$F/../reuse-real/trace" check`. Replaying the 23,271 service and 22,703 simulated calls on `f6c5328` gave identical results to the reuse recordings. This checks the recorded inputs only. `f6c5328` also passed all 13 required-fencing service scenarios including pool and clean, and the full Go checks including PostgreSQL on rerun. The drain test `TestAStoppedReplicaServesUntilTheDrainEnds` timed out three times in 20 repeated race runs on each of the control and `f6c5328`.

Run `FINAL=1 bash "$F/repeat" svc` and `FINAL=1 bash "$F/repeat" sim` in separate fresh copies for `77d1d9f`. Reproduce the single decision with `bash "$F/../rematch/prefix"`. Run `go test -race ./internal/core ./internal/policy -count=25 -run 'MatchMixedSupply|ClaimsPreserveOnly|ReserveIdleKeeps|MatchIssue|ClaimsTrack|ClaimCoversOnly|ReturnReservesIdle|ReturnUsesSurplus|SharedReclaim|OneAnonymous|Replacement|WarmCoverage|ReturningLender'` for the targeted cases.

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
