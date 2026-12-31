# Dispatch after a batch of pod events

This amends rules 5 and 6 of [ADR 0013](0013-return-guaranteed-capacity-at-dispatch.md).
In the shared pool, one daemon registers workspaces separately. Completion
and registration signals can coalesce. A starting pod has no task to run
yet. Neither a signal nor a start establishes that a tenant received a slot.

## Decision

- Keep coalescing registration callbacks for 5 ms. Count distinct pods in
  that batch, and count owned task completions in each completion batch.
  Try at most that many serial rounds. Recompute ordering after a claim,
  placement or reclamation. Stop when no progress is possible. A periodic
  tick refreshes demand once. If its first upstream request returns the
  expected task and places it on the same idle pod, allow at most one
  additional request for known work. Recheck dispatch authority, pool
  capacity and fair order. Only proceed when the next eligible target has
  its own ready idle pod, with one kind and no task waiting for placement.
  That selection cannot acquire or reclaim a pod. A pending list can go
  stale between requests. The actual key still determines placement, so
  an unexpected follow-up can give back an idle pod to resume its owner.
  An empty or failed second request ends the round.
- A newly acquired warm pod may serve only some workspaces so far. If all
  ready claimants have reached their integer target and an eligible
  claimant on that backing lacks a guarantee or two slots, allow the other
  registrations to arrive. All acquisitions in the batch share one deadline
  15 ms after batch entry. Network and database operations can take longer.
  No core lock is held while waiting. On expiry, rank the actual options again.
- Recheck cancellation, leadership and dispatch record health after the
  wait, before replanning and before making a new request. An upstream
  claim already in flight can return during a write outage. Keep it pending
  until the dispatch record is written. A lost reply can still be retried
  by the same daemon before it reports start.
- When anonymous starts cover a guarantee but leave weighted work uncovered,
  an idle donor with queued work may give up a pod if already at its target
  and effective guarantee. Its next weighted slot must rank strictly behind
  the recipient's after allowing for remaining anonymous starts. Prefer
  reuse on a tie. Keep the existing backing, reservation, owner and task
  compatibility checks. No running task moves.

## Consequences

A reclaimed slot may require a delete, a new sandbox and a registration.
The next compatible claimant can change while those operations run.
Hold restoration can also move work off the pod used to claim it.
Measure actual occupancy, requests, placement and task execution separately.
The rules do not guarantee an instantaneous weighted allocation under
non-preemptible work, delayed supply or a leadership gap.

No manager configuration, schema, wire protocol or migration changes.

## Restore while another pod pauses

In a full backing, a claim against a warm pod may return a task for a
paused issue owner. Deleting that warm pod wastes a compatible dispatch
opportunity if a different pause can already supply the owner's slot.

For a fenced pool with a healthy listing, the policy checks the returned
key and the core asks the pool to pair the paused owner with an unclaimed
pause on the same backing. This reservation is local and atomic. A
successful reservation queues the owner for resume, counts it against
quota and returns the warm pod to fair order. It gives no permission to
start the owner yet. A failed reservation leaves the existing give-way
path intact. No placement crosses tenants or issue owners.

The remote pool confirms a release and checks physical capacity before
sending a fenced resume. When an unrelated slot opens first, a waiting
owner can use it and relinquish its original pairing under the pool lock.
An owner whose own slot has opened takes precedence. A second owner
cannot take the same slot. A new
leader reconstructs outstanding reservations from the desired states and
the service listing before reporting live capacity. If a pause fails,
the retiring pod still counts until its deletion is confirmed.

### Ordering on takeover

A task can wait between claim and placement. For a running pod returning
from a hold, the manager saves its resume placement order in the existing
nullable `pods.since` column. It advances by at least one microsecond,
including across a clock rollback. A new leader seeds that order from
the surviving running rows. The record keeps no global high-water mark
for placements that have already ended. Sibling placements keep the
first value. This is a logical ordering key only. Idle eviction,
the inventory's idle age and hold or linger deadlines use the new phase's
own times. Task age and claim time are independent.

The next leader orders outstanding owners on the same backing by this
key. A legacy row uses its oldest outstanding claim, then the service
transition time if no claim time is available. Each owner uses one key
throughout the sort, with ties broken by pod ID. Old records cannot
reveal the original placement order. No schema change or backfill is
required. The exact donor pair is local to a leader. Takeover reconstructs
the required number of pairs from current capacity, giving earlier
placements first access to released slots. It cannot identify which of
several concurrent donors originally backed a particular owner.

### Replacement before creation

A retirement can disappear from live inventory before the replacement
appears as starting. If all vacancies plus starts on the same backing
match outstanding retirement decisions, consider further retirements
only for uncovered demand. Recheck current work by tenant and backing.
A cancelled task or a claim covered elsewhere leaves the vacancy open
to other tenants. A real start remains charged to capacity even when
its original queue no longer needs it. A vacancy and the start that later fills it
represent one slot. Neither represents a completed placement.

For ordinary queued work, preserve a tenant's ready idle matches up to
its remaining share and quota. Matching excludes incompatible clean
placements and existing issue owners. Retain the previous precedence
for already claimed tasks and returning guarantees. A tie after accounting
for available starts still favors reuse. No new flag or schema is needed.

### Dispatch with two warm pods

Keep the first eligible tenant in fair order. For known work without an
owner in a single-kind round, check whether exactly two compatible warm
pods remain unclaimed. If the first tenant can use both and another
eligible tenant needs the selected pod, prefer the alternative when no
other eligible tenant needs it. Check registration and current readiness.
A tenant unable to use either pod does not affect the choice. The next
claim still goes through fair order. An idle-only follow-up cannot use
this path.

### Capacity during a deletion-backed restore

The service uses a single primary key for sandbox IDs across runtimes.
After an acquisition miss, a paused owner can have an accepted resume
waiting for deletion confirmation. Count it only for the decision to
reclaim surplus idle capacity, with a current inventory, an absent or
lost donor, and a running placement on the same backing. Verify the
runtime on routed pools. All missing slots must be explained by distinct
owners, with no starts and enough matching placements including idle
pods to fill the backing. Otherwise retain the vacancy. Live inventory
and its monitoring metrics keep their physical meaning. No additional
storage, configuration or upgrade step is required.

### A task returns to a donor during its pause

When a restore already waits for this donor, count that placement and
the donor once each. If a second release is pending, keep the donor
live until its pause is confirmed and reserve the second release for
its return. The first free slot goes to the earlier owner. Each HTTP
resume still requires a current listing, fencing and physical capacity.

If the pool refuses a restore after a pod has already given way, defer
replanning that task until the next dispatch tick reads capacity.
Another placement may have taken the slot by then. A refusal before
any handback can still trigger the existing immediate fallback.
No durable fields change. Takeover reconstructs reservations from the
record and listing, so the original pairing is not guaranteed.

### Replenishment during restore

The core announces each queued resume locally before settling handbacks.
Otherwise a successful list between deletion and resume can refill the
vacancy on every dispatch tick. Only the owning runtime reduces its budget
for fresh creates, once per paused owner. Live owners already count.
An outstanding create key still needs reconciliation. Resume consumes its
notice under the same lock as the room check, including on refusal.
A removed owner no longer counts. A new leader rebuilds placements from
the dispatch record and the service listing. No notice is persisted.
This does not reserve physical capacity against another admitted restore
or permit delivery before the new generation registers.

If the queued call encounters a failed list it still returns no room.
Fresh creates continue to yield for at most one start timeout from the
first successful poll after that refusal. This keeps the vacancy through
list backoff without issuing a resume from stale data. A fresh resume
consumes the guard even if another legitimate start took the vacancy.
Cancellation of the last refused sibling releases it immediately.
Neither the guard nor the notice changes the live count or carries over
to a new leader.

A refused resume caused by an unavailable listing carries that fact on the
owner until another attempt or cancellation. A concurrent successful poll
does not turn the refusal into evidence of a full pool. The task waits for
a dispatch capacity snapshot before the policy considers a handback. A
known budget refusal retains the existing full-pool fallback. This marker
is internal and requires no configuration or database changes.
