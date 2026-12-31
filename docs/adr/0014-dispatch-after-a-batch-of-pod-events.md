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
  tick still refreshes demand and runs one round.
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
