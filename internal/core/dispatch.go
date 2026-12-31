package core

import (
	"bytes"
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"sandbox-manager/internal/policy"
)

// The core asks the policy for every placement, claim-selection and
// lifetime decision, and carries the decisions out here. The policy is
// called only under c.mu.

// applyLocked carries out the policy's decisions in order. It returns the
// claim among them, nil when there is none, and whether the policy asked for
// a pod to be acquired. A task placed on a pod is announced to that pod.
// Callers hold c.mu, and settle once they release it.
func (c *Core) applyLocked(ds []policy.Decision) (claim *policy.Claim, acquire *policy.Acquire) {
	for _, d := range ds {
		switch d := d.(type) {
		case policy.Claim:
			claim = &d
		case policy.Acquire:
			acquire = &d
		case policy.ClaimClosed:
			// A closed claim held nothing on the pool's side.
		case policy.Place:
			c.placeLocked(d)
		case policy.Delete:
			c.handBackLocked(d)
		case policy.Pause:
			c.log.Info("pod paused for its key", "pod_id", d.Pod, "task_id", d.Task)
			c.calls = append(c.calls, poolCall{pod: d.Pod, resume: false})
		case policy.Resume:
			if pd := c.held[d.Pod]; pd != nil {
				pd.refused = nil
			}
			// A service poll can run between HandBack and Resume. Let
			// the pool defer speculative creation until the queued call.
			if pool, ok := c.pool.(interface{ ExpectResume(string) }); ok {
				pool.ExpectResume(d.Pod)
			}
			c.log.Info("paused pod resumed for its task", "pod_id", d.Pod)
			c.calls = append(c.calls, poolCall{pod: d.Pod, resume: true})
		case policy.Fail:
			t := c.taskLocked(d.Task)
			if t == nil {
				c.log.Error("policy failed a task the core does not hold", "task_id", d.Task, "workspace_id", d.Tenant)
				now := c.now()
				t = &TaskRow{Task: Task{Task: policy.Task{ID: d.Task, Tenant: d.Tenant}}, State: TaskEnded, ClaimedAt: now, EndedAt: now, EndReason: d.Reason}
			}
			if c.claimed[d.Task] != nil {
				c.auditDenied(d.Tenant, &t.Task, d.Reason)
			}
			c.failLocked(t, d.Reason)
			c.dropClaimedLocked(d.Task, d.Reason)
		case policy.EndLease:
			c.dropClaimedLocked(d.Task, d.Reason)
			c.closeLeaseLocked(c.leases[d.Task], d.Reason)
		}
	}
	c.recordLocked()
	return claim, acquire
}

// placeLocked queues a claimed task on the pod the policy chose and wakes the
// pod; it picks the task up with its next claim.
func (c *Core) placeLocked(d policy.Place) {
	t := c.claimed[d.Task]
	target := c.held[d.Pod]
	if t == nil || target == nil {
		c.log.Error("policy placed a task the core does not hold", "task_id", d.Task, "pod_id", d.Pod)
		return
	}
	c.unqueueLocked(d.Task)
	target.queue = append(target.queue, t)
	placeOn(t, d.Pod)
	c.saveTaskLocked(t)
	c.log.Info("claimed task assigned to pod", "task_id", d.Task, "pod_id", d.Pod, "workspace_id", d.Tenant)
	c.pool.Wake(d.Pod)
}

// placeOn has a claimed task placed on pod, or on none when pod is empty: it
// is not handed, whatever a pickup the record did not take marked.
func placeOn(t *TaskRow, pod string) {
	t.PodID, t.State, t.StartedAt = pod, TaskPlaced, time.Time{}
}

// markHandedLocked marks the oldest task placed on the pod handed, so the
// record says so before the pod gets it; nil when none is placed there. The
// task stays placed here until the mark is written (see Next). A mark the
// record has not taken yet is made again, from now. Callers hold c.mu.
func (c *Core) markHandedLocked(pd *pod, generation int) *TaskRow {
	if len(pd.queue) == 0 {
		return nil
	}
	t := pd.queue[0]
	if _, unwritten := c.dirtyTasks[t.ID]; t.State == TaskPlaced || unwritten || t.HandedGeneration != generation {
		t.State, t.StartedAt, t.HandedGeneration = TaskHanded, c.now(), generation
		c.saveTaskLocked(t)
	}
	return t
}

// takeQueuedLocked makes the oldest task placed on the pod, which the record
// says the pod was handed, the pod's: its lease starts. Callers hold c.mu.
func (c *Core) takeQueuedLocked(pd *pod) *TaskRow {
	t := pd.queue[0]
	pd.queue = pd.queue[1:]
	delete(c.claimed, t.ID)
	c.startLeaseLocked(pd, t)
	c.policy.TaskStarted(t.ID)
	c.recordLocked()
	return t
}

// nextLocked is the task the pod gets next: the one it was handed and has
// not reported started (again), else the oldest placed on it; nil when
// there is none. Callers hold c.mu.
func (c *Core) nextLocked(podID string) (t *TaskRow, again bool) {
	pd := c.held[podID]
	if pd == nil {
		return nil, false
	}
	for _, l := range pd.leases {
		if l.State == TaskHanded && (c.cfg.TaskSlots == 1 || l.retry) {
			return l.TaskRow, true
		}
	}
	// Multi-slot daemons poll again while preparing a previous task.
	// Each handoff already consumes a slot, even before its start report.
	if len(pd.leases) >= c.cfg.TaskSlots {
		return nil, false
	}
	if len(pd.queue) > 0 {
		return pd.queue[0], false
	}
	return nil, false
}

// endTaskLocked tells the policy a task is over and carries out what follows:
// its lease ends, and its pod is handed back when nothing else runs there.
func (c *Core) endTaskLocked(taskID, reason string) {
	c.applyLocked(c.policy.TaskEnded(taskID, reason))
}

// unqueueLocked takes a task off whichever pod it is queued on.
func (c *Core) unqueueLocked(taskID string) {
	for _, pd := range c.held {
		pd.queue = slices.DeleteFunc(pd.queue, func(t *TaskRow) bool { return t.ID == taskID })
	}
}

// dropClaimedLocked ends a claimed task that will not start.
func (c *Core) dropClaimedLocked(taskID, reason string) {
	t := c.claimed[taskID]
	if t == nil {
		return
	}
	delete(c.claimed, taskID)
	for _, pd := range c.held {
		c.releaseRetryLocked(pd, taskID)
	}
	c.unqueueLocked(taskID)
	t.State, t.EndedAt, t.EndReason, t.Payload = TaskEnded, c.now(), reason, nil
	c.saveTaskLocked(t)
}

// DispatchOnce is the dispatch tick, where tasks are claimed, as they are in
// Run's claim round after a task ended. It reads the pending lists, forgets
// held pods the pool no longer lends, wakes pods that hold a placed task, and
// claims a task, acquiring a pod when needed. A successful idle placement
// permits one further idle claim in fresh fair order.
func (c *Core) DispatchOnce(ctx context.Context) {
	defer c.timeTick.since(time.Now())
	c.readPending(ctx)
	claimable := c.source.Claimable()
	source, observes := c.source.(queueSource)
	if observes {
		c.readQueues(ctx, source, c.queueTargets(source, true))
		claimable = source.QueueTenants()
	}
	c.mu.Lock()
	if observes {
		c.expireQueuesLocked(source, time.Now())
	}
	c.healHeldLocked()
	c.tickLocked()
	groups := map[string][]policy.Kind{}
	for _, k := range c.cfg.Kinds {
		runtime := c.cfg.Routes[k].Runtime
		groups[runtime] = append(groups[runtime], k)
	}
	for runtime, kinds := range groups {
		if observes {
			c.expireQueuesLocked(source, time.Now())
		}
		c.pool.Want(runtime, c.policy.Wanted(c.servedLocked(claimable), kinds))
	}
	var holding []string
	for _, pd := range c.held {
		if len(pd.queue) > 0 {
			holding = append(holding, pd.ID)
		}
	}
	c.mu.Unlock()
	c.settle(ctx)
	for _, id := range holding {
		c.pool.Wake(id)
	}
	c.claimRound(ctx, time.Now().Add(registrationWindow), true)
}

// servedLocked lists the tenants of ids the core serves. Callers hold c.mu.
func (c *Core) servedLocked(ids []string) []string {
	var out []string
	for _, id := range ids {
		if t := c.tenants[id]; t != nil && !t.removed {
			out = append(out, id)
		}
	}
	return out
}

// readPending reads every claimable tenant's pending list and hands it to the
// policy, which orders claims by it. A tenant whose list could not be read is
// claimed from as if no list were read.
func (c *Core) readPending(ctx context.Context) {
	if source, ok := c.source.(queueSource); ok {
		c.readQueues(ctx, source, c.queueTargets(source, false))
		return
	}
	for _, id := range c.source.Claimable() {
		for _, kind := range c.cfg.Kinds {
			start := time.Now()
			list, err := c.source.Pending(ctx, id, kind)
			c.timePending.since(start)
			c.mu.Lock()
			if t := c.tenants[id]; t != nil && !t.removed {
				if err != nil {
					c.policy.PendingUnknown(id, kind)
				} else {
					c.policy.PendingChanged(id, kind, list)
				}
			}
			c.mu.Unlock()
			if err != nil {
				c.log.Warn("read pending tasks", "workspace_id", id, "kind", kind, "error", err)
			}
		}
	}
}

const registrationWindow = 15 * time.Millisecond

// Drain a bounded batch serially. A placement or reclamation also
// consumes a notification even when it issues no upstream claim.
// Recheck capacity, store health and fair order before the next claim.
func (c *Core) claimBatch(ctx context.Context, n int) {
	deadline := time.Now().Add(registrationWindow)
	for range n {
		if !c.claimRound(ctx, deadline, false) {
			return
		}
	}
}

// A new acquisition may have started a write since the previous decision.
// A fenced writer cannot resume dispatch even if a later write succeeds.
func (c *Core) canDispatch(ctx context.Context) bool {
	select {
	case <-c.deposed:
		return false
	default:
	}
	if ctx.Err() != nil || c.Flush(ctx) != nil {
		return false
	}
	select {
	case <-c.deposed:
		return false
	default:
		return ctx.Err() == nil
	}
}

// claimRound asks the policy for a held pod to claim against and claims from
// the tenant it picks, trying the next tenant when a claim returns nothing,
// until a claim returns a task or the policy grants no more claims.
// Only a periodic tick can try an additional idle placement.
// When the policy asks for a pod, one is acquired from the pool; once the
// pool has none, the policy may pick a pod in hold instead. Every claim is
// made against a held pod, so every claimed task has somewhere to run. A
// record that cannot be written stops every claim: a claimed task must be
// in the record before a pod gets it.
func (c *Core) claimRound(ctx context.Context, deadline time.Time, tick bool) bool {
	refreshCapacity := tick
	idleOnly := false
	var tried []policy.Target
	exhausted := map[string]bool{}
	missedAt := map[string]int{}
	source, observes := c.source.(queueSource)
	confirmed := map[policy.Target]queueRead{}
	var confirmBy time.Time
	refreshedExpired := false
	if observes {
		c.readQueues(ctx, source, c.queueTargets(source, true))
	}
	for {
		if !c.canDispatch(ctx) {
			return false
		}
		claimable := c.source.Claimable()
		if observes {
			claimable = source.QueueTenants()
		}
		live, starting, capacity, reserved := c.livePods()
		starts := func(runtime string) int {
			if runtime == "" {
				return starting
			}
			return capacity[runtime].Starting
		}
		// A replacement can become ready after Acquire misses, even in
		// this round. Retry only when that runtime has fewer starts.
		for runtime := range exhausted {
			if starts(runtime) < missedAt[runtime] {
				delete(exhausted, runtime)
			}
		}
		c.mu.Lock()
		if c.isDeposedLocked() || ctx.Err() != nil || c.storeProblem != "" {
			c.mu.Unlock()
			return false
		}
		order := c.servedLocked(claimable)
		req := policy.ClaimRequest{
			RefreshCapacity: refreshCapacity, IdleOnly: idleOnly, Tenants: order, Kinds: c.cfg.Kinds, Exclude: tried, NoCapacity: exhausted[""], Exhausted: exhausted, Capacity: capacity,
			LivePods: live, Starting: starting, ReservedDeletions: reserved,
		}
		if observes {
			decisionAt := time.Now()
			expired := c.expireQueuesLocked(source, decisionAt)
			if len(expired) != 0 && !refreshedExpired {
				refreshedExpired = true
				c.mu.Unlock()
				c.readQueues(ctx, source, expired)
				continue
			}
			req.Registered = func(tg policy.Target) bool {
				read := c.queueReads[tg]
				return c.queueFresh(read, decisionAt) &&
					read.version == source.QueueVersion(tg.Tenant, tg.Kind) &&
					source.RegisteredTarget(tg.Tenant, tg.Kind)
			}
			req.Confirmed = func(tg policy.Target) bool {
				read := confirmed[tg]
				return read.ok && read.newDemand && read == c.queueReads[tg] &&
					read.version == source.QueueVersion(tg.Tenant, tg.Kind) &&
					time.Since(read.started) <= queueReadWindow
			}
		}
		refreshCapacity = false
		ds := c.policy.RequestClaim(req)
		confirm, needsConfirmation := policy.ConfirmDemand{}, false
		if len(ds) > 0 {
			confirm, needsConfirmation = ds[len(ds)-1].(policy.ConfirmDemand)
			if needsConfirmation {
				ds = ds[:len(ds)-1]
			}
		}
		claim, acquire := c.applyLocked(ds)
		c.mu.Unlock()
		c.settle(ctx)
		if needsConfirmation {
			tg := confirm.Target
			if _, attempted := confirmed[tg]; attempted || len(confirmed) >= queueParallelism {
				tried = append(tried, tg)
				continue
			}
			if confirmBy.IsZero() {
				confirmBy = time.Now().Add(queueReadWindow)
			}
			readCtx, cancel := context.WithDeadline(ctx, confirmBy)
			confirmed[tg] = c.readQueue(readCtx, source, tg)
			cancel()
			continue
		}
		if claim == nil {
			if acquire == nil {
				return len(ds) > 0
			}
			if !c.canDispatch(ctx) {
				return false
			}
			if !c.acquire(ctx, acquire.Runtime, req, deadline) {
				exhausted[acquire.Runtime] = true
				missedAt[acquire.Runtime] = starts(acquire.Runtime)
			}
			continue
		}
		if !c.canDispatch(ctx) {
			c.mu.Lock()
			c.policy.CancelClaim(claim.ID)
			c.mu.Unlock()
			return false
		}
		tried = append(tried, policy.Target{Tenant: claim.Tenant, Kind: claim.Kind})
		start := time.Now()
		task, err := c.source.Claim(ctx, claim.Tenant, claim.Kind, claim.Pod)
		c.timeClaim.since(start)
		if err != nil {
			// One tenant's upstream failing must not hold back the others.
			c.log.Warn("claim task", "pod_id", claim.Pod, "workspace_id", claim.Tenant, "error", err)
			c.mu.Lock()
			c.applyLocked(c.policy.ClaimReturned(claim.ID, nil, true))
			c.mu.Unlock()
			if idleOnly {
				return true
			}
			continue
		}
		if task == nil {
			c.mu.Lock()
			c.applyLocked(c.policy.ClaimReturned(claim.ID, nil, false))
			c.mu.Unlock()
			if idleOnly {
				return true
			}
			continue
		}
		placedIdle := c.placeClaimed(ctx, *claim, task)
		if !tick || idleOnly || !placedIdle || len(tried) != 1 {
			return true
		}
		// A tick may expose a second ready idle placement without a
		// corresponding pod event. Spend at most one extra attempt, only
		// after the first request returned exactly the expected task.
		idleOnly = true
		tried = nil
	}
}

// placeClaimed records a claimed task and hands it to the policy, which
// places it, or fails the task when it cannot run here. The record is
// written before the task's pod is handed it (see Next). It reports
// whether the expected task was placed on its original idle pod.
func (c *Core) placeClaimed(ctx context.Context, claim policy.Claim, task *Task) bool {
	now := c.now()
	if !strings.EqualFold(task.Tenant, claim.Tenant) {
		why := "the managed runtime does not serve this task's workspace"
		t := &TaskRow{Task: *task, State: TaskEnded, ClaimedAt: now, EndedAt: now, EndReason: why}
		t.Tenant, t.Kind, t.Payload = claim.Tenant, claim.Kind, nil
		c.mu.Lock()
		c.applyLocked(c.policy.ClaimReturned(claim.ID, nil, false))
		c.failLocked(t, why)
		c.mu.Unlock()
		c.auditDenied(claim.Tenant, task, why)
		c.settle(ctx)
		return false
	}
	task.Tenant, task.Kind = claim.Tenant, claim.Kind
	c.mu.Lock()
	if t := c.taskLocked(task.ID); t != nil {
		// Multica handed the task out again: the delivery the core holds was
		// not started in time (a restart took long, say). The new delivery
		// replaces it; the task keeps its place.
		if t.State != TaskRunning && t.Tenant == task.Tenant && t.Key == task.Key && t.Kind == task.Kind {
			if l := c.leases[t.ID]; l != nil {
				l.retry = true
			}
			// A replacement payload has not passed the pod's handoff checks.
			t.HandedGeneration = 0
			t.Payload = task.Payload
			c.saveTaskLocked(t)
		}
		c.applyLocked(c.policy.ClaimReturned(claim.ID, nil, false))
		state := t.State
		c.mu.Unlock()
		c.log.Warn("claimed a task the core holds already", "task_id", task.ID, "workspace_id", task.Tenant, "state", state)
		c.settle(ctx)
		return false
	}
	known := c.policy.ExpectedIdle(claim.ID, task.ID)
	t := &TaskRow{Task: *task, State: TaskPlaced, ClaimedAt: now}
	c.claimed[task.ID] = t
	c.saveTaskLocked(t)
	c.applyLocked(c.policy.PlaceClaim(claim.ID, t.Task.Task, func(owner string) bool {
		pool, ok := c.pool.(interface{ TryResumeAfterPause(string) bool })
		if !ok || ctx.Err() != nil || c.isDeposedLocked() || c.storeProblem != "" || !pool.TryResumeAfterPause(owner) {
			return false
		}
		c.readyLocked(claim.Pod)
		return true
	}))
	usedIdle := known && t.PodID == claim.Pod
	c.mu.Unlock()
	c.settle(ctx)
	return usedIdle
}

// Next hands the polling pod the task placed on it, nil when none is. The pod
// gets a task only once the record says it was handed it: the task is marked
// handed, the mark is written, and only then is the task the pod's. Until
// then it stays placed and the pod asks again. Single-slot daemons can retry
// an unacknowledged handoff on every poll. With multiple slots only a new
// upstream delivery permits a retry, since the daemon may still be preparing it.
//
// It never claims upstream: only the claim rounds do, against a pod the
// core holds, so a polling pod with nothing placed on it causes no upstream
// call and tasks stay queued upstream until a pod can take them.
//
// takes, when not nil, says whether the pod's request may carry the task's
// payload (the source's own rule, such as a runtime the claim names); a task
// it refuses is neither marked handed nor leased, and nil is returned.
func (c *Core) Next(ctx context.Context, podID string, takes func(payload json.RawMessage) bool) json.RawMessage {
	return c.NextForGeneration(ctx, podID, 0, takes)
}

// NextForGeneration records the incarnation with the original durable handoff.
func (c *Core) NextForGeneration(ctx context.Context, podID string, generation int, takes func(payload json.RawMessage) bool) json.RawMessage {
	c.mu.Lock()
	c.tickLocked()
	next, again := c.nextLocked(podID)
	var payload json.RawMessage
	if next != nil {
		payload = next.Payload
	}
	c.mu.Unlock()
	c.settle(ctx)
	if next == nil || takes != nil && !takes(payload) {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if t, a := c.nextLocked(podID); t != next || a != again || !bytes.Equal(next.Payload, payload) {
		return nil // changed meanwhile; the pod asks again
	}
	if again {
		if next.HandedGeneration != 0 && next.HandedGeneration != generation {
			return nil
		}
		if next.HandedGeneration != generation {
			next.HandedGeneration = generation
			c.saveTaskLocked(next)
		}
		if !c.waitTaskLocked(ctx, next.ID) {
			return nil
		}
		if t, a := c.nextLocked(podID); t != next || !a || !bytes.Equal(t.Payload, payload) || t.HandedGeneration != generation {
			return nil
		}
		c.leases[next.ID].retry = false
		c.log.Info("task handed to its pod again", "pod_id", podID, "task_id", next.ID, "workspace_id", next.Tenant)
		return next.Payload
	}
	marked := c.markHandedLocked(c.held[podID], generation)
	if !c.waitTaskLocked(ctx, marked.ID) {
		return nil
	}
	pd := c.held[podID]
	if pd == nil || len(pd.queue) == 0 || pd.queue[0] != marked || marked.State != TaskHanded ||
		marked.HandedGeneration != generation || !bytes.Equal(marked.Payload, payload) {
		return nil
	}
	t := c.takeQueuedLocked(pd)
	c.log.Info("leased pod to task", "pod_id", podID, "task_id", t.ID, "workspace_id", t.Tenant)
	return t.Payload
}
