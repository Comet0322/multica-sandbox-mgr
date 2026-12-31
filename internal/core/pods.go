package core

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"sort"
	"time"

	"sandbox-manager/internal/policy"
)

// The core takes a pod from its Pool (Acquire) when the policy asks
// for one, keeps it while it lends it or until the policy hands it back, and
// returns it with HandBack. The Pool tells it when a pod it holds is
// interrupted or lost.

// pod is a pod the core holds: acquired from the pool and not handed back.
type pod struct {
	ID string
	// Name is the label the pod registered with, shown only.
	Name string
	// seq orders the held pods by acquisition.
	seq uint64
	// createdAt is when the pod was created, readyAt when the core acquired
	// it.
	createdAt, readyAt time.Time
	unregisteredSince  time.Time
	// leases are the tasks the pod was handed, by task ID, and queue the
	// claimed tasks the policy placed on it that it has not been handed yet.
	leases map[string]*lease
	queue  []*TaskRow
	// Tasks returned to waiting after the pool refused a resume.
	refused []string
}

// handBack is a pod the policy handed back, with the cause for the audit
// trail.
type handBack struct {
	id  string
	why HandBack
}

// poolCall is a pause, or a resume, the policy decided for a held pod.
type poolCall struct {
	pod    string
	resume bool
}

// PodLost tells the core a pod it holds went silent.
func (c *Core) PodLost(id, why string) {
	c.podGone(id, why, podLost(id, why))
}

// podLost is the policy's decision for a held pod that went silent or that
// the pool no longer lends. why, when the pool knows it (such as the pod
// running out of memory), is added to the task's failure reason, so members
// see it in Multica.
func podLost(id, why string) func(*policy.Policy) []policy.Decision {
	reason := "the pod running this task was lost"
	if why != "" && why != "pod lost" {
		reason += ": " + why
	}
	return func(pol *policy.Policy) []policy.Decision {
		return pol.PodLost(id, reason, "pod lost")
	}
}

// podGone forgets a held pod the pool no longer lends: the policy fails its
// started tasks and places the others elsewhere.
func (c *Core) podGone(id, why string, tell func(*policy.Policy) []policy.Decision) {
	c.mu.Lock()
	c.podGoneLocked(id, why, tell)
	c.mu.Unlock()
	c.settle(context.Background())
}

func (c *Core) podGoneLocked(id, why string, tell func(*policy.Policy) []policy.Decision) {
	pd := c.held[id]
	if pd == nil {
		return
	}
	c.log.Warn("held pod gone; its tasks are failed or placed elsewhere", "pod_id", id, "name", pd.Name, "reason", why, "tasks", len(pd.leases))
	delete(c.held, id)
	c.goneLocked(pd, why)
	// The tasks it was not handed wait for another pod, unless the policy
	// places them at once.
	for _, t := range pd.queue {
		placeOn(t, "")
		c.saveTaskLocked(t)
	}
	c.applyLocked(tell(c.policy))
}

// PodServes tells the core a pod can serve a tenant: its worker registered
// for it. A pod the core holds may be lent to it from now on.
func (c *Core) PodServes(pod, tenant string) {
	c.mu.Lock()
	c.applyLocked(c.policy.PodRegistered(pod, tenant))
	if c.policy.HasDemand(tenant) {
		c.readyLocked(pod)
	}
	c.mu.Unlock()
	c.settle(context.Background())
}

func (c *Core) readyLocked(pod string) {
	c.registrations[pod] = true
	select {
	case c.registered <- struct{}{}:
	default:
	}
}

// acquire takes a free pod from the pool and records it with the policy, with
// the tenants it can serve. It reports false when the pool has none to give.
// A pod the pool no longer lends by the time it is recorded (a notification
// for it arrived before the core knew it) is not recorded; that counts as an
// acquisition, so the caller tries again.
func (c *Core) acquire(ctx context.Context, runtime string, req policy.ClaimRequest, deadline time.Time) bool {
	id, err := c.pool.Acquire(ctx, runtime)
	if err != nil {
		if !errors.Is(err, ErrNoCapacity) {
			c.log.Warn("acquire a pod from the pool", "error", err)
		}
		return false
	}
	// The check and the record are one step under c.mu: a notification that
	// comes after it finds the pod held, and one that came before is seen here.
	c.mu.Lock()
	info, ok := c.pool.Pod(id)
	if !ok || info.State != PodHeld {
		c.mu.Unlock()
		c.log.Warn("acquired pod is gone already; not recorded", "pod_id", id)
		return true
	}
	c.heldSeq++
	c.held[id] = &pod{ID: id, Name: info.Name, seq: c.heldSeq, createdAt: info.CreatedAt, readyAt: c.now()}
	tenants := c.pool.Tenants(id)
	c.applyLocked(c.policy.PodAcquired(id, tenants...))
	// A tick or completion can acquire a pod before the registration
	// batch closes. Allow one short window for the missing tenant. Never
	// hold the core lock while waiting for the registration callback.
	var wait <-chan time.Time
	if time.Now().Before(deadline) && c.policy.PartialRegistration(id, req) {
		wait = time.After(time.Until(deadline))
	}
	c.mu.Unlock()
	c.log.Info("pod acquired", "pod_id", id, "name", info.Name, "workspaces", tenants)
	c.settle(ctx)
	if wait != nil {
		select {
		case <-wait:
		case <-c.deposed:
		case <-ctx.Done():
		}
	}
	return true
}

// handBackLocked forgets a held pod the policy decided to delete and queues
// it to be handed back, with the lease that caused it as its audit label.
// Callers hold c.mu, and settle once they release it.
func (c *Core) handBackLocked(d policy.Delete) {
	pd := c.held[d.Pod]
	if pd == nil {
		return
	}
	delete(c.held, d.Pod)
	c.goneLocked(pd, d.Reason)
	why := HandBack{Reason: d.Reason}
	if l := c.leaseOfLocked(d.Task); l != nil {
		why.TaskID, why.Tenant, why.Initiator = l.ID, l.Tenant, l.Email
	}
	c.log.Info("pod handed back", "pod_id", pd.ID, "reason", d.Reason)
	c.handBacks = append(c.handBacks, handBack{id: pd.ID, why: why})
}

// settle carries out what decisions taken under c.mu left for the network:
// it hands the pods back to the pool, has it pause and resume pods, and
// sends the failure reports whose rows are written. Callers invoke it
// without holding c.mu. The pauses and resumes go to the pool in the order
// decided: while one settle makes them, the others leave theirs to it, so a
// resume never overtakes the pause before it.
func (c *Core) settle(ctx context.Context) {
	calling := false
	for {
		c.mu.Lock()
		if calling {
			c.calling, calling = false, false
		}
		backs := c.handBacks
		c.handBacks = nil
		var calls []poolCall
		if !c.calling && len(c.calls) > 0 {
			calls, c.calls = c.calls, nil
			c.calling, calling = true, true
		}
		reports := c.releaseLocked(true)
		c.mu.Unlock()
		if len(backs)+len(calls)+len(reports) == 0 {
			return
		}
		for _, b := range backs {
			if err := c.pool.HandBack(context.WithoutCancel(ctx), b.id, b.why); err != nil {
				c.log.Error("hand a pod back to the pool", "pod_id", b.id, "error", err)
			}
		}
		for _, call := range calls {
			c.callPool(context.WithoutCancel(ctx), call)
		}
		c.sendReports(ctx, reports)
	}
}

// callPool has the pool pause or resume a pod. A pod that will not pause (the
// pool cannot, or the service refused) is handed back and forgotten: its key
// starts fresh next time, and a task placed on it meanwhile waits for another
// pod. A resume the pool has no room for is planned again by the policy, the
// budget full; one that fails is reported by the pool as the pod lost.
func (c *Core) callPool(ctx context.Context, call poolCall) {
	if call.resume {
		err := c.pool.Resume(ctx, call.pod)
		switch {
		case errors.Is(err, ErrNoRoom):
			info, ok := c.pool.Pod(call.pod)
			unknown := !ok || info.ResumeDeferred
			c.log.Info("pool has no room to resume the pod; planned again", "pod_id", call.pod, "capacity_unknown", unknown)
			c.mu.Lock()
			if pd := c.held[call.pod]; pd != nil {
				pd.refused = nil
				for _, t := range pd.queue {
					pd.refused = append(pd.refused, t.ID)
					placeOn(t, "")
					c.saveTaskLocked(t)
				}
				pd.queue = nil
				c.releaseRetryLocked(pd, "")
			}
			c.applyLocked(c.policy.ResumeRefused(call.pod, unknown))
			c.mu.Unlock()
		case err != nil:
			c.log.Warn("resume a paused pod; it is found lost", "pod_id", call.pod, "error", err)
		}
		return
	}
	err := c.pool.Pause(ctx, call.pod)
	if err == nil {
		return
	}
	why := "it could not be paused: " + err.Error()
	c.log.Info("pod not paused; handed back", "pod_id", call.pod, "error", err)
	c.mu.Lock()
	if c.held[call.pod] != nil {
		c.handBacks = append(c.handBacks, handBack{id: call.pod, why: HandBack{Reason: why}})
		c.podGoneLocked(call.pod, why, podLost(call.pod, why))
	}
	c.mu.Unlock()
}

// healHeldLocked forgets the held pods the pool no longer lists as held,
// running or paused (a notification that could not be delivered, such as
// one for a pod pruned meanwhile). Callers hold c.mu.
func (c *Core) healHeldLocked() {
	for _, id := range c.heldOrderLocked() {
		if info, ok := c.pool.Pod(id); !ok || !info.State.Holds() {
			c.podGoneLocked(id, "the pool no longer lends the pod", podLost(id, ""))
			continue
		} else if info.State != PodHeld {
			c.held[id].unregisteredSince = time.Time{}
			continue
		}
		// Recycle silent warm, idle or resumed pods without ever moving
		// work already handed to the daemon. Allow time to register again.
		pd := c.held[id]
		pi, _ := c.policy.Pod(id)
		tenants := c.pool.Tenants(id)
		if len(pd.leases) > 0 || pi.Claimed || len(tenants) > 0 && (pi.Tenant == "" || slices.Contains(tenants, pi.Tenant)) {
			pd.unregisteredSince = time.Time{}
			continue
		}
		if pd.unregisteredSince.IsZero() {
			pd.unregisteredSince = c.now()
			continue
		}
		if c.now().Sub(pd.unregisteredSince) > time.Minute {
			const reason = "daemon registration expired"
			c.handBacks = append(c.handBacks, handBack{id: id, why: HandBack{Reason: reason}})
			c.podGoneLocked(id, reason, podLost(id, reason))
		}
	}
}

// heldOrderLocked lists the held pods to make a claim against, best first:
// the preferred ones, then the others, each in acquisition order. Callers
// hold c.mu.
func (c *Core) heldOrderLocked() []string {
	pods := make([]*pod, 0, len(c.held))
	for _, pd := range c.held {
		pods = append(pods, pd)
	}
	slices.SortFunc(pods, func(a, b *pod) int {
		if wa, wb := c.pool.Preferred(a.ID), c.pool.Preferred(b.ID); wa != wb {
			if wa {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.seq, b.seq)
	})
	ids := make([]string, len(pods))
	for i, pd := range pods {
		ids[i] = pd.ID
	}
	return ids
}

// livePods counts the pods that run: every pod the pool knows but the lost
// and the paused ones (a paused pod runs no pod), and those of them still
// starting. The policy weighs the budget with them.
func (c *Core) livePods() (live, starting int, byRuntime map[string]policy.Capacity, reserved []string) {
	byRuntime = map[string]policy.Capacity{}
	for _, p := range c.pool.Pods() {
		switch p.State {
		case PodPaused:
			if p.ReservedDeletion {
				reserved = append(reserved, p.ID)
			}
			continue
		case PodLost:
			continue
		case PodStarting:
			starting++
		}
		live++
		v := byRuntime[p.Runtime]
		v.Live++
		if p.State == PodStarting {
			v.Starting++
		}
		byRuntime[p.Runtime] = v
	}
	return live, starting, byRuntime, reserved
}

// initiatorsOf lists the distinct initiators of the tasks the pod holds, sorted.
func initiatorsOf(pd *pod) []string {
	var out []string
	for _, l := range pd.leases {
		if l.Email != "" && !slices.Contains(out, l.Email) {
			out = append(out, l.Email)
		}
	}
	sort.Strings(out)
	return out
}

// firstLease is the pod's longest-held lease, nil when it holds none.
func firstLease(pd *pod) *lease {
	var first *lease
	for _, l := range pd.leases {
		if first == nil || l.StartedAt.Before(first.StartedAt) {
			first = l
		}
	}
	return first
}

// A refused owner can have several siblings. Only the last cancellation
// releases its retry guard. The remote also bounds it if dispatch stops.
func (c *Core) releaseRetryLocked(pd *pod, task string) {
	if task != "" {
		if !slices.Contains(pd.refused, task) {
			return
		}
		pd.refused = slices.DeleteFunc(pd.refused, func(id string) bool { return id == task })
	}
	if len(pd.refused) == 0 {
		if p, ok := c.pool.(interface{ CancelResumeRetry(string) }); ok {
			p.CancelResumeRetry(pd.ID)
		}
	}
}
