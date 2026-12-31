package core

import (
	"context"
	"fmt"
	"time"

	"sandbox-manager/internal/policy"
)

// Restore takes over what a previous run left in the store: the pods it
// held, which the pool adopts, and the tasks it claimed.
//
//   - A running task runs on.
//   - A placement keeps its queue position. A handed task keeps its lease
//     and follows Next's retry rules. Unreadable payloads end unreported
//     for Multica to hand out again.
//   - A task on no pod waits for one.
//   - A hold resumes with its remaining time, and an idle pod ages on; the
//     pool keeps both paused, and every other pod running.
//   - A pod the pool no longer has is found lost at the next dispatch tick,
//     which fails its started task and places its other task elsewhere.
//   - The failure reports the source had not taken are sent again.
//
// Call it once, before the core serves anything.
func (c *Core) Restore(ctx context.Context) error {
	rec, err := c.store.Load(ctx)
	if err != nil {
		return err
	}
	// Collect all placements in claim order before adopting their pods.
	if len(c.cfg.Routes) > 0 {
		for _, t := range rec.Tasks {
			if t.State != TaskEnded && c.cfg.Routes[t.Kind].Runtime == "" {
				return fmt.Errorf("drain task %s before removing daemon %q", t.ID, t.Kind)
			}
		}
		for _, p := range rec.Pods {
			if p.Phase != policy.PhaseWarm && c.cfg.Routes[p.Kind].Runtime == "" {
				return fmt.Errorf("drain pod %s before removing daemon %q", p.ID, p.Kind)
			}
		}
	}
	running := map[string]bool{}
	owners := map[string]string{}
	for _, p := range rec.Pods {
		if p.Phase == policy.PhaseRunning {
			running[p.ID] = true
			owners[p.ID] = c.cfg.Routes[p.Kind].Runtime
		}
	}
	for _, t := range rec.Tasks {
		if t.State != TaskEnded && running[t.PodID] && owners[t.PodID] != c.cfg.Routes[t.Kind].Runtime {
			return fmt.Errorf("task %s and pod %s require different runtimes", t.ID, t.PodID)
		}
	}
	onPod := map[string][]*TaskRow{}
	var loose []*TaskRow
	c.mu.Lock()
	for i := range rec.Tasks {
		t := &rec.Tasks[i]
		if t.FailPending {
			c.failing[t.ID] = &report{row: t, tenant: t.Tenant, id: t.ID, reason: t.FailReason}
		}
		switch {
		case t.State == TaskEnded:
		case t.State != TaskRunning && len(t.Payload) == 0:
			// No pod can be handed it. Multica hands it out again to a claim
			// after 90 s, or fails it as a retryable timeout.
			c.log.Warn("restored task has no payload to hand its pod; it ends here, unreported", "task_id", t.ID, "pod_id", t.PodID, "workspace_id", t.Tenant)
			t.State, t.EndedAt, t.EndReason = TaskEnded, c.now(), "its payload could not be read"
			c.saveTaskLocked(t)
		case running[t.PodID]:
			onPod[t.PodID] = append(onPod[t.PodID], t)
		default:
			loose = append(loose, t)
		}
	}
	var adopt []HeldPod
	var kept []PodRow
	for _, p := range rec.Pods {
		if running[p.ID] && onPod[p.ID] == nil {
			// Nothing in the record runs there; whatever does is not the
			// core's to know of.
			c.log.Warn("pod deleted: the dispatch record has no task running on it", "pod_id", p.ID)
			p.GoneAt, p.GoneWhy = c.now(), "the dispatch record has no task running on it"
			c.savePodLocked(p)
			continue
		}
		var oldest time.Time
		for _, task := range onPod[p.ID] {
			if !task.ClaimedAt.IsZero() && (oldest.IsZero() || task.ClaimedAt.Before(oldest)) {
				oldest = task.ClaimedAt
			}
		}
		h := HeldPod{ClaimedAt: oldest, Runtime: c.cfg.Routes[p.Kind].Runtime,
			ID: p.ID, Tenant: p.Tenant, Paused: p.Phase.Paused()}
		if p.Phase == policy.PhaseRunning {
			h.ResumeAt = p.Since
		}
		adopt = append(adopt, h)
		kept = append(kept, p)
	}
	c.mu.Unlock()

	if err := c.pool.Adopt(ctx, adopt); err != nil {
		return err
	}

	c.mu.Lock()
	count := len(loose)
	for _, p := range kept {
		count += len(onPod[p.ID])
		c.restorePodLocked(p, onPod[p.ID])
	}
	for _, t := range loose {
		c.restoreLooseLocked(t)
	}
	c.recordLocked()
	c.mu.Unlock()
	c.log.Info("dispatch record restored", "pods", len(kept), "tasks", count, "failure_reports", c.PendingFailReports())
	// The failure reports go out once the core knows its tenants (see
	// SetTenants): sent now, they would reach none.
	_ = c.Flush(ctx)
	return nil
}

// restorePodLocked restores a pod and every task placed on or handed to it.
// Callers hold c.mu.
func (c *Core) restorePodLocked(p PodRow, tasks []*TaskRow) {
	name := p.ID
	if info, ok := c.pool.Pod(p.ID); ok && info.Name != "" {
		name = info.Name
	}
	c.heldSeq++
	pd := &pod{ID: p.ID, Name: name, seq: c.heldSeq, createdAt: p.CreatedAt, readyAt: p.ReadyAt}
	c.held[p.ID] = pd
	c.recorded[p.ID] = p
	info := policy.PodInfo{Phase: p.Phase, Tenant: p.Tenant, Kind: p.Kind, Key: p.Key, Since: p.Since, Until: p.Until}
	if len(tasks) > 0 {
		info.Task, info.Started = tasks[0].ID, tasks[0].State != TaskPlaced
	}
	c.applyLocked(c.policy.PodRestored(p.ID, info))
	pd.leases = map[string]*lease{}
	for i, t := range tasks {
		if i > 0 {
			c.policy.RestoreSibling(p.ID, t.Task.Task, t.State != TaskPlaced)
		}
		if t.State == TaskPlaced {
			c.claimed[t.ID] = t
			pd.queue = append(pd.queue, t)
		} else {
			l := &lease{restored: true, TaskRow: t, PodName: pd.Name, pod: pd}
			pd.leases[t.ID] = l
			c.leases[t.ID] = l
			c.history = append(c.history, l)
		}
	}
	log := c.log.With("pod_id", p.ID, "phase", p.Phase, "workspace_id", p.Tenant, "kind", p.Kind, "tasks", len(tasks))
	if len(tasks) == 0 {
		log.Info("pod restored")
	}
	for _, t := range tasks {
		log.Info("pod restored", "task_id", t.ID, "task_state", t.State)
	}
}

// restoreLooseLocked takes a task a previous run left on no pod it still
// held: one placed waits for a pod; one its pod was handed is lost with that
// pod. Callers hold c.mu.
func (c *Core) restoreLooseLocked(t *TaskRow) {
	if t.State != TaskPlaced {
		c.log.Warn("restored task's pod is gone; the task is failed", "task_id", t.ID, "pod_id", t.PodID, "workspace_id", t.Tenant)
		c.failLocked(t, "the pod running this task was lost")
		t.State, t.EndedAt, t.EndReason, t.Payload = TaskEnded, c.now(), "pod lost", nil
		c.saveTaskLocked(t)
		return
	}
	t.PodID = ""
	c.claimed[t.ID] = t
	c.saveTaskLocked(t)
	c.applyLocked(c.policy.TaskRestored(t.Task.Task))
	c.log.Info("task restored, waiting for a pod", "task_id", t.ID, "workspace_id", t.Tenant)
}
