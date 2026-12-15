package manager_test

import (
	"context"
	"net/http"
	"slices"
	"testing"
	"time"

	"sandbox-manager/internal/manager"
	"sandbox-manager/internal/sandbox"
	"sandbox-manager/internal/sandbox/sandboxtest"
)

// originated is a task payload's attribution naming the person who authorized
// it, as Multica v0.11.0 sends it; nil when no person did.
func originated(person string) map[string]any {
	if person == "" {
		return nil
	}
	return map[string]any{"originator": map[string]any{"id": person}}
}

// enqueueIn adds a task of alice's with the given issue and chat session IDs.
func (f *fakeMultica) enqueueIn(id, issueID, chatID string) {
	f.enqueueBy(id, issueID, chatID, "u-alice")
}

// enqueueBy adds a task authorized by the person with the given user ID.
func (f *fakeMultica) enqueueBy(id, issueID, chatID, person string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	task := map[string]any{
		"id": id, "agent_id": "agent-1", "runtime_id": "runtime-a",
		"workspace_id": harnessWorkspaceID, "issue_id": issueID, "chat_session_id": chatID,
	}
	if person != "" {
		task["initiator_email"] = person + "@example.com"
		task["attribution"] = originated(person)
	}
	f.queue = append(f.queue, task)
}

// holding holds a pod for its task's key for hold once the task ended.
func holding(hold time.Duration) func(*manager.Config) {
	return func(c *manager.Config) { c.HoldTimeout = hold }
}

func leasePods(h *harness) map[string]string {
	out := map[string]string{}
	for _, l := range h.leases() {
		if l.EndedAt == nil {
			out[l.TaskID] = l.PodID
		}
	}
	return out
}

// A handoff: the next task of an issue runs on the sandbox held (paused) for
// it, resumed, though the claim was made against the other pod, which stays
// as it was.
func TestTheNextTaskOfAnIssueRunsOnItsHeldPod(t *testing.T) {
	t.Parallel()
	// Room for the resume beside the two warm pods: with none, the pod the
	// claim was made against would be deleted to make it.
	h := newServiceWorld(t).manager(2, 4, holding(time.Hour))
	h.upstream.enqueueIn("t1", "issue-1", "")
	a, b := h.newPod("pool-0"), h.newPod("pool-1")
	a.start()
	b.start()
	if got := a.claimBatch(); !slices.Equal(got, []string{"t1"}) {
		t.Fatalf("first claim: %v", got)
	}
	a.report("t1", "complete")
	h.upstream.enqueueIn("t2", "issue-1", "")
	if got := b.claimBatch(); len(got) != 0 {
		t.Fatalf("the other pod took a task of the held pod's key: %v", got)
	}
	if got := a.claimUntil("t2"); !slices.Equal(got, []string{"t2"}) {
		t.Fatalf("the held pod should take the next task of its issue: %v", got)
	}
	if !h.svc.Has(b.id) {
		t.Fatalf("the pod the claim was made against was deleted")
	}
}

func TestIssueDefaultsToOneSlot(t *testing.T) {
	t.Parallel()
	h := newHarness(t, 2, holding(time.Hour))
	a, b := h.newPod("pool-0"), h.newPod("pool-1")
	a.start()
	b.start()
	h.upstream.enqueueIn("t1", "one", "")
	h.upstream.enqueueIn("t2", "one", "")
	if got := a.claimBatch(); !slices.Equal(got, []string{"t1"}) {
		t.Fatal(got)
	}
	a.report("t1", "start")
	h.dispatch()
	if len(a.pollBatch())+len(b.pollBatch()) != 0 {
		t.Fatal("second task ran early")
	}
	a.report("t1", "complete")
	if got := a.pollBatch(); !slices.Equal(got, []string{"t2"}) {
		t.Fatal(got)
	}
}

func TestIssueBurst(t *testing.T) {
	t.Parallel()
	w := newServiceWorld(t)
	config := func(c *manager.Config) { c.MaxConcurrentTasksPerIssue = 2; c.HoldTimeout = time.Hour; c.Quota = 2 }
	h := w.manager(2, 2, config)
	pods := h.startedPods(2)
	a, b := pods[0], pods[1]
	if sb, _ := w.svc.Get(a.id); sb.Env[sandbox.MaxTasksEnv] != "2" {
		t.Fatal("daemon slot count")
	}
	for _, id := range []string{"t1", "t2", "t3"} {
		w.upstream.enqueueIssue(id, "one")
	}
	w.upstream.enqueueIssue("t4", "two")
	for range 4 {
		h.dispatch()
	}
	for _, id := range []string{"t1", "t2"} {
		if got := a.pollBatch(); !slices.Equal(got, []string{id}) {
			t.Fatalf("want %s, got %v", id, got)
		}
	}
	if got := a.pollBatch(); len(got) > 0 {
		t.Fatalf("handed twice or above cap: %v", got)
	}
	for _, id := range []string{"t1", "t2"} {
		if a.report(id, "start") != http.StatusOK {
			t.Fatal(id)
		}
	}
	if got := b.pollBatch(); !slices.Equal(got, []string{"t4"}) {
		t.Fatalf("other issue blocked: %v", got)
	}
	b.report("t4", "start")
	h.stop()
	if got := w.store.task("t3").PodID; got != a.id {
		t.Fatalf("waiting on %s, want %s", got, a.id)
	}
	h = w.manager(1, 2, config)
	for _, p := range pods {
		p.h = h
		p.startRaw()
	}
	if got := a.pollBatch(); len(got) > 0 {
		t.Fatalf("lost cap on restart: %v", got)
	}
	if got := leasePods(h); got["t1"] != a.id || got["t2"] != a.id || got["t4"] != b.id {
		t.Fatal(got)
	}
	w.upstream.enqueueIssue("t3", "one")
	h.dispatch()
	if w.upstream.queued() != 0 {
		t.Fatal("redelivery not claimed")
	}
	if a.report("t1", "fail") != http.StatusOK {
		t.Fatal("fail refused")
	}
	if got := a.pollBatch(); !slices.Equal(got, []string{"t3"}) {
		t.Fatalf("slot not released: %v", got)
	}
	a.report("t3", "start")
	a.report("t2", "cancel-ack")
	if got := a.pollBatch(); len(got) > 0 {
		t.Fatalf("duplicate retry: %v", got)
	}
	h.wantHeld("t3")
	a.report("t3", "complete")
	if sb, _ := w.svc.Get(a.id); sb.State != sandboxtest.Paused {
		t.Fatalf("after last task: %s", sb.State)
	}
	t.Logf("tasks t1,t2,t3 on %s, t4 on %s", a.id, b.id)
}

func TestQueuedIssueCancellation(t *testing.T) {
	t.Parallel()
	h := newHarness(t, 1, holding(time.Hour))
	a := h.startedPods(1)[0]
	for _, id := range []string{"t1", "t2", "t3"} {
		h.upstream.enqueueIssue(id, "one")
		h.dispatch()
	}
	a.pollBatch()
	a.report("t1", "start")
	answerTask(h.upstream, func(id, action string) (int, string) {
		if action == "status" && id != "t3" {
			return 0, "cancelled"
		}
		return 0, "dispatched"
	})
	h.pool.ReconcileOnce(context.Background())
	if got := a.pollBatch(); !slices.Equal(got, []string{"t3"}) {
		t.Fatalf("cancelled task still queued: %v", got)
	}
}

func TestInventoryShowsEachPodsKeyAndHold(t *testing.T) {
	t.Parallel()
	h := newHarness(t, 2, holding(time.Hour))
	h.upstream.enqueueIn("t1", "issue-1", "")
	a, b := h.newPod("pool-0"), h.newPod("pool-1")
	a.start()
	b.start()
	a.claimBatch()

	pods := map[string]manager.PodInfo{}
	for _, pd := range h.inventory().Pods {
		pods[pd.ID] = pd
	}
	if got := pods[b.id]; got.Phase != manager.PodWarm || got.Key != "" || got.Kind != "" || got.WorkspaceID != "" {
		t.Fatalf("a pod that served no one: %+v", got)
	}
	got := pods[a.id]
	if got.Phase != manager.PodRunning || got.Key != "issue:issue-1" || got.TaskID != "t1" || got.Kind != "pool" || got.WorkspaceID != harnessWorkspaceID || got.HoldUntil != nil {
		t.Fatalf("running pod: %+v", got)
	}

	a.report("t1", "complete")
	for _, pd := range h.inventory().Pods {
		if pd.ID == a.id {
			got = pd
		}
	}
	if got.Phase != manager.PodHeld || got.Key != "issue:issue-1" || got.TaskID != "" || got.HoldUntil == nil || got.HoldRemainingSeconds < 3590 || got.HoldRemainingSeconds > 3600 {
		t.Fatalf("held pod: %+v", got)
	}
}

// With the budget full and its only pod running, a task stays queued in
// Multica; once that pod is held it is paused, which frees its pod: a new
// warm pod takes the task, and the held sandbox is not deleted.
func TestTaskNoPodCanTakeStaysQueuedUpstream(t *testing.T) {
	t.Parallel()
	h := newHarness(t, 1, holding(time.Hour))
	h.upstream.enqueueIn("t1", "issue-1", "")
	h.upstream.enqueueIn("t2", "issue-2", "")
	a := h.newPod("pool-0")
	a.start()
	a.claimBatch()
	a.report("t1", "start")

	if got := a.claimBatch(); len(got) != 0 {
		t.Fatalf("the running pod was handed another task: %v", got)
	}
	if h.upstream.queued() != 1 {
		t.Fatal("the issue-2 task should stay queued in Multica")
	}
	if status := a.report("t1", "complete"); status != http.StatusOK {
		t.Fatalf("complete t1: %d", status)
	}
	b := h.newPod("pool-1") // made once the held pod is paused
	b.start()
	if got := b.claimBatch(); !slices.Equal(got, []string{"t2"}) {
		t.Fatalf("the new pod should get the queued task: %v", got)
	}
	if sb, _ := h.svc.Get(a.id); sb.State != sandboxtest.Paused {
		t.Fatalf("the held sandbox is %s, want it kept paused", sb.State)
	}
}

func TestIssueHandedRetry(t *testing.T) {
	t.Parallel()
	h := newHarness(t, 1, func(c *manager.Config) { c.MaxConcurrentTasksPerIssue = 2 })
	a := h.startedPods(1)[0]
	for range 2 {
		h.upstream.enqueueIssue("t1", "one")
		if got := a.claimBatch(); !slices.Equal(got, []string{"t1"}) {
			t.Fatal(got)
		}
		if got := a.pollBatch(); len(got) > 0 {
			t.Fatalf("ordinary spare-slot poll replayed task: %v", got)
		}
	}
	if got := h.leases(); len(got) != 1 || got[0].PodID != a.id {
		t.Fatal(got)
	}
}

func TestConcurrentChatTasksStillTakeSeparatePods(t *testing.T) {
	t.Parallel()
	h := newHarness(t, 2, func(c *manager.Config) { c.MaxConcurrentTasksPerIssue = 2 })
	pods := h.startedPods(2)
	for _, id := range []string{"t1", "t2"} {
		h.upstream.enqueueIn(id, "", "chat")
		h.dispatch()
	}
	for _, p := range pods {
		if got := p.pollBatch(); len(got) != 1 {
			t.Fatalf("chat tasks shared a pod: %v", got)
		}
	}
}

func TestLockedSandboxIssueConcurrency(t *testing.T) {
	remote := testRemote()
	remote.Runtime = "multica-locked"
	_, err := manager.New(manager.Config{
		MulticaURL: "http://127.0.0.1:1", PAT: patPool, Remote: remote,
		TicketKey: harnessTicketKey, Store: newMemStore(), MaxConcurrentTasksPerIssue: 2,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
}
