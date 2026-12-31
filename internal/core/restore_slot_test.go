package core_test

import (
	"context"
	"testing"
	"time"

	"sandbox-manager/internal/core"
	"sandbox-manager/internal/policy"
)

type pendingPause struct {
	*fakePool
	owner string
}

func (p *pendingPause) TryResumeAfterPause(id string) bool {
	if p.owner != "" || id != "held" || p.find("ending").state != core.PodPausing {
		return false
	}
	p.owner = id
	return true
}

func prepareReservedRestore(t *testing.T) (*rig, *pendingPause) {
	r := newRig(t, core.Config{HoldTimeout: time.Hour, MaxPods: 2}, tenant("A", policy.TenantSettings{Quota: 1}), tenant("B", policy.TenantSettings{}))
	p := &pendingPause{fakePool: r.pool}
	r.core.Connect(r.source, p)
	r.pool.add("held", "A")
	r.runOn("held", "a1", "issue:1")
	r.pool.add("ending", "A")
	r.runOn("ending", "a2", "issue:2")
	r.pool.find("ending").state = core.PodPausing
	r.pool.add("warm", "A", "B")
	r.source.addTask("A", policy.KindPool, "a3", "issue:1", "alice", -time.Minute)
	r.source.addTask("A", policy.KindPool, "a4", "issue:3", "alice", time.Second)
	r.source.add("B", "b1", "bob", 0)
	return r, p
}

func TestHeldOwnerLeavesACompatibleWarmPodForTheNextClaim(t *testing.T) {
	r, p := prepareReservedRestore(t)
	r.dispatch()
	r.dispatch()
	if _, backs := r.pool.snapshot(); len(backs) > 0 || p.owner != "held" || r.next("warm") != "b1" {
		t.Fatalf("resume %q, retired %v, want owner reserved and warm used by B", p.owner, backs)
	}
	r.pool.resumed("held")
	if got := r.next("held"); got != "a3" {
		t.Fatalf("held got %q", got)
	}
}

type cancelAfterClaim struct {
	*fakeSource
	cancel context.CancelFunc
}

func (s cancelAfterClaim) Claim(ctx context.Context, tenant string, kind policy.Kind, pod string) (*core.Task, error) {
	task, err := s.fakeSource.Claim(ctx, tenant, kind, pod)
	s.cancel()
	return task, err
}

func TestNoReservationOnCancelledClaim(t *testing.T) {
	r, p := prepareReservedRestore(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r.core.Connect(cancelAfterClaim{r.source, cancel}, p)
	r.core.DispatchOnce(ctx)
	if p.owner != "" {
		t.Fatal("cancelled dispatch reserved another pause")
	}
	if _, backs := r.pool.snapshot(); len(backs) != 1 {
		t.Fatalf("restore needs the original slot, got %v", backs)
	}
}

func TestAdoptGetsPlacementAndClaimTimes(t *testing.T) {
	r, _ := prepareReservedRestore(t)
	r.dispatch()
	r.flush()
	since := r.store.pod("held").Since
	claimed := r.store.task("a3").ClaimedAt
	r.restart()
	for _, h := range r.pool.adopted {
		if h.ID == "held" && !since.IsZero() && h.ResumeAt.Equal(since) && h.ClaimedAt.Equal(claimed) {
			return
		}
	}
	t.Fatalf("missing placement %v, claim %v in %v", since, claimed, r.pool.adopted)
}
