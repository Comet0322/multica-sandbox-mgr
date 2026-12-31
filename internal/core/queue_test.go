package core_test

import (
	"context"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"sandbox-manager/internal/core"
	"sandbox-manager/internal/policy"
)

type observingSource struct {
	*fakeSource
	registered atomic.Bool
	read       func(context.Context, string, policy.Kind) ([]policy.Pending, error)
}

func (s *observingSource) Claimable() []string {
	if s.registered.Load() {
		return s.order
	}
	return s.order[:1]
}

func (s *observingSource) QueueTenants() []string { return s.order }

func (s *observingSource) QueueVersion(tenant string, _ policy.Kind) any {
	return s.RegisteredTarget(tenant, policy.KindPool)
}

func (s *observingSource) RegisteredTarget(tenant string, _ policy.Kind) bool {
	return tenant == s.order[0] || s.registered.Load()
}

func (s *observingSource) Pending(ctx context.Context, tenant string, kind policy.Kind) ([]policy.Pending, error) {
	if s.read != nil {
		return s.read(ctx, tenant, kind)
	}
	return s.fakeSource.Pending(ctx, tenant, kind)
}

func TestQueueDemandBeforeRegistration(t *testing.T) {
	r := newRig(t, core.Config{}, tenant("A", policy.TenantSettings{}), tenant("D", policy.TenantSettings{}))
	source := &observingSource{fakeSource: r.source}
	r.core.Connect(source, r.pool)
	r.source.add("D", "d", "dan", 0)
	r.dispatch()
	if queue := r.core.View().Queued["D"]; len(queue) != 1 || r.pool.wanted != 1 {
		t.Fatalf("observed queue=%v, requested capacity=%d", queue, r.pool.wanted)
	}
	r.pool.add("replacement", "D")
	r.dispatch()
	if claims, _, _ := r.source.snapshot(); slices.Contains(claims, "D") {
		t.Fatalf("unregistered target reached Claim: %v", claims)
	}
	source.registered.Store(true)
	r.dispatch()
	r.dispatch()
	claims, _, _ := r.source.snapshot()
	if got := r.next("replacement"); got != "d" || len(r.core.View().Queued["D"]) != 0 {
		t.Fatalf("ready replacement picked up %q, claims %v", got, claims)
	}
	if got := r.next("replacement"); got != "d" {
		t.Fatalf("the stored delivery changed before acknowledgement: %q", got)
	}
	r.core.TaskRunning("replacement", "d")
	if got := r.next("replacement"); got != "" || len(r.core.Leases()) != 1 {
		t.Fatalf("duplicate delivery %q, leases=%v", got, r.core.Leases())
	}
}

func TestQueueRegistrationDuringAnotherRead(t *testing.T) {
	r := newRig(t, core.Config{}, tenant("A", policy.TenantSettings{}), tenant("D", policy.TenantSettings{Guarantee: 1}))
	source := &observingSource{fakeSource: r.source}
	r.source.add("A", "a", "alice", 0)
	firstD := make(chan struct{})
	source.read = func(ctx context.Context, tenant string, kind policy.Kind) ([]policy.Pending, error) {
		if tenant == "D" && !source.registered.Load() {
			close(firstD)
			return nil, nil
		}
		if tenant == "A" && !source.registered.Load() {
			select {
			case <-firstD:
			case <-time.After(50 * time.Millisecond):
			}
			r.source.add("D", "d", "dan", 0)
			source.registered.Store(true)
		}
		return r.source.Pending(ctx, tenant, kind)
	}
	r.core.Connect(source, r.pool)
	r.pool.add("free", "A", "D")
	r.dispatch()
	if got := r.next("free"); got != "d" {
		t.Fatalf("new registration missed the current dispatch, got %q", got)
	}
}

func TestQueueRetirementRevalidatesCancellation(t *testing.T) {
	for _, cancelled := range []bool{false, true} {
		t.Run(map[bool]string{false: "queued", true: "cancelled"}[cancelled], func(t *testing.T) {
			r := newRig(t, core.Config{MaxPods: 1}, tenant("E", policy.TenantSettings{}), tenant("D", policy.TenantSettings{Guarantee: 1, LendingLimit: 1}))
			r.pool.add("old", "E")
			r.source.add("E", "e", "ellen", 0)
			r.dispatch()
			if r.next("old") != "e" {
				t.Fatal("setup did not use the only pod")
			}
			r.core.TaskEnded("old", "e", "done")
			r.source.add("D", "d", "dan", 0)
			source := &observingSource{fakeSource: r.source}
			var reads atomic.Int32
			source.read = func(ctx context.Context, tenant string, kind policy.Kind) ([]policy.Pending, error) {
				if tenant == "D" && reads.Add(1) > 1 && cancelled {
					return nil, nil
				}
				return r.source.Pending(ctx, tenant, kind)
			}
			r.core.Connect(source, r.pool)
			r.dispatch()
			_, backs := r.pool.snapshot()
			if reads.Load() != 2 || (len(backs) > 0) == cancelled {
				t.Fatalf("D queue reads=%d, handbacks=%v", reads.Load(), backs)
			}
		})
	}
}

func TestQueueSlowResponseDoesNotReplaceCurrentState(t *testing.T) {
	r := newRig(t, core.Config{}, tenant("A", policy.TenantSettings{}), tenant("D", policy.TenantSettings{}))
	source := &observingSource{fakeSource: r.source}
	started, fast, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var slowReads, fastReads atomic.Int32
	r.source.add("D", "d", "dan", 0)
	source.read = func(ctx context.Context, tenant string, kind policy.Kind) ([]policy.Pending, error) {
		if tenant == "A" {
			if slowReads.Add(1) == 1 {
				close(started)
			}
			<-ctx.Done()
			return []policy.Pending{{ID: "late", Status: policy.StatusQueued}}, nil
		}
		if fastReads.Add(1) == 1 {
			close(fast)
		}
		return r.source.Pending(ctx, tenant, kind)
	}
	r.core.Connect(source, r.pool)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { r.core.DispatchOnce(ctx); close(finished) }()
	<-started
	<-fast
	cancel()
	<-finished
	if queue := r.core.View().Queued["A"]; len(queue) != 0 {
		t.Fatalf("cancelled response was published: %v", queue)
	}
	r.dispatch()
	if got := r.core.View().Queued; len(got["A"]) != 0 || len(got["D"]) != 1 {
		t.Fatalf("slow workspace prevented a fresh queue from being read: %v", got)
	}
}
