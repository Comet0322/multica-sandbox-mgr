package core_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"sandbox-manager/internal/core"
	"sandbox-manager/internal/policy"
)

func TestTwoWarmRegistrationsTogether(t *testing.T) {
	r := newRig(t, core.Config{DispatchInterval: time.Hour, MaxPods: 2}, tenant("A", policy.TenantSettings{Guarantee: 1, LendingLimit: 1}), tenant("B", policy.TenantSettings{}))
	r.source.add("A", "one", "alice", 0)
	r.source.add("B", "two", "bob", time.Minute)
	r.dispatch()
	for _, pod := range []string{"x", "y"} {
		r.pool.add(pod, "A", "B")
		r.core.PodServes(pod, "A")
		r.core.PodServes(pod, "B")
	}
	runUntilTwoClaims(t, r)
}

func TestTwoLeasesReleasedTogether(t *testing.T) {
	r := newRig(t, core.Config{DispatchInterval: time.Hour, MaxPods: 2}, tenant("A", policy.TenantSettings{}), tenant("B", policy.TenantSettings{}))
	for _, id := range []string{"A", "B"} {
		r.pool.add(id, id)
		r.source.add(id, id, id, 0)
		r.dispatch()
		if got := r.next(id); got != id {
			t.Fatal(got)
		}
	}
	for _, id := range []string{"A", "B"} {
		r.source.add(id, id+"2", id, time.Minute)
	}
	r.dispatch()
	for _, id := range []string{"A", "B"} {
		r.core.TaskEnded(id, id, "done")
	}
	runUntilTwoClaims(t, r)
}

func runUntilTwoClaims(t *testing.T, r *rig) {
	t.Helper()
	before, _, _ := r.source.snapshot()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); r.core.Run(ctx) }()
	defer func() { cancel(); <-done }()
	eventually(t, "two pods should take both tasks before the next tick", func() bool {
		claims, _, _ := r.source.snapshot()
		return slices.Equal(claims[len(before):], []string{"A", "B"})
	})
}

func TestReusedLeaseReturnsWeightedCapacity(t *testing.T) {
	r := newRig(t, core.Config{MaxPods: 6}, tenant("A", policy.TenantSettings{}), tenant("B", policy.TenantSettings{}))
	for _, id := range []string{"one", "two", "three", "four", "five"} {
		r.pool.add(id, "A", "B")
		r.source.add("A", id, "alice", 0)
		r.dispatch()
		if r.next(id) != id {
			t.Fatal(id)
		}
	}
	r.pool.add("starting", "A", "B")
	r.pool.find("starting").state = core.PodStarting
	r.source.add("A", "six", "alice", 0)
	for _, id := range []string{"b1", "b2", "b3"} {
		r.source.add("B", id, "bob", time.Minute)
	}
	r.core.TaskEnded("one", "one", "done")
	r.dispatch()
	if _, backs := r.pool.snapshot(); len(backs) != 1 {
		t.Fatalf("A renewed above share with B waiting for three pods and only one starting: %v", backs)
	}
	r.pool.ready("one")
	r.dispatch()
	if got := r.next("one"); got != "b1" {
		t.Fatalf("replacement picked up %q", got)
	}
	r.core.TaskEnded("two", "two", "done")
	r.dispatch()
	if _, backs := r.pool.snapshot(); len(backs) != 2 {
		t.Fatalf("second release still needed for B: %v", backs)
	}
	r.core.TaskEnded("three", "three", "done")
	r.dispatch()
	if got := r.next("three"); got != "six" {
		t.Fatalf("A should keep its third slot, got %q", got)
	}
}

func TestPartialWarmRegistration(t *testing.T) {
	for _, late := range []bool{false, true} {
		t.Run(map[bool]string{false: "absent", true: "joining"}[late], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newRig(t, core.Config{MaxPods: 4}, tenant("A", policy.TenantSettings{}), tenant("B", policy.TenantSettings{}))
				for _, id := range []string{"one", "two"} {
					r.pool.add(id, "A", "B")
					r.source.add("A", id, "alice", 0)
					r.dispatch()
					if r.next(id) != id {
						t.Fatal(id)
					}
				}
				r.source.add("A", "three", "alice", 0)
				r.source.add("B", "b1", "bob", time.Minute)
				r.source.add("B", "b2", "bob", time.Minute)
				r.pool.add("fresh", "A")
				done := make(chan struct{})
				go func() { defer close(done); r.dispatch() }()
				synctest.Wait()
				want := "three"
				if late {
					time.Sleep(6 * time.Millisecond)
					r.pool.mu.Lock()
					r.pool.find("fresh").tenants = append(r.pool.find("fresh").tenants, "B")
					r.pool.mu.Unlock()
					r.core.PodServes("fresh", "B")
					want = "b1"
				}
				select {
				case <-done:
				case <-time.After(20 * time.Millisecond):
					t.Fatal("registration delayed dispatch past the deadline")
				}
				if got := r.next("fresh"); got != want {
					t.Fatalf("partial registration picked %q, want %q", got, want)
				}
			})
		})
	}
}

func TestRegistrationDeadlineSharedAcrossAcquisitions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, core.Config{MaxPods: 20}, tenant("A", policy.TenantSettings{}), tenant("B", policy.TenantSettings{}))
		for i := range 10 {
			id := fmt.Sprint(i)
			r.pool.add(id, "A", "B")
			r.source.add("A", id, "alice", 0)
			r.dispatch()
			if r.next(id) != id {
				t.Fatal(id)
			}
		}
		r.source.add("A", "extra", "alice", 0)
		for i := range 10 {
			id := fmt.Sprintf("x%d", i)
			r.pool.add(id, "A")
			r.source.add("B", id, "bob", time.Minute)
		}
		start := time.Now()
		r.dispatch()
		if got := r.next("x0"); got != "extra" {
			t.Fatal(got)
		}
		if elapsed := time.Since(start); elapsed > 20*time.Millisecond {
			t.Fatalf("one scheduling round waited %v with 10 partial registrations", elapsed)
		}
	})
}

func TestReclamationDoesNotDropSecondCompletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, core.Config{MaxPods: 7, DispatchInterval: time.Hour}, tenant("A", policy.TenantSettings{}), tenant("B", policy.TenantSettings{}), tenant("C", policy.TenantSettings{}))
		for _, id := range []string{"A1", "A2", "A3", "A4", "C1", "C2"} {
			r.pool.add(id, "A", "B", "C")
			r.source.add(id[:1], id, "alice", 0)
			r.dispatch()
			if r.next(id) != id {
				t.Fatal(id)
			}
		}
		r.pool.add("start", "A", "B", "C")
		r.pool.find("start").state = core.PodStarting
		for _, id := range []string{"A5", "B1", "B2", "C3"} {
			r.source.add(id[:1], id, "bob", time.Minute)
		}
		r.dispatch()
		r.core.TaskEnded("A1", "A1", "done")
		r.core.TaskEnded("C1", "C1", "done")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		go r.core.Run(ctx)
		synctest.Wait()
		time.Sleep(30 * time.Millisecond)
		synctest.Wait()
		_, backs := r.pool.snapshot()
		got := r.next("C1")
		if len(backs) != 1 || got != "C3" {
			cancel()
			synctest.Wait()
			r.dispatch()
			t.Fatalf("C left idle, after manual tick C got %q; returns %v", r.next("C1"), backs)
		}
	})
}

func TestClaimBlockedDuringPartialRegistration(t *testing.T) {
	for _, action := range []string{"cancel", "depose", "write failure"} {
		t.Run(action, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r := newRig(t, core.Config{MaxPods: 4}, tenant("A", policy.TenantSettings{}), tenant("B", policy.TenantSettings{}))
				for _, id := range []string{"p", "q"} {
					r.pool.add(id, "A", "B")
					r.source.add("A", id, "alice", 0)
					r.dispatch()
					if r.next(id) != id {
						t.Fatal(id)
					}
				}
				r.source.add("A", "extra", "alice", 0)
				r.source.add("B", "b1", "bob", time.Minute)
				r.source.add("B", "b2", "bob", time.Minute)
				r.pool.add("fresh", "A")
				if err := r.core.Flush(context.Background()); err != nil {
					t.Fatal(err)
				}
				before, _, _ := r.source.snapshot()
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				if action == "depose" {
					r.store.failWith(core.ErrDeposed)
				} else if action == "write failure" {
					r.store.failWith(errors.New("store unavailable"))
				}
				done := make(chan struct{})
				go func() { r.core.DispatchOnce(ctx); close(done) }()
				synctest.Wait()
				if action == "cancel" {
					cancel()
				} else if action == "depose" {
					select {
					case <-r.core.Deposed():
					default:
						t.Fatal("no deposed signal")
					}
				}
				now, _, _ := r.source.snapshot()
				if len(now) > len(before) {
					t.Fatal("claim happened before barrier")
				}
				<-done
				after, _, _ := r.source.snapshot()
				if len(after) > len(before) {
					t.Fatalf("new upstream claim after %s signal: %v", action, after)
				}
			})
		})
	}
}

type cancelBeforeSend struct {
	*fakePool
	cancel context.CancelFunc
}

func (p cancelBeforeSend) CanClaim(pod, tenant string, k policy.Kind) bool {
	ready := p.fakePool.CanClaim(pod, tenant, k)
	if ready {
		p.cancel()
	}
	return ready
}

func TestCancelledBeforeSendDoesNotBackOff(t *testing.T) {
	r := newRig(t, core.Config{MaxPods: 1, Backoff: time.Hour}, tenant("A", policy.TenantSettings{}))
	r.pool.add("p", "A")
	r.dispatch()
	before, _, _ := r.source.snapshot()
	r.source.add("A", "a", "alice", 0)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	r.core.Connect(r.source, cancelBeforeSend{r.pool, cancel})
	r.core.DispatchOnce(ctx)
	if claims, _, _ := r.source.snapshot(); ctx.Err() == nil || len(claims) != len(before) {
		t.Fatalf("cancelled before send: %v", claims)
	}
	r.core.Connect(r.source, r.pool)
	r.dispatch()
	if got := r.next("p"); got != "a" {
		t.Fatalf("valid retry got %q", got)
	}
}

// The first completion is already queued while the second is still
// settling. A free replacement appears before the second pause returns.
func TestCompletionWhileAnotherPauseIsBlocked(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newRig(t, core.Config{MaxPods: 2, HoldTimeout: time.Hour, DispatchInterval: time.Hour}, tenant("A", policy.TenantSettings{}), tenant("B", policy.TenantSettings{}))
		for _, id := range []string{"A", "B"} {
			r.pool.add(id, id)
			key := ""
			if id == "B" {
				key = "issue:1"
			}
			r.source.addTask(id, policy.KindPool, id, key, id, 0)
			r.dispatch()
			if r.next(id) != id {
				t.Fatal(id)
			}
		}
		r.source.add("A", "a2", "alice", 0)
		r.source.add("B", "b2", "bob", time.Minute)
		r.dispatch()
		r.core.TaskEnded("A", "A", "done")
		gate := make(chan struct{})
		r.pool.pauseGate = gate
		go r.core.TaskEnded("B", "B", "done")
		synctest.Wait()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go r.core.Run(ctx)
		synctest.Wait()
		if got := r.next("A"); got != "a2" {
			close(gate)
			t.Fatalf("first %q", got)
		}
		r.pool.add("free", "B")
		close(gate)
		synctest.Wait()
		if got := r.next("free"); got != "b2" {
			t.Fatalf("second %q", got)
		}
	})
}
