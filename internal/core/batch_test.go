package core_test

import (
	"context"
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
