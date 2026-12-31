package core_test

import (
	"testing"
	"time"

	"sandbox-manager/internal/core"
	"sandbox-manager/internal/policy"
)

func TestCommittedReplacementBetweenDeletionAndCreate(t *testing.T) {
	r := newRig(t, core.Config{MaxPods: 4}, tenant("A", policy.TenantSettings{}), tenant("B", policy.TenantSettings{}))
	for _, id := range []string{"one", "two", "three", "four"} {
		r.pool.add(id, "A", "B")
		r.source.add("A", id, "alice", 0)
		r.dispatch()
		if r.next(id) != id {
			t.Fatal(id)
		}
	}
	r.source.add("A", "renew", "alice", 0)
	for _, id := range []string{"b1", "b2"} {
		r.source.add("B", id, "bob", time.Minute)
	}
	for i, id := range []string{"one", "two"} {
		r.core.TaskEnded(id, id, "done")
		r.dispatch()
		if _, backs := r.pool.snapshot(); len(backs) != i+1 {
			t.Fatalf("after %s, returned %v", id, backs)
		}
		// HandBack starts a replacement immediately in the fake. Model the
		// service interval in which deletion has finished but no pod exists.
		r.pool.lose(id)
	}
	r.core.TaskEnded("three", "three", "done")
	r.dispatch()
	if _, backs := r.pool.snapshot(); len(backs) != 2 || r.next("three") != "renew" {
		t.Fatalf("retired more than B needs: %v", backs)
	}
}

func TestVacatedRoomForAReturningLender(t *testing.T) {
	for _, mode := range []string{"cancelled", "served on own pod"} {
		t.Run(mode, func(t *testing.T) {
			maxPods := 3
			if mode != "cancelled" {
				maxPods++
			}

			r := newRig(t, core.Config{MaxPods: maxPods}, tenant("A", policy.TenantSettings{}), tenant("B", policy.TenantSettings{}), tenant("C", policy.TenantSettings{Guarantee: 1, LendingLimit: 1}))
			for _, id := range []string{"one", "two", "three"} {
				r.pool.add(id, "A", "B", "C")
				r.source.add("A", id, "alice", 0)
				r.dispatch()
				if r.next(id) != id {
					t.Fatal(id)
				}
			}
			if mode != "cancelled" {
				r.pool.add("self", "A", "B", "C")
				r.source.add("B", "self", "bob", 0)
				r.dispatch()
				if r.next("self") != "self" {
					t.Fatal("missing initial B task")
				}
			}
			r.source.add("B", "waiting", "bob", time.Minute)
			r.core.TaskEnded("one", "one", "done")
			r.dispatch()
			if _, b := r.pool.snapshot(); len(b) != 1 {
				t.Fatalf("first %v", b)
			}
			r.pool.lose("one")
			if mode == "cancelled" {
				r.source.mu.Lock()
				delete(r.source.queues, "B")
				r.source.mu.Unlock()
			} else {
				r.core.TaskEnded("self", "self", "done")
				r.dispatch()
				if r.next("self") != "waiting" {
					t.Fatal("B did not reuse its own pod")
				}
			}
			r.source.add("C", "third", "chris", time.Minute)
			r.source.add("A", "renew", "alice", time.Minute)
			r.core.TaskEnded("two", "two", "done")
			r.dispatch()
			if _, b := r.pool.snapshot(); len(b) != 1 {
				t.Fatalf("unneeded retirement %v", b)
			}
			if r.next("two") != "renew" {
				t.Fatal("no renewal")
			}
		})
	}
}
