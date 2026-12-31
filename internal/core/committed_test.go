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
