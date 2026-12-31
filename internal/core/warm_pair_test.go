package core_test

import (
	"testing"
	"time"

	"sandbox-manager/internal/core"
	"sandbox-manager/internal/policy"
)

func TestExclusiveWarmPair(t *testing.T) {
	t.Run("shared then A", func(t *testing.T) { warmPair(t, "both", "exclusive", "a") })
	t.Run("A then shared", func(t *testing.T) { warmPair(t, "exclusive", "both", "a") })
	t.Run("shared first", func(t *testing.T) { warmPair(t, "both", "exclusive", "b") })
	t.Run("exclusive first", func(t *testing.T) { warmPair(t, "exclusive", "both", "b") })
}
func warmPair(t *testing.T, first, second, exclusive string) {
	r := newRig(t, core.Config{MaxPods: 5}, tenant("a", policy.TenantSettings{Weight: 2}), tenant("b", policy.TenantSettings{}), tenant("e", policy.TenantSettings{}))
	for _, id := range []string{"a1", "a2", "e1"} {
		z := id[:1]
		r.pool.add(id, "a", "b", "e")
		r.source.add(z, id, z, 0)
		r.dispatch()
		if r.next(id) != id {
			t.Fatal(id)
		}
	}
	r.pool.add(first, "e")
	r.pool.add(second, "e")
	r.source.add("b", "jobB", "b", time.Second)
	r.core.TaskEnded("e1", "e1", "done")
	r.dispatch()
	if _, b := r.pool.snapshot(); len(b) != 1 {
		t.Fatal("first retire", b)
	}
	for _, v := range [][2]string{{"both", "a"}, {"both", "b"}, {"exclusive", exclusive}} {
		r.pool.mu.Lock()
		pd := r.pool.find(v[0])
		pd.tenants = append(pd.tenants, v[1])
		r.pool.mu.Unlock()
		r.core.PodServes(v[0], v[1])
	}
	r.source.add("a", "jobA", "a", 2*time.Second)
	r.dispatch()
	r.dispatch()
	r.dispatch()
	a, b := r.next("both"), r.next("exclusive")
	if exclusive == "a" {
		a, b = b, a
	}
	if a != "jobA" || b != "jobB" {
		t.Fatalf("shared=%s exclusive=%s", a, b)
	}
}
