package core_test

import (
	"context"
	"testing"
	"time"

	"sandbox-manager/internal/core"
	"sandbox-manager/internal/policy"
)

func TestTickRechecksReadyIdle(t *testing.T) {
	for _, mode := range []string{"two", "bounded", "not ready", "fair", "higher without idle", "unknown"} {
		t.Run(mode, func(t *testing.T) {
			r := newRig(t, core.Config{MaxPods: 4}, tenant("a", policy.TenantSettings{}), tenant("b", policy.TenantSettings{}))
			ids := []string{"a1", "a2", "a3"}
			if mode == "fair" {
				ids = append(ids, "b1")
			}
			for _, id := range ids {
				r.pool.add(id, "a", "b")
				r.source.add(id[:1], id, "alice", 0)
				r.dispatch()
				if r.next(id) != id {
					t.Fatal(id)
				}
			}
			for _, id := range ids {
				r.core.TaskEnded(id, id, "done")
			}
			if mode == "not ready" {
				r.pool.mu.Lock()
				for _, id := range ids[1:] {
					r.pool.find(id).tenants = nil
				}
				r.pool.mu.Unlock()
			}
			r.source.add("a", "first", "alice", 0)
			r.source.add("a", "second", "alice", time.Second)
			want := 2
			switch mode {
			case "bounded":
				r.source.add("a", "third", "alice", 2*time.Second)
			case "fair", "higher without idle":
				r.source.add("b", "borrower", "bob", 2*time.Second)
				if mode == "higher without idle" {
					want = 1
				}
			case "unknown":
				r.source.pending["a"] = context.Canceled
				want = 1
			case "not ready":
				want = 1
			}
			prior, _, _ := r.source.snapshot()
			r.dispatch()
			claims, _, _ := r.source.snapshot()
			got := claims[len(prior):]
			if len(got) != want || got[0] != "a" || mode == "fair" && got[1] != "b" {
				t.Fatalf("claims %v, want %d", got, want)
			}
			delivered := map[string]bool{}
			for _, id := range ids {
				delivered[r.next(id)] = true
			}
			second := "second"
			if mode == "fair" {
				second = "borrower"
			}
			if !delivered["first"] || want == 2 && !delivered[second] || delivered["third"] {
				t.Fatal(delivered)
			}
			if _, backs := r.pool.snapshot(); len(backs) > 0 {
				t.Fatal(backs)
			}
		})
	}
}

func TestIdleTickStopsOnLossOfAuthority(t *testing.T) {
	for _, mode := range []string{"quota", "cancel", "deposed", "outage", "lost ready", "reordered", "withdrawn"} {
		t.Run(mode, func(t *testing.T) {
			r := newRig(t, core.Config{MaxPods: 2}, tenant("a", policy.TenantSettings{}))
			for _, id := range []string{"a1", "a2"} {
				r.pool.add(id, "a")
				r.source.add("a", id, "alice", 0)
				r.dispatch()
				if r.next(id) != id {
					t.Fatal(id)
				}
			}
			for _, id := range []string{"a1", "a2"} {
				r.core.TaskEnded(id, id, "done")
			}
			r.source.add("a", "first", "alice", 0)
			r.source.add("a", "second", "alice", time.Second)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if mode == "quota" {
				r.core.SetTenants(ctx, []core.Tenant{tenant("a", policy.TenantSettings{Quota: 1})})
			}
			if mode == "reordered" {
				r.source.created["second"] = t0.Add(-time.Second)
			}
			r.flush()
			r.core.Connect(cancelAfterClaim{r.source, func() {
				switch mode {
				case "cancel":
					cancel()
				case "deposed":
					r.store.failWith(core.ErrDeposed)
				case "outage":
					r.store.failWith(context.DeadlineExceeded)
				case "lost ready":
					r.pool.mu.Lock()
					for _, p := range r.pool.pods {
						p.tenants = nil
					}
					r.pool.mu.Unlock()
				case "withdrawn":
					r.source.mu.Lock()
					delete(r.source.queues, "a")
					r.source.mu.Unlock()
				}
			}}, r.pool)
			prior, _, _ := r.source.snapshot()
			r.core.DispatchOnce(ctx)
			claims, _, _ := r.source.snapshot()
			want := 1
			if mode == "withdrawn" {
				want = 2
			}
			if len(claims)-len(prior) != want {
				t.Fatalf("%v: %v", mode, claims[len(prior):])
			}
			if mode == "deposed" || mode == "outage" {
				for _, id := range []string{"a1", "a2"} {
					if r.next(id) != "" {
						t.Fatal("delivered through store failure")
					}
				}
				if mode == "deposed" {
					select {
					case <-r.core.Deposed():
					default:
						t.Fatal("not deposed")
					}
				}
			}
		})
	}
}
