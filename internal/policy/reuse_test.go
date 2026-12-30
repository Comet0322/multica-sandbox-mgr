package policy_test

import (
	"sandbox-manager/internal/policy"
	"testing"
)

func TestIdleWhileAnotherTenantWaits(t *testing.T) {
	p, err := policy.New(policy.Config{MaxPods: 2})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b"} {
		if err := p.SetTenant(id, policy.TenantSettings{Quota: 1}); err != nil {
			t.Fatal(err)
		}
	}
	p.PodRestored("own", policy.PodInfo{Phase: policy.PhaseRunning, Kind: policy.KindPool, Tenant: "a", Task: "old"})
	p.TaskEnded("old", "done")
	p.TaskRestored(poolTask("waiting", "b", ""))
	p.PendingChanged("a", policy.KindPool, []policy.Pending{queued("next", 0, 0), queued("later", 0, 0)})
	req := policy.ClaimRequest{Tenants: []string{"a", "b"}, Kinds: poolOnly, LivePods: 2, Starting: 1, NoCapacity: true}
	ds := p.RequestClaim(req)
	if len(ds) != 1 {
		t.Fatalf("idle pod blocked: %v", ds)
	}
	if c, ok := ds[0].(policy.Claim); !ok || c.Pod != "own" || c.Tenant != "a" {
		t.Fatal(ds)
	}
	if more := p.RequestClaim(req); len(more) != 0 {
		t.Fatal(more)
	}
	ds = p.PodAcquired("new", "a", "b")
	if len(ds) != 1 {
		t.Fatal(ds)
	}
	if placed, ok := ds[0].(policy.Place); !ok || placed.Task != "waiting" || placed.Pod != "new" {
		t.Fatal(ds)
	}
}
