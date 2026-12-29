package policy_test

import (
	"testing"
	"time"

	"sandbox-manager/internal/policy"
)

func TestRoutesSeparateIssueOwnersAndShareQuota(t *testing.T) {
	p, err := policy.New(policy.Config{MaxPods: 2, TaskSlots: 2, HoldTimeout: time.Hour, Linger: time.Minute,
		SharedKey: func(string) bool { return true }, Runtime: func(id string) string { return id },
		Routes: map[policy.Kind]policy.Route{"one": {Runtime: "a", Max: 1}, "two": {Runtime: "b", Max: 1, Clean: true}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := p.SetTenant("tenant", policy.TenantSettings{Quota: 1}); err != nil {
		t.Fatal(err)
	}
	p.PodAcquired("a", "tenant")
	p.PodAcquired("b", "tenant")
	req := policy.ClaimRequest{Tenants: []string{"tenant"}, Kinds: []policy.Kind{"one", "two"}, LivePods: 2, Capacity: map[string]policy.Capacity{"a": {Live: 1}, "b": {Live: 1}}, Exhausted: map[string]bool{"a": true, "b": true}}
	claim := func(k policy.Kind, id string) {
		t.Helper()
		ds := p.RequestClaim(req)
		if len(ds) != 1 {
			t.Fatalf("claim %s: %v", k, ds)
		}
		c, ok := ds[0].(policy.Claim)
		if !ok || c.Pod != id || c.Kind != k {
			t.Fatalf("claim %s: %v", k, ds)
		}
		p.ClaimReturned(c.ID, &policy.Task{Tenant: "tenant", Kind: k, ID: id, Key: "shared"}, false)
		if pod, _ := p.Pod(id); pod.Task != id {
			t.Fatalf("wrong owner: %+v", pod)
		}
	}
	claim("one", "a")
	p.PendingChanged("tenant", "two", []policy.Pending{{ID: "b", Key: "shared", Status: policy.StatusQueued}})
	if ds := p.RequestClaim(req); len(ds) != 0 {
		t.Fatalf("quota bypass: %v", ds)
	}
	if err := p.SetTenant("tenant", policy.TenantSettings{Quota: 2}); err != nil {
		t.Fatal(err)
	}
	claim("two", "b")
	p.TaskEnded("a", "done")
	if pod, _ := p.Pod("a"); pod.Phase != policy.PhaseLinger {
		t.Fatalf("expected lingering: %+v", pod)
	}
	p.PendingChanged("tenant", "two", []policy.Pending{{ID: "next", Key: "other", Status: policy.StatusQueued}})
	p.PendingChanged("tenant", "one", nil)
	p.RequestClaim(req)
	if pod, _ := p.Pod("a"); pod.Phase != policy.PhaseLinger {
		t.Fatal("B displaced A's lingering pod")
	}
}

func TestHandoffRequiresTheSharedIssueOwner(t *testing.T) {
	p, err := policy.New(policy.Config{
		SharedKey: func(key string) bool { return key == "issue" },
		Runtime:   func(string) string { return "a" },
		Routes:    map[policy.Kind]policy.Route{"clean": {Runtime: "a", Clean: true, Max: 2}, "pool": {Runtime: "a", Max: 2}, "other": {Runtime: "b", Max: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	p.PodRestored("owner", policy.PodInfo{Phase: policy.PhaseRunning, Kind: "clean", Tenant: "ws", Key: "issue", Task: "t"})
	task := policy.Task{ID: "t", Tenant: "ws", Kind: "pool", Key: "issue"}
	if !p.OwnsHandoff("owner", task) {
		t.Fatal("pool follow-up lost its clean owner")
	}
	for _, other := range []policy.Task{
		{Tenant: "ws", Kind: "other", Key: "issue"},
		{Tenant: "ws", Kind: "pool", Key: "wrong"},
		{Tenant: "other", Kind: "pool", Key: "issue"},
	} {
		if p.OwnsHandoff("owner", other) {
			t.Fatalf("accepted %+v", other)
		}
	}
	p.PodRestored("later", policy.PodInfo{Phase: policy.PhaseRunning, Kind: "pool", Tenant: "ws", Key: "issue", Task: "another"})
	if p.OwnsHandoff("later", task) {
		t.Fatal("later pod displaced the owner")
	}
	p.PodRestored("private", policy.PodInfo{Phase: policy.PhaseRunning, Kind: "clean", Tenant: "ws", Key: "chat", Task: "private"})
	task.Key = "chat"
	if p.OwnsHandoff("private", task) {
		t.Fatal("shared a private key across daemons")
	}
}
