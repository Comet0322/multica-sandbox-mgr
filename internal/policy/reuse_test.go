package policy_test

import (
	"testing"

	"sandbox-manager/internal/policy"
)

func TestIdleWhileAnotherTenantWaits(t *testing.T) {
	cfg := policy.Config{MaxPods: 3, Routes: map[policy.Kind]policy.Route{
		policy.KindPool:  {Runtime: "cpu", Max: 2},
		policy.KindClean: {Runtime: "gpu", Max: 1, Clean: true},
	}, Runtime: func(string) string { return "cpu" }, SharedKey: func(k string) bool { return k != "" }}
	p, err := policy.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"a", "b"} {
		if err := p.SetTenant(id, policy.TenantSettings{Quota: 1}); err != nil {
			t.Fatal(err)
		}
	}
	p.PodRestored("own", policy.PodInfo{Phase: policy.PhaseIdle, Kind: policy.KindPool, Tenant: "a"})
	p.TaskRestored(poolTask("waiting", "b", ""))
	next := queued("next", 0, 0)
	next.Key = "issue:next"
	p.PendingChanged("a", policy.KindPool, []policy.Pending{next, queued("later", 0, 0)})
	req := policy.ClaimRequest{Tenants: []string{"a", "b"}, Kinds: poolOnly, LivePods: 2, Starting: 1, Capacity: map[string]policy.Capacity{"cpu": {Live: 2, Starting: 1}}, Exhausted: map[string]bool{"cpu": true}}
	ds := p.RequestClaim(req)
	if len(ds) != 1 {
		t.Fatalf("idle pod blocked: %v", ds)
	}
	c, ok := ds[0].(policy.Claim)
	if !ok || c.Pod != "own" || c.Tenant != "a" {
		t.Fatal(ds)
	}
	if more := p.RequestClaim(req); len(more) != 0 {
		t.Fatal(more)
	}
	task := poolTask("next", "a", next.Key)
	ds = p.ClaimReturned(c.ID, &task, false)
	if len(ds) != 1 {
		t.Fatal(ds)
	}
	if d, ok := ds[0].(policy.Place); !ok || d.Pod != "own" || d.Task != "next" {
		t.Fatal(ds)
	}
	if ds = p.PodAcquired("new", "a"); len(ds) != 0 {
		t.Fatal(ds)
	}
	ds = p.PodRegistered("new", "b")
	if len(ds) != 1 {
		t.Fatal(ds)
	}
	if placed, ok := ds[0].(policy.Place); !ok || placed.Task != "waiting" || placed.Pod != "new" {
		t.Fatal(ds)
	}
}

func TestWaitingReplacementProtectsOtherCapacity(t *testing.T) {
	for _, tc := range []string{"quota", "unknown", "empty", "warm", "linger", "unregistered", "other tenant", "clean", "different runtime", "held owner"} {
		t.Run(tc, func(t *testing.T) {
			cfg := policy.Config{MaxPods: 3, Ready: func(string, string, policy.Kind) bool { return tc != "unregistered" }}
			if tc == "different runtime" {
				cfg.Routes = map[policy.Kind]policy.Route{policy.KindPool: {Runtime: "cpu", Max: 2}, "gpu": {Runtime: "gpu", Max: 1}}
				cfg.Runtime = func(id string) string {
					if id == "own" {
						return "gpu"
					}
					return "cpu"
				}
			}
			cfg.SharedKey = func(k string) bool { return k != "" }
			p, err := policy.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			for _, id := range []string{"a", "b", "c"} {
				if err := p.SetTenant(id, policy.TenantSettings{Quota: 1}); err != nil {
					t.Fatal(err)
				}
			}
			k := policy.KindPool
			if tc == "clean" {
				k = policy.KindClean
			}
			info := policy.PodInfo{Phase: policy.PhaseIdle, Kind: policy.KindPool, Tenant: "a"}
			switch tc {
			case "quota":
				p.PodRestored("busy", policy.PodInfo{Phase: policy.PhaseRunning, Kind: k, Tenant: "a", Task: "running"})
			case "different runtime":
				info.Kind = "gpu"
			case "held owner":
				p.PodRestored("held", policy.PodInfo{Phase: policy.PhaseHeld, Kind: k, Tenant: "a", Key: "issue:1"})
			case "other tenant":
				info.Tenant = "c"
			case "linger":
				info.Phase = policy.PhaseLinger
				info.Key = "issue:prior"
			}
			if tc == "warm" {
				p.PodAcquired("own", "a")
			} else {
				p.PodRestored("own", info)
			}
			p.TaskRestored(poolTask("waiting", "b", ""))
			switch tc {
			case "held owner":
				next := queued("next", 0, 0)
				next.Key = "issue:1"
				p.PendingChanged("a", k, []policy.Pending{next})
			case "empty":
				p.PendingChanged("a", k, nil)
			case "unknown":
				p.PendingUnknown("a", k)
			default:
				p.PendingChanged("a", k, []policy.Pending{queued("next", 0, 0)})
			}
			req := policy.ClaimRequest{Tenants: []string{"a", "b", "c"}, Kinds: []policy.Kind{k}, LivePods: 3, Starting: 1, NoCapacity: true}
			if tc == "different runtime" {
				req.Capacity = map[string]policy.Capacity{"cpu": {Live: 2, Starting: 1}, "gpu": {Live: 1}}
				req.Exhausted = map[string]bool{"cpu": true}
			}
			if ds := p.RequestClaim(req); len(ds) != 0 {
				t.Fatal(ds)
			}
		})
	}
}
