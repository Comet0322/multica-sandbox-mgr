package policy

import "testing"

func TestExclusiveEligibility(t *testing.T) {
	for _, mode := range []string{"unique", "unregistered third", "stale third", "usable third", "either", "competitor not ready", "alternative lost", "different backing", "multiple kinds", "claimed", "owner", "quota", "excluded", "not registered", "three pods", "other idle", "lender"} {
		t.Run(mode, func(t *testing.T) {
			p, r := turnover(t, []int{1, 2, 2, 2, 3}, []int{1, 1, 0, 0, 0})
			p.PodAcquired("shared", "a", "b")
			p.PodAcquired("exclusive", "a")
			b := Target{"b", KindPool}
			expected := "shared"
			checks := 0
			p.cfg.Ready = func(id, z string, k Kind) bool {
				if z == "e" && mode == "stale third" {
					return false
				}
				if id == "exclusive" && z == "a" {
					checks++
					return mode != "alternative lost" || checks == 1
				}
				return !(mode == "competitor not ready" && id == "shared" && z == "b")
			}
			switch mode {
			case "unregistered third", "stale third", "usable third":
				p.PendingChanged("e", KindPool, []Pending{{ID: "third", Status: StatusQueued}})
				if mode != "unregistered third" {
					p.PodRegistered("exclusive", "e")
					p.PodRegistered("shared", "e")
				}
				if mode != "usable third" {
					expected = "exclusive"
				}
			case "unique":
				expected = "exclusive"
			case "either":
				p.PodRegistered("exclusive", "b")
			case "different backing":
				p.cfg.Routes = map[Kind]Route{KindPool: {Runtime: "local", Max: 19}, KindClean: {Runtime: "remote", Max: 1, Clean: true}}
				p.cfg.Runtime = func(id string) string {
					if id == "exclusive" {
						return "remote"
					}
					return "local"
				}
			case "multiple kinds":
				r.Kinds = append(r.Kinds, KindClean)
			case "claimed":
				p.pods["exclusive"].claim = &claimInFlight{target: b}
			case "owner":
				p.cfg.SharedKey = func(string) bool { return true }
				p.pods["b0"].key = "issue"
				p.pending[b].queued[0].Key = "issue"
			case "quota":
				if err := p.SetTenant("b", TenantSettings{Quota: 2}); err != nil {
					t.Fatal(err)
				}
			case "excluded":
				r.Exclude = []Target{b}
			case "not registered":
				delete(p.pods["shared"].tenants, "b")
			case "three pods":
				p.PodAcquired("third", "a")
			case "other idle":
				p.PodRestored("self", PodInfo{Tenant: "b", Kind: KindPool, Phase: PhaseIdle})
			case "lender":
				if err := p.SetTenant("b", TenantSettings{Guarantee: 5, LendingLimit: 5}); err != nil {
					t.Fatal(err)
				}
			}
			ds := p.RequestClaim(r)
			if len(ds) != 1 {
				t.Fatal(ds)
			}
			c, ok := ds[0].(Claim)
			first := "a"
			if mode == "lender" {
				first = "b"
			}
			if !ok || c.Tenant != first || c.Pod != expected {
				t.Fatalf("wanted %s on %s, got %v", first, expected, ds)
			}
			if mode == "alternative lost" && checks < 2 {
				t.Fatal("missing fresh Ready check")
			}
			p.ClaimReturned(c.ID, nil, true)
			if len(p.inFlight) != 0 || p.pods[expected].claim != nil {
				t.Fatal("failed request retained the slot")
			}
		})
	}
}

func TestIdleFollowupLeavesWarmPairAndReplacementAlone(t *testing.T) {
	p, r := turnover(t, []int{1, 2, 2, 2, 3}, []int{1, 1, 0, 0, 0})
	p.PodAcquired("shared", "a", "b")
	p.PodAcquired("exclusive", "a")
	r.IdleOnly = true
	r.ReservedDeletions = []string{"b0"}
	if ds := p.RequestClaim(r); len(ds) != 0 || len(p.startingFor) != 0 {
		t.Fatal(ds, p.startingFor)
	}
	r.IdleOnly = false
	ds := p.RequestClaim(r)
	if len(ds) != 1 {
		t.Fatal(ds)
	}
	if c, ok := ds[0].(Claim); !ok || c.Tenant != "a" || c.Pod != "exclusive" {
		t.Fatal(ds)
	}
}
