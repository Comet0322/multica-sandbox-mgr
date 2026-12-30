package policy

import "testing"

func TestMatchIssueAlternatives(t *testing.T) {
	p, err := New(Config{MaxPods: 2, Ready: func(id, tenant string, k Kind) bool { return id == "x" && k == "p" || id == "y" && k == "q" }})
	if err != nil {
		t.Fatal(err)
	}
	x, y := &podState{id: "x", phase: PhaseIdle}, &podState{id: "y", phase: PhaseIdle}
	for _, k := range [][]Kind{{"p", "q"}, {"q", "p"}} {
		match := p.matchPods("D", []podDemand{{k, true}, {[]Kind{"p"}, true}}, []*podState{x, y}, 2)
		if len(match) != 2 || match[x].index != 1 || match[y].kind != "q" {
			t.Fatalf("issue consumed the other job's only pod: %v", match)
		}
	}
}

func TestMatchMixedSupplyAtClaimAndPlacement(t *testing.T) {
	for _, idle := range []string{"x", "y"} {
		t.Run(idle, func(t *testing.T) {
			p, err := New(Config{MaxPods: 2, TaskSlots: 2, SharedKey: func(k string) bool { return k != "" }, Ready: func(id, tenant string, k Kind) bool { return id == "x" || k == "p" }})
			if err != nil {
				t.Fatal(err)
			}
			p.SetTenant("D", TenantSettings{Quota: 2})
			for _, id := range []string{"x", "y"} {
				if id == idle {
					p.PodRestored(id, PodInfo{Tenant: "D", Kind: "p", Phase: PhaseIdle})
				} else {
					p.PodAcquired(id, "D")
				}
			}
			r := ClaimRequest{Tenants: []string{"D"}, Kinds: []Kind{"p", "q"}, LivePods: 2, NoCapacity: true}
			for _, k := range r.Kinds {
				p.PendingChanged("D", k, []Pending{{ID: string(k), Key: string(k), Status: StatusQueued}})
			}
			for i, k := range r.Kinds {
				ds := p.RequestClaim(r)
				if len(ds) != 1 {
					t.Fatal(ds)
				}
				c, ok := ds[0].(Claim)
				if !ok || c.Kind != k || c.Pod != []string{"y", "x"}[i] {
					t.Fatalf("expected %s claim, got %v", k, ds)
				}
				p.ClaimReturned(c.ID, &Task{Tenant: "D", ID: string(k), Kind: k, Key: string(k)}, false)
				if p.pods[c.Pod].phase != PhaseRunning {
					t.Fatalf("placement lost %s", c.Pod)
				}
			}
		})
	}
}
