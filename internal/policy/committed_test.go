package policy

import (
	"fmt"
	"testing"
)

func turnover(t *testing.T, running, queued []int) (*Policy, ClaimRequest) {
	t.Helper()
	p, err := New(Config{MaxPods: 20})
	if err != nil {
		t.Fatal(err)
	}
	req := ClaimRequest{Tenants: []string{"a", "b", "c", "d", "e"}, Kinds: []Kind{KindPool}, LivePods: 20, NoCapacity: true}
	settings := []TenantSettings{{Weight: 2, Guarantee: 2, LendingLimit: 1}, {}, {Quota: 2}, {Guarantee: 2, LendingLimit: 2}, {}}
	for i, z := range req.Tenants {
		if err := p.SetTenant(z, settings[i]); err != nil {
			t.Fatal(err)
		}
		for j := range running[i] {
			id := fmt.Sprintf("%s%d", z, j)
			p.PodRestored(id, PodInfo{Phase: PhaseRunning, Tenant: z, Kind: KindPool, Task: id, Started: true})
		}
		var q []Pending
		for j := range queued[i] {
			q = append(q, Pending{ID: fmt.Sprintf("next%s%02d", z, j), Status: StatusQueued, Kind: KindPool})
		}
		p.PendingChanged(z, KindPool, q)
	}
	return p, req
}

func takeReady(t *testing.T, p *Policy, r ClaimRequest, z string) {
	t.Helper()
	ds := p.RequestClaim(r)
	if len(ds) != 1 {
		t.Fatalf("expected claim for %s: %v", z, ds)
	}
	c, ok := ds[0].(Claim)
	if !ok || c.Tenant != z {
		t.Fatalf("expected %s claim, got %v, assigned %v", z, ds, p.startingFor)
	}
	task := Task{ID: p.Queued(z)[0].ID, Tenant: z, Kind: KindPool}
	p.ClaimReturned(c.ID, &task, false)
}

func TestCommittedReplacementBeforeCreate(t *testing.T) {
	p, r := turnover(t, []int{6, 5, 2, 1, 6}, []int{2, 14, 17, 2, 2})
	p.TaskEnded("a0", "done")
	retire := func(id string) {
		t.Helper()
		ds := p.RequestClaim(r)
		if len(ds) != 1 {
			t.Fatal(ds)
		}
		if d, ok := ds[0].(Delete); !ok || d.Pod != id {
			t.Fatalf("wanted retirement of %s got %v", id, ds)
		}
		r.LivePods--
	}
	retire("a0")
	p.TaskEnded("a1", "done")
	takeReady(t, p, r, "a")
	p.TaskEnded("e0", "done")
	retire("e0")
	p.TaskEnded("e1", "done")
	retire("e1")
	n := 0
	for _, tg := range p.startingFor {
		if tg.Tenant == "d" {
			n++
		}
	}
	if n != 2 || len(p.startingFor) != 3 || p.startingFor[2].Tenant != "a" {
		t.Fatalf("two tasks, %d replacements: %v", n, p.startingFor)
	}
}

func TestEvenShareWithFourStarting(t *testing.T) {
	p, r := turnover(t, []int{5, 2, 2, 0, 7}, []int{0, 6, 6, 0, 32})
	r.Starting = 4
	p.TaskEnded("e0", "done")
	takeReady(t, p, r, "e")
	for i := range 4 {
		r.Starting--
		p.PodAcquired(fmt.Sprintf("ready%d", i), r.Tenants...)
		takeReady(t, p, r, "b")
	}
}

func TestBelowShareKeepsCompatibleIdleWhileAnotherPauses(t *testing.T) {
	p, r := turnover(t, []int{3, 5, 2, 3, 6}, []int{1, 6, 14, 2, 17})
	p.TaskEnded("c0", "done")
	takeReady(t, p, r, "c")
	p.TaskEnded("e0", "done")
	ds := p.RequestClaim(r)
	if len(ds) != 1 || len(p.startingFor) != 1 || p.startingFor[0].Tenant != "a" {
		t.Fatal(ds, p.startingFor)
	}
	if d, ok := ds[0].(Delete); !ok || d.Pod != "e0" {
		t.Fatal(ds)
	}
}

func TestReplacementDoesNotConsumeAnotherBackingOrAnAnonymousSlot(t *testing.T) {
	for _, mode := range []string{"another backing", "one start and one vacancy", "two vacancies"} {
		t.Run(mode, func(t *testing.T) {
			p, r := turnover(t, []int{5, 4, 2, 1, 6}, []int{1, 12, 12, 2, 2})
			p.startingFor = []Target{{"d", KindPool}}
			r.LivePods = 19
			switch mode {
			case "another backing":
				p.cfg.Routes = map[Kind]Route{KindPool: {Runtime: "local", Max: 19}, KindClean: {Runtime: "remote", Max: 1, Clean: true}}
				p.cfg.Runtime = func(string) string { return "local" }
				p.startingFor[0].Kind = KindClean
				r.Capacity = map[string]Capacity{"local": {Live: 18}, "remote": {Live: 1, Starting: 1}}
				r.Exhausted = map[string]bool{"local": true}
			case "one start and one vacancy":
				r.Starting = 1
			case "two vacancies":
				r.LivePods = 18
			}
			p.TaskEnded("e0", "done")
			takeReady(t, p, r, "e")
			if len(p.startingFor) != 1 {
				t.Fatal(p.startingFor)
			}
		})
	}
}
func TestBelowShareCannotProtectUnusableIdle(t *testing.T) {
	p, r := turnover(t, []int{3, 5, 2, 3, 6}, []int{1, 6, 14, 2, 17})
	p.cfg.Ready = func(pod, tenant string, k Kind) bool { return pod != "c0" }
	p.TaskEnded("c0", "done")
	ds := p.RequestClaim(r)
	if len(ds) != 1 {
		t.Fatal(ds)
	}
	if d, ok := ds[0].(Delete); !ok || d.Pod != "c0" {
		t.Fatal(ds)
	}
}

func TestVacancyNeedsCurrentUncoveredDemand(t *testing.T) {
	for _, mode := range []string{"cancelled", "partial", "unknown", "in flight", "already placed", "idle covers one", "new queue", "started", "full and started"} {
		t.Run(mode, func(t *testing.T) {
			p, r := turnover(t, []int{5, 2, 2, 1, 7}, []int{1, 2, 14, 1, 2})
			p.startingFor = []Target{{"b", KindPool}, {"b", KindPool}}
			r.LivePods = 18
			p.TaskEnded("e0", "done")
			q := p.Queued("b")
			switch mode {
			case "cancelled":
				p.PendingChanged("b", KindPool, nil)
			case "partial":
				p.PendingChanged("b", KindPool, q[:1])
			case "unknown":
				p.PendingUnknown("b", KindPool)
			case "in flight", "already placed":
				p.PodAcquired("warm", "b")
				p.startingFor = append(p.startingFor, Target{"b", KindPool})
				c := &claimInFlight{id: 44, target: Target{"b", KindPool}, pod: p.pods["warm"], hint: &q[0]}
				p.inFlight[c.id] = c
				c.pod.claim = c
				if mode == "already placed" {
					p.ClaimReturned(c.id, &Task{ID: q[0].ID, Tenant: "b", Kind: KindPool}, false)
				}
			case "idle covers one":
				p.TaskEnded("b0", "done")
			case "new queue":
				q[0].ID = "different"
				q[1].Priority = 99
				p.PendingChanged("b", KindPool, q)
			case "full and started":
				r.LivePods = 20
				r.Starting = 2
				p.PendingChanged("b", KindPool, nil)
			case "started":
				r.Starting = 1
				r.LivePods = 19
				p.PendingChanged("b", KindPool, q[:1])
			}
			ds := p.RequestClaim(r)
			if mode == "new queue" {
				if len(p.startingFor) != 3 || p.startingFor[2].Tenant != "d" {
					t.Fatal(ds, p.startingFor)
				}
			} else if len(p.startingFor) != 2 {
				t.Fatalf("double retirement: %v %v", ds, p.startingFor)
			}
		})
	}
}
