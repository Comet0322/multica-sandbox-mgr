package policy

import (
	"testing"
	"time"
)

func TestReservedDeletionAfterAcquireMiss(t *testing.T) {
	for _, mode := range []string{"reserved", "real hole", "no confirmation", "different backing", "unknown runtime", "mismatched runtime", "cancelled", "already live", "duplicate", "in progress"} {
		t.Run(mode, func(t *testing.T) {
			p, r := turnover(t, []int{7, 2, 2, 4, 5}, []int{2, 12, 14, 0, 10})
			for _, z := range []string{"a", "b", "e"} {
				q := p.Queued(z)
				for i := range q {
					if z != "b" {
						q[i].CreatedAt = time.Unix(1, 0)
					}
				}
				p.PendingChanged(z, KindPool, q)
			}
			p.TaskEnded("e0", "done")
			r.LivePods = 19
			r.ReservedDeletions = []string{"b0"}
			retire := false
			switch mode {
			case "reserved":
				retire = true
			case "real hole":
				r.LivePods--
				p.PodLost("a0", "failed", "lost")
			case "no confirmation":
				r.ReservedDeletions = nil
			case "different backing", "unknown runtime", "mismatched runtime":
				p.cfg.Routes = map[Kind]Route{KindPool: {Runtime: "x", Max: 20}, KindClean: {Runtime: "y", Max: 1, Clean: true}}
				p.cfg.Runtime = func(id string) string {
					if id == "b0" {
						if mode == "unknown runtime" {
							return ""
						}
						return "y"
					}
					return "x"
				}
				if mode == "different backing" {
					p.pods["b0"].kind = KindClean
				}
				r.Capacity = map[string]Capacity{"x": {Live: 19}}
			case "cancelled":
				p.PodLost("b0", "failed", "lost")
			case "already live":
				r.LivePods = 20
				r.ReservedDeletions = nil
				retire = true
			case "duplicate":
				r.LivePods--
				r.ReservedDeletions = append(r.ReservedDeletions, "b0")
			case "in progress":
				r.Starting = 1
			}
			r.NoCapacity = false
			ds := p.RequestClaim(r)
			if len(ds) != 1 {
				t.Fatal(ds)
			}
			if _, ok := ds[0].(Acquire); !ok {
				t.Fatal(ds)
			}
			r.NoCapacity = true
			r.Exhausted = map[string]bool{"x": true}
			ds = p.RequestClaim(r)
			if len(ds) != 1 {
				t.Fatal(ds)
			}
			if retire {
				d, ok := ds[0].(Delete)
				if !ok || d.Pod != "e0" || len(p.startingFor) != 1 || p.startingFor[0].Tenant != "b" {
					t.Fatalf("wanted retirement for B, got %v %v", ds, p.startingFor)
				}
				if ds = p.RequestClaim(r); len(ds) != 0 || len(p.startingFor) != 1 {
					t.Fatal(ds, p.startingFor)
				}
			} else if c, ok := ds[0].(Claim); !ok || c.Tenant != "e" {
				t.Fatalf("spare capacity: %v", ds)
			}
		})
	}
}
