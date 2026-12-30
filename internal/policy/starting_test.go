package policy_test

import (
	"testing"
	"time"

	"sandbox-manager/internal/policy"
)

// Load finding (contention, 315 to 318 s): a pod started in the room an idle
// pod left counted for no tenant, so e's burst, at 0 pods, stayed first in
// fair order while its pods started, and each claim for it deleted another
// idle pod, two of them a's while a was under its share with tasks queued.
// The pod counts for the tenant its room was made for until a pod is
// acquired, in fair order and in which idle pod goes.
func TestAPodStartingCountsForTheTenantItsRoomWasMadeFor(t *testing.T) {
	all := []string{"a", "b", "e"}
	pods := func(ids ...string) func(*policy.Policy) {
		var fns []func(*policy.Policy)
		for _, id := range ids {
			fns = append(fns, warmPod(id, all...))
		}
		return setup(fns...)
	}
	run(t, []scenario{
		{
			name:  "once a pod starts for e, a under its share keeps its next idle pod",
			cfg:   budget(3),
			setup: setup(tenant("a", policy.TenantSettings{Weight: 2}), tenant("e", plain), pods("p1", "p2", "p3")),
			steps: steps(
				runs(1, "p1", poolTask("a1", "a", ""), "p1"),
				runs(2, "p2", poolTask("a2", "a", ""), "p2"),
				runs(3, "p3", poolTask("a3", "a", ""), "p3"),
				[]step{
					{do: pending("a", policy.KindPool, queued("a4", 0, 0), queued("a5", 0, 0))},
					{do: pending("e", policy.KindPool, queued("e1", 0, time.Minute), queued("e2", 0, time.Minute), queued("e3", 0, time.Minute))},
					// a would stand at 3/2 beyond its guarantee, e at 1/1: e first.
					{do: ended("a1"), want: []string{"end-lease a1 (done)"}},
					{do: requestKinds(full(3), poolOnly, nil, "a", "e"), want: []string{"delete p1 (idle, its room taken for queued work)"}},
					// e's pod starts: e would stand at 2/1, a at 2/2. Counted for
					// no one, e would tie a at 1 and win on its older task.
					{do: ended("a2"), want: []string{"end-lease a2 (done)"}},
					{do: requestKinds(pool{live: 3, starting: 1, noCapacity: true}, poolOnly, nil, "a", "e"), want: []string{"claim a/pool id=4 pod=p2"}},
				}),
		},
		{
			name:  "the pod counts until a pod is acquired; then e is first again for it",
			cfg:   budget(3),
			setup: setup(tenant("a", policy.TenantSettings{Weight: 2}), tenant("e", plain), pods("p1", "p2", "p3")),
			steps: steps(
				runs(1, "p1", poolTask("a1", "a", ""), "p1"),
				runs(2, "p2", poolTask("a2", "a", ""), "p2"),
				runs(3, "p3", poolTask("a3", "a", ""), "p3"),
				[]step{
					{do: pending("a", policy.KindPool, queued("a4", 0, time.Minute))},
					{do: pending("e", policy.KindPool, queued("e1", 0, 0), queued("e2", 0, 0))},
					{do: ended("a1"), want: []string{"end-lease a1 (done)"}},
					{do: requestKinds(full(3), poolOnly, nil, "a", "e"), want: []string{"delete p1 (idle, its room taken for queued work)"}},
					{do: acquired("p4", all...)},
					{do: requestKinds(pool{live: 3}, poolOnly, nil, "a", "e"), want: []string{"claim e/pool id=4 pod=p4"}},
				}),
		},
		{
			name: "the idle pod that goes is of the tenant that stands highest, not the one idle longest",
			cfg:  budget(6),
			setup: setup(tenant("a", policy.TenantSettings{Weight: 2}), tenant("b", plain), tenant("e", plain),
				pods("p1", "p2", "p3", "p4", "p5", "p6")),
			steps: steps(
				runs(1, "p1", poolTask("a1", "a", ""), "p1"),
				runs(2, "p2", poolTask("a2", "a", ""), "p2"),
				runs(3, "p3", poolTask("a3", "a", ""), "p3"),
				runs(4, "p4", poolTask("b1", "b", ""), "p4"),
				runs(5, "p5", poolTask("b2", "b", ""), "p5"),
				runs(6, "p6", poolTask("b3", "b", ""), "p6"),
				[]step{
					{do: ended("a1"), want: []string{"end-lease a1 (done)"}},
					{after: time.Minute, do: ended("b1"), want: []string{"end-lease b1 (done)"}},
					{do: pending("a", policy.KindPool, queued("a4", 0, 0))},
					{do: pending("b", policy.KindPool, queued("b4", 0, 0))},
					{do: pending("e", policy.KindPool, queued("e1", 0, time.Hour))},
					// e would stand at 1, a at 3/2, b at 3: e first, and b's idle
					// pod goes though a's was idle longer.
					{do: requestKinds(full(6), poolOnly, nil, "a", "b", "e"), want: []string{"delete p4 (idle, its room taken for queued work)"}},
				}),
		},
		{
			// Contention, 381 and 407 s: c's and e's idle pods were deleted for
			// b while pods started for no one were on their way.
			name:  "a pod starting for no one is the first claimant's: no idle pod goes for it",
			cfg:   budget(3),
			setup: setup(tenant("b", plain), tenant("e", plain), pods("p1", "p2", "p3")),
			steps: steps(
				runs(1, "p1", poolTask("e1", "e", ""), "p1"),
				runs(2, "p2", poolTask("e2", "e", ""), "p2"),
				runs(3, "p3", poolTask("b1", "b", "issue:1"), "p3"),
				[]step{
					{do: ended("b1"), want: []string{"end-lease b1 (done)", "pause p3 after b1"}},
					{do: ended("e1"), want: []string{"end-lease e1 (done)"}},
					{do: pending("b", policy.KindPool, queued("b2", 0, time.Minute), queued("b3", 0, time.Minute))},
					{do: pending("e", policy.KindPool, queued("e3", 0, 0))},
					// b at 0 is first; the pod starting in p3's room will be its,
					// though it does not cover all the work in sight.
					{do: requestKinds(pool{live: 3, starting: 1, noCapacity: true}, poolOnly, nil, "b", "e"), want: []string{"claim e/pool id=4 pod=p1"}},
				}),
		},
	})
}

func TestReturningLenderDoesNotRetireTwiceForOneTask(t *testing.T) {
	for _, dual := range []bool{false, true} {
		cfg := policy.Config{MaxPods: 3}
		req := policy.ClaimRequest{Tenants: []string{"d", "a", "b"}, Kinds: []policy.Kind{policy.KindPool}, LivePods: 3, NoCapacity: true}
		if dual {
			cfg.MaxPods++
			cfg.Routes = map[policy.Kind]policy.Route{policy.KindPool: {Runtime: "cpu", Max: 3}, "gpu": {Runtime: "gpu", Max: 1}}
			cfg.Runtime = func(id string) string {
				if id == "gpu" {
					return "gpu"
				}
				return "cpu"
			}
			req.LivePods++
			req.Kinds = append(req.Kinds, "gpu")
			req.Capacity = map[string]policy.Capacity{"cpu": {Live: 3}, "gpu": {Live: 1}}
			req.Exhausted = map[string]bool{"cpu": true, "gpu": true}
		}
		p, err := policy.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		for _, id := range req.Tenants {
			s := policy.TenantSettings{}
			if id == "a" {
				s.Weight = 3
			}
			if id == "d" {
				s.Guarantee, s.LendingLimit = 2, 2
			}
			if err := p.SetTenant(id, s); err != nil {
				t.Fatal(err)
			}
		}
		if dual {
			p.PodRestored("gpu", policy.PodInfo{Phase: policy.PhaseRunning, Kind: "gpu", Tenant: "b", Task: "g"})
		}
		for _, id := range []string{"1", "2", "3"} {
			p.PodRestored(id, policy.PodInfo{Phase: policy.PhaseRunning, Kind: policy.KindPool, Tenant: "a", Task: id})
		}
		p.PendingChanged("d", policy.KindPool, []policy.Pending{queued("d1", 0, 0)})
		p.PendingChanged("b", policy.KindPool, []policy.Pending{queued("b1", 0, 0)})
		p.TaskEnded("1", "done")
		if ds := p.RequestClaim(req); len(ds) != 1 {
			t.Fatalf("first release: %v", ds)
		} else if d, ok := ds[0].(policy.Delete); !ok || d.Pod != "1" {
			t.Fatalf("first release: %v", ds)
		}
		req.Starting = 1
		if dual {
			req.Capacity["cpu"] = policy.Capacity{Live: 3, Starting: 1}
		}
		p.TaskEnded("2", "done")
		p.PendingChanged("a", policy.KindPool, []policy.Pending{queued("a4", 0, 0)})
		if ds := p.RequestClaim(req); len(ds) != 0 {
			t.Errorf("dual=%t: duplicate retirement: %v", dual, ds)
		}
		req.Starting = 0
		if dual {
			req.Capacity["cpu"] = policy.Capacity{Live: 3}
		}
		// A ready replacement no longer counts as starting. Try to
		// acquire it before retiring another idle pod.
		req.NoCapacity = false
		delete(req.Exhausted, "cpu")
		ds := p.RequestClaim(req)
		if len(ds) != 1 {
			t.Fatalf("ready replacement: %v", ds)
		}
		if _, ok := ds[0].(policy.Acquire); !ok {
			t.Errorf("dual=%t: ready replacement: %v", dual, ds)
		}
		p.PodAcquired("warm", req.Tenants...)
		ds = p.RequestClaim(req)
		if len(ds) != 1 {
			t.Fatalf("replacement: %v", ds)
		}
		if c, ok := ds[0].(policy.Claim); !ok || c.Tenant != "d" || c.Pod != "warm" {
			t.Errorf("replacement: %v", ds)
		}
		// While d's claim is in flight, a can borrow again. Its next
		// weighted share is 2/3, below b's 1 (2 with the GPU task).
		ds = p.RequestClaim(req)
		if len(ds) != 1 {
			t.Errorf("dual=%t: weighted grant: %v", dual, ds)
			continue
		}
		if c, ok := ds[0].(policy.Claim); !ok || c.Tenant != "a" || c.Pod != "2" {
			t.Errorf("dual=%t: weighted grant: %v", dual, ds)
		}
	}
}

func TestReplacementMissingAfterAcquire(t *testing.T) {
	run(t, []scenario{{
		name:  "an unfulfilled start does not block another retirement",
		cfg:   budget(2),
		setup: setup(tenant("a", plain), tenant("d", policy.TenantSettings{Guarantee: 2, LendingLimit: 2}), warmPod("1", "a"), warmPod("2", "a")),
		steps: steps(
			[]step{{do: pending("d", policy.KindPool)}},
			runs(1, "1", poolTask("a1", "a", ""), "1"),
			runs(2, "2", poolTask("a2", "a", ""), "2"),
			[]step{
				{do: pending("d", policy.KindPool, queued("d1", 0, 0))},
				{do: ended("a1"), want: []string{"end-lease a1 (done)"}},
				{do: requestKinds(full(2), poolOnly, nil, "d"), want: []string{"delete 1 (idle, its room taken for queued work)"}},
				{do: ended("a2"), want: []string{"end-lease a2 (done)"}},
				{do: requestKinds(pool{live: 2}, poolOnly, nil, "d"), want: []string{"acquire"}},
				{do: requestKinds(full(2), poolOnly, nil, "d"), want: []string{"delete 2 (idle, its room taken for queued work)"}},
			}),
	}})
}

func TestReplacementLimitedByQuota(t *testing.T) {
	run(t, []scenario{{
		name:  "a backlog at quota one needs one replacement",
		cfg:   budget(2),
		setup: setup(tenant("a", plain), tenant("b", plain), tenant("d", policy.TenantSettings{Quota: 1, Weight: 3}), warmPod("1", "a"), warmPod("2", "a")),
		steps: steps(
			runs(1, "1", poolTask("a1", "a", ""), "1"),
			runs(2, "2", poolTask("a2", "a", ""), "2"),
			[]step{
				{do: pending("d", policy.KindPool, queued("d1", 0, 0), queued("d2", 0, 0))},
				{do: pending("a", policy.KindPool, queued("a3", 0, 0))},
				{do: pending("b", policy.KindPool, queued("b1", 0, 0))},
				{do: ended("a1"), want: []string{"end-lease a1 (done)"}},
				{do: requestKinds(full(2), poolOnly, nil, "d", "a", "b"), want: []string{"delete 1 (idle, its room taken for queued work)"}},
				{do: ended("a2"), want: []string{"end-lease a2 (done)"}},
				{do: requestKinds(pool{live: 2, starting: 1, noCapacity: true}, poolOnly, nil, "d", "a", "b"), want: []string{"claim a/pool id=3 pod=2"}},
			}),
	}})
}

func TestReturningLenderWithSharedIssue(t *testing.T) {
	d1, d2 := queued("d1", 0, 0), queued("d2", 0, 0)
	d1.Key, d2.Key = "issue:1", "issue:1"
	run(t, []scenario{{
		name: "one start covers two siblings despite another tenant's backlog",
		cfg: func(c *policy.Config) {
			c.MaxPods = 3
			c.TaskSlots = 2
			c.SharedKey = func(k string) bool { return k == "issue:1" }
		},
		setup: setup(tenant("a", policy.TenantSettings{Weight: 3}), tenant("b", plain), tenant("d", policy.TenantSettings{Guarantee: 2, LendingLimit: 2}), warmPod("x", "a"), warmPod("y", "a"), warmPod("z", "a")),
		steps: steps(
			[]step{{do: pending("d", policy.KindPool)}},
			runs(1, "x", poolTask("a1", "a", ""), "x"),
			runs(2, "y", poolTask("a2", "a", ""), "y"),
			runs(3, "z", poolTask("a3", "a", ""), "z"),
			[]step{
				{do: pending("d", policy.KindPool, d1, d2)},
				{do: pending("b", policy.KindPool, queued("b1", 0, 0))},
				{do: ended("a1"), want: []string{"end-lease a1 (done)"}},
				{do: requestKinds(full(3), poolOnly, nil, "d", "a", "b"), want: []string{"delete x (idle, its room taken for queued work)"}},
				{do: ended("a2"), want: []string{"end-lease a2 (done)"}},
				{do: requestKinds(pool{live: 3, starting: 1, noCapacity: true}, poolOnly, nil, "d", "a", "b")},
				{do: requestKinds(pool{live: 3}, poolOnly, nil, "d", "a", "b"), want: []string{"acquire"}},
				{do: acquired("new", "d")},
				{do: requestKinds(full(3), poolOnly, nil, "d", "a", "b"), want: []string{"claim d/pool id=4 pod=new"}},
				{do: requestKinds(full(3), poolOnly, nil, "d", "a", "b")},
				{do: claimed(4, poolTask("d1", "d", "issue:1")), want: []string{"place d1 pod=new"}},
				{do: requestKinds(full(3), poolOnly, nil, "d", "a", "b"), want: []string{"claim d/pool id=5 pod=new"}},
			}),
	}})
}

func TestReplacementAcrossKinds(t *testing.T) {
	for _, tc := range []struct {
		name, secondKey        string
		separate, secondDelete bool
	}{
		{"siblings on one runtime", "issue:1", false, false},
		{"distinct issues on one runtime", "issue:2", false, true},
		{"same issue on separate runtimes", "issue:1", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := policy.Config{MaxPods: 2, TaskSlots: 2, SharedKey: func(k string) bool { return k != "" }}
			req := policy.ClaimRequest{Tenants: []string{"d", "b", "a"}, Kinds: []policy.Kind{policy.KindClean, policy.KindPool}, LivePods: 2, NoCapacity: true}
			idleKind := policy.KindPool
			if tc.separate {
				idleKind = "x-pool"
				cfg.Routes = map[policy.Kind]policy.Route{idleKind: {Runtime: "x", Max: 1}, policy.KindClean: {Runtime: "x", Max: 1, Clean: true}, policy.KindPool: {Runtime: "y", Max: 1}}
				cfg.Runtime = func(id string) string { return id }
				req.Capacity = map[string]policy.Capacity{"x": {Live: 1}, "y": {Live: 1}}
				req.Exhausted = map[string]bool{"x": true, "y": true}
			}
			p, err := policy.New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			setup(tenant("a", plain), tenant("b", plain), tenant("d", policy.TenantSettings{Guarantee: 2, LendingLimit: 2}))(p)
			p.PodRestored("x", policy.PodInfo{Tenant: "a", Kind: idleKind, Phase: policy.PhaseIdle})
			p.PodRestored("y", policy.PodInfo{Tenant: "a", Kind: policy.KindPool, Phase: policy.PhaseIdle})
			first, second := queued("d1", 0, time.Minute), queued("d2", 0, 0)
			first.Key, second.Key = "issue:1", tc.secondKey
			p.PendingChanged("d", policy.KindClean, []policy.Pending{first})
			p.PendingChanged("d", policy.KindPool, []policy.Pending{second})
			p.PendingChanged("b", policy.KindPool, []policy.Pending{queued("b1", 0, 0)})
			if ds := p.RequestClaim(req); len(ds) != 1 || ds[0] != (policy.Delete{Pod: "x", Reason: "idle, its room taken for queued work"}) {
				t.Fatalf("first: %v", ds)
			}
			req.Starting = 1
			if tc.separate {
				req.Capacity["x"] = policy.Capacity{Live: 1, Starting: 1}
			}
			ds := p.RequestClaim(req)
			if tc.secondDelete {
				if len(ds) != 1 || ds[0] != (policy.Delete{Pod: "y", Reason: "idle, its room taken for queued work"}) {
					t.Fatalf("second: %v", ds)
				}
			} else if len(ds) > 0 {
				t.Fatalf("duplicate: %v", ds)
			}
		})
	}
}

func TestWarmCoverageCountsEachCompatiblePodOnce(t *testing.T) {
	for _, extra := range []bool{false, true} {
		cfg := policy.Config{MaxPods: 4, Ready: func(id, tenant string, k policy.Kind) bool {
			return id == "both" && (k == "one" || k == "two") || extra && id == "only-one" && k == "one"
		}}
		p, err := policy.New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		setup(tenant("a", plain), tenant("d", policy.TenantSettings{Guarantee: 3, LendingLimit: 3}), warmPod("both", "d"), warmPod("only-one", "d"))(p)
		for _, id := range []string{"x", "y"} {
			p.PodRestored(id, policy.PodInfo{Tenant: "a", Kind: policy.KindPool, Phase: policy.PhaseIdle})
		}
		kinds := []policy.Kind{policy.KindPool, "one", "two"}
		for i, k := range kinds {
			p.PendingChanged("d", k, []policy.Pending{queued(string(k), 0, time.Duration(3-i)*time.Minute)})
		}
		req := policy.ClaimRequest{Kinds: kinds, Tenants: []string{"d", "a"}, LivePods: 4, NoCapacity: true}
		if ds := p.RequestClaim(req); len(ds) != 1 || ds[0] != (policy.Delete{Pod: "x", Reason: "idle, its room taken for queued work"}) {
			t.Fatalf("first: %v", ds)
		}
		req.Starting = 1
		ds := p.RequestClaim(req)
		if len(ds) != 1 {
			t.Fatalf("second: %v", ds)
		}
		_, retired := ds[0].(policy.Delete)
		if retired == extra {
			t.Fatalf("second compatible pod=%t: %v", extra, ds)
		}
	}
}

func TestReturningLenderCanRecoverTwoPodsInParallel(t *testing.T) {
	for _, quota := range []int{0, 1} {
		p, err := policy.New(policy.Config{MaxPods: 3})
		if err != nil {
			t.Fatal(err)
		}
		setup(tenant("a", plain), tenant("d", policy.TenantSettings{Guarantee: 2, LendingLimit: 2, Quota: quota}))(p)
		p.PodRestored("x", policy.PodInfo{Tenant: "a", Kind: policy.KindPool, Phase: policy.PhaseIdle})
		p.PodRestored("y", policy.PodInfo{Tenant: "a", Kind: policy.KindPool, Phase: policy.PhaseIdle})
		p.PendingChanged("d", policy.KindPool, []policy.Pending{queued("d1", 0, 0), queued("d2", 0, 0)})
		req := policy.ClaimRequest{Tenants: []string{"d"}, Kinds: poolOnly, LivePods: 3, Starting: 1, NoCapacity: true}
		ds := p.RequestClaim(req)
		if quota == 1 {
			if len(ds) > 0 {
				t.Fatalf("one start covers quota: %v", ds)
			}
			continue
		}
		if len(ds) != 1 {
			t.Fatalf("one anonymous start leaves a second guaranteed task uncovered: %v", ds)
		}
		if _, ok := ds[0].(policy.Delete); !ok {
			t.Fatalf("expected idle retirement: %v", ds)
		}
		req.Starting++
		if ds := p.RequestClaim(req); len(ds) > 0 {
			t.Fatalf("the two starts already cover both tasks: %v", ds)
		}
	}
}

func TestReturningLenderAcrossBackings(t *testing.T) {
	cfg := policy.Config{MaxPods: 2, Runtime: func(id string) string { return id }, Routes: map[policy.Kind]policy.Route{"cpu": {Runtime: "x", Max: 1}, "gpu": {Runtime: "y", Max: 1}}}
	p, err := policy.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	setup(tenant("a", policy.TenantSettings{Weight: 3}), tenant("d", policy.TenantSettings{Guarantee: 1, LendingLimit: 1, Quota: 1}))(p)
	p.PodRestored("x", policy.PodInfo{Tenant: "a", Kind: "cpu", Phase: policy.PhaseIdle})
	p.PendingChanged("d", "cpu", []policy.Pending{queued("dx", 0, time.Hour)})
	req := policy.ClaimRequest{Tenants: []string{"a", "d"}, Kinds: []policy.Kind{"cpu", "gpu"}, LivePods: 2, Capacity: map[string]policy.Capacity{"x": {Live: 1}, "y": {Live: 1}}, Exhausted: map[string]bool{"x": true, "y": true}}
	if ds := p.RequestClaim(req); len(ds) != 1 || ds[0] != (policy.Delete{Pod: "x", Reason: "idle, its room taken for queued work"}) {
		t.Fatalf("retirement: %v", ds)
	}
	req.Capacity["x"] = policy.Capacity{Live: 1, Starting: 1}
	req.Starting = 1
	p.PendingChanged("d", "gpu", []policy.Pending{queued("dy", 0, 0)})
	p.PendingChanged("a", "gpu", []policy.Pending{queued("ay", 0, time.Minute)})
	p.PodAcquired("y", "a", "d")
	ds := p.RequestClaim(req)
	if len(ds) != 1 {
		t.Fatal(ds)
	}
	c, ok := ds[0].(policy.Claim)
	if !ok || c.Tenant != "d" || c.Pod != "y" {
		t.Fatalf("an unavailable CPU start displaced D on a ready GPU: %v", ds)
	}

	// The GPU claim now consumes D's quota, even before acknowledgement.
	// The CPU replacement is still physical capacity, never a second claim.
	req.Tenants = []string{"d"}
	if ds := p.RequestClaim(req); len(ds) != 0 {
		t.Fatalf("while starting: %v", ds)
	}
	req.Starting = 0
	req.Capacity["x"] = policy.Capacity{Live: 1}
	p.PodAcquired("x", "d")
	if ds := p.RequestClaim(req); len(ds) != 0 {
		t.Fatalf("GPU claim in flight: %v", ds)
	}
	p.ClaimReturned(c.ID, nil, false)
	if ds := p.RequestClaim(req); len(ds) != 1 {
		t.Fatalf("empty GPU claim did not release quota: %v", ds)
	} else if next, ok := ds[0].(policy.Claim); !ok || next.Tenant != "d" || next.Pod != "x" {
		t.Fatalf("expected CPU fallback, got %v", ds)
	}
}

// At +350 s of the two-namespace run, B had no guarantee, eleven queued
// tasks and two anonymous starts. C was capped. A and D had idle pods and
// empty queues, but the starts blocked every retirement for B.
func TestSharedReclaimWithUnassignedStarts(t *testing.T) {
	for _, tc := range []struct {
		name  string
		quota int
		want  []string
	}{
		{"one more weighted slot", 0, []string{"delete x (idle, its room taken for queued work)"}},
		{"covered at quota", 2, nil},
	} {
		run(t, []scenario{{
			name:  tc.name,
			cfg:   budget(5),
			setup: setup(tenant("a", policy.TenantSettings{Guarantee: 1}), tenant("b", policy.TenantSettings{Quota: tc.quota}), tenant("c", policy.TenantSettings{Quota: 1}), warmPod("x", "a"), warmPod("y", "a"), warmPod("z", "c")),
			steps: steps(
				runs(1, "x", poolTask("a1", "a", ""), "x"),
				runs(2, "y", poolTask("a2", "a", ""), "y"),
				runs(3, "z", poolTask("c1", "c", ""), "z"),
				[]step{
					{do: ended("a1"), want: []string{"end-lease a1 (done)"}},
					{do: ended("a2"), want: []string{"end-lease a2 (done)"}},
					{do: pending("a", policy.KindPool)},
					{do: pending("b", policy.KindPool, queued("b1", 0, 0), queued("b2", 0, 0), queued("b3", 0, 0), queued("b4", 0, 0))},
					{do: pending("c", policy.KindPool, queued("c2", 0, 0), queued("c3", 0, 0))},
					{do: requestKinds(pool{live: 5, starting: 2, noCapacity: true}, poolOnly, nil, "b", "c"), want: tc.want},
					{do: requestKinds(pool{live: 5, starting: 3, noCapacity: true}, poolOnly, nil, "b", "c")},
				}),
		}})
	}
}

func TestOneAnonymousStartCannotCoverTwoQueues(t *testing.T) {
	run(t, []scenario{{
		name:  "the first queue can use the start, the second still needs room",
		cfg:   budget(2),
		setup: setup(tenant("a", plain), tenant("b", plain), tenant("c", plain), warmPod("x", "a")),
		steps: steps(runs(1, "x", poolTask("a1", "a", ""), "x"), []step{
			{do: ended("a1"), want: []string{"end-lease a1 (done)"}},
			{do: pending("a", policy.KindPool)},
			{do: pending("b", policy.KindPool, queued("b1", 0, 0))},
			{do: pending("c", policy.KindPool, queued("c1", 0, 0))},
			{do: requestKinds(pool{live: 2, starting: 1, noCapacity: true}, poolOnly, nil, "b", "c"), want: []string{"delete x (idle, its room taken for queued work)"}},
			{do: requestKinds(pool{live: 2, starting: 2, noCapacity: true}, poolOnly, nil, "b", "c")},
		}),
	}})
}

func TestSharedReclaimKeepsCompatibleIdle(t *testing.T) {
	for _, mode := range []string{"different runtime", "same runtime", "unready"} {
		t.Run(mode, func(t *testing.T) {
			cpuMax := 3
			spare := policy.Kind("cpu")
			if mode == "different runtime" {
				spare = "gpu"
				cpuMax = 2
			}
			p, err := policy.New(policy.Config{
				MaxPods: 3,
				Routes:  map[policy.Kind]policy.Route{"cpu": {Runtime: "cpu", Max: cpuMax}, "gpu": {Runtime: "gpu", Max: 1}},
				Runtime: func(id string) string {
					if id == "y" {
						return string(spare)
					}
					return "cpu"
				},
				Ready: func(id, tenant string, k policy.Kind) bool { return id != "y" || mode != "unready" },
			})
			if err != nil {
				t.Fatal(err)
			}
			setup(tenant("d", policy.TenantSettings{Guarantee: 1}), tenant("b", plain))(p)
			p.PodRestored("x", policy.PodInfo{Tenant: "d", Kind: "cpu", Phase: policy.PhaseIdle})
			p.PodRestored("y", policy.PodInfo{Tenant: "d", Kind: spare, Phase: policy.PhaseIdle})
			p.PendingChanged("d", "cpu", nil)
			p.PendingChanged("b", "cpu", []policy.Pending{queued("b1", 0, 0), queued("b2", 0, 0)})
			req := policy.ClaimRequest{Tenants: []string{"b"}, Kinds: []policy.Kind{"cpu"}, LivePods: 3, Starting: 1, Capacity: map[string]policy.Capacity{"cpu": {Live: cpuMax, Starting: 1}, "gpu": {Live: 3 - cpuMax}}, Exhausted: map[string]bool{"cpu": true}}
			ds := p.RequestClaim(req)
			if mode == "different runtime" {
				if len(ds) != 0 {
					t.Fatalf("GPU idle cannot cover CPU reservation: %v", ds)
				}
			} else if len(ds) != 1 {
				t.Fatalf("expected one spare, got %v", ds)
			} else if d, ok := ds[0].(policy.Delete); !ok || (mode != "same runtime" && d.Pod != "y") {
				t.Fatalf("lost the only usable idle: %v", ds)
			}
		})
	}
}
