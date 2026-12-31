package core_test

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"sandbox-manager/internal/core"
	"sandbox-manager/internal/policy"
)

// B's guarantee of 1 is all lent: while B has nothing to run, A runs on
// both pods of the budget. Once B's task arrives, A takes no more, and B
// gets the room A's task leaves when it ends. A's running task is never
// stopped.
func TestAnIdleLendersPodServesAnotherAndComesBackWhenItsTaskEnds(t *testing.T) {
	r := newRig(t, core.Config{HoldTimeout: time.Hour, MaxPods: 2},
		tenant("A", policy.TenantSettings{}), tenant("B", policy.TenantSettings{Guarantee: 1, LendingLimit: 1}))
	r.pool.add("p1", "A", "B")
	r.pool.add("p2", "A", "B")
	r.source.addTask("A", policy.KindPool, "a1", "issue:1", "alice", 2*time.Second)
	r.source.addTask("A", policy.KindPool, "a2", "issue:2", "alice", time.Second)
	r.dispatch()
	r.dispatch()
	if claims, _, _ := r.source.snapshot(); !slices.Equal(claims, []string{"A", "A"}) {
		t.Fatalf("claims %v: B wants nothing, so A borrows its guarantee", claims)
	}
	for _, pod := range []string{"p1", "p2"} {
		if got := r.next(pod); got == "" {
			t.Fatalf("%s picked up nothing", pod)
		}
	}

	r.source.addTask("A", policy.KindPool, "a3", "issue:3", "alice", time.Hour)
	r.source.addTask("B", policy.KindPool, "b1", "issue:4", "bob", 0)
	r.dispatch()
	if claims, _, _ := r.source.snapshot(); len(claims) != 2 {
		t.Fatalf("claims %v: the budget is full of running tasks, and A may not take B's room", claims)
	}

	r.core.TaskEnded("p1", "a1", "pod reported complete")
	r.pool.add("p3", "A", "B")
	r.dispatch()
	if claims, _, _ := r.source.snapshot(); !slices.Equal(claims, []string{"A", "A", "B"}) {
		t.Fatalf("claims %v: A's task ended, so B gets its room back before A's older task", claims)
	}
	if got := r.next("p3"); got != "b1" {
		t.Fatalf("p3 picked up %q, want B's b1", got)
	}
}

// The replacement becomes free between an empty Acquire and the next
// inventory read in the same claim round.
type readyAfterMiss struct{ *fakePool }

func (p readyAfterMiss) Acquire(ctx context.Context, runtime string) (string, error) {
	id, err := p.fakePool.Acquire(ctx, runtime)
	if err == core.ErrNoCapacity {
		p.ready("x")
	}
	return id, err
}

func TestReturningLenderTakesReplacementReadyDuringClaimRound(t *testing.T) {
	r := newRig(t, core.Config{MaxPods: 2}, tenant("A", policy.TenantSettings{}), tenant("D", policy.TenantSettings{Guarantee: 2, LendingLimit: 2}))
	for _, id := range []string{"x", "y"} {
		r.pool.add(id, "A", "D")
		r.source.add("A", id, "alice", 0)
		r.dispatch()
		if r.next(id) != id {
			t.Fatal("borrower did not start", id)
		}
	}
	r.source.add("D", "d", "dan", 0)
	r.core.TaskEnded("x", "x", "done")
	r.dispatch()
	r.core.TaskEnded("y", "y", "done")
	r.core.Connect(r.source, readyAfterMiss{r.pool})
	r.dispatch()
	if _, backs := r.pool.snapshot(); len(backs) != 1 || r.next("x") != "d" || r.phase("y") != policy.PhaseIdle {
		t.Fatalf("replacement missed, retirements: %v", backs)
	}
}

func TestReturningLenderUsesFreePodBeforeRetiringIdle(t *testing.T) {
	r := newRig(t, core.Config{MaxPods: 2}, tenant("A", policy.TenantSettings{}), tenant("D", policy.TenantSettings{Guarantee: 2, LendingLimit: 2}))
	r.pool.add("x", "A", "D")
	r.source.add("A", "a", "alice", 0)
	r.dispatch()
	if r.next("x") != "a" {
		t.Fatal("borrower did not start")
	}
	r.core.TaskEnded("x", "a", "done")
	r.pool.add("free", "A", "D")
	r.source.add("D", "d", "dan", 0)
	r.dispatch()
	if _, backs := r.pool.snapshot(); len(backs) != 0 || r.next("free") != "d" || r.phase("x") != policy.PhaseIdle {
		t.Fatalf("free pod missed, retirements: %v", backs)
	}
}

type cleanOnlyFreePod struct{ *fakePool }

func (p cleanOnlyFreePod) CanClaim(id, tenant string, kind policy.Kind) bool {
	return (id != "g" || kind == policy.KindClean) && p.fakePool.CanClaim(id, tenant, kind)
}

func TestReturningLenderNeedsCompatibleCapacity(t *testing.T) {
	for _, tc := range []struct {
		name            string
		late, cleanOnly bool
	}{
		{"other tenant only", false, false}, {"registration arrives during replacement", true, false}, {"other kind only", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t, core.Config{MaxPods: 2}, tenant("A", policy.TenantSettings{}), tenant("D", policy.TenantSettings{Guarantee: 2, LendingLimit: 2}))
			r.pool.add("x", "A", "D")
			r.source.add("A", "a", "alice", 0)
			r.dispatch()
			if r.next("x") != "a" {
				t.Fatal("borrower did not start")
			}
			r.core.TaskEnded("x", "a", "done")
			if tc.cleanOnly {
				r.pool.add("g", "A", "D")
				r.core.Connect(r.source, cleanOnlyFreePod{r.pool})
			} else {
				r.pool.add("g", "A")
			}
			r.source.add("D", "d", "dan", 0)
			r.dispatch()
			if _, backs := r.pool.snapshot(); len(backs) != 1 || r.phase("g") != policy.PhaseWarm {
				t.Fatalf("incompatible free pod blocked return: %v", backs)
			}
			if tc.late {
				r.pool.mu.Lock()
				r.pool.find("g").tenants = append(r.pool.find("g").tenants, "D")
				r.pool.mu.Unlock()
				r.core.PodServes("g", "D")
			} else {
				r.pool.ready("x")
			}
			r.dispatch()
			want := "x"
			if tc.late {
				want = "g"
			}
			if got := r.next(want); got != "d" {
				t.Fatalf("on %s got %q", want, got)
			}
			if _, backs := r.pool.snapshot(); len(backs) != 1 {
				t.Fatalf("unexpected retirements: %v", backs)
			}
		})
	}
}

func TestReturningLenderUsesCleanWarmAlongsidePoolReplacement(t *testing.T) {
	r := newRig(t, core.Config{MaxPods: 3, Kinds: bothKinds}, tenant("A", policy.TenantSettings{}), tenant("D", policy.TenantSettings{Guarantee: 2, LendingLimit: 2}))
	for _, id := range []string{"x", "y"} {
		r.pool.add(id, "A", "D")
		r.source.add("A", id, "alice", 0)
		r.dispatch()
		if r.next(id) != id {
			t.Fatal("borrower did not start", id)
		}
	}
	r.pool.add("g", "D")
	r.core.Connect(r.source, cleanOnlyFreePod{r.pool})
	r.source.addTask("D", policy.KindPool, "d1", "issue:1", "dan", 0)
	r.source.addTask("D", policy.KindClean, "d2", "issue:2", "dan", time.Second)
	r.core.TaskEnded("x", "x", "done")
	r.dispatch()
	r.core.TaskEnded("y", "y", "done")
	r.dispatch()
	if _, backs := r.pool.snapshot(); len(backs) != 1 || r.phase("y") != policy.PhaseIdle || r.next("g") != "d2" {
		t.Fatalf("clean pod missed, retirements: %v", backs)
	}
	r.pool.ready("x")
	r.dispatch()
	if got := r.next("x"); got != "d1" {
		t.Fatalf("replacement got %q", got)
	}
}

type mixedWarmPool struct{ *fakePool }

func (p mixedWarmPool) CanClaim(id, tenant string, k policy.Kind) bool {
	switch id {
	case "both":
		return tenant == "D" && (k == "one" || k == "two")
	case "only":
		return tenant == "D" && k == "one"
	}
	return p.fakePool.CanClaim(id, tenant, k)
}

func TestReturningLenderKeepsFlexibleWarmPodForSecondKind(t *testing.T) {
	for _, order := range [][]string{{"both", "only"}, {"only", "both"}, {"both"}} {
		t.Run(strings.Join(order, "-"), func(t *testing.T) {
			kinds := []policy.Kind{policy.KindPool, "one", "two"}
			r := newRig(t, core.Config{MaxPods: 2 + len(order), Kinds: kinds}, tenant("A", policy.TenantSettings{}), tenant("D", policy.TenantSettings{Guarantee: 3, LendingLimit: 3}))
			r.core.Connect(r.source, mixedWarmPool{r.pool})
			for _, id := range []string{"x", "y"} {
				r.pool.add(id, "A", "D")
				r.source.add("A", id, "alice", 0)
				r.dispatch()
				if r.next(id) != id {
					t.Fatal("borrower did not start", id)
				}
			}
			for _, id := range order {
				r.pool.add(id, "D")
			}
			for i, k := range kinds {
				r.source.addTask("D", k, string(k), "issue:"+string(k), "dan", time.Duration(i)*time.Second)
			}
			r.core.TaskEnded("x", "x", "done")
			r.dispatch()
			r.core.TaskEnded("y", "y", "done")
			r.dispatch()
			r.dispatch()
			_, backs := r.pool.snapshot()
			if len(order) == 1 {
				if len(backs) != 2 || r.next("both") != "one" {
					t.Fatalf("one warm: %v", backs)
				}
				return
			}
			if len(backs) != 1 || r.next("only") != "one" || r.next("both") != "two" {
				t.Fatalf("two warm: %v", backs)
			}
		})
	}
}

// A registration can arrive just after an empty Acquire. With no running
// task left, nothing else wakes the dispatcher before its next tick.
func TestReturningLenderWakesOnRegistration(t *testing.T) {
	for _, lender := range []string{"A", "D"} {
		t.Run(lender, func(t *testing.T) {
			r := newRig(t, core.Config{DispatchInterval: time.Hour, MaxPods: 1}, tenant(lender, policy.TenantSettings{Guarantee: 1, LendingLimit: 1}), tenant("B", policy.TenantSettings{}))
			r.source.add(lender, "return", "alice", 0)
			r.source.add("B", "older", "bob", time.Minute)
			r.dispatch()
			r.pool.add("free", "B", lender)
			r.core.PodServes("free", "B")
			r.core.PodServes("free", lender)
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() { defer close(done); r.core.Run(ctx) }()
			t.Cleanup(func() { cancel(); <-done })
			eventually(t, "the newly registered pod should serve the lender before the next tick", func() bool {
				claims, _, _ := r.source.snapshot()
				return slices.Equal(claims, []string{lender})
			})
		})
	}
}

type hintedSource struct {
	*fakeSource
	hint string
}

func (s hintedSource) Pending(ctx context.Context, tenant string, kind policy.Kind) ([]policy.Pending, error) {
	tasks, err := s.fakeSource.Pending(ctx, tenant, kind)
	for i := range tasks {
		if s.hint != "" {
			tasks[i].Key = s.hint + tasks[i].ID
		}
	}
	return tasks, err
}

func TestReplacementAllowsOnlyPlaceableIdleClaims(t *testing.T) {
	for _, tc := range []struct {
		name  string
		kinds []policy.Kind
		hint  string
		reuse bool
	}{
		{"pool", []policy.Kind{policy.KindPool}, "issue:", true},
		{"shared issue", bothKinds, "issue:", false},
		{"unknown key", bothKinds, "", false},
		{"changed hint", bothKinds, "chat:", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := core.Config{MaxPods: 5, Kinds: tc.kinds, SharedKey: func(k string) bool { return strings.HasPrefix(k, "issue:") }}
			r := newRig(t, cfg, tenant("B", policy.TenantSettings{}), tenant("C", policy.TenantSettings{Quota: 2}))
			for _, id := range []string{"x", "y"} {
				r.pool.add(id, "C")
				r.source.addTask("C", policy.KindPool, id, "", "charlie", 0)
				r.dispatch()
				if got := r.next(id); got != id {
					t.Fatalf("got %q on %s", got, id)
				}
			}
			for _, id := range []string{"b1", "b2", "b3"} {
				r.pool.add(id, "B")
				r.source.add("B", id, "bob", 0)
				r.dispatch()
			}
			for _, id := range []string{"b1", "b2", "b3"} {
				r.pool.lose(id)
				r.core.PodLost(id, "gone")
				r.pool.add("replacement-"+id, "B", "C")
				r.pool.find("replacement-" + id).state = core.PodStarting
			}
			r.core.Connect(hintedSource{r.source, tc.hint}, r.pool)
			for _, id := range []string{"x", "y"} {
				r.core.TaskEnded(id, id, "done")
			}
			for _, id := range []string{"next", "more", "last"} {
				r.source.add("C", id, "charlie", 0)
			}
			for range 3 {
				r.dispatch()
			}
			want := 3
			if tc.reuse {
				want = 1
			}
			if n := len(r.source.queues["C"]); n != want {
				t.Fatalf("C has %d upstream tasks left", n)
			}
			if tc.reuse && (r.next("x") == "" || r.next("y") == "") {
				t.Fatal("idle claim stranded")
			}
			r.pool.ready("replacement-b1")
			r.dispatch()
			if got := r.next("replacement-b1"); got != "b1" {
				t.Fatalf("replacement ran %q", got)
			}
		})
	}
}

// A's existing work cannot be redistributed. D's idle pod covers its
// non-lendable guarantee, so a single start covers all that B may take.
func TestSharedReclaimKeepsExistingWorkAndReservedIdle(t *testing.T) {
	for _, tc := range []struct {
		name       string
		idle       string
		lowerQuota bool
	}{
		{"reserved idle", "D", false},
		{"other idle", "A", false},
		{"running above new quota", "A", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := tenant("D", policy.TenantSettings{Guarantee: 1})
			b := tenant("B", policy.TenantSettings{})
			r := newRig(t, core.Config{MaxPods: 5}, tenant("A", policy.TenantSettings{}), d, b)
			for _, id := range []string{"a1", "a2", "a3", "idle"} {
				owner := "A"
				if id == "idle" {
					owner = tc.idle
				}
				r.pool.add(id, owner)
				r.source.add(owner, id, "user", 0)
				r.dispatch()
				if got := r.next(id); got != id {
					t.Fatalf("setup %s got %q", id, got)
				}
			}
			r.core.TaskEnded("idle", "idle", "done")
			if tc.lowerQuota {
				r.core.SetTenants(context.Background(), []core.Tenant{tenant("A", policy.TenantSettings{Quota: 1}), d, b})
			}
			r.pool.add("new", "B")
			r.pool.find("new").state = core.PodStarting
			for _, id := range []string{"b1", "b2", "b3", "b4"} {
				r.source.add("B", id, "bob", 0)
			}
			r.dispatch()
			if _, backs := r.pool.snapshot(); len(backs) > 0 {
				t.Fatalf("retired %v while only the start was available", backs)
			}
			r.pool.ready("new")
			r.dispatch()
			if r.next("new") == "" {
				t.Fatal("B missed the start")
			}
			if tc.idle == "D" {
				r.source.add("D", "return", "dan", 0)
				r.dispatch()
				if got := r.next("idle"); got != "return" {
					t.Fatalf("D lost its idle pod: %q", got)
				}
			}
		})
	}
}

type splitIdlePool struct {
	*fakePool
	split   bool
	unready bool
}

func (p splitIdlePool) Pod(id string) (core.PodInfo, bool) {
	pd, ok := p.fakePool.Pod(id)
	pd.Runtime = "cpu"
	if p.split && id == "y" {
		pd.Runtime = "gpu"
	}
	return pd, ok
}

func (p splitIdlePool) Pods() []core.PodInfo {
	pods := p.fakePool.Pods()
	for i := range pods {
		pods[i], _ = p.Pod(pods[i].ID)
	}
	return pods
}

func (p splitIdlePool) CanClaim(id, tenant string, k policy.Kind) bool {
	if tenant == "D" {
		return (id == "x" || id == "z") && k == "p" || id == "y" && k == "q" && !p.unready
	}
	return k == "p"
}

func TestReturnUsesSurplusAcrossIdleKinds(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		split, unready, queued bool
		donor                  string
	}{
		{"shared", false, false, false, "y"},
		{"queued q", false, false, true, "x"},
		{"separate", true, false, false, "x"},
		{"no compatible spare", true, true, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			routes := map[policy.Kind]policy.Route{"p": {Runtime: "cpu", Max: 2}, "q": {Runtime: "cpu", Max: 2}}
			if tc.split {
				routes["p"] = policy.Route{Runtime: "cpu", Max: 1}
				routes["q"] = policy.Route{Runtime: "gpu", Max: 1}
			}
			r := newRig(t, core.Config{Kinds: []policy.Kind{"p", "q"}, MaxPods: 2, Routes: routes}, tenant("D", policy.TenantSettings{Guarantee: 1}), tenant("B", policy.TenantSettings{Guarantee: 1, LendingLimit: 1}))
			pool := splitIdlePool{fakePool: r.pool, split: tc.split}
			r.core.Connect(r.source, pool)
			for i, id := range []string{"x", "y"} {
				r.pool.add(id, "D", "B")
				r.source.addTask("D", []policy.Kind{"p", "q"}[i], id, "", "dan", 0)
				r.dispatch()
				if got := r.next(id); got != id {
					t.Fatalf("setup %s got %q", id, got)
				}
			}
			pool.unready = tc.unready
			r.core.Connect(r.source, pool)
			for _, id := range []string{"x", "y"} {
				r.core.TaskEnded(id, id, "done")
			}
			if tc.queued {
				r.source.addTask("D", "q", "next", "", "dan", 0)
			}
			r.source.addTask("B", "p", "return", "", "bob", -time.Minute)
			r.dispatch()
			_, backs := r.pool.snapshot()
			if tc.donor == "" {
				if len(backs) != 0 {
					t.Fatalf("D lost its only ready pod: %v", backs)
				}
				return
			}
			if len(backs) != 1 || !strings.HasPrefix(backs[0], tc.donor+" ") {
				t.Fatalf("retirements %v, want %s", backs, tc.donor)
			}
			r.pool.ready(tc.donor)
			r.dispatch()
			if tc.queued {
				r.dispatch()
				if got := r.next("y"); got != "next" {
					t.Fatalf("D lost its q pod: %q", got)
				}
			}
			if got := r.next(tc.donor); got != "return" {
				t.Fatalf("B got %q", got)
			}
		})
	}
}

type queuedKeys struct{ *fakeSource }

func (s queuedKeys) Pending(ctx context.Context, tenant string, k policy.Kind) ([]policy.Pending, error) {
	list, err := s.fakeSource.Pending(ctx, tenant, k)
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range list {
		for _, task := range s.queues[tenant] {
			if task.ID == list[i].ID {
				list[i].Key = task.Key
				break
			}
		}
	}
	return list, err
}

func TestReturnReservesIdlePerIssue(t *testing.T) {
	for _, tc := range []struct {
		name   string
		active bool
		issues []string
	}{
		{"single", false, []string{"s"}},
		{"siblings", false, []string{"s", "s"}},
		{"active owner", true, []string{"s"}},
		{"different issues", false, []string{"s", "t"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRig(t, core.Config{Kinds: []policy.Kind{"p", "q"}, TaskSlots: 2, MaxPods: 4, SharedKey: func(k string) bool { return strings.HasPrefix(k, "issue:") }},
				tenant("A", policy.TenantSettings{}), tenant("D", policy.TenantSettings{Guarantee: 2}), tenant("B", policy.TenantSettings{Guarantee: 2, LendingLimit: 2}))
			r.core.Connect(queuedKeys{r.source}, splitIdlePool{fakePool: r.pool})
			for _, id := range []string{"x", "z", "y"} {
				k, key := policy.Kind("p"), "issue:"+id
				if id == "y" {
					k = "q"
				}
				if id == "x" && tc.active {
					key = "issue:s"
				}
				r.pool.add(id, "B", "D")
				r.source.addTask("D", k, id, key, "dan", 0)
				r.dispatch()
				if got := r.next(id); got != id {
					t.Fatalf("setup %s got %q", id, got)
				}
				r.core.TaskRunning(id, id)
			}
			r.pool.add("a", "A")
			r.source.addTask("A", "p", "a", "issue:a", "alice", 0)
			r.dispatch()
			if got := r.next("a"); got != "a" {
				t.Fatal(got)
			}
			for _, id := range []string{"x", "z", "y"} {
				if id != "x" || !tc.active {
					r.core.TaskEnded(id, id, "done")
				}
			}
			for i, key := range tc.issues {
				r.source.addTask("D", "p", []string{"p1", "p2"}[i], "issue:"+key, "dan", 0)
			}
			r.source.addTask("D", "q", "q1", "issue:q1", "dan", -time.Second)
			r.source.addTask("B", "p", "return", "issue:return", "bob", -time.Minute)
			r.dispatch()
			_, backs := r.pool.snapshot()
			if len(backs) != 1 {
				t.Fatalf("expected one retirement, got %v", backs)
			}
			if len(tc.issues) == 2 && tc.issues[0] != tc.issues[1] {
				if !strings.HasPrefix(backs[0], "y ") {
					t.Fatalf("distinct p issues need both idle pods: %v", backs)
				}
				return
			}
			r.dispatch()
			if got := r.next("y"); got != "q1" {
				t.Fatalf("q lost its only idle pod: %v", backs)
			}
		})
	}
}

type alternativePool struct{ splitIdlePool }

func (w alternativePool) CanClaim(id, t string, k policy.Kind) bool {
	if t != "D" {
		return true
	}
	return id == "x" && k == "r" || id == "y" && k == "q"
}
func TestReserveIdleKeepsCompatibleIssueAlternative(t *testing.T) {
	for _, m := range []string{"q first", "p first"} {
		t.Run(m, func(t *testing.T) {
			routes := map[policy.Kind]policy.Route{}
			for _, k := range []policy.Kind{"p", "q", "r"} {
				routes[k] = policy.Route{Runtime: "cpu", Max: 2}
			}
			r := newRig(t, core.Config{MaxPods: 2, TaskSlots: 2, SharedKey: func(k string) bool { return strings.HasPrefix(k, "issue:") }, Kinds: []policy.Kind{"p", "q", "r"}, Routes: routes}, tenant("D", policy.TenantSettings{Guarantee: 1}), tenant("B", policy.TenantSettings{Guarantee: 1, LendingLimit: 1}))
			w := alternativePool{splitIdlePool{fakePool: r.pool}}
			r.core.Connect(queuedKeys{r.source}, w)
			for i, id := range []string{"x", "y"} {
				w.add(id, "D", "B")
				r.source.addTask("D", []policy.Kind{"r", "q"}[i], id, "issue:"+id, "d", 0)
				r.dispatch()
				if r.next(id) != id {
					t.Fatal("setup", id)
				}
			}
			for _, id := range []string{"x", "y"} {
				r.core.TaskEnded(id, id, "done")
			}
			r.source.addTask("B", "r", "ret", "issue:ret", "b", -time.Minute)
			age := time.Second
			if m == "p first" {
				age = -age
			}
			r.source.addTask("D", "q", "q1", "issue:s", "d", -age)
			r.source.addTask("D", "p", "p1", "issue:s", "d", 0)
			r.dispatch()
			_, backs := w.snapshot()
			if len(backs) != 1 || !strings.HasPrefix(backs[0], "x ") {
				t.Fatalf("lost q's only pod: %v", backs)
			}
			r.dispatch()
			if got := r.next("y"); got != "q1" {
				t.Fatalf("q got %q", got)
			}
		})
	}
}

type flexibleIdlePool struct{ splitIdlePool }

func (w flexibleIdlePool) CanClaim(id, t string, k policy.Kind) bool { return k == "p" || id == "x" }
func TestClaimsPreserveOnlyCompatibleIdlePod(t *testing.T) {
	for _, last := range []string{"x", "y"} {
		t.Run(last, func(t *testing.T) {
			routes := map[policy.Kind]policy.Route{}
			for _, k := range []policy.Kind{"p", "q"} {
				routes[k] = policy.Route{Runtime: "cpu", Max: 2}
			}
			r := newRig(t, core.Config{MaxPods: 2, TaskSlots: 2, SharedKey: func(k string) bool { return strings.HasPrefix(k, "issue:") }, Kinds: []policy.Kind{"p", "q"}, Routes: routes}, tenant("D", policy.TenantSettings{Guarantee: 2}))
			w := flexibleIdlePool{splitIdlePool{fakePool: r.pool}}
			r.core.Connect(queuedKeys{r.source}, w)
			for _, id := range []string{"x", "y"} {
				w.add(id, "D")
				r.source.addTask("D", "p", id, "issue:"+id, "d", 0)
				r.dispatch()
				if r.next(id) != id {
					t.Fatal("setup", id)
				}
			}
			for _, id := range []string{"x", "y"} {
				if id != last {
					r.core.TaskEnded(id, id, "done")
				}
			}
			r.mu.Lock()
			r.now = r.now.Add(time.Second)
			r.mu.Unlock()
			r.core.TaskEnded(last, last, "done")
			r.source.addTask("D", "p", "first", "issue:first", "d", -time.Second)
			r.source.addTask("D", "q", "second", "issue:second", "d", 0)
			r.dispatch()
			if got := r.next("y"); got != "first" {
				t.Fatalf("first claim on y got %q", got)
			}
			r.dispatch()
			_, b := w.snapshot()
			x := r.next("x")
			if x != "second" || len(b) != 0 {
				t.Fatal("x", x, b)
			}
		})
	}
}
