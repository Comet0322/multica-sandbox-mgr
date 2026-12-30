package policy_test

import (
	"fmt"
	"testing"

	"sandbox-manager/internal/policy"
)

func wanted(tenants ...string) func(*policy.Policy) []string {
	return func(p *policy.Policy) []string {
		return []string{fmt.Sprint(p.Wanted(tenants, []policy.Kind{policy.KindPool, policy.KindClean}))}
	}
}

func TestWantedCountsTheQueuedTasksBeyondTheWarmPods(t *testing.T) {
	run(t, []scenario{
		{
			name:  "five tasks queued and one warm pod want four more pods",
			setup: setup(tenant("A", plain), warmPod("p1", "A")),
			steps: []step{
				{do: pending("A", policy.KindPool, queued("a1", 0, 0), queued("a2", 0, 0), queued("a3", 0, 0))},
				{do: pending("A", policy.KindClean, queued("a4", 0, 0), queued("a5", 0, 0))},
				{do: wanted("A"), want: []string{"4"}},
			},
		},
		{
			name:  "a quota caps what a tenant wants, and a claim in flight is counted once",
			setup: setup(tenant("A", policy.TenantSettings{Quota: 2}), tenant("B", plain), warmPod("p1", "A", "B")),
			steps: []step{
				{do: pending("A", policy.KindPool, queued("a1", 0, 0), queued("a2", 0, 0), queued("a3", 0, 0))},
				{do: pending("B", policy.KindPool, queued("b1", 0, 0))},
				{do: requestKinds(pool{live: 1}, []policy.Kind{policy.KindPool}, nil, "A"), want: []string{"claim A/pool id=1 pod=p1"}},
				// A: two within its quota, one of them claimed against p1; B: one.
				{do: wanted("A", "B"), want: []string{"2"}},
			},
		},
		{
			name:  "nothing queued wants nothing",
			setup: setup(tenant("A", plain), warmPod("p1", "A")),
			steps: []step{{do: wanted("A"), want: []string{"0"}}},
		},
	})
}

// While p's claim is in flight, its issue is covered on that backing.
// q can still need a separate pod for the same key on another runtime.
func TestClaimCoversOnlyItsOwnSharedIssue(t *testing.T) {
	for _, tc := range []struct {
		name        string
		split       bool
		tenant, key string
		want        int
	}{
		{"same issue", false, "D", "issue:s", 0},
		{"other issue", false, "D", "issue:t", 1},
		{"other backing", true, "D", "issue:s", 1},
		{"other tenant", false, "B", "issue:s", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runtime := "cpu"
			if tc.split {
				runtime = "gpu"
			}
			p, err := policy.New(policy.Config{MaxPods: 3, TaskSlots: 2, SharedKey: func(key string) bool { return key != "" }, Runtime: func(string) string { return "cpu" }, Routes: map[policy.Kind]policy.Route{"p": {Runtime: "cpu", Max: 2}, "q": {Runtime: runtime, Max: 1}}})
			if err != nil {
				t.Fatal(err)
			}
			setup(tenant("D", plain), tenant("B", plain))(p)
			p.PodAcquired("x", "D")
			p.PendingChanged("D", "p", []policy.Pending{{ID: "first", Key: "issue:s", Status: policy.StatusQueued}})
			ds := p.RequestClaim(policy.ClaimRequest{Tenants: []string{"D"}, Kinds: []policy.Kind{"p"}, LivePods: 1, Capacity: map[string]policy.Capacity{"cpu": {Live: 1}}})
			if len(ds) != 1 {
				t.Fatal(ds)
			}
			if _, ok := ds[0].(policy.Claim); !ok {
				t.Fatalf("expected a claim, got %v", ds)
			}
			p.PendingChanged(tc.tenant, "q", []policy.Pending{{ID: "next", Key: tc.key, Status: policy.StatusQueued}})
			if got := p.Wanted([]string{"D", "B"}, []policy.Kind{"q"}); got != tc.want {
				t.Fatalf("wanted %d, expected %d", got, tc.want)
			}
		})
	}
}
