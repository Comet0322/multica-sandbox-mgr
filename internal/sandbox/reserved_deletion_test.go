package sandbox

import (
	"errors"
	"testing"
)

func TestDeletionReservationSnapshot(t *testing.T) {
	f := NewFleet()
	cfg := strictConfig(t, "http://localhost")
	cfg.Runtime = "pool"
	cfg.MaxPods = 1
	if err := f.Add(cfg); err != nil {
		t.Fatal(err)
	}
	r := f.Member("pool")
	r.term = "17"
	owner := &remotePod{id: "owner", state: PodPaused}
	r.pods[owner.id] = owner
	r.pods["donor"] = &remotePod{id: "donor", state: PodLost}
	r.deleting["donor"] = true
	check := func(state PodState, reserved bool) {
		t.Helper()
		for _, pd := range f.Inventory().Pods {
			if pd.ID == "owner" {
				if pd.State != state || pd.ReservedDeletion != reserved || pd.Runtime != "pool" {
					t.Fatalf("owner state=%s reserved=%t", pd.State, pd.ReservedDeletion)
				}
				return
			}
		}
		t.Fatal("owner missing")
	}
	check(PodPaused, false)
	if err := r.Resume(t.Context(), "owner"); err != nil {
		t.Fatal(err)
	}
	check(PodPaused, true)
	r.pods["second"] = &remotePod{id: "second", state: PodPaused}
	if err := r.Resume(t.Context(), "second"); !errors.Is(err, ErrNoRoom) {
		t.Fatal(err)
	}
	r.retries["list"] = Retry{}
	check(PodPaused, false)
	delete(r.retries, "list")
	delete(r.deleting, "donor")
	check(PodPaused, false)
	r.pods["donor"].state = PodPausing
	check(PodPaused, false)
	owner.after = ""
	check(PodResuming, false)
	owner.state = PodLost
	check(PodLost, false)
}
