package sandbox

import (
	"errors"
	"testing"
	"time"

	"sandbox-manager/internal/sandbox/sandboxtest"
)

func TestReturningDonorUsesOneHandback(t *testing.T) {
	for _, takeover := range []bool{false, true} {
		r, f, owner, donor, other, resumes := restoreBeforePause(t, takeover)
		if !errors.Is(r.Resume(t.Context(), donor), ErrNoRoom) {
			t.Fatal("reserved donor did not require a separate slot")
		}
		if err := r.Delete(t.Context(), other, AuditLabel{}); err != nil {
			t.Fatal(err)
		}
		if err := r.Resume(t.Context(), donor); err != nil {
			t.Fatalf("one slot has already given way, got %v", err)
		}
		if resumes.Load() != 0 {
			t.Fatal("resume before listing")
		}
		f.Settle()
		for range 8 {
			r.tick(t.Context())
			if runningSandboxes(f) > 3 || livePods(r) > 3 {
				t.Fatal("over capacity")
			}
		}
		if stateOf(t, r, owner) != PodHeld || stateOf(t, r, donor) != PodHeld || resumes.Load() != 2 {
			t.Fatalf("resume count %d", resumes.Load())
		}
	}
}

// The owner already has a reservation on the donor. A follow-up for
// that donor can wait on a handback, even if neither release has landed.
func TestReturningDonorWaitsBehindItsBeneficiary(t *testing.T) {
	for _, mode := range []string{"original", "beforeReturn", "afterReturn", "legacyClaim"} {
		takeover := mode == "beforeReturn"
		for _, deleteFirst := range []bool{false, true} {
			r, f, owner, donor, spare, resumes := restoreWithDelete(t, takeover, true)
			f.Hold(true, false)
			// The delete was accepted but is not yet reflected in the listing.
			if err := r.Delete(t.Context(), spare, AuditLabel{}); err != nil {
				t.Fatal(err)
			}
			if err := r.Resume(t.Context(), donor); err != nil {
				t.Fatal(err)
			}
			if mode == "afterReturn" || mode == "legacyClaim" {
				next, err := NewRemote(r.cfg)
				if err != nil {
					t.Fatal(err)
				}
				early := time.Unix(50, 0)
				late := early.Add(time.Microsecond)
				held := []Held{{ID: donor, ResumeAt: late, ClaimedAt: early}, {ID: owner, ResumeAt: early, ClaimedAt: late}}
				if mode == "legacyClaim" {
					held = []Held{{ID: donor, ClaimedAt: late}, {ID: owner, ClaimedAt: early}}
				}
				if err := next.Adopt(t.Context(), held); err != nil {
					t.Fatal(err)
				}
				r = next
			}
			for range 3 {
				r.tick(t.Context())
			}
			if resumes.Load() != 0 || stateOf(t, r, donor) != PodPausing {
				t.Fatal("premature release")
			}
			for stage := 1; stage <= 2; stage++ {
				if (stage == 1) == deleteFirst {
					f.SetState(string(spare), sandboxtest.Terminated, "DELETED")
				} else {
					f.SetState(string(donor), sandboxtest.Paused, "")
				}
				for range 5 {
					r.tick(t.Context())
					if runningSandboxes(f) > 3 || livePods(r) > 3 {
						t.Fatal("capacity")
					}
				}
				if resumes.Load() != int32(stage) || stateOf(t, r, owner) != PodHeld || (stateOf(t, r, donor) == PodHeld) != (stage == 2) {
					t.Fatalf("mode %s deleteFirst %v stage %d got %d resumes", mode, deleteFirst, stage, resumes.Load())
				}
			}
		}
	}
}
