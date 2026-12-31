package sandbox

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"sandbox-manager/internal/sandbox/sandboxtest"
)

func TestReserveResumeWithOneRealPause(t *testing.T) {
	cfg := strictConfig(t, "http://localhost")
	f := NewFleet()
	for _, name := range []string{"cpu", "gpu"} {
		cfg.Runtime = name
		if err := f.Add(cfg); err != nil {
			t.Fatal(err)
		}
	}
	r := f.Member("cpu")
	r.pods["a"] = &remotePod{id: "a", state: PodPaused}
	r.pods["b"] = &remotePod{id: "b", state: PodPaused}
	r.pods["q"] = &remotePod{id: "q", state: PodPausing}
	if f.TryResumeAfterPause("a") {
		t.Fatal("no term")
	}
	r.term = "17"
	r.retries["list"] = Retry{}
	if f.TryResumeAfterPause("a") {
		t.Fatal("stale list")
	}
	delete(r.retries, "list")
	gpu := f.Member("gpu")
	gpu.term = "17"
	gpu.pods["other"] = &remotePod{id: "other", state: PodPaused}
	gpu.deleting["gone"] = true
	if f.TryResumeAfterPause("other") {
		t.Fatal("reserved a deletion or a pause on the other backing")
	}
	if !f.TryResumeAfterPause("a") || f.TryResumeAfterPause("b") {
		t.Fatal("one pause must serve exactly one owner")
	}
	if !errors.Is(r.Resume(t.Context(), "q"), ErrNoRoom) {
		t.Fatal("pausing owner claimed a slot already reserved for a")
	}
	if err := r.Resume(t.Context(), "a"); err != nil {
		t.Fatal(err)
	}
	if stateOf(t, r, "a") != PodPaused || r.roomLocked() || r.resumeFitsLocked(r.pods["a"], nil) || !r.pods["a"].askedAt.IsZero() {
		t.Fatal("pending pause consumed prematurely")
	}
	r.pods["q"].state = PodHeld
	if r.resumeFitsLocked(r.pods["a"], nil) {
		t.Fatal("failed pause released a slot")
	}
	r.pods["q"].state = PodPaused
	if !r.resumeFitsLocked(r.pods["a"], nil) {
		t.Fatal("no room after pause confirmed")
	}
}

func TestTakeoverDuringReservedResume(t *testing.T) {
	f := sandboxtest.New(t)
	_, owner, ending := waitingResume(t, f, nil)
	r := newRemote(t, f.URL, nil)
	var held []Held
	for _, sb := range f.Sandboxes() {
		id := PodID(sb.ID)
		held = append(held, Held{ID: id, Paused: id == ending})
	}
	if err := r.Adopt(t.Context(), held); err != nil {
		t.Fatal(err)
	}
	for i := range 6 {
		if i == 2 {
			f.Settle()
		}
		if n := livePods(r); n > r.MaxPods() {
			t.Fatalf("before tick %d inventory %d > %d", i, n, r.MaxPods())
		}
		r.tick(t.Context())
		if n := runningSandboxes(f); n > r.MaxPods() {
			t.Fatalf("physical %d > %d", n, r.MaxPods())
		}
		if i < 2 && stateOf(t, r, owner) != PodPaused {
			t.Fatal("reserved owner resumed before pause")
		}
	}
	if stateOf(t, r, owner) != PodHeld {
		t.Fatal("owner never resumed")
	}
}

func TestFencedReservedResume(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{false: "slow", true: "failed"}[fail], func(t *testing.T) {
			r, f, owner, ending, _, resumes := restoreBeforePause(t, false)
			if fail {
				f.FailNextPause(string(ending))
			}
			for range 3 {
				r.tick(t.Context())
			}
			if resumes.Load() != 0 || stateOf(t, r, owner) != PodPaused {
				t.Fatal("sent a resume before the slot was free")
			}
			f.Settle()
			for range 6 {
				r.tick(t.Context())
				if runningSandboxes(f) > 3 || livePods(r) > 3 {
					t.Fatal("exceeded budget")
				}
			}
			if resumes.Load() != 1 || stateOf(t, r, owner) != PodHeld {
				t.Fatalf("resumes=%d, state=%s", resumes.Load(), stateOf(t, r, owner))
			}
			if fail && stateOf(t, r, ending) != PodLost {
				t.Fatal("pause failure not observed")
			}
		})
	}
}

func restoreBeforePause(t *testing.T, takeover bool) (*RemoteService, *sandboxtest.Service, PodID, PodID, PodID, *atomic.Int32) {
	return restoreWithDelete(t, takeover, false)
}

func restoreWithDelete(t *testing.T, takeover, deferDelete bool) (*RemoteService, *sandboxtest.Service, PodID, PodID, PodID, *atomic.Int32) {
	var resumes atomic.Int32
	f := sandboxtest.New(t)
	_, owner, ending := waitingResume(t, f, nil)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != "GET" {
			if req.Header.Get("X-Sandbox-Term") != "17" || !strings.HasPrefix(req.URL.Path, "/v1/fenced/") {
				t.Error("not fenced")
			}
			if req.URL.Path == "/v1/fenced/barrier" {
				w.WriteHeader(204)
				return
			}
			req.URL.Path = strings.Replace(req.URL.Path, "/fenced", "", 1)
			if deferDelete && req.Method == http.MethodDelete {
				w.WriteHeader(http.StatusAccepted)
				return
			}
			if strings.HasSuffix(req.URL.Path, "/resume") {
				sb, _ := f.Get(strings.Split(req.URL.Path, "/")[3])
				if req.Header.Get("X-Sandbox-Revision") != strconv.Itoa(sb.Revision) || runningSandboxes(f) >= 3 || sb.State != sandboxtest.Paused {
					t.Error("unsafe resume")
				}
				resumes.Add(1)
			}
		}
		f.Config.Handler.ServeHTTP(w, req)
	}))
	t.Cleanup(s.Close)
	cfg := strictConfig(t, s.URL)
	cfg.MaxPods = 3
	r, err := NewRemote(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var held []Held
	var alt PodID
	for _, sb := range f.Sandboxes() {
		id := PodID(sb.ID)
		held = append(held, Held{ID: id, Paused: id == ending || (!takeover && id == owner)})
		if id != owner && id != ending {
			alt = id
		}
	}
	if err := r.Adopt(t.Context(), held); err != nil {
		t.Fatal(err)
	}
	if !takeover {
		if !r.TryResumeAfterPause(owner) {
			t.Fatal("reserve")
		}
		if err := r.Resume(t.Context(), owner); err != nil {
			t.Fatal(err)
		}
	}
	return r, f, owner, ending, alt, &resumes
}

func TestReservedResumeUsesAnEarlierFreeSlot(t *testing.T) {
	for _, mode := range []string{"takeover", "placement"} {
		t.Run(mode, func(t *testing.T) {
			r, f, owner, ending, alt, resumes := restoreBeforePause(t, mode == "takeover")
			f.Hold(false, false)
			if err := r.Pause(t.Context(), alt); err != nil {
				t.Fatal(err)
			}
			for range 6 {
				r.tick(t.Context())
				if runningSandboxes(f) > 3 {
					t.Fatal("capacity")
				}
			}
			if stateOf(t, r, ending) != PodPausing || stateOf(t, r, alt) != PodPaused {
				t.Fatalf("fixture: %s %s", stateOf(t, r, ending), stateOf(t, r, alt))
			}
			if stateOf(t, r, owner) != PodHeld || resumes.Load() != 1 {
				t.Errorf("owner=%v physical=%d live=%d, other pause complete but original still pausing", stateOf(t, r, owner), runningSandboxes(f), livePods(r))
			}
			f.Settle()
			for range 4 {
				r.tick(t.Context())
			}
			if stateOf(t, r, owner) != PodHeld {
				t.Fatal("stuck")
			}
		})
	}
}

func TestTwoReservationsUseOnlyOneReleasedSlot(t *testing.T) {
	for _, otherReserved := range []bool{true, false} {
		t.Run(map[bool]string{true: "reserved", false: "spare"}[otherReserved], func(t *testing.T) {
			cfg := strictConfig(t, "http://localhost")
			cfg.MaxPods = 3
			r, err := NewRemote(cfg)
			if err != nil {
				t.Fatal(err)
			}
			r.term = "17"
			remote := map[string]remoteSandbox{}
			for i, id := range []PodID{"a", "b", "x", "y", "z"} {
				pd := &remotePod{id: id, seq: uint64(i + 1), state: PodPausing}
				if i < 2 {
					pd.state = PodPaused
					var sb remoteSandbox
					sb.Status.State = remotePaused
					remote[string(id)] = sb
				}
				r.pods[id] = pd
			}
			results := make(chan bool, 2)
			for _, id := range []PodID{"a", "b"} {
				go func() { results <- r.TryResumeAfterPause(id) }()
			}
			if !<-results || !<-results {
				t.Fatal("could not reserve both pauses")
			}
			a, b := r.pods["a"], r.pods["b"]
			if a.after == b.after || a.after == "" || b.after == "" {
				t.Fatal("duplicate reservation")
			}
			if otherReserved {
				r.pods[b.after].state = PodPaused
			} else {
				r.pods["z"].state = PodPaused
			}
			var got []PodID
			for _, pd := range []*remotePod{a, b} {
				if step, _ := r.followLocked(pd, remote, time.Now()); step == stepResume {
					got = append(got, pd.id)
					if pd.after != "" || pd.askedAt.IsZero() {
						t.Fatal("issued resume still pending")
					}
				}
			}
			if len(got) != 1 || otherReserved && got[0] != b.id || livePods(r) > 3 {
				t.Fatalf("admitted %v, live %d", got, livePods(r))
			}
		})
	}
}

// Follow the same listing in a legal fixed order, no map randomisation.
func TestReleasedSlotStaysWithTheFirstResume(t *testing.T) {
	r, f, owner, donor, other, _ := restoreBeforePause(t, false)
	ctx := t.Context()
	if err := r.Pause(ctx, other); err != nil {
		t.Fatal(err)
	}
	f.SetState(string(donor), sandboxtest.Paused, "")
	visit := func(ids ...PodID) []PodID {
		known := map[PodID]string{}
		for id := range r.pods {
			known[id] = r.cfg.Runtime
		}
		m, err := r.reconcileList(ctx, known, true)
		if err != nil {
			t.Fatal(err)
		}
		defer r.lock()()
		var got []PodID
		for _, id := range ids {
			step, why := r.followLocked(r.pods[id], m, r.cfg.Now())
			if step == stepResume {
				got = append(got, id)
			} else if step != stepNone {
				t.Fatal(step, why)
			}
		}
		return got
	}
	if got := visit(owner, donor, other); len(got) > 0 {
		t.Fatal("unexpected first round", got)
	}
	if stateOf(t, r, donor) != PodPaused || runningSandboxes(f) != 2 {
		t.Fatal("fixture")
	}
	if err := r.Resume(ctx, donor); err != nil {
		t.Fatal(err)
	}
	if r.pods[donor].after != other {
		t.Fatal("returning donor has no separate reservation")
	}
	if got := visit(donor, owner, other); len(got) != 1 || got[0] != owner {
		t.Fatalf("first admission=%v want owner=%s before its donor=%s, both pending on a single free slot", got, owner, donor)
	}
}

// The donor comes back as soon as it pauses. Either listing order must
// serve the original owner before the donor's new reservation matures.
func TestDonorReturnsWhileAnotherPauseIsPending(t *testing.T) {
	r, f, owner, donor, other, _ := restoreBeforePause(t, false)
	if err := r.Pause(t.Context(), other); err != nil {
		t.Fatal(err)
	}
	f.SetState(string(donor), sandboxtest.Paused, "")
	r.tick(t.Context())
	if err := r.Resume(t.Context(), donor); err != nil {
		t.Fatal(err)
	}
	for i := range 8 {
		if i == 4 {
			f.Settle()
		}
		r.tick(t.Context())
		if livePods(r) > 3 || runningSandboxes(f) > 3 {
			t.Fatal("oversubscribed")
		}
		if i == 3 && (stateOf(t, r, owner) != PodHeld || stateOf(t, r, donor) != PodPaused) {
			t.Fatal("returning donor took owner's place")
		}
	}
	if stateOf(t, r, donor) != PodHeld {
		t.Fatal("donor not restored after second release")
	}
}
