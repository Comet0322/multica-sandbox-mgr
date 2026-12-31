package sandbox

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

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
	if stateOf(t, r, "a") != PodPaused || r.roomLocked() || r.afterPausedLocked(r.pods["a"]) || !r.pods["a"].askedAt.IsZero() {
		t.Fatal("pending pause consumed prematurely")
	}
	r.pods["q"].state = PodHeld
	if r.afterPausedLocked(r.pods["a"]) {
		t.Fatal("failed pause released a slot")
	}
	r.pods["q"].state = PodPaused
	if !r.afterPausedLocked(r.pods["a"]) || !r.resumeFitsLocked(r.pods["a"], nil) {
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
			f := sandboxtest.New(t)
			_, owner, ending := waitingResume(t, f, nil)
			if fail {
				f.FailNextPause(string(ending))
			}
			var resumes atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.Method != "GET" {
					if !strings.HasPrefix(req.URL.Path, "/v1/fenced/") || req.Header.Get("X-Sandbox-Term") != "17" {
						t.Error("mutation without fence")
					}
					if req.URL.Path == "/v1/fenced/barrier" {
						w.WriteHeader(204)
						return
					}
					req.URL.Path = strings.Replace(req.URL.Path, "/fenced", "", 1)
					if strings.HasSuffix(req.URL.Path, "/resume") {
						sb, _ := f.Get(string(owner))
						if req.Header.Get("X-Sandbox-Revision") != strconv.Itoa(sb.Revision) || runningSandboxes(f) >= 3 || sb.State != sandboxtest.Paused {
							t.Error("unsafe resume")
						}
						resumes.Add(1)
					}
				}
				f.Config.Handler.ServeHTTP(w, req)
			}))
			defer srv.Close()
			cfg := strictConfig(t, srv.URL)
			cfg.MaxPods = 3
			r, err := NewRemote(cfg)
			if err != nil {
				t.Fatal(err)
			}
			var held []Held
			for _, sb := range f.Sandboxes() {
				id := PodID(sb.ID)
				held = append(held, Held{ID: id, Paused: id == ending || id == owner})
			}
			if err := r.Adopt(t.Context(), held); err != nil {
				t.Fatal(err)
			}
			if !r.TryResumeAfterPause(owner) {
				t.Fatal("no reservation")
			}
			if err := r.Resume(t.Context(), owner); err != nil {
				t.Fatal(err)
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
