package sandbox

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"sandbox-manager/internal/sandbox/sandboxtest"
)

func TestResumeChainSurvivesFencedTakeover(t *testing.T) {
	for _, mode := range []string{"sameLeader", "ownerFirstID", "donorFirstID", "claimReversed"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			f := sandboxtest.New(t)
			prep, q, _ := heldPod(t, f, nil)
			prep.Want(2)
			prep.tick(ctx)
			for _, sb := range f.Sandboxes() {
				registerRemote(prep, sb.Env[PodTicketEnv])
			}
			o, err := prep.Create(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if mode == "ownerFirstID" {
				o, q = q, o
			}
			if err := prep.Pause(ctx, o); err != nil {
				t.Fatal(err)
			}
			prep.Want(3)
			prep.tick(ctx)
			if runningSandboxes(f) != 3 {
				t.Fatal("expected 3 live")
			}
			f.Hold(true, false)
			if err := prep.Pause(ctx, q); err != nil {
				t.Fatal(err)
			}
			var current atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.Method != "GET" {
					term, _ := strconv.ParseInt(req.Header.Get("X-Sandbox-Term"), 10, 64)
					if !strings.HasPrefix(req.URL.Path, "/v1/fenced/") {
						t.Error("no fence")
					}
					if req.URL.Path == "/v1/fenced/barrier" {
						current.Store(term)
						w.WriteHeader(204)
						return
					}
					if current.Load() != term {
						w.WriteHeader(412)
						return
					}
					req.URL.Path = strings.Replace(req.URL.Path, "/fenced", "", 1)
					if strings.HasSuffix(req.URL.Path, "/resume") {
						sb, _ := f.Get(strings.Split(req.URL.Path, "/")[3])
						if sb.State != sandboxtest.Paused || runningSandboxes(f) >= 3 || req.Header.Get("X-Sandbox-Revision") != strconv.Itoa(sb.Revision) {
							t.Error("unsafe")
						}
					}
				}
				f.Config.Handler.ServeHTTP(w, req)
			}))
			defer srv.Close()
			var x PodID
			for _, sb := range f.Sandboxes() {
				id := PodID(sb.ID)
				if id != o && id != q {
					x = id
				}
			}
			adopt := func(term int64) *RemoteService {
				cfg := strictConfig(t, srv.URL)
				cfg.MaxPods = 3
				cfg.LeaderTerm = func() int64 { return term }
				r, err := NewRemote(cfg)
				if err != nil {
					t.Fatal(err)
				}
				var held []Held
				for _, sb := range f.Sandboxes() {
					id := PodID(sb.ID)
					h := Held{ID: id, Paused: term == 17 && (id == q || id == o) || term == 18 && id == x}
					if mode == "claimReversed" && term == 18 {
						early := time.Unix(100, 0)
						late := early.Add(time.Microsecond)
						switch id {
						case o:
							h.ResumeAt, h.ClaimedAt = early, late
						case q:
							h.ResumeAt, h.ClaimedAt = late, early
						}
					}
					held = append(held, h)
				}
				if err := r.Adopt(ctx, held); err != nil {
					t.Fatal(err)
				}
				return r
			}
			r := adopt(17)
			if !r.TryResumeAfterPause(o) || r.pods[o].after != q {
				t.Fatal("reserve")
			}
			if err := r.Resume(ctx, o); err != nil {
				t.Fatal(err)
			}
			f.Settle()
			f.Hold(true, false)
			if err := r.Pause(ctx, x); err != nil {
				t.Fatal(err)
			}

			known := map[PodID]string{}
			for id := range r.pods {
				known[id] = r.cfg.Runtime
			}
			m, err := r.reconcileList(ctx, known, true)
			if err != nil {
				t.Fatal(err)
			}
			for _, id := range []PodID{o, q, x} {
				if s, _ := r.followLocked(r.pods[id], m, r.cfg.Now()); s != stepNone {
					t.Fatal("unexpected action", s)
				}
			}
			if err := r.Resume(ctx, q); err != nil {
				t.Fatal(err)
			}
			if r.pods[q].after != x || runningSandboxes(f) != 2 {
				t.Fatal("fixture")
			}
			if mode != "sameLeader" {
				r = adopt(18)
			}
			t.Logf("O=%s after=%s Q=%s after=%s X=%s", o, r.pods[o].after, q, r.pods[q].after, x)
			check := func() {
				if livePods(r) > 3 || runningSandboxes(f) > 3 {
					t.Fatal("capacity")
				}
			}
			check()
			for range 5 {
				r.tick(ctx)
				check()
			}
			if stateOf(t, r, o) != PodHeld || stateOf(t, r, q) != PodPaused {
				t.Errorf("released slot reversed O=%s Q=%s X=%s", stateOf(t, r, o), stateOf(t, r, q), stateOf(t, r, x))
			}
			f.Settle()
			for range 5 {
				r.tick(ctx)
				check()
			}
			if stateOf(t, r, o) != PodHeld || stateOf(t, r, q) != PodHeld {
				t.Fatal("stalled")
			}
		})
	}
}

func TestAdoptMixedResumeRecordsHaveStableOrder(t *testing.T) {
	// Each owner has a different best source of time. Comparing only the timestamps available to both
	// can ignore the saved placement and choose a different order.
	early := time.Unix(100, 0)
	middle := early.Add(time.Second)
	late := middle.Add(time.Second)
	held := []Held{{ID: "c", ResumeAt: early, ClaimedAt: late}, {ID: "b", ClaimedAt: middle}, {ID: "a"}}
	list := map[string]remoteSandbox{}
	for id, when := range map[string]time.Time{"a": late, "b": early, "c": middle} {
		sb := remoteSandbox{ID: id, Metadata: map[string]string{remoteNonceKey: id}}
		sb.Status.State, sb.Status.LastTransitionAt = remotePaused, when
		list[id] = sb
	}
	for i := range 6 {
		r := newRemote(t, "http://unused", nil)
		r.adopt(t.Context(), held, list)
		order := []PodID{"c", "b", "a"}
		if i >= 3 {
			order = []PodID{"b", "c", "a"}
		}
		for j, id := range order {
			if r.pods[id].seq != uint64(j+1) {
				t.Fatal("unstable order", i, id, r.pods[id].seq)
			}
		}
		if i == 2 {
			held[0].ResumeAt = middle
		}
	}
}
