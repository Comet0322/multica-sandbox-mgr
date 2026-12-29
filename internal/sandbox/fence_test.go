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

func strictConfig(t *testing.T, endpoint string) RemoteConfig {
	cfg := newRemote(t, endpoint, nil).cfg
	cfg.Fenced = true
	cfg.LeaderTerm = func() int64 { return 17 }
	cfg.Journal = &testJournal{pending: map[string]string{}}
	cfg.MaxPods = 1
	return cfg
}

func TestFenceRequiredBeforeAdoption(t *testing.T) {
	for _, code := range []int{200, 403, 412, 501} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			var calls atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) != 1 || r.URL.Path != "/v1/fenced/barrier" || r.Method != "POST" {
					t.Error(r.URL.Path)
				}
				w.WriteHeader(code)
			}))
			defer s.Close()
			fleet := NewFleet()
			if err := fleet.Add(strictConfig(t, s.URL)); err != nil {
				t.Fatal(err)
			}
			if err := fleet.Adopt(t.Context(), nil); err == nil || calls.Load() != 1 {
				t.Fatal("failed open", err)
			}
		})
	}
}

func TestFencedCreateTombstone(t *testing.T) {
	for _, kind := range []string{"CREATE_GONE", "UNKNOWN"} {
		t.Run(kind, func(t *testing.T) {
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/fenced/barrier":
					w.WriteHeader(204)
				case "/v1/sandboxes":
					http.Error(w, `{"items":[]}`, 200)
				case "/v1/fenced/sandboxes":
					if r.Header.Get("Idempotency-Key") != "prior" {
						t.Error("changed create key")
					}
					http.Error(w, `{"code":"`+kind+`"}`, 410)
				default:
					t.Error(r.URL.Path)
				}
			}))
			defer s.Close()
			cfg := strictConfig(t, s.URL)
			cfg.Journal.(*testJournal).pending["multica"] = "prior:1"
			r, err := NewRemote(cfg)
			if err != nil {
				t.Fatal(err)
			}
			if err = r.Adopt(t.Context(), nil); err != nil {
				t.Fatal(err)
			}
			r.tick(t.Context())
			if r.roomLocked() != (kind == "CREATE_GONE") || r.creating != 0 {
				t.Fatal("incorrect reservation", r.pendingNonce)
			}
		})
	}
}

// Both the original pause and resume are delivered after a successful
// retry and another lifecycle transition. Their revisions must be stale.
func TestFencedLateTransitions(t *testing.T) {
	f := sandboxtest.New(t)
	late := map[string]*http.Request{}
	var barrier atomic.Bool
	var deliver http.HandlerFunc
	deliver = func(w http.ResponseWriter, req *http.Request) {
		if req.Method != "GET" {
			if !strings.HasPrefix(req.URL.Path, "/v1/fenced/") || req.Header.Get("X-Sandbox-Term") != "17" || req.Header.Get("X-Sandbox-Scope") != "sandbox-manager" {
				t.Error("unguarded request", req.URL.Path)
			}
			if req.URL.Path == "/v1/fenced/barrier" {
				barrier.Store(true)
				w.WriteHeader(204)
				return
			}
			if req.Header.Get("X-Sandbox-Runtime") != "multica" {
				t.Error("wrong runtime")
			}
			req.URL.Path = strings.Replace(req.URL.Path, "/fenced", "", 1)
		}
		if !barrier.Load() {
			t.Error("request before barrier")
		}
		parts := strings.Split(req.URL.Path, "/")
		if len(parts) == 5 && (parts[4] == "pause" || parts[4] == "resume") {
			sb, _ := f.Get(parts[3])
			if req.Header.Get("X-Sandbox-Revision") != strconv.Itoa(sb.Revision) {
				w.WriteHeader(412)
				return
			}
			if late[parts[4]] == nil {
				late[parts[4]] = httptest.NewRequest("POST", "/v1/fenced/sandboxes/"+parts[3]+"/"+parts[4], nil)
				late[parts[4]].Header = req.Header.Clone()
				w.WriteHeader(502)
				return
			}
		}
		f.Config.Handler.ServeHTTP(w, req)
	}
	s := httptest.NewServer(deliver)
	defer s.Close()
	now := time.Now()
	cfg := strictConfig(t, s.URL)
	cfg.Now = func() time.Time { return now }
	fleet := NewFleet()
	if err := fleet.Add(cfg); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if err := fleet.Adopt(ctx, nil); err != nil {
		t.Fatal(err)
	}
	r := fleet.Member(cfg.Runtime)
	r.tick(ctx)
	id := PodID(f.Sandboxes()[0].ID)
	r.Registered(id)
	if _, err := r.Create(ctx); err != nil {
		t.Fatal(err)
	}
	if err := r.MarkTask(ctx, id, "task"); err != nil {
		t.Fatal(err)
	}
	if err := r.Pause(ctx, id); err != nil {
		t.Fatal(err)
	}
	retry := func() { now = now.Add(11 * time.Second); r.tick(ctx); r.tick(ctx) }
	retry()
	spare := PodID(f.Sandboxes()[1].ID)
	if err := r.Delete(ctx, spare, AuditLabel{}); err != nil {
		t.Fatal(err)
	}
	if err := r.Resume(ctx, id); err != nil {
		t.Fatal(err)
	}
	r.tick(ctx)
	retry()
	stale := func(action string) {
		t.Helper()
		if late[action] == nil {
			t.Fatal("missing", action)
		}
		w := httptest.NewRecorder()
		deliver(w, late[action])
		if w.Code != 412 || runningSandboxes(f) != 1 {
			t.Fatal(action, w.Code, f.Sandboxes())
		}
	}
	stale("pause")
	if err := r.Pause(ctx, id); err != nil {
		t.Fatal(err)
	}
	r.tick(ctx)
	stale("resume")
}

func TestFenceRejectsIncompleteInventory(t *testing.T) {
	for _, revision := range []string{"", "bad", "0", "-1"} {
		sb := remoteSandbox{Extensions: map[string]string{"runtime": "r", "generation": "1", "revision": revision}}
		if sb.validFence() {
			t.Errorf("accepted revision %q", revision)
		}
	}
}

func TestAdoptAssignedResumingGeneration(t *testing.T) {
	f := sandboxtest.New(t)
	ctx := t.Context()
	old := newRemote(t, f.URL, nil)
	old.tick(ctx)
	id := PodID(f.Sandboxes()[0].ID)
	f.SetState(string(id), sandboxtest.Resuming, "")
	r := newRemote(t, f.URL, nil)
	if err := r.Adopt(ctx, []Held{{ID: id}}); err != nil {
		t.Fatal(err)
	}
	f.SetState(string(id), sandboxtest.Running, "")
	r.tick(ctx)
	if got := stateOf(t, r, id); got != PodHeld {
		t.Fatal(got)
	}
}
