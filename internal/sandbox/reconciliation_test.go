package sandbox

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"sandbox-manager/internal/sandbox/sandboxtest"
)

func TestFleetMissingOnRestore(t *testing.T) {
	ctx := t.Context()
	f := sandboxtest.New(t)
	old := newRemote(t, f.URL, nil)
	old.tick(ctx)
	sb := f.Sandboxes()[0]
	id := PodID(sb.ID)
	old.Registered(id)
	if _, err := old.Create(ctx); err != nil {
		t.Fatal(err)
	}
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" && n.Add(1) == 1 {
			w.Write([]byte(`{"items":[],"pagination":{"hasNextPage":false}}`))
			return
		}
		f.Config.Handler.ServeHTTP(w, r)
	}))
	defer srv.Close()
	fleet := NewFleet()
	cfg := old.cfg
	cfg.URL = srv.URL
	cfg.MaxPods = 1
	if err := fleet.Add(cfg); err != nil {
		t.Fatal(err)
	}
	if err := fleet.Adopt(ctx, []Held{{ID: id, Runtime: "multica"}}); err != nil {
		t.Fatal(err)
	}
	r := fleet.Member("multica")
	for range 4 {
		r.tick(ctx)
	}
	if got, ok := fleet.Pod(id); !ok || got.State != PodHeld || len(f.Sandboxes()) != 1 || f.Creates() != 1 {
		t.Fatalf("service live=%d manager=%d max=1, old=%s", len(f.Sandboxes()), len(fleet.Inventory().Pods), id)
	}
}

func TestFleetMigration(t *testing.T) {
	ctx := t.Context()
	f := sandboxtest.New(t)
	old := newRemote(t, f.URL, nil)
	old.tick(ctx)
	first := PodID(f.Sandboxes()[0].ID)
	old.Registered(first)
	old.Create(ctx)
	if err := old.Pause(ctx, first); err != nil {
		t.Fatal(err)
	}
	old.tick(ctx)
	second := PodID(f.Sandboxes()[1].ID)
	old.Registered(second)
	old.Create(ctx)
	fleet := NewFleet()
	cfg := old.cfg
	cfg.MaxPods = 1
	fleet.Add(cfg)
	cfg.Runtime = "other"
	fleet.Add(cfg)
	if err := fleet.Adopt(ctx, []Held{{ID: first, Runtime: "multica", Paused: true}, {ID: second, Runtime: "multica"}}); err != nil {
		t.Fatal(err)
	}
	a, _ := fleet.Pod(first)
	b, _ := fleet.Pod(second)
	if a.State != PodPaused || b.State != PodHeld {
		t.Fatal(a, b)
	}
	f.FailListings(true)
	fleet.Member("multica").tick(ctx)
	if fleet.Member("multica").ListAvailable() {
		t.Fatal("failed list accepted")
	}
}

func TestFleetDeleteMissing(t *testing.T) {
	f := sandboxtest.New(t)
	ctx := t.Context()
	var deleting atomic.Bool
	var hidden atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "DELETE" {
			deleting.Store(true)
			w.WriteHeader(204)
			return
		}
		if r.Method == "GET" && deleting.Load() && !hidden.Swap(true) {
			w.Write([]byte(`{"items":[],"pagination":{"hasNextPage":false}}`))
			return
		}
		f.Config.Handler.ServeHTTP(w, r)
	}))
	defer srv.Close()
	cfg := newRemote(t, srv.URL, nil).cfg
	cfg.MaxPods = 1
	fleet := NewFleet()
	fleet.Add(cfg)
	r := fleet.Member("multica")
	r.tick(ctx)
	id := PodID(f.Sandboxes()[0].ID)
	fleet.Registered(id)
	r.Create(ctx)
	if err := fleet.Delete(ctx, id, AuditLabel{}); err != nil {
		t.Fatal(err)
	}
	f.SetState(string(id), "Stopping", "")
	r.tick(ctx)
	r.tick(ctx)
	if len(f.Sandboxes()) != 1 || f.Creates() != 1 {
		t.Fatalf("before delete completed service=%d manager=%d max=1", len(f.Sandboxes()), len(fleet.Inventory().Pods))
	}
}

func TestFleetDelayedCreate(t *testing.T) {
	ctx := t.Context()
	f := sandboxtest.New(t)
	started, release := make(chan struct{}), make(chan struct{})
	var posts, gets atomic.Int32
	var stale []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" && r.URL.Path == "/v1/sandboxes" && posts.Add(1) == 2 {
			f.Config.Handler.ServeHTTP(httptest.NewRecorder(), r)
			close(started)
			<-release
			w.WriteHeader(502)
			return
		}
		if r.Method == "GET" {
			switch gets.Add(1) {
			case 2:
				rr := httptest.NewRecorder()
				f.Config.Handler.ServeHTTP(rr, r)
				stale = rr.Body.Bytes()
				w.Write(stale)
				return
			case 3:
				w.Write(stale)
				return
			}
		}
		f.Config.Handler.ServeHTTP(w, r)
	}))
	defer srv.Close()
	cfg := newRemote(t, srv.URL, nil).cfg
	cfg.MaxPods = 1
	fleet := NewFleet()
	fleet.Add(cfg)
	r := fleet.Member("multica")
	r.tick(ctx)
	id := PodID(f.Sandboxes()[0].ID)
	fleet.Registered(id)
	r.Create(ctx)
	r.Pause(ctx, id)
	done := make(chan struct{})
	go func() { r.tick(ctx); close(done) }()
	<-started
	err := r.Resume(ctx, id)
	close(release)
	<-done
	if err != ErrNoRoom || r.Resume(ctx, id) != ErrNoRoom {
		t.Fatal("missing create reservation")
	}
	r.tick(ctx)
	err = r.Resume(ctx, id)
	r.tick(ctx)
	var live int
	for _, sb := range f.Sandboxes() {
		if sb.State == "Running" {
			live++
		}
	}
	if err != ErrNoRoom || live != 1 || r.pendingNonce != "" {
		t.Fatalf("after one stale list resume err=%v service running=%d max=1", err, live)
	}
}

func TestReconcileMissingHeldDuringTick(t *testing.T) {
	f := sandboxtest.New(t)
	var mode atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if mode.Load() != 0 && req.Method == "GET" {
			if req.URL.Path == "/v1/sandboxes" {
				w.Write([]byte(`{"items":[]}`))
				return
			}
			if mode.Load() == 2 {
				w.WriteHeader(503)
				return
			}
		}
		f.Config.Handler.ServeHTTP(w, req)
	}))
	defer srv.Close()
	ctx := t.Context()
	r := newRemote(t, srv.URL, nil)
	r.cfg.MaxPods = 1
	r.tick(ctx)
	id := PodID(f.Sandboxes()[0].ID)
	r.Registered(id)
	if _, err := r.Create(ctx); err != nil {
		t.Fatal(err)
	}
	for _, m := range []int32{1, 2} {
		mode.Store(m)
		r.tick(ctx)
		if pd, ok := r.Pod(id); !ok || pd.State != PodHeld || len(f.Sandboxes()) != 1 || f.Creates() != 1 || r.ListAvailable() != (m == 1) {
			t.Fatalf("mode %d: %+v, available %t", m, pd, r.ListAvailable())
		}
	}
}

func TestLateSpareRetiresBeforeReplacement(t *testing.T) {
	ctx := t.Context()
	f := sandboxtest.New(t)
	old := newRemote(t, f.URL, nil)
	old.tick(ctx)
	fleet := NewFleet()
	cfg := old.cfg
	cfg.MaxPods = 1
	if err := fleet.Add(cfg); err != nil {
		t.Fatal(err)
	}
	cfg.Runtime = "other"
	if err := fleet.Add(cfg); err != nil {
		t.Fatal(err)
	}
	fleet.Member("other").tick(ctx)
	r := fleet.Member("multica")
	r.tick(ctx)
	if f.Creates() != 2 || r.roomLocked() || len(f.Sandboxes()) != 1 || f.Sandboxes()[0].Runtime != "other" {
		t.Fatal("late spare was ignored or charged to the wrong pool")
	}
	r.tick(ctx)
	if f.Creates() != 3 || len(f.Sandboxes()) != 2 {
		t.Fatal("missing replacement after confirmed deletion")
	}
}

func TestUncertainCreateRetriesOneKeyWithoutDemand(t *testing.T) {
	f := sandboxtest.New(t)
	var first string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method == "POST" {
			key := req.Header.Get("Idempotency-Key")
			if first == "" {
				first = key
				w.WriteHeader(502)
				return
			}
			if key != first {
				t.Error("retry changed key")
			}
		}
		f.Config.Handler.ServeHTTP(w, req)
	}))
	defer srv.Close()
	r := newRemote(t, srv.URL, nil)
	r.cfg.MaxPods = 1
	r.tick(t.Context())
	r.cfg.WarmPods = 0
	r.cfg.Now = func() time.Time { return time.Now().Add(time.Minute) }
	r.tick(t.Context())
	if r.reservedLocked() != 0 || f.Creates() != 1 || r.roomLocked() {
		t.Fatal("retry did not transfer the reservation")
	}
}

func TestListRetriesMovingPages(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch calls.Add(1) {
		case 1, 3:
			w.Write([]byte(`{"items":[{"id":"new"}],"pagination":{"totalItems":2,"hasNextPage":true}}`))
		case 2:
			w.Write([]byte(`{"items":[],"pagination":{"totalItems":1}}`))
		case 4:
			w.Write([]byte(`{"items":[{"id":"new"}],"pagination":{"totalItems":2}}`))
		default:
			w.Write([]byte(`{"items":[{"id":"old"}],"pagination":{"totalItems":1}}`))
		}
	}))
	defer srv.Close()
	rows, err := newRemote(t, srv.URL, nil).list(t.Context())
	if err != nil || len(rows) != 1 || rows["old"].ID != "old" || calls.Load() != 5 {
		t.Fatal(rows, err)
	}
}

func TestAdoptVerifiesMissingRowBeforeDroppingSpares(t *testing.T) {
	for _, tc := range []struct{ instance, runtime string }{{"other", "multica"}, {"sandbox-manager", "other"}} {
		t.Run(tc.instance, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.Method != "GET" {
					t.Error("mutation before identity check")
				}
				if req.URL.Path == "/v1/sandboxes" {
					w.Write([]byte(`{"items":[{"id":"spare","metadata":{"sandbox-manager/instance":"sandbox-manager","sandbox-manager/nonce":"n"},"extensions":{"runtime":"multica"},"status":{"state":"Running"}}]}`))
					return
				}
				w.Write([]byte(`{"id":"held","metadata":{"sandbox-manager/instance":"` + tc.instance + `","sandbox-manager/nonce":"h"},"extensions":{"runtime":"` + tc.runtime + `"},"status":{"state":"Running"}}`))
			}))
			defer srv.Close()
			fleet := NewFleet()
			if err := fleet.Add(newRemote(t, srv.URL, nil).cfg); err != nil {
				t.Fatal(err)
			}
			if err := fleet.Adopt(t.Context(), []Held{{ID: "held", Runtime: "multica"}}); err == nil {
				t.Fatal("accepted mismatched sandbox")
			}
		})
	}
}
