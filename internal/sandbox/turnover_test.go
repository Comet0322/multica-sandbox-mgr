package sandbox

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"sandbox-manager/internal/sandbox/sandboxtest"
)

type testJournal struct {
	pending map[string]string
	refuse  bool
}

func (j *testJournal) PendingCreates(context.Context, string) (map[string]string, error) {
	return j.pending, nil
}

func (j *testJournal) SetCreate(_ context.Context, _ string, runtime, intent string, resolved bool) error {
	if j.refuse {
		return errors.New("deposed")
	}
	if prev := j.pending[runtime]; prev != "" && prev != intent {
		return errors.New("changed request")
	}
	if resolved {
		delete(j.pending, runtime)
	} else {
		j.pending[runtime] = intent
	}
	return nil
}

// The old POST is queued upstream, invisible to both takeover and the
// first poll. Commit it just as the new term's replay reaches the service.
func TestTurnoverPending(t *testing.T) {
	for _, mode := range []string{"legacy", "fleet", "legacy-to-fleet"} {
		t.Run(mode, func(t *testing.T) {
			f := sandboxtest.New(t)
			var posts atomic.Int32
			var queued *http.Request
			var first []byte
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.Method == "POST" && req.URL.Path == "/v1/sandboxes" {
					body, _ := io.ReadAll(req.Body)
					req.Body = io.NopCloser(bytes.NewReader(body))
					if bytes.Contains(body, []byte(`"runtime":"multica"`)) {
						switch posts.Add(1) {
						case 1:
							first = body
							queued = httptest.NewRequest("POST", req.URL.Path, bytes.NewReader(body))
							queued.Header = req.Header.Clone()
							w.WriteHeader(502)
							return
						case 2:
							if !bytes.Equal(body, first) || req.Header.Get("Idempotency-Key") != queued.Header.Get("Idempotency-Key") {
								t.Error("request or key changed across terms")
							}
							f.Config.Handler.ServeHTTP(httptest.NewRecorder(), queued)
						}
					}
				}
				f.Config.Handler.ServeHTTP(w, req)
			}))
			defer srv.Close()
			ctx := t.Context()
			journal := &testJournal{pending: map[string]string{}}
			newTerm := func(old bool) *RemoteService {
				cfg := newRemote(t, srv.URL, nil).cfg
				cfg.Journal = journal
				cfg.MaxPods = 1
				if !old {
					cfg.TaskSlots = 3
				}
				if mode == "legacy" || old && mode == "legacy-to-fleet" {
					r, err := NewRemote(cfg)
					if err != nil {
						t.Fatal(err)
					}
					if err = r.Adopt(ctx, nil); err != nil {
						t.Fatal(err)
					}
					return r
				}
				fleet := NewFleet()
				if err := fleet.Add(cfg); err != nil {
					t.Fatal(err)
				}
				cfg.Runtime = "other"
				if err := fleet.Add(cfg); err != nil {
					t.Fatal(err)
				}
				if err := fleet.Adopt(ctx, nil); err != nil {
					t.Fatal(err)
				}
				if !old {
					fleet.Member("other").tick(ctx)
				}
				return fleet.Member("multica")
			}
			old := newTerm(true)
			old.tick(ctx)
			if old.reservedLocked() != 1 || journal.pending["multica"] == "" {
				t.Fatal("missing old reservation")
			}
			next := newTerm(false)
			if next.roomLocked() || next.reservedLocked() != 1 {
				t.Fatal("slot available before replay")
			}
			if mode == "legacy-to-fleet" {
				next.cfg.WarmPods = 0
			}
			next.tick(ctx)
			expected := 1
			if mode != "legacy" {
				expected++
			}
			if f.Creates() != expected {
				t.Fatalf("overlap before reconciliation: %d creates", f.Creates())
			}
			next.tick(ctx)
			counts := map[string]int{}
			for _, sb := range f.Sandboxes() {
				counts[sb.Runtime]++
			}
			if counts["multica"] != 1 || posts.Load() != 2 || len(journal.pending) != 0 || next.reservedLocked() != 0 || next.roomLocked() {
				t.Fatal(counts, posts.Load(), journal.pending)
			}
			if mode != "legacy" && counts["other"] != 1 {
				t.Fatal("blocked independent runtime")
			}
		})
	}
}

func TestFencedBeforeCreate(t *testing.T) {
	f := sandboxtest.New(t)
	r := newRemote(t, f.URL, nil)
	r.cfg.Journal = &testJournal{refuse: true}
	r.tick(t.Context())
	if f.Creates() != 0 {
		t.Fatal("sent POST despite failed reservation")
	}
}

func TestVisibleCreateOnTakeover(t *testing.T) {
	f := sandboxtest.New(t)
	ctx := t.Context()
	old := newRemote(t, f.URL, nil)
	old.tick(ctx)
	sb := f.Sandboxes()[0]
	j := &testJournal{pending: map[string]string{"multica": sb.Metadata[remoteNonceKey] + ":1"}}
	next := newRemote(t, f.URL, nil)
	next.cfg.Journal = j
	next.cfg.MaxPods = 1
	if err := next.Adopt(ctx, nil); err != nil {
		t.Fatal(err)
	}
	next.tick(ctx)
	if len(j.pending) != 0 || len(f.Sandboxes()) != 1 || f.Creates() != 1 || next.roomLocked() {
		t.Fatal("dropped or replaced visible pending create")
	}
	j.pending["removed"] = "pending:1"
	if err := next.Adopt(ctx, nil); err == nil {
		t.Fatal("forgot removed runtime")
	}
}

// A replay occupies the same slot even when a recorded paused sandbox
// wants to resume on takeover and the new leader needs no spares.
func TestPendingCreatePrecedesResume(t *testing.T) {
	for _, paused := range []bool{true, false} {
		ctx := t.Context()
		f := sandboxtest.New(t)
		old := newRemote(t, f.URL, nil)
		old.tick(ctx)
		id := PodID(f.Sandboxes()[0].ID)
		old.Registered(id)
		if _, err := old.Create(ctx); err != nil {
			t.Fatal(err)
		}
		if err := old.Pause(ctx, id); err != nil {
			t.Fatal(err)
		}

		j := &testJournal{pending: map[string]string{"multica": "previous:1"}}
		var deleting atomic.Bool
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.Method == http.MethodDelete {
				deleting.Store(true)
				w.WriteHeader(http.StatusNoContent)
				return
			}
			f.Config.Handler.ServeHTTP(w, req)
		}))
		defer srv.Close()
		r := newRemote(t, srv.URL, nil)
		r.cfg.MaxPods, r.cfg.WarmPods, r.cfg.Journal = 1, 1, j
		if err := r.Adopt(ctx, []Held{{ID: id, Paused: paused}}); err != nil {
			t.Fatal(err)
		}
		if paused && r.Resume(ctx, id) != ErrNoRoom {
			t.Fatal("resume took outstanding slot")
		}
		r.tick(ctx)
		if len(j.pending) != 0 || runningSandboxes(f) != 1 || f.Sandboxes()[0].State != "Paused" {
			t.Fatal("reservation lost or replay starved")
		}
		spare := PodID(f.Sandboxes()[1].ID)
		r.Registered(spare)
		if paused {
			if got, err := r.Create(ctx); err != nil || got != spare {
				t.Fatal("snapshot without a placement blocked the spare", got, err)
			}
			continue
		}
		if _, err := r.Create(ctx); !errors.Is(err, ErrNoCapacity) {
			t.Fatal("new claim took the restored placement's slot", err)
		}
		r.tick(ctx)
		r.tick(ctx)
		if !deleting.Load() || f.Sandboxes()[0].State != "Paused" || runningSandboxes(f) != 1 {
			t.Fatal("did not wait for confirmed deletion", f.Sandboxes())
		}
		f.SetState(string(spare), "Terminated", "")
		r.tick(ctx)
		r.tick(ctx)
		if got, ok := r.Pod(id); !ok || got.State != PodHeld || runningSandboxes(f) != 1 || f.Creates() != 2 {
			t.Fatal("restored placement starved", got, f.Sandboxes())
		}
	}
}

func TestRestoredResumeCountsAnotherPlacementStillPausing(t *testing.T) {
	ctx := t.Context()
	f := sandboxtest.New(t)
	old := newRemote(t, f.URL, nil)
	old.cfg.WarmPods, old.cfg.MaxPods = 2, 2
	old.tick(ctx)
	first, second := f.Sandboxes()[0].ID, f.Sandboxes()[1].ID
	f.SetState(first, "Paused", "")
	f.SetState(second, "Pausing", "")
	r := newRemote(t, f.URL, nil)
	r.cfg.MaxPods = 1
	if err := r.Adopt(ctx, []Held{{ID: PodID(first)}, {ID: PodID(second)}}); err != nil {
		t.Fatal(err)
	}
	r.tick(ctx)
	if f.Sandboxes()[0].State != "Paused" {
		t.Fatal("admitted before the other placement finished pausing")
	}
	f.SetState(second, "Paused", "")
	r.tick(ctx)
	if f.Sandboxes()[0].State != "Running" || runningSandboxes(f) != 1 {
		t.Fatal("expected one resume in placement order", f.Sandboxes())
	}
}
