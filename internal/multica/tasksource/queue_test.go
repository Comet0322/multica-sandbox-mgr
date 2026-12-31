package tasksource_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"sandbox-manager/internal/multica"
	"sandbox-manager/internal/multica/tasksource"
	"sandbox-manager/internal/policy"
)

type poolQueuePods struct{ fakePods }

func (p *poolQueuePods) Runtime(string) string { return "pool" }

func TestQueueReadUsesOwnedRuntimeForExactRoute(t *testing.T) {
	ctx := context.Background()
	var state atomic.Int32
	var claims atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/me":
			writeJSON(w, map[string]string{"id": "owner"})
		case "/api/daemon/workspaces", "/api/workspaces":
			writeJSON(w, []map[string]string{{"id": wsA, "name": "A"}, {"id": wsB, "name": "B"}})
		case "/api/runtimes":
			if r.URL.Query().Get("owner") != "me" {
				t.Error("runtime directory was not owner-scoped")
			}
			if r.Header.Get("X-Workspace-ID") != wsA {
				http.Error(w, "denied", http.StatusForbidden)
				return
			}
			if state.Load() == 1 {
				writeJSON(w, []any{})
				return
			}
			row := func(id, owner, workspace, daemon, provider string, profile any) map[string]any {
				return map[string]any{"id": id, "owner_id": owner, "workspace_id": workspace, "daemon_id": daemon, "provider": provider, "runtime_mode": "local", "profile_id": profile}
			}
			writeJSON(w, []any{
				row("pool", "owner", wsA, "manager", "claude", nil),
				row("clean", "owner", wsA, "manager-clean", "claude", nil),
				row("profile", "owner", wsA, "manager", "claude", "profile"),
				row("wrong-provider", "owner", wsA, "manager", "codex", nil),
				row("wrong-owner", "other", wsA, "manager", "claude", nil),
				row("wrong-workspace", "owner", wsB, "manager", "claude", nil),
			})
		case "/api/daemon/register":
			writeJSON(w, map[string]any{"runtimes": []map[string]string{{"id": "new", "provider": "claude"}}})
		case "/api/daemon/runtimes/pool/tasks/pending":
			if state.Load() == 2 {
				close(started)
				<-release
			}
			writeJSON(w, []map[string]string{{"id": "d", "status": "queued"}, {"id": "inflight", "status": "dispatched"}})
		case "/api/daemon/runtimes/clean/tasks/pending":
			writeJSON(w, []any{})
		case "/api/daemon/runtimes/new/tasks/pending":
			writeJSON(w, []map[string]string{{"id": "new", "status": "queued"}})
		case "/api/daemon/tasks/claim":
			claims.Add(1)
			writeJSON(w, map[string]any{"tasks": []any{}})
		default:
			t.Errorf("unexpected upstream request %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	s := tasksource.New(tasksource.Config{
		Client:    multica.NewClient(srv.URL, "test", "manager", nil),
		Providers: []string{"claude"},
		Runtimes:  []tasksource.RuntimeSet{{Kind: policy.KindPool, Runtime: "pool"}, {Kind: policy.KindClean, Runtime: "clean"}},
	})
	s.Connect(&fakeCore{}, &poolQueuePods{})
	if _, err := s.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	if tasks, err := s.Pending(ctx, wsA, policy.KindPool); err != nil || len(tasks) != 2 || tasks[1].Status != "dispatched" {
		t.Fatalf("pre-registration list: %v %v", tasks, err)
	}
	if tasks, err := s.Pending(ctx, wsA, policy.KindClean); err != nil || len(tasks) != 0 {
		t.Fatalf("clean list: %v %v", tasks, err)
	}
	if _, err := s.Pending(ctx, wsB, policy.KindPool); err == nil {
		t.Fatal("403 acted as a known queue")
	}
	if task, err := s.Claim(ctx, wsA, policy.KindPool, "pod"); task != nil || err != nil || len(s.Claimable()) != 0 || claims.Load() != 0 {
		t.Fatalf("observation changed claimable registration: %v %v, calls=%d", task, err, claims.Load())
	}
	state.Store(1)
	if _, err := s.Pending(ctx, wsA, policy.KindPool); err == nil {
		t.Fatal("missing mapping acted as a known queue")
	}
	state.Store(2)
	result := make(chan error, 1)
	go func() { _, err := s.Pending(ctx, wsA, policy.KindPool); result <- err }()
	<-started
	raw := json.RawMessage(`{"workspace_id":"` + wsA + `","runtimes":[{"type":"claude","name":"claude"}]}`)
	_, _, regErr := s.Register(ctx, "pod", multica.Registration{Raw: raw, WorkspaceID: wsA, Offered: map[string]bool{"claude": true}})
	close(release)
	if regErr != nil {
		t.Fatal(regErr)
	}
	if err := <-result; err == nil {
		t.Fatal("old ID reply survived a registration change")
	}
	if tasks, err := s.Pending(ctx, wsA, policy.KindPool); err != nil || len(tasks) != 1 || tasks[0].ID != "new" {
		t.Fatalf("new registered queue: %v %v", tasks, err)
	}
}
