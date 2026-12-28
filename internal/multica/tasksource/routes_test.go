package tasksource_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"sandbox-manager/internal/multica"
	"sandbox-manager/internal/multica/tasksource"
)

type routedPods struct{ fakePods }

func (*routedPods) Runtime(id string) string { return id }

func TestRegistrationAndLearnedModelsStayOnTheirRuntime(t *testing.T) {
	up := &kindsMultica{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/daemon/heartbeat":
			writeJSON(w, map[string]any{"status": "ok", "pending_model_list": map[string]string{"id": "ask"}})
		case strings.HasSuffix(r.URL.Path, "/result"):
			writeJSON(w, map[string]any{})
		default:
			up.handle(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	a, b := poolSet, cleanSet
	a.Runtime, b.Runtime = "a", "b"
	s := tasksource.New(tasksource.Config{Client: multica.NewClient(srv.URL, "mul_pat", "mgr", nil), Runtimes: []tasksource.RuntimeSet{a, b}})
	pods := &routedPods{}
	s.Connect(&fakeCore{}, pods)
	ctx := context.Background()
	if _, err := s.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	for pod, want := range map[string]string{"a": "rt-mgr", "b": "rt-mgr-clean"} {
		reg := multica.Registration{WorkspaceID: wsA, Offered: map[string]bool{"claude": true}, Raw: json.RawMessage(`{"runtimes":[{"type":"claude"}]}`)}
		resp, _, err := s.Register(ctx, pod, reg)
		var refs []multica.RuntimeRef
		if err != nil || json.Unmarshal(resp["runtimes"], &refs) != nil || len(refs) != 1 || refs[0].ID != want {
			t.Fatalf("pod %s: %s %v", pod, resp["runtimes"], err)
		}
	}
	// The fake claim lacks a runtime ID. The daemon must never get it.
	if task, err := s.Claim(ctx, wsA, a.Kind, "a"); err == nil || task != nil {
		t.Fatal("accepted an unscoped claim")
	}
	s.ModelsReported("rt-mgr", multica.StaticModelReport([]string{"only-a"}))
	s.HeartbeatOnce(ctx)
	if !slices.Equal(pods.models, []string{"rt-mgr-clean ask"}) {
		t.Fatalf("unexpected model requests: %v", pods.models)
	}
}
