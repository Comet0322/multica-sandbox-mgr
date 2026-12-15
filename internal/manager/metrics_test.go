package manager_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"sandbox-manager/internal/manager"
)

func TestRegistrationAndPrivateMetrics(t *testing.T) {
	h := newHarness(t, 1)
	pod := h.newPod("fixture")
	if status, _ := pod.call("GET", "/api/workspaces", nil); status != 200 {
		t.Fatal(status)
	}
	if status, _ := pod.call("POST", "/api/daemon/register", map[string]any{"workspace_id": "unserved-fixture"}); status < 400 {
		t.Fatal("registration accepted")
	}
	if v := h.dispatchView(); v.Pool.Starting != 1 || v.Pool.Dispatchable != 0 || v.Pool.Blocked != "" {
		t.Fatal("idle unregistered pod counted as ready or blocked")
	}
	pod.start()
	if v := h.dispatchView(); v.Pool.Dispatchable != 1 {
		t.Fatal("registration did not restore capacity")
	}
	resp, err := http.Get(h.admin.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	text := string(raw)
	if strings.Contains(text, pod.id) || strings.Contains(text, pod.ticket) || strings.Contains(text, "unserved-fixture") || !strings.Contains(text, "sandbox_manager_registration_failures_total 1\n") {
		t.Fatal("identifier leaked or failure count missing")
	}
	if status, _ := pod.call("GET", "/metrics", nil); status == 200 {
		t.Fatal("metrics exposed to pod")
	}
	r := manager.NewReplica(manager.Leadership{}, nil)
	w := httptest.NewRecorder()
	r.Gate(manager.ListenerAdmin, h.pool.AdminHandler()).ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if w.Body.String() != "sandbox_manager_leader 0\n" {
		t.Fatal("follower duplicated leader metrics")
	}
}
