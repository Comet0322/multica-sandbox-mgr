package manager_test

import (
	"net/http"
	"testing"
)

func TestPodCannotPublishSkillSnapshot(t *testing.T) {
	h := newHarness(t, 1)
	pod := h.newPod("pool-0")
	pod.start()
	path := "/api/daemon/runtimes/runtime-a/local-skills/snapshot"
	h.upstream.intercept(func(w http.ResponseWriter, r *http.Request) bool {
		if r.URL.Path == path {
			t.Error("forwarded a pod snapshot")
		}
		return false
	})
	if status, _ := pod.call(http.MethodPut, path, map[string]any{"skills": []any{}}); status != http.StatusForbidden {
		t.Fatalf("pod PUT got %d", status)
	}
}
