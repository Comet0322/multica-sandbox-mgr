package tasksource

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"sandbox-manager/internal/multica"
)

func TestReconcileSkills(t *testing.T) {
	now := time.Now()
	dir := t.TempDir()
	digest := "sha256:" + strings.Repeat("a", 64)
	install := func(gen int) {
		t.Helper()
		raw := fmt.Sprintf(`{"image_digest":%q,"config_digest":%q,"providers":{"claude":{"supported":true,"skills":[],"mcp_supported":true,"mcp_servers":[{"name":"shared","transport":"http","source":"User config","enabled":false}]}}}`, digest, digest)
		pin := fmt.Sprintf(`{"image_digest":%q,"config_digest":%q,"inventory_digest":"sha256:%x","generation":%d}`, digest, digest, sha256.Sum256([]byte(raw)), gen)
		for name, v := range map[string]string{"release.json": pin, "inventory.json": raw} {
			if err := os.WriteFile(filepath.Join(dir, name), []byte(v), 0600); err != nil {
				t.Fatal(err)
			}
		}
	}
	var attempts, other atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer owner" {
			t.Error("wrong credentials")
		}
		if r.URL.Path == "/api/daemon/register" {
			var req struct {
				WS string `json:"workspace_id"`
			}
			json.NewDecoder(r.Body).Decode(&req)
			fmt.Fprintf(w, `{"runtimes":[{"id":%q,"provider":"claude"}]}`, req.WS)
			return
		}
		var body struct {
			Generation int
			MCP        bool                    `json:"mcp_supported"`
			Servers    []struct{ Name string } `json:"mcp_servers"`
			Skills     []any
			Supported  bool
			Image      string `json:"image_digest"`
		}
		if r.Method != "PUT" || json.NewDecoder(r.Body).Decode(&body) != nil || body.Skills == nil || !body.Supported || body.Image != digest || !body.MCP || len(body.Servers) != 1 || body.Servers[0].Name != "shared" {
			t.Error("bad snapshot")
		}
		switch r.URL.Path {
		case "/api/daemon/runtimes/a/local-skills/snapshot":
			switch attempts.Add(1) {
			case 1:
				w.WriteHeader(404) // old backend
			case 2:
				w.WriteHeader(503)
			default:
				if body.Generation != 2 {
					t.Error("stale retry")
				}
			}
		case "/api/daemon/runtimes/b/local-skills/snapshot":
			other.Add(1)
		default:
			t.Error("unexpected path", r.URL.Path)
		}
	}))
	defer srv.Close()
	s := New(Config{Client: multica.NewClient(srv.URL, "owner", "daemon", nil), SkillDir: dir, Providers: []string{"claude"}, Now: func() time.Time { return now }})
	add := func(id string) {
		rt := s.up.Runtimes(multica.RuntimesConfig{WorkspaceID: id})
		_, err := rt.Register(t.Context(), json.RawMessage(`{"runtimes":[{"type":"claude"}]}`), nil)
		if err != nil {
			t.Fatal(err)
		}
		s.ws.order = append(s.ws.order, &workspace{sets: []kindSet{{rt: rt}}})
	}
	var p skillSync
	check := func(elapsed time.Duration, a, b int32) {
		t.Helper()
		now = now.Add(elapsed)
		p.reconcile(t.Context(), s)
		if attempts.Load() != a || other.Load() != b {
			t.Fatalf("attempts %d,%d want %d,%d", attempts.Load(), other.Load(), a, b)
		}
	}
	install(1)
	add("a")
	check(0, 1, 0)
	add("b")
	check(time.Second, 1, 1)
	check(4*time.Second, 2, 1)
	check(5*time.Second, 2, 1)
	install(2)
	check(0, 3, 2)
	check(5*time.Second, 3, 2)
	install(1)
	check(5*time.Minute, 3, 2)
	if p.release.Generation != 2 {
		t.Fatal("replaced last good release")
	}
	install(2)
	check(time.Second, 3, 2)
	check(4*time.Second, 4, 3)
	s.ws.order = s.ws.order[:1]
	check(5*time.Minute, 5, 3)
}
