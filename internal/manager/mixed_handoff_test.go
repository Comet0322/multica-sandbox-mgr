package manager_test

import (
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"sandbox-manager/internal/manager"
	"sandbox-manager/internal/policy"
)

func TestMixedIssueHandoff(t *testing.T) {
	for _, mode := range []string{"legacy", "explicit"} {
		t.Run(mode, func(t *testing.T) {
			w := newServiceWorld(t)
			cfg := func(c *manager.Config) {
				c.Runtimes = []policy.Kind{policy.KindPool, policy.KindClean}
				if mode == "explicit" {
					c.Pools = []manager.RuntimePool{{Runtime: "multica", Warm: 2, Max: 3, Daemons: []manager.Daemon{
						{ID: "pool", Reuse: "pool", Name: "Pool"}, {ID: "clean", Reuse: "clean", Name: "Clean"},
					}}}
				}
				c.HoldTimeout = time.Hour
				c.HoldLinger = time.Minute
			}
			var mu sync.Mutex
			var id, rt string
			set := func(i, r string) { mu.Lock(); defer mu.Unlock(); id, rt = i, r }
			const path = "/api/daemon/runtimes/runtime-a/tasks/t2/skill-bundles/resolve"
			w.upstream.intercept(func(w http.ResponseWriter, r *http.Request) bool {
				mu.Lock()
				defer mu.Unlock()
				switch r.URL.Path {
				case path:
					w.WriteHeader(202)
					return true
				case "/api/daemon/register":
					var b struct {
						Daemon string `json:"daemon_id"`
					}
					json.NewDecoder(r.Body).Decode(&b)
					x := "runtime-a"
					if strings.HasSuffix(b.Daemon, "-clean") {
						x = "runtime-clean"
					}
					writeJSON(w, map[string]any{"runtimes": []map[string]any{{"id": x, "provider": "claude", "name": x}}})
					return true
				case "/api/daemon/tasks/claim":
					var b struct {
						IDs []string `json:"runtime_ids"`
					}
					json.NewDecoder(r.Body).Decode(&b)
					tasks := []map[string]any{}
					if id != "" && len(b.IDs) > 0 && b.IDs[0] == rt {
						tasks = append(tasks, map[string]any{"id": id, "agent_id": "agent-1", "runtime_id": rt, "workspace_id": harnessWorkspaceID, "issue_id": "same"})
						id = ""
					}
					writeJSON(w, map[string]any{"tasks": tasks})
					return true
				}
				if strings.HasSuffix(r.URL.Path, "/tasks/pending") {
					list := []map[string]any{}
					if id != "" && strings.Contains(r.URL.Path, "/"+rt+"/") {
						list = append(list, map[string]any{"id": id, "runtime_id": rt, "issue_id": "same", "status": "queued"})
					}
					writeJSON(w, list)
					return true
				}
				return false
			})
			h := w.manager(2, 3, cfg)
			p, q := h.newPod("one"), h.newPod("two")
			ids := p.startAll()
			q.startAll()

			run := func(i, r string) *simPod {
				set(i, r)
				var got *simPod
				eventually(t, "claim "+i, func() bool {
					h.dispatch()
					for _, pod := range []*simPod{p, q} {
						if a := pod.pollFor(ids...); len(a) > 0 && a[0] == i {
							got = pod
							return true
						}
					}
					return false
				})
				return got
			}
			owner := run("t1", "runtime-clean")
			if owner.report("t1", "start") != 200 || owner.report("t1", "complete") != 200 {
				t.Fatal("report")
			}
			if run("t2", "runtime-a") != owner {
				t.Fatal("did not reuse owner")
			}
			h.stop()
			rec, err := w.store.Load(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			var kind policy.Kind
			for _, pd := range rec.Pods {
				if pd.ID == owner.id {
					kind = pd.Kind
				}
			}
			if task := w.store.task("t2"); kind != policy.KindClean || task.Kind != policy.KindPool || task.HandedGeneration != 1 {
				t.Fatalf("owner=%s task=%s generation=%d", kind, task.Kind, task.HandedGeneration)
			}
			owner.h = w.manager(1, 3, cfg)
			if owner.heartbeat() != 404 {
				t.Fatal("not cold")
			}
			if code, _ := owner.call("POST", strings.Replace(path, "runtime-a", "runtime-clean", 1), nil); code != 404 {
				t.Fatalf("accepted owner runtime for pool task: %d", code)
			}
			cold, _ := owner.call("POST", path, nil)
			if len(owner.pollFor(ids...)) != 0 || owner.heartbeat() != 404 {
				t.Fatal("early registration")
			}
			owner.startAll()
			warm, _ := owner.call("POST", path, nil)

			if cold != 202 || warm != 202 {
				t.Errorf("skill resolution cold=%d warm=%d", cold, warm)
			}
		})
	}
}
