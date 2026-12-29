package sandbox

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestLivePodsScopesPhysicalIdentityToThisManager(t *testing.T) {
	now := time.Now().UTC()
	const own = `{"sandboxId":"ours","generation":2,"uid":"physical"}`
	for _, tc := range []struct {
		name, pods   string
		age          time.Duration
		status, want int
	}{
		{"lingering and foreign", `[` + own + `,{"sandboxId":"other","generation":1,"uid":"private"}]`, 0, 200, 1},
		{"paused", `[]`, 0, 200, 0},
		{"old service", `[]`, 0, 501, -1},
		{"unauthorized", `[]`, 0, 403, -1},
		{"stale", `[]`, time.Minute, 200, -1},
		{"missing list", `null`, 0, 200, -1},
		{"missing UID", `[{"sandboxId":"ours","generation":2}]`, 0, 200, -1},
		{"duplicate UID", `[` + own + `,{"sandboxId":"other","generation":1,"uid":"physical"}]`, 0, 200, -1},
		{"duplicate sandbox", `[` + own + `,{"sandboxId":"ours","generation":2,"uid":"second"}]`, 0, 200, -1},
		{"wrong generation", `[{"sandboxId":"ours","generation":1,"uid":"old"}]`, 0, 200, -1},
		{"not adopted", `[{"sandboxId":"restoring","generation":1,"uid":"new"}]`, 0, 200, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/v1/live-pods":
					w.WriteHeader(tc.status)
					_ = json.NewEncoder(w).Encode(map[string]any{"observedAt": now.Add(-tc.age), "pods": json.RawMessage(tc.pods)})
				case "/v1/sandboxes":
					if r.URL.Query().Get("metadata") == "" {
						t.Error("unscoped list")
					}
					_, _ = w.Write([]byte(`{"items":[{"id":"ours"},{"id":"restoring"}],"pagination":{"hasNextPage":false}}`))
				default:
					t.Errorf("unexpected request %s", r.URL)
				}
			}))
			defer srv.Close()
			r := newRemote(t, srv.URL, nil)
			r.pods["ours"] = &remotePod{id: "ours", gen: 2, state: PodHeld}
			got := r.LivePods(t.Context())
			if tc.want < 0 {
				if got != nil {
					t.Fatalf("want unavailable, got %+v", got)
				}
				return
			}
			if got == nil || !got.ObservedAt.Equal(now) || len(got.ByUID) != tc.want || tc.want == 1 && got.ByUID["physical"] != "ours" {
				t.Fatalf("live inventory %+v", got)
			}
		})
	}
}

func TestFleetCombinesLivePodUIDsAcrossRuntimes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/live-pods" {
			t.Errorf("unexpected %s", r.URL.Path)
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"observedAt": time.Now(), "pods": json.RawMessage(`[{"sandboxId":"a","generation":1,"uid":"live-a"},{"sandboxId":"b","generation":2,"uid":"live-b"}]`)})
	}))
	defer srv.Close()
	fleet := NewFleet()
	for i, id := range []string{"a", "b"} {
		cfg := newRemote(t, srv.URL, nil).cfg
		cfg.Runtime = id
		if err := fleet.Add(cfg); err != nil {
			t.Fatal(err)
		}
		fleet.Member(id).pods[PodID(id)] = &remotePod{id: PodID(id), gen: i + 1, state: PodHeld}
	}
	fleet.Member("b").pods["snapshot"] = &remotePod{id: "snapshot", gen: 1, state: PodPaused}
	got := fleet.LivePods(t.Context())
	if got == nil || len(got.ByUID) != 2 || got.ByUID["live-a"] != "a" || got.ByUID["live-b"] != "b" {
		t.Fatalf("combined view: %+v", got)
	}
}
