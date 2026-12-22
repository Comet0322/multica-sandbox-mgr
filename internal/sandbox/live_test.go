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
