package sandbox

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestCreateRetryKeepsIdentityAndLimitsRecovery(t *testing.T) {
	var mu sync.Mutex
	var payloads, keys []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "GET" {
			if r.URL.Path != "/v1/sandboxes" {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			fmt.Fprint(w, `{"items":[]}`)
			return
		}
		raw, _ := io.ReadAll(r.Body)
		mu.Lock()
		payloads = append(payloads, string(raw))
		keys = append(keys, r.Header.Get("Idempotency-Key"))
		n := len(keys)
		mu.Unlock()
		switch n {
		case 1:
			<-r.Context().Done()
		case 2:
			w.Header().Set("Retry-After", "12")
			w.WriteHeader(429)
		case 3:
			w.WriteHeader(503)
		default:
			fmt.Fprintf(w, `{"id":"pod%d"}`, n)
		}
	}))
	defer server.Close()
	now := time.Now()
	r := newRemote(t, server.URL, nil)
	r.cfg.Now = func() time.Time { return now }
	r.cfg.HTTP.Timeout = 150 * time.Millisecond
	r.Want(3)
	tick := func(after time.Duration, want int) {
		t.Helper()
		now = now.Add(after)
		r.tick(context.Background())
		mu.Lock()
		defer mu.Unlock()
		if len(keys) != want || r.creating != 0 {
			t.Fatalf("posts=%d reservations=%d want %d/0", len(keys), r.creating, want)
		}
	}
	tick(0, 1)
	tick(time.Second, 1)
	tick(time.Second, 2)
	tick(11*time.Second, 2)
	tick(time.Second, 3)
	tick(7*time.Second, 3)
	tick(time.Second, 4)
	tick(time.Second, 6)
	if keys[0] == "" || keys[4] == keys[3] || keys[4] == keys[5] {
		t.Fatal("missing or reused identity")
	}
	for i := 1; i < 4; i++ {
		if keys[i] != keys[0] || payloads[i] != payloads[0] {
			t.Fatal("changed uncertain operation")
		}
	}
	inv := r.Inventory()
	if inv.Problem != "" || inv.FailureCounts[FailAPI] != 3 {
		t.Fatalf("failure evidence %+v", inv)
	}
}

func TestListHonorsHTTPDateAndMalformedSuccess(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	deadline := now.Add(time.Minute)
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls == 1 {
			w.Header().Set("Retry-After", deadline.Format(http.TimeFormat))
			w.WriteHeader(503)
			return
		}
		fmt.Fprint(w, "{}")
	}))
	defer server.Close()
	r := newRemote(t, server.URL, nil)
	r.cfg.Now = func() time.Time { return now }
	r.tick(t.Context())
	now = now.Add(59 * time.Second)
	r.tick(t.Context())
	counts, states := r.Operations()
	if counts["list"] != 1 || !states["list"].Until.Equal(deadline) {
		t.Fatal("list cooldown ignored")
	}
	now = deadline
	r.tick(t.Context())
	counts, _ = r.Operations()
	if counts["list"] != 2 || counts["create"] != 0 {
		t.Fatal("bad listing treated as empty inventory")
	}
}
