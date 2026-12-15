package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

func TestHTTP(t *testing.T) {
	raw, err := os.ReadFile("fixture.json")
	if err != nil {
		t.Fatal(err)
	}
	check := fixture(strings.ReplaceAll(string(raw), "bob", "independent"))
	if check == nil {
		t.Fatal("invalid fixture")
	}
	srv := httptest.NewServer(handler(check))
	defer srv.Close()
	const docs = `{"server_id":"docs"}`
	const alpha = "Bearer demo-alpha"
	for _, tc := range []struct {
		name, auth, body string
		status           int
		want             string
	}{
		{"allowed", alpha, docs, 200, `{"task_id":"task-1","subject":"alice","allowed":true}`},
		{"different subject", "Bearer demo-beta", `{"server_id":"issues"}`, 200, `{"task_id":"task-2","subject":"independent","allowed":true}`},
		{"denied", "Bearer demo-beta", docs, 403, ""},
		{"unknown server", alpha, `{"server_id":"other"}`, 403, ""},
		{"invalid", "Bearer demo-invalid", docs, 401, ""},
		{"missing", "", docs, 401, ""},
		{"wrong scheme", "Basic demo-alpha", docs, 401, ""},
		{"duplicate key", alpha, `{"server_id":"other","server_id":"docs"}`, 400, ""},
		{"extra key", alpha, `{"server_id":"docs","subject":"alice"}`, 400, ""},
		{"trailing", alpha, docs + docs, 400, ""},
		{"oversize", alpha, docs + strings.Repeat(" ", 4096), 400, ""},
		{"empty", alpha, `{"server_id":""}`, 400, ""},
		{"broken", alpha, `{"server_id":"docs"`, 400, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req, err := http.NewRequest("POST", srv.URL+"/v1/authorize", strings.NewReader(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			if tc.auth != "" {
				req.Header.Set("Authorization", tc.auth)
			}
			req.Header.Set("Content-Type", "application/json")
			res, err := srv.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer res.Body.Close()
			body, err := io.ReadAll(res.Body)
			if err != nil || res.StatusCode != tc.status || strings.TrimSpace(string(body)) != tc.want {
				t.Errorf("unexpected response (status %d)", res.StatusCode)
			}
		})
	}
}

func TestFailClosed(t *testing.T) {
	raw, err := os.ReadFile("fixture.json")
	if err != nil {
		t.Fatal(err)
	}
	if fixture(strings.ReplaceAll(string(raw), "demo-beta", "demo-alpha")) != nil {
		t.Fatal("accepted duplicate token")
	}
	for _, tc := range []struct {
		check  authorize
		status int
	}{
		{fixture(strings.ReplaceAll(string(raw), "2099", "2000")), 401},
		{func(context.Context, string, string) (decision, error) {
			return decision{"task", "user", true}, errors.New("unavailable")
		}, 503},
		{func(context.Context, string, string) (decision, error) { return decision{Allowed: true}, nil }, 503},
	} {
		req := httptest.NewRequest("POST", "/v1/authorize", strings.NewReader(`{"server_id":"docs"}`))
		req.Header.Set("Authorization", "Bearer demo-alpha")
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler(tc.check).ServeHTTP(rec, req)
		if rec.Code != tc.status || rec.Body.Len() != 0 {
			t.Errorf("unexpected response (status %d)", rec.Code)
		}
	}
}
