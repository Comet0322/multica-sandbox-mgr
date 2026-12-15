package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"mime"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strings"
	"time"
)

type decision struct {
	TaskID  string `json:"task_id"`
	Subject string `json:"subject"`
	Allowed bool   `json:"allowed"`
}

// A zero decision means invalid or expired. A known task without a grant
// returns its identity and Allowed=false. Backend failures return an error.
type authorize func(context.Context, string, string) (decision, error)

type task struct {
	Token   string    `json:"token"`
	TaskID  string    `json:"task_id"`
	Subject string    `json:"subject"`
	Expires time.Time `json:"expires_at"`
	Servers []string  `json:"servers"`
}

var bearer = regexp.MustCompile(`^[a-zA-Z0-9._~+/-]+=*$`)
var id = regexp.MustCompile(`^[[:graph:]]+$`)

func fixture(raw string) authorize {
	var tasks []task
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	if dec.Decode(&tasks) != nil || dec.Decode(new(any)) != io.EOF || len(tasks) == 0 {
		return nil
	}
	byToken := make(map[string]task)
	for _, t := range tasks {
		if !bearer.MatchString(t.Token) || byToken[t.Token].Token != "" ||
			!id.MatchString(t.TaskID) || !id.MatchString(t.Subject) || t.Expires.IsZero() {
			return nil
		}
		for _, server := range t.Servers {
			if !id.MatchString(server) {
				return nil
			}
		}
		byToken[t.Token] = t
	}
	for _, t := range tasks {
		if byToken[t.TaskID].Token != "" || byToken[t.Subject].Token != "" {
			return nil
		}
	}
	return func(_ context.Context, token, server string) (decision, error) {
		t, ok := byToken[token]
		if !ok || !time.Now().Before(t.Expires) {
			return decision{}, nil
		}
		return decision{t.TaskID, t.Subject, slices.Contains(t.Servers, server)}, nil
	}
}

// Require exactly one server_id, including when a key is repeated.
func serverID(body io.Reader) string {
	dec := json.NewDecoder(body)
	open, err := dec.Token()
	if err != nil || open != json.Delim('{') {
		return ""
	}
	key, err := dec.Token()
	var server string
	if err != nil || key != "server_id" || dec.Decode(&server) != nil || !id.MatchString(server) || dec.More() {
		return ""
	}
	if end, err := dec.Token(); err != nil || end != json.Delim('}') || dec.Decode(new(any)) != io.EOF {
		return ""
	}
	return server
}

func handler(check authorize) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		if r.RequestURI != "/v1/authorize" {
			w.WriteHeader(404)
			return
		}
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST")
			w.WriteHeader(405)
			return
		}
		scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
		if len(r.Header.Values("Authorization")) != 1 || !strings.EqualFold(scheme, "Bearer") || !bearer.MatchString(token) {
			w.Header().Set("WWW-Authenticate", "Bearer")
			w.WriteHeader(401)
			return
		}
		media, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		utf8 := len(params) == 0 || (len(params) == 1 && strings.EqualFold(params["charset"], "utf-8"))
		if err != nil || media != "application/json" || !utf8 ||
			len(r.Header.Values("Content-Type")) != 1 || len(r.Header.Values("Content-Encoding")) > 0 {
			w.WriteHeader(415)
			return
		}
		server := serverID(http.MaxBytesReader(w, r.Body, 4096))
		if server == "" {
			w.WriteHeader(400)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		d, err := check(ctx, token, server)
		switch {
		case err != nil || ctx.Err() != nil:
			w.WriteHeader(503)
		case d == (decision{}):
			w.Header().Set("WWW-Authenticate", "Bearer")
			w.WriteHeader(401)
		case !id.MatchString(d.TaskID) || !id.MatchString(d.Subject) || d.TaskID == token || d.Subject == token:
			w.WriteHeader(503)
		case !d.Allowed:
			w.WriteHeader(403)
		default:
			w.Header().Set("Content-Type", "application/json")
			json.NewEncoder(w).Encode(d)
		}
	})
}

func main() {
	check := fixture(os.Getenv("VIEW_TASKS"))
	if check == nil {
		log.Fatal("missing or invalid VIEW_TASKS")
	}
	addr := os.Getenv("VIEW_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8080"
	}
	srv := http.Server{
		Addr:         addr,
		Handler:      handler(check),
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  30 * time.Second,
		ErrorLog:     log.New(io.Discard, "", 0),
	}
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal("view API failed to serve")
	}
}
