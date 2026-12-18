// Command fault-proxy injects failures only in the disposable kind test.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

func main() {
	if len(os.Args) == 4 && os.Args[1] == "skills" {
		// The isolated kind backend is forwarded to loopback. Only snapshot
		// writes fail, so the UI can still read the last successful generation.
		if os.Args[3] != "http://127.0.0.1:18081" && os.Args[3] != "http://127.0.0.1:18080" {
			log.Fatal("expected kind backend")
		}
		u, _ := url.Parse(os.Args[3])
		proxy := httputil.NewSingleHostReverseProxy(u)
		server := http.Server{Addr: "127.0.0.1:18093", ReadHeaderTimeout: 5 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == "PUT" && strings.HasSuffix(r.URL.Path, "/local-skills/snapshot") {
				if _, err := os.Stat(os.Args[2]); err == nil {
					log.Print("snapshot unavailable")
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
			}
			proxy.ServeHTTP(w, r)
		})}
		log.Fatal(server.ListenAndServe())
	}

	go serve("127.0.0.1:18092", "http://127.0.0.1:18090", false)
	serve(os.Args[2]+":8796", "http://127.0.0.1:18796", true)
}

func serve(addr, target string, pods bool) {
	var mu sync.Mutex
	var initial [32]byte
	u, _ := url.Parse(target)
	proxy := httputil.NewSingleHostReverseProxy(u)
	server := http.Server{Addr: addr, ReadHeaderTimeout: 5 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := os.ReadFile(os.Args[1])
		mode := strings.TrimSpace(string(raw))
		if !pods && r.URL.Path == "/v1/sandboxes" && r.Method == "POST" {
			body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
			r.Body = io.NopCloser(bytes.NewReader(body))
			key := r.Header.Get("Idempotency-Key")
			digest := sha256.Sum256(append([]byte(key), body...))
			mu.Lock()
			if mode == "timeout" {
				initial = digest
			}
			match := initial == digest && key != ""
			mu.Unlock()
			if mode == "timeout" {
				log.Print("timeout started")
				<-r.Context().Done()
				log.Print("timeout observed")
				return
			}
			if mode == "service" {
				log.Printf("same operation %t", match)
			}
		}
		if pods {
			switch r.URL.Path {
			case "/api/daemon/tasks/claim":
				if mode != "" {
					w.Header().Set("Content-Type", "application/json")
					io.WriteString(w, `{"tasks":[]}`)
					return
				}
			case "/api/daemon/register":
				if mode == "registration" {
					var req map[string]any
					if json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req) != nil {
						w.WriteHeader(400)
						return
					}
					req["workspace_id"] = "unserved-fixture"
					body, _ := json.Marshal(req)
					r.Body = io.NopCloser(bytes.NewReader(body))
					r.ContentLength = int64(len(body))
					log.Print("registration fault")
				}
			}
		} else if r.URL.Path == "/v1/sandboxes" && (mode == "list" && r.Method == "GET" || mode == "service" && r.Method == "POST") {
			log.Printf("%s fault %d", mode, time.Now().UnixMilli())
			w.Header().Set("Retry-After", "5")
			if mode == "list" {
				w.WriteHeader(503)
			} else {
				w.WriteHeader(429)
			}
			return
		}
		proxy.ServeHTTP(w, r)
	})}
	log.Fatal(server.ListenAndServe())
}
