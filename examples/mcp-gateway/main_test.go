package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// The leaf has only an IP SAN. Connecting to localhost tests name validation
// independently of chain verification.
func privateServer(t *testing.T, h http.HandlerFunc) (string, string) {
	t.Helper()
	pub, signer, err := ed25519.GenerateKey(rand.Reader)
	check(t, err)
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	root, err := x509.CreateCertificate(rand.Reader, ca, ca, pub, signer)
	check(t, err)
	file := t.TempDir() + "/root.pem"
	check(t, os.WriteFile(file, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: root}), 0600))
	leafPub, leafSigner, err := ed25519.GenerateKey(rand.Reader)
	check(t, err)
	leaf := &x509.Certificate{SerialNumber: big.NewInt(2), NotBefore: ca.NotBefore, NotAfter: ca.NotAfter, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, leaf, ca, leafPub, signer)
	check(t, err)
	s := httptest.NewUnstartedServer(h)
	s.Config.ErrorLog = log.New(io.Discard, "", 0)
	s.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: leafSigner}}}
	s.StartTLS()
	t.Cleanup(s.Close)
	return s.URL, file
}

func TestGateway(t *testing.T) {
	var calls, redirects atomic.Int32
	sink := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { redirects.Add(1) }))
	defer sink.Close()
	const rpc = `{"jsonrpc":"2.0","id":1,"method":"tools/list"}`
	const reply = `{"jsonrpc":"2.0","id":1,"result":{"tools":[]}}`
	release := make(chan struct{})
	t.Setenv("TEST_ECHO", "synthetic-echo")
	t.Setenv("TEST_OTHER", "synthetic-other")
	upstream, ca := privateServer(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Header.Get("Authorization") != "Bearer synthetic-"+strings.TrimPrefix(r.URL.Path, "/") || r.Header.Get("Cookie") != "" || r.Header.Get("X-Forwarded-Host") != "" {
			t.Error("wrong credential or caller headers")
		}
		switch r.URL.Path {
		case "/redirect":
			http.Redirect(w, r, sink.URL, 307)
			return
		case "/reflect":
			w.Header().Set("Mcp-Session-Id", r.Header.Get("Authorization"))
			fmt.Fprint(w, "synthetic-")
			w.(http.Flusher).Flush()
			fmt.Fprint(w, "reflect")
			return
		}
		if r.Header.Get("Mcp-Protocol-Version") != "2025-06-18" {
			t.Error("protocol")
		}
		switch r.Method {
		case "POST":
			b, err := io.ReadAll(r.Body)
			if err != nil || string(b) != rpc || r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Accept") != "application/json, text/event-stream" {
				t.Error("changed MCP POST")
			}
			w.Header().Set("Mcp-Session-Id", "abc")
			w.Header().Set("Authorization", r.Header.Get("Authorization"))
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, reply)
		case "GET":
			if r.Header.Get("Mcp-Session-Id") != "abc" || r.Header.Get("Last-Event-ID") != "1" {
				t.Error("resume headers")
			}
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprint(w, "data: first\n\n")
			w.(http.Flusher).Flush()
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
			fmt.Fprint(w, "data: second\n\n")
		case "DELETE":
			w.WriteHeader(204)
		}
	})
	t.Setenv("TEST_REDIRECT", "synthetic-redirect")
	t.Setenv("TEST_REFLECT", "synthetic-reflect")
	view := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil || r.Method != "POST" || r.URL.Path != "/v1/authorize" || r.Header.Get("Content-Type") != "application/json" {
			t.Error("View request")
		}
		w.Header().Set("Content-Type", "application/json")
		switch a := r.Header.Get("Authorization"); a {
		case "Bearer invalid", "Bearer expired":
			w.WriteHeader(401)
		case "Bearer denied":
			w.WriteHeader(403)
		case "Bearer timeout":
			<-r.Context().Done()
		case "Bearer redirect-view":
			http.Redirect(w, r, sink.URL, 307)
		case "Bearer negative":
			fmt.Fprint(w, `{"allowed":false,"task_id":"t","subject":"s"}`)
		case "Bearer malformed":
			fmt.Fprint(w, `{"allowed":true}`)
		case "Bearer ambiguous":
			fmt.Fprint(w, `{"allowed":false,"allowed":true,"task_id":"t","subject":"s"}`)
		case "Bearer error":
			w.WriteHeader(500)
		default:
			if string(b) != fmt.Sprintf(`{"server_id":%q}`, strings.TrimPrefix(a, "Bearer allow-")) {
				t.Error("server ID mismatch")
				w.WriteHeader(403)
				return
			}
			fmt.Fprint(w, `{"task_id":"t","subject":"s","allowed":true}`)
		}
	}))
	defer view.Close()
	cfg := fmt.Sprintf(`{"view_url":"%s/v1/authorize","servers":{
 "echo":{"url":"%[2]s/echo","bearer_env":"TEST_ECHO","ca_file":%[3]q},
 "other":{"url":"%[2]s/other","bearer_env":"TEST_OTHER","ca_file":%[3]q},
 "reflect":{"url":"%[2]s/reflect","bearer_env":"TEST_REFLECT","ca_file":%[3]q},
 "redirect":{"url":"%[2]s/redirect","bearer_env":"TEST_REDIRECT","ca_file":%[3]q},
 "untrusted":{"url":"%[2]s/echo","bearer_env":"TEST_ECHO"},
 "mismatch":{"url":"%[4]s/echo","bearer_env":"TEST_ECHO","ca_file":%[3]q}
 }}`, view.URL, upstream, ca, strings.Replace(upstream, "127.0.0.1", "localhost", 1))
	handler, err := gateway([]byte(cfg), 250*time.Millisecond)
	check(t, err)
	gw := httptest.NewServer(handler)
	defer gw.Close()
	client := &http.Client{Timeout: 3 * time.Second}
	send := func(t *testing.T, method, id, task string) *http.Response {
		var body io.Reader
		if method == "POST" {
			body = strings.NewReader(rpc)
		}
		req, err := http.NewRequest(method, gw.URL+"/mcp/"+id, body)
		check(t, err)
		if task != "" {
			req.Header.Set("Authorization", "Bearer "+task)
		}
		req.Header.Set("Cookie", "ignore")
		req.Header.Set("X-Forwarded-Host", "ignore")
		req.Header.Set("Accept", "application/json, text/event-stream")
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Mcp-Protocol-Version", "2025-06-18")
		req.Header.Set("Mcp-Session-Id", "abc")
		req.Header.Set("Last-Event-ID", "1")
		res, err := client.Do(req)
		check(t, err)
		t.Cleanup(func() { res.Body.Close() })
		return res
	}
	for _, tc := range []struct {
		id, task string
		status   int
		hits     int32
	}{
		{"echo", "", 401, 0}, {"echo", "invalid", 401, 0}, {"echo", "expired", 401, 0}, {"echo", "denied", 403, 0},
		{"echo", "negative", 502, 0},
		{"echo", "timeout", 502, 0}, {"echo", "redirect-view", 502, 0}, {"echo", "malformed", 502, 0}, {"echo", "ambiguous", 502, 0}, {"echo", "error", 502, 0},
		{"unknown", "allow-unknown", 404, 0}, {"echo?url=evil", "allow-echo", 404, 0},
		{"untrusted", "allow-untrusted", 502, 0}, {"mismatch", "allow-mismatch", 502, 0},
		{"redirect", "allow-redirect", 502, 1}, {"echo", "allow-echo", 200, 1}, {"other", "allow-other", 200, 1},
	} {
		t.Run(tc.id+"_"+tc.task, func(t *testing.T) {
			before := calls.Load()
			res := send(t, "POST", tc.id, tc.task)
			b, err := io.ReadAll(res.Body)
			check(t, err)
			hits := calls.Load() - before
			t.Logf("HTTP %d, upstream HTTP requests %d", res.StatusCode, hits)
			if res.StatusCode != tc.status || hits != tc.hits || redirects.Load() != 0 || res.Header.Get("Authorization") != "" {
				t.Fatal("unexpected status, routing or headers")
			}
			if tc.status == 200 {
				if string(b) != reply || res.Header.Get("Mcp-Session-Id") != "abc" {
					t.Error("MCP response")
				}
			} else if len(b) > 0 {
				t.Error("unsanitized error")
			}
		})
	}
	t.Run("stream", func(t *testing.T) {
		res := send(t, "GET", "echo", "allow-echo")
		first := make([]byte, len("data: first\n\n"))
		_, err := io.ReadFull(res.Body, first)
		check(t, err)
		close(release)
		rest, err := io.ReadAll(res.Body)
		check(t, err)
		if res.Header.Get("Content-Type") != "text/event-stream" || string(first) != "data: first\n\n" || string(rest) != "data: second\n\n" {
			t.Error("SSE")
		}
	})
	if send(t, "DELETE", "echo", "allow-echo").StatusCode != 204 {
		t.Error("DELETE")
	}
	res := send(t, "POST", "reflect", "allow-reflect")
	b, err := io.ReadAll(res.Body)
	if err == nil || strings.Contains(string(b)+fmt.Sprint(res.Header), "synthetic-reflect") {
		t.Error("reflected credential")
	}
}

func TestInvalidConfig(t *testing.T) {
	t.Setenv("TEST_ECHO", "synthetic-echo")
	for _, u := range []string{"http://example.org", "https://user:pass@example.org", "https://example.org/?auth=x", "https://example.org/#fragment"} {
		data := fmt.Sprintf(`{"view_url":"https://view/v1/authorize","servers":{"echo":{"url":%q,"bearer_env":"TEST_ECHO"}}}`, u)
		if _, err := gateway([]byte(data), time.Second); err == nil {
			t.Error("accepted unsafe URL")
		}
	}
}
