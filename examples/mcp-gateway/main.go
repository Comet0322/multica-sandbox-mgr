// Command mcp-gateway exposes one fixed Streamable HTTP endpoint per server.
package main

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"flag"
	"io"
	"log"
	"mime"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"
)

type config struct {
	ViewURL string `json:"view_url"`
	Servers map[string]struct {
		URL     string `json:"url"`
		EnvName string `json:"bearer_env"`
		CAFile  string `json:"ca_file"`
	} `json:"servers"`
}

type endpoint struct {
	address   string
	auth      string
	transport *http.Transport
}

var (
	idPattern = regexp.MustCompile(`^[A-Za-z0-9_-]+$`)
	bearer    = regexp.MustCompile(`^Bearer [a-zA-Z0-9._~+/-]+=*$`)
	invalid   = errors.New("invalid gateway configuration")
)

func validURL(raw string, view bool) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || strings.ContainsAny(raw, "?#") {
		return false
	}
	if view && u.EscapedPath() != "/v1/authorize" {
		return false
	}
	ip := net.ParseIP(u.Hostname())
	return u.Scheme == "https" || (view && u.Scheme == "http" && (ip.IsLoopback() || u.Hostname() == "localhost"))
}

// RoundTrip sends exactly one request. No environment proxy, redirects or cookies.
func direct(roots *x509.CertPool) *http.Transport {
	return &http.Transport{
		TLSClientConfig:     &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
		DialContext:         (&net.Dialer{Timeout: 5 * time.Second}).DialContext,
		TLSHandshakeTimeout: 5 * time.Second,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
	}
}

func gateway(data []byte, timeout time.Duration) (http.Handler, error) {
	var c config
	if json.Unmarshal(data, &c, json.RejectUnknownMembers(true)) != nil || !validURL(c.ViewURL, true) || len(c.Servers) == 0 {
		return nil, invalid
	}
	servers := map[string]endpoint{}
	for id, s := range c.Servers {
		auth := "Bearer " + os.Getenv(s.EnvName)
		if !idPattern.MatchString(id) || !validURL(s.URL, false) || !bearer.MatchString(auth) {
			return nil, invalid
		}
		var roots *x509.CertPool
		if s.CAFile != "" {
			pem, err := os.ReadFile(s.CAFile)
			roots = x509.NewCertPool()
			if err != nil || !roots.AppendCertsFromPEM(pem) {
				return nil, invalid
			}
		}
		servers["/mcp/"+id] = endpoint{s.URL, auth, direct(roots)}
	}
	view := &http.Client{
		Transport:     direct(nil),
		Timeout:       timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		s, ok := servers[r.URL.Path]
		if !ok || r.URL.RawPath != "" || r.URL.RawQuery != "" || r.URL.IsAbs() {
			w.WriteHeader(404)
			return
		}
		switch r.Method {
		case "GET", "POST", "DELETE":
		default:
			w.Header().Set("Allow", "GET, POST, DELETE")
			w.WriteHeader(405)
			return
		}
		if len(r.Header.Values("Origin")) != 0 || len(r.Header.Values("Content-Encoding")) != 0 {
			w.WriteHeader(403)
			return
		}
		if code := authorize(view, c.ViewURL, r, strings.TrimPrefix(r.URL.Path, "/mcp/")); code != 200 {
			w.WriteHeader(code)
			return
		}
		s.forward(w, r)
	}), nil
}

func authorize(client *http.Client, address string, r *http.Request, id string) int {
	auth := r.Header.Values("Authorization")
	if len(auth) != 1 || !bearer.MatchString(auth[0]) {
		return 401
	}
	body, _ := json.Marshal(map[string]string{"server_id": id})
	req, err := http.NewRequestWithContext(r.Context(), "POST", address, bytes.NewReader(body))
	if err != nil {
		return 502
	}
	req.Header.Set("Authorization", auth[0])
	req.Header.Set("Content-Type", "application/json")
	res, err := client.Do(req)
	if err != nil {
		return 502
	}
	defer res.Body.Close()
	switch res.StatusCode {
	case 401, 403:
		return res.StatusCode
	case 200:
		media, _, err := mime.ParseMediaType(res.Header.Get("Content-Type"))
		if err != nil || media != "application/json" {
			return 502
		}
	default:
		return 502
	}
	var decision struct {
		Task    string `json:"task_id"`
		Subject string `json:"subject"`
		Allowed bool   `json:"allowed"`
	}
	const limit = 8192
	raw, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	if err != nil || len(raw) > limit || json.Unmarshal(raw, &decision, json.RejectUnknownMembers(true)) != nil {
		return 502
	}
	if strings.TrimSpace(decision.Task) == "" || strings.TrimSpace(decision.Subject) == "" || !decision.Allowed {
		return 502
	}
	return 200
}

func (s endpoint) forward(w http.ResponseWriter, r *http.Request) {
	req, err := http.NewRequestWithContext(r.Context(), r.Method, s.address, r.Body)
	if err != nil {
		w.WriteHeader(502)
		return
	}
	req.ContentLength = r.ContentLength
	for _, h := range []string{"Accept", "Content-Type", "Mcp-Session-Id", "Mcp-Protocol-Version", "Last-Event-ID"} {
		for _, v := range r.Header.Values(h) {
			req.Header.Add(h, v)
		}
	}
	req.Header.Set("Authorization", s.auth)
	res, err := s.transport.RoundTrip(req)
	if err != nil {
		w.WriteHeader(502)
		return
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode/100 == 3 || res.Header.Get("Content-Encoding") != "" {
		w.WriteHeader(502)
		return
	}
	value := strings.TrimPrefix(s.auth, "Bearer ")
	for _, h := range []string{"Content-Type", "Mcp-Session-Id", "Mcp-Protocol-Version", "Allow", "Retry-After"} {
		if v := res.Header.Get(h); v != "" && !strings.Contains(v, value) {
			w.Header().Set(h, v)
		}
	}
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(res.StatusCode)
	flush := http.NewResponseController(w).Flush
	if flush() != nil {
		return
	}
	stream(w, res.Body, []byte(value), flush)
}

// Withhold only a possible prefix of a reflected credential across reads.
// An incomplete response must not look like successful end-of-stream.
func stream(w io.Writer, src io.Reader, value []byte, flush func() error) {
	buf := make([]byte, 32768+len(value))
	held := 0
	for {
		n, err := src.Read(buf[held:])
		chunk := buf[:held+n]
		if bytes.Contains(chunk, value) {
			panic(http.ErrAbortHandler)
		}
		held = 0
		if err == nil {
			for held = min(len(chunk), len(value)-1); held > 0; held-- {
				if bytes.HasSuffix(chunk, value[:held]) {
					break
				}
			}
		}
		cut := len(chunk) - held
		if cut > 0 {
			if _, e := w.Write(chunk[:cut]); e != nil || flush() != nil {
				return
			}
		}
		if err == io.EOF {
			return
		}
		if err != nil {
			panic(http.ErrAbortHandler)
		}
		copy(buf, chunk[cut:])
	}
}

func main() {
	file := flag.String("config", "servers.json", "gateway JSON configuration")
	listen := flag.String("listen", "127.0.0.1:8090", "HTTP listen address")
	flag.Parse()
	data, err := os.ReadFile(*file)
	if err != nil {
		log.Fatal("cannot read configuration")
	}
	handler, err := gateway(data, 3*time.Second)
	if err != nil {
		log.Fatal(err)
	}
	server := http.Server{Addr: *listen, Handler: handler, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute, ErrorLog: log.New(io.Discard, "", 0)}
	if server.ListenAndServe() != nil {
		log.Fatal("gateway stopped")
	}
}
