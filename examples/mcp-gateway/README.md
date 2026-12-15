# MCP gateway reference

Run from `examples/mcp-gateway` with Go 1.27+. This standalone module uses only
the standard library. It serves non-browser MCP clients over loopback HTTP.
Keep that listener private. Use a trusted TLS terminator for remote clients.

## Run locally

Save this example as `servers.json` and replace the addresses and PEM path
with your test services. The View URL includes the exact authorization path.

```json
{
  "view_url": "http://127.0.0.1:8080/v1/authorize",
  "servers": {
    "echo": {
      "url": "https://echo.example.test/mcp",
      "bearer_env": "ECHO_ACCESS",
      "ca_file": "/path/to/company-roots.pem"
    },
    "catalog": {
      "url": "https://catalog.example.test/mcp",
      "bearer_env": "CATALOG_ACCESS"
    }
  }
}
```

```sh
ECHO_ACCESS=synthetic-echo CATALOG_ACCESS=synthetic-catalog \
  go run . -config servers.json -listen 127.0.0.1:8090
```

From another terminal, using a synthetic task recognized by View, run

```sh
printf '%s\n' 'Authorization: Bearer allow-echo' | curl -H @- -iN http://127.0.0.1:8090/mcp/echo \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json, text/event-stream' \
  --data '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
```

The gateway reads environment values and CA files at startup. Restart after
rotation. A PEM bundle replaces system trust for that server only. Without a
bundle, system roots apply. The HTTPS hostname must match the certificate.
View uses system roots for HTTPS and allows plain HTTP only on loopback.
Keep credentials out of configuration URLs and paths. Userinfo, queries,
fragments, environment proxies and redirects are disabled.

Each POST, GET or DELETE to `/mcp/{id}` first sends the task bearer to View
with `POST /v1/authorize` and JSON `{"server_id":"echo"}` for echo.
Only HTTP 200 with `application/json`, nonempty `task_id` and `subject`, and
`allowed:true` grants access. View has three seconds to reply. The gateway
builds a new request with the configured server bearer. It forwards the body,
Accept, Content-Type, MCP session and protocol headers, and Last-Event-ID.
It rejects browser Origin and compressed requests. Use trusted MCP servers
that keep secrets private. Literal credential echoes abort the stream, but
a server that deliberately encodes credentials could disclose them.
The gateway checks permissions per HTTP request. Session ownership and
revocation of open streams remain the upstream's responsibility.

## Verify without external services

```sh
go vet ./...
go test -race -count=1 -v ./...
```

The test starts a stub View, a real HTTP gateway listener and an HTTPS MCP
fixture with an ephemeral private CA. It checks the upstream authorization
header and counts requests at the HTTP handler after TLS negotiation.

| Case | Gateway response | MCP HTTP requests |
| --- | --- | --- |
| Allowed tools/list on either server | 200 with JSON-RPC result and session ID | 1 with that server's bearer |
| Missing, invalid or expired task | 401 | 0 |
| Valid task denied for server | 403 | 0 |
| View timeout, redirect, error or unexpected JSON | 502 | 0 |
| Unknown server or caller query | 404 | 0 |
| Untrusted CA or wrong hostname with trusted CA | 502 | 0 |
| Upstream redirect | 502 | 1, none at redirect destination |
| GET event stream | 200, first event received before second is released | 1 |
| DELETE session | 204 | 1 |

The test uses a shorter View timeout and synthetic values throughout.
Run this module's checks separately from the manager's root Go checks.
