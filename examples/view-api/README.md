# Read-only View API

Run from this directory with synthetic data only. The separate Go module uses
the standard library. Run its checks here as well.

```sh
go vet ./...
go test -race -count=1 ./...
VIEW_TASKS="$(cat fixture.json)" go run .
```

In another terminal in this directory, use `jq` to read Alice’s grant.

```sh
grant=$(jq -er '.[] | select(.subject == "alice") | .token' fixture.json)
curl -i http://127.0.0.1:8080/v1/authorize \
  -H "Authorization: Bearer $grant" \
  -H 'Content-Type: application/json' -d '{"server_id":"docs"}'
```

Expect HTTP 200 with `{"task_id":"task-1","subject":"alice","allowed":true}`.
On the same request, `demo-beta` gets 403 and an unknown, missing or expired
token gets 401. Use `demo-beta` with `issues` for Bob's grant. The gateway
must deny on any error, timeout or unexpected reply. Only accept a valid
200 decision with both identities and explicit approval.

## Local container and kind

```sh
docker build -t view-api:reference .
docker run --rm -p 127.0.0.1:8080:8080 -e VIEW_TASKS="$(cat fixture.json)" view-api:reference
```

For kind, load the image with
`kind load docker-image view-api:reference --name "$CLUSTER"`.
Use `imagePullPolicy: Never`, expose TCP 8080 and supply `VIEW_TASKS` as
the JSON array from the fixture via a pod environment variable. The image
sets `VIEW_ADDR=:8080`. The host default is `127.0.0.1:8080`. Use
`http://view-api:8080/v1/authorize` for a same-namespace Service named
`view-api`. Keep this plain HTTP demo on a private test network.

Set each task's unique bearer token, task ID, subject, RFC3339 expiry and
exact server IDs to match the integration test. IDs use printable ASCII
without spaces. An empty server list grants nothing. Restart to reload.
No upstream credentials belong in the fixture.

For company integration replace the `fixture` call in `main` with an
`authorize` function backed by the company's task and permission records.
Honor the context deadline and return an error on lookup failure. Derive
both identities from the validated task and keep credentials out of them.
