#!/usr/bin/env bash
# Only for a freshly created, disposable sandbox-service dev cluster.
set -euo pipefail
. "$(dirname "$0")/lib.sh"
[[ $admin == kind-rel-* && $(adminctl config current-context) == "$admin" ]]
[[ $remote == http://127.0.0.1:18090 && $API == http://127.0.0.1:18080 ]]
[[ $1 == service || $1 == registration || $1 == capacity ]]
fault=$1
preflight
quota=rel-$run
release() {
 for ns in sbx-a sbx-b; do
  adminctl -n "$ns" delete quota "$quota" --ignore-not-found
 done
}
cleanup() {
 set +e
 [ "$fault" != capacity ] || release
 teardown
 for pid in ${proxy:-} ${prom:-}; do kill "$pid"; wait "$pid"; done
 rm -f "$state"/{pool-token,database-url,payload-key,sandbox-manager,jwt,proxy}
}
trap cleanup EXIT
trap 'exit 130' INT TERM
bot_account a
ws=${workspaces[0]}
template "$image" >"$state/pod.yaml"
: >"$state/overrides.yaml"
echo hold >"$state/mode"
go build -o "$state/proxy" ./deploy/fake/fault-proxy
"$state/proxy" "$state/mode" "$gw" >"$state/proxy.log" 2>&1 &
proxy=$!
sed 's/10s/1s/g' "$root/deploy/monitoring/prometheus.yml" >"$state/prometheus.yml"
sed 's/> 120/> 3/;s/for: 1m/for: 2s/' "$root/deploy/monitoring/manager.rules.yml" >"$state/manager.rules.yml"
prometheus --web.listen-address=127.0.0.1:19091 --config.file="$state/prometheus.yml" --storage.tsdb.path="$state/tsdb" >"$state/prom.log" 2>&1 &
prom=$!
start_manager SANDBOX_MAX_PODS=1 SANDBOX_POD_START_TIMEOUT=15s SANDBOX_MANAGER_LISTEN=127.0.0.1:18796 SANDBOX_SERVICE_URL=http://127.0.0.1:18092
rt=$(runtime pool)
agent=$(make_agent synthetic "$rt")
first=$(new_issue "placed" "$agent")
placed() { dispatch | jq -e 'any(.workspaces[].tasks[]?; .state=="starting" and .pod_id!=null)'; }
wait_for "unhanded task" 40 placed
pod=$(dispatch | jq -er '.workspaces[].tasks[] | select(.state=="starting").pod_id')
if [ "$fault" = capacity ]; then
 for ns in sbx-a sbx-b; do
  adminctl -n "$ns" create quota "$quota" --hard=pods=0
 done
 sleep 2
 # Remove only this isolated runtime's warm spare(s) before losing the owner.
 for ns in sbx-a sbx-b; do adminctl -n "$ns" delete pod -l "$REMOTE_LABEL" --wait=false; done
fi
if [ "$fault" = service ]; then echo timeout >"$state/mode"; else echo "$fault" >"$state/mode"; fi
sbx DELETE "/sandboxes/$pod" >/dev/null || [ "$fault" = capacity ]
second=$(new_issue "queued" "$agent")
if [ "$fault" = service ]; then
 wait_for "uncertain create" 15 grep -q "timeout started" "$state/proxy.log"
 echo service >"$state/mode"
 wait_for "HTTP timeout" 40 grep -q "timeout observed" "$state/proxy.log"
fi
blocked() {
 dispatch | jq -e --arg reason "$fault" '.pool.blocked==$reason and .pool.dispatchable==0 and .pool.waiting==2 and .totals.queued==1'
}
alert() {
 curl -fsS http://127.0.0.1:19091/api/v1/alerts | jq -er --arg reason "$fault" --argjson expected "$1" '[.data.alerts[] | select(.labels.alertname=="SandboxDispatchBlocked" and .labels.reason==$reason and .state=="firing")]|length==$expected'
}
wait_for "blocked on $fault" 45 blocked
if [ "$fault" = service ]; then
 sleep 11
 echo list >"$state/mode"
 sleep 8
 echo service >"$state/mode"
else
 sleep 17
fi
wait_for "$fault alert" 35 alert 1
blocked >/dev/null || fail "queue lost or reason changed"
curl -fsS "$ADMIN/metrics" >"$state/blocked.metrics"
grep "^sandbox_manager_blocked{reason=\"$fault\"} 1" "$state/blocked.metrics"
case $fault in
 service)
  grep -q "same operation true" "$state/proxy.log"
  ! grep -q "same operation false" "$state/proxy.log" || fail "create identity changed"
  for op in list service; do
   awk -v op="$op" '$3==op {if(prev && $5-prev<4950) exit 1; prev=$5;n++} END{print op,n,"requests"; if(n<2 || n>5)exit 1}' "$state/proxy.log"
  done ;;
 registration) [ "$(grep -c 'registration fault' "$state/proxy.log")" -le 6 ] || fail "rapid registration loop"
  grep -Eq '^sandbox_manager_registration_failures_total [1-9]' "$state/blocked.metrics" ;;
 capacity) adminctl get quota -A | grep "$quota"; release ;;
esac
pass "$fault blocked with one placed and one queued, Prometheus firing"
: >"$state/mode"
for issue in "$first" "$second"; do
 id=$(wait_tasks "$issue" 1 completed 150)
 leases | jq -e --arg id "$id" '[.[]|select(.task_id==$id)]|length==1' >/dev/null
 call GET "/api/issues/$issue/comments" | jq -e '[.[]|select(.content|startswith("sandbox-fake: agent ran"))]|length==1' >/dev/null
done
ready() { dispatch | jq -e '.pool.waiting==0 and .pool.dispatchable==1'; }
wait_for "ready supply" 90 ready
wait_for "alert cleared" 30 alert 0
curl -fsS "$ADMIN/metrics" >"$state/recovered.metrics"
pass "$fault recovered, two completions with one lease and one execution comment each, Prometheus resolved"
