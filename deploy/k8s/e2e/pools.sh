#!/usr/bin/env bash
# Requires the local multica and multica-locked templates on the same manager port.
set -euo pipefail
. "$(dirname "$0")/lib.sh"
[ -n "$remote" ] || fail "pools requires E2E_SANDBOX_SERVICE_URL"
export SANDBOX_SERVICE_FENCING=required
preflight
trap teardown EXIT
trap 'exit 130' INT TERM
bot_account a
ws=${workspaces[0]}
: >"$state/overrides.yaml"
start_manager SANDBOX_MAX_PODS=1
watch_pods &
watcher=$!
old=$(runtime pool)
clean=$(runtime clean)
slow=$(make_agent incumbent "$old" '{"SANDBOX_FAKE_SLEEP":"50"}')
issue=$(new_issue takeover "$slow")
task=$(wait_tasks "$issue" 1 running 120)
pod=$(lease_pod "$task")
crash_manager
config='[{"runtime":"multica","warm":1,"max":1,"daemons":[{"id":"pool","name":"Incumbent","reuse":"pool"},{"id":"clean","name":"Incumbent Clean","reuse":"clean"}]},
{"runtime":"multica-locked","warm":2,"max":2,"daemons":[{"id":"locked","name":"Locked","reuse":"clean"}]}]'
explicit() {
 start_manager SANDBOX_MANAGER_NAME= SANDBOX_SERVICE_RUNTIME= SANDBOX_RUNTIMES= SANDBOX_WARM_PODS= SANDBOX_MAX_PODS= "SANDBOX_POOLS=$config"
}
locked_id() { call GET /api/runtimes | jq -r '.[] | select(.provider=="claude" and (.daemon_id|endswith("-locked"))) | .id'; }
ready() { inventory | jq -e '.pools[0].live_pods==1 and .pools[1].warm==2 and .live_pods==3' >/dev/null; }
explicit
wait_for "separate pool budgets" 100 ready
inventory >"$state/pools.json"
[ "$(lease_pod "$task")" = "$pod" ] || fail "legacy task moved"
[ "$(runtime clean)" = "$clean" ] || fail "clean identity changed"
locked=$(locked_id)
[ -n "$locked" ] || fail "locked registration missing"
pass "adopted $pod with incumbent task and clean registration, independent live counts 1 and 2"
fast=$(make_agent locked "$locked")
other=$(new_issue independent "$fast")
t=$(wait_tasks "$other" 1 completed 90)
check_locked() {
 local id
 id=$(lease_pod "$1")
 [ "$(sbx GET "/sandboxes/$id" | jq -r .extensions.runtime)" = multica-locked ] || fail "wrong runtime for $1"
}
check_locked "$t"
[ "$(tasks "$issue"|jq -r .status)" = running ] || fail "incumbent task already finished"
pass "locked task completed on multica-locked while multica was full"
wait_tasks "$issue" 1 completed 90 >/dev/null
crash_manager
explicit
wait_for "both runtime pools after restart" 120 ready
[ "$(locked_id)" = "$locked" ] || fail "locked daemon ID changed"
assign "$issue" "$fast"
again=$(wait_tasks "$issue" 2 completed 120)
check_locked "$again"
pass "restart preserved locked registration and routed the incumbent issue to a separate locked sandbox"
