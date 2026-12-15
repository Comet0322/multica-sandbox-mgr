#!/usr/bin/env bash
# Run in the local kind namespace with the normal e2e settings and the
# fake-agent multica runtime. Requires three live task runs for one issue.
set -euo pipefail
: "${E2E_SANDBOX_SERVICE_URL:?set the local sandbox service URL}"
: "${E2E_SANDBOX_SERVICE_KEY_FILE:?set the local client key file}"
# shellcheck source=lib.sh
. "$(dirname "$0")/lib.sh"
preflight
cleanup() {
	teardown
	rm -f "$state"/{pool-token,database-url,payload-key,sandbox-manager,jwt}
}
trap cleanup EXIT
trap 'exit 130' INT TERM

bot_account a
ws=${workspaces[0]}
template "$image" >"$state/pod.yaml"
: >"$state/overrides.yaml"
start_manager SANDBOX_MAX_CONCURRENT_TASKS_PER_ISSUE=2 SANDBOX_HOLD_LINGER=0 SANDBOX_HOLD_TIMEOUT=10m
rt=$(runtime pool)
slow='{"SANDBOX_FAKE_SLEEP":"60"}'
a=$(make_agent first "$rt" "$slow")
b=$(make_agent second "$rt" "$slow")
c=$(make_agent third "$rt")
d=$(make_agent other "$rt" "$slow")
issue=$(new_issue "shared sandbox" "$a")
t1=$(wait_tasks "$issue" 1 running 180)
assign "$issue" "$b"
t2=$(wait_tasks "$issue" 2 running 45)
assign "$issue" "$c"
other=$(new_issue "independent sandbox" "$d")
t4=$(wait_tasks "$other" 1 running 45)
t3=$(tasks "$issue" | jq -rs '.[2].id // empty')
[ -n "$t3" ] || fail "Multica did not enqueue three task runs for issue $issue"
[ "$(task_state "$t3")" = starting ] || fail "third task should be placed but waiting: $(tasks "$issue")"
leases >"$state/burst.json"
active() { jq -er --arg id "$1" '.[] | select(.task_id==$id and .ended_at==null) | .pod_id' "$state/burst.json"; }
shared=$(active "$t1") || fail "first task ended before overlap: $(tasks "$issue")"
[ "$(active "$t2")" = "$shared" ] || fail "second task has no overlapping lease on $shared"
independent=$(active "$t4") || fail "other issue blocked"
[ "$independent" != "$shared" ] || fail "issues share a sandbox"
pass "tasks $t1 and $t2 running on $shared, $t3 waiting, $t4 running on $independent"

wait_tasks "$issue" 3 completed 180 >/dev/null
wait_tasks "$issue" 1 completed 120 >/dev/null
wait_tasks "$issue" 2 completed 120 >/dev/null
wait_tasks "$other" 1 completed 120 >/dev/null
leases >"$state/after.json"
jq -e --arg id "$t3" --arg pod "$shared" '[.[] | select(.task_id==$id) | .pod_id] == [$pod]' "$state/after.json" >/dev/null || fail "third task did not run exactly once on $shared"
wait_for "idle sandbox $shared to pause" 120 sandbox_paused "$shared"
pass "third task ran once on $shared, paused after its last task"
