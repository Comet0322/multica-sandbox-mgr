#!/usr/bin/env bash
# Requires the patched local backend, sandbox service with skill-image, and
# two exported release directories as arguments. Run via e2e.sh.
set -euo pipefail
. "$(dirname "$0")/lib.sh"
one=${1:?first release directory}
two=${2:?second release directory}
[ -n "$remote" ] || exit 2
case $API in http://127.0.0.1:18080|http://127.0.0.1:18081) ;; *) exit 2 ;; esac
jq -e '.providers.claude.skills | any(.key=="removed") and any(.key=="shared" and .description=="Release 1") and all(.key!="added" and .key!="task-only")' "$one/inventory.json" >/dev/null
jq -e '.providers.claude.skills | any(.key=="added") and any(.key=="shared" and .description=="Release 2") and all(.key!="removed" and .key!="task-only")' "$two/inventory.json" >/dev/null
preflight
cleanup() {
	teardown
	[ -z "${proxy:-}" ] || kill "$proxy" 2>/dev/null || true
	rm -f "$state/fault-proxy"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
bot_account a
ws=${workspaces[0]}
: >"$state/overrides.yaml"
dir=$state/skills
mkdir "$dir"
# Start with a valid pin but no inventory, so nothing can publish before load.
cp "$one/release.json" "$dir/"
(cd "$root" && go build -o "$state/fault-proxy" ./deploy/fake/fault-proxy)
"$state/fault-proxy" skills "$state/fail-put" "$API" >"$state/proxy.log" 2>&1 &
proxy=$!
wait_for "fault proxy" 10 curl -fsS http://127.0.0.1:18093/health
kill -0 "$proxy"
start_manager MULTICA_SERVER_URL=http://127.0.0.1:18093 SANDBOX_MAX_PODS=2 SANDBOX_PROVIDERS=claude,opencode SANDBOX_SKILL_DIR="$dir" SANDBOX_MODELS=claude=claude-sonnet-4-6
watch_pods &
watcher=$!
pool=$(runtime pool)
clean=$(runtime clean)
opool=$(runtime pool opencode)
oclean=$(runtime clean opencode)
agent=$(make_agent busy "$pool" '{"SANDBOX_FAKE_EXEC":"/usr/local/bin/poison","SANDBOX_FAKE_SLEEP":"180"}')
a=$(new_issue "dirty home A" "$agent")
b=$(new_issue "dirty home B" "$agent")
ta=$(wait_tasks "$a" 1 running 120)
tb=$(wait_tasks "$b" 1 running 120)
wrote() { last_comment "$1" | grep -q 'wrote-shared-and-task-only'; }
wait_for "task A writes" 30 wrote "$a"
wait_for "task B writes" 30 wrote "$b"
full() {
	inventory | jq -e --arg a "$ta" --arg b "$tb" \
		'([.pods[] | select(.phase=="running") | .task_id] | sort) == ([$a,$b] | sort)' >/dev/null || fail "lost a running task"
}
full
pass "both work slots occupied by $ta and $tb after writing shared and task-only"

matches() {
	local id provider
	for id in "$pool" "$clean" "$opool" "$oclean"; do
		provider=claude
		if [ "$id" = "$opool" ] || [ "$id" = "$oclean" ]; then provider=opencode; fi
		call POST "/api/runtimes/$id/local-skills" '{}' | jq -e --arg provider "$provider" \
			--slurpfile pin "$1/release.json" --slurpfile scan "$1/inventory.json" '
			.status=="completed" and .verified_at!=null and .generation==$pin[0].generation and
			.image_digest==$pin[0].image_digest and .supported and
			((.skills | sort_by(.key)) == ($scan[0].providers[$provider].skills | sort_by(.key)))' >/dev/null || return 1
	done
}
cp "$one/inventory.json" "$dir/"
wait_for "first snapshot on both runtimes" 70 matches "$one"
full
pass "Claude and OpenCode pool and clean match release one while full"

# Simulate an interrupted rollout. Require two failures before restoring it.
bad_reads() { grep -c 'cannot load runtime skills' "$state/manager.log" || true; }
before=$(bad_reads)
cp "$two/release.json" "$dir/"
retried() { [ "$(bad_reads)" -ge "$((before+2))" ]; }
start=$SECONDS
wait_for "failed source and retry" 20 retried
[ "$((SECONDS-start))" -ge 4 ] && [ "$(bad_reads)" -le "$((before+3))" ] || fail "source retry rate"
matches "$one" || fail "partial inventory replaced the previous result"
full
pass "mismatched source retried with backoff and preserved the first release"
touch "$state/fail-put"
cp "$two/inventory.json" "$dir/"
blocked() { [ "$(grep -c 'snapshot unavailable' "$state/proxy.log")" -ge 8 ]; }
wait_for "two failed PUTs per runtime" 30 blocked
[ "$(grep -c 'snapshot unavailable' "$state/proxy.log")" = 8 ] || fail "too many failed writes"
matches "$one" || fail "unavailable PUT cleared release one"
full
pass "8 failed PUTs across four runtimes preserved release one"
rm "$state/fail-put"
wait_for "second snapshot on both runtimes" 40 matches "$two"
full
pass "all four runtimes match release two under load, no task skill or modified description"

# Replay the old report with the owning PAT as a delayed replica would.
old=$(jq -c --slurpfile pin "$one/release.json" '.providers.claude + ($pin[0] | {image_digest,generation})' "$one/inventory.json")
code=$(curl -sS -o /dev/null -w '%{http_code}' -X PUT "$API/api/daemon/runtimes/$pool/local-skills/snapshot" \
	-H "Authorization: Bearer $(cat "$state/pool-token")" -H 'Content-Type: application/json' -d "$old")
[ "$code" = 409 ] || fail "stale PUT returned $code"
matches "$two" || fail "stale replay replaced the second release"
full
pass "old generation rejected with HTTP 409 while both work slots remained occupied"
model=$(call POST "/api/runtimes/$pool/models?force=true" '{}' | jq -er .id)
picker() {
	call GET "/api/runtimes/$pool/models/$model" | jq -e '.status=="completed" and any(.models[]; .id=="claude-sonnet-4-6")'
}
wait_for "heartbeat and model picker" 40 picker
full
pass "a fresh model request completed via heartbeat while both slots were occupied"
for enabled in false true; do
	body=$(jq -nc --arg id "$pool" --argjson e "$enabled" '{runtime_id:$id,root:"provider",key:"shared",name:"shared",enabled:$e}')
	call PUT "/api/agents/$agent/runtime-skills/enabled" "$body" >/dev/null
	call GET "/api/agents/$agent" | jq -e --argjson e "$enabled" '((.disabled_runtime_skills // []) | any(.key=="shared")) != $e' >/dev/null
	matches "$two" || fail "agent override changed the runtime inventory"
done
pass "agent disabled and re-enabled shared independently of the inventory"
wait_tasks "$a" 1 completed 200 >/dev/null
wait_tasks "$b" 1 completed 200 >/dev/null
matches "$two" || fail "task completion changed inventory"
pass "both tasks completed and inventory remained clean"
