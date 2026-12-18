#!/usr/bin/env bash
# Requires the patched local backend, sandbox service with skill-image, and
# two exported release directories as arguments. Run via e2e.sh.
set -euo pipefail
. "$(dirname "$0")/lib.sh"
one=${1:?first release directory}
two=${2:?second release directory}
[ -n "$remote" ] && [ "$API" = http://127.0.0.1:18080 ] || exit 2
preflight
trap teardown EXIT
trap 'exit 130' INT TERM
bot_account a
ws=${workspaces[0]}
: >"$state/overrides.yaml"
dir=$state/skills
mkdir "$dir"
# Start with a valid pin but no inventory, so nothing can publish before load.
cp "$one/release.json" "$dir/"
start_manager SANDBOX_MAX_PODS=2 SANDBOX_SKILL_DIR="$dir" SANDBOX_MODELS=claude=claude-sonnet-4-6
watch_pods &
watcher=$!
pool=$(runtime pool)
clean=$(runtime clean)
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
	local id expected
	expected=$(jq -c '.providers.claude.skills | sort_by(.name)' "$1/inventory.json") || return 1
	for id in "$pool" "$clean"; do
		call GET "/api/runtimes/$id/local-skills" | jq -e --argjson want "$expected" \
			'.supported and ((.skills | sort_by(.name)) == $want)' >/dev/null || return 1
	done
}
cp "$one/inventory.json" "$dir/"
wait_for "first snapshot on both runtimes" 70 matches "$one"
full
pass "pool and clean match the first pristine inventory while full"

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
cp "$two/inventory.json" "$dir/"
wait_for "second snapshot on both runtimes" 40 matches "$two"
full
pass "both runtimes recovered under load and match the second pristine inventory"

# Replay the old report with the owning PAT as a delayed replica would.
old=$(jq -c --slurpfile pin "$one/release.json" '.providers.claude + ($pin[0] | {image_digest,generation})' "$one/inventory.json")
code=$(curl -sS -o /dev/null -w '%{http_code}' -X PUT "$API/api/daemon/runtimes/$pool/local-skills/snapshot" \
	-H "Authorization: Bearer $(cat "$state/pool-token")" -H 'Content-Type: application/json' -d "$old")
[ "$code" = 409 ] || fail "stale PUT returned $code"
matches "$two" || fail "stale replay replaced the second release"
full
pass "old generation rejected with HTTP 409 while both work slots remained occupied"
wait_tasks "$a" 1 completed 200 >/dev/null
wait_tasks "$b" 1 completed 200 >/dev/null
matches "$two" || fail "task completion changed inventory"
pass "both tasks completed and inventory remained clean"
