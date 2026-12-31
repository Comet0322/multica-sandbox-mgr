#!/usr/bin/env bash
# The caller uses pipefail. Read through EOF even after a match, so an
# upstream failure cannot masquerade as an empty result. Keep the pattern
# and matching input out of the command line and failure diagnostics.
require_absent() {
	[[ -n "$1" && "$1" != *$'\n'* ]] || return 1
	LC_ALL=C needle=$1 mode=${2:-contains} awk '
		BEGIN { s = ENVIRON["needle"]; mode = ENVIRON["mode"] }
		/[^[:space:]]/ { content = 1 }
		mode == "resume" && !index($0, "\"msg\":\"paused pod resumed for its task\"") { next }
		(mode == "line" ? ("_" $0) == ("_" s) : index($0, s)) { found = 1 }
		END { if (found || (!content && mode != "line")) exit 1 }
	'
}

absence_failed() {
	# fail() also dumps the manager log, which may contain the match.
	echo "FAIL: forbidden match or incomplete input in $1" >&2
	exit 1
}

# Static expressions on required, already captured logs. grep returns 1
# only for a successful read without a match.
no_log_match() {
	[ -s "$2" ] || return 1
	grep -E -- "$1" "$2" >/dev/null && return 1
	[ "$?" -eq 1 ]
}

# A failed connection, an authorization error and a missing branch have
# different meanings. Never print the API response or its request headers.
branch_absent() {
	local status
	status=$(curl -sS -o /dev/null -w '%{http_code}' -H @"$gitlab_state/seed-header" "$gitlab_api$1") || return 1
	[ "$status" = 404 ]
}

pod_uid_matches() {
	local uid
	uid=$(adminctl --context "$admin" -n "$1" get pod "$2" -o jsonpath='{.metadata.uid}') || return 1
	[ -n "$3" ] && [ "$uid" = "$3" ]
}

# The manager's lease identifies a sandbox. Bind its running generation to
# exactly one UID from the same inventory the evidence loop consumes.
mcp_owners() {
	[ -n "$remote" ] || return 0
	local live task id gen uid
	live=$(sbx GET /live-pods) || return 1
	jq -es 'length == 1 and (.[0].pods | type == "array" and
		(length == (unique_by(.uid) | length)) and (length == (unique_by(.sandboxId) | length)))' <<<"$live" >/dev/null || return 1
	for task in "$ts1" "$ts2"; do
		id=$(lease_pod "$task") || return 1
		gen=$(sbx GET "/sandboxes/$id" | jq -er --arg id "$id" '
			select(.id == $id and .status.state == "Running") | .extensions.generation | tonumber | select(. > 0)') || return 1
		uid=$(jq -er --arg id "$id" --argjson gen "$gen" '
			[.pods[] | select(.sandboxId == $id)] | select(length == 1) |
			.[0] | select(.generation == $gen) | .uid | select(type == "string" and length > 0)' <<<"$live") || return 1
		awk -v uid="$uid" '$3 == uid {n++} END {exit n != 1}' "$state/privacy-pods" || return 1
		printf '%s %s %s\n' "$id" "$gen" "$uid"
	done
}
