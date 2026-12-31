#!/usr/bin/env bash
# Run with bash absence_test.sh. No cluster, network or credentials required.
set -euo pipefail
# shellcheck source=absence.sh
. "$(dirname "$0")/absence.sh"
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
marker='sample.*[literal]\path'
resume='"msg":"paused pod resumed for its task"'

producer() {
	case "$1" in
		clean) printf '%s\n' "other" ;;
		empty) return 0 ;;
		failed) return 7 ;;
		failed-after-match) printf '%s\n' "$hit"; return 7 ;;
		match) printf '%s' "$hit" ;;
		large)
			printf '%s\n' "$hit"
			awk 'BEGIN {for (i=0;i<200000;i++) print "other",i}'
			;;
	esac
}

for mode in resume line contains; do
	case "$mode" in
		resume) hit="$resume $marker" ;;
		line) hit=$marker ;;
		contains) hit="before $marker after" ;;
	esac
	for sample in clean empty failed failed-after-match match large; do
		set +e
		producer "$sample" | require_absent "$marker" "$mode" >"$tmp/out" 2>&1
		codes=("$?" "${PIPESTATUS[@]}")
		set -e
		case "$sample" in
			clean) expected='0 0 0' ;;
			empty) if [[ $mode == line ]]; then expected='0 0 0'; else expected='1 0 1'; fi ;;
			failed) if [[ $mode == line ]]; then expected='7 7 0'; else expected='1 7 1'; fi ;;
			failed-after-match) expected='1 7 1' ;;
			*) expected='1 0 1' ;;
		esac
		[[ ${codes[*]} == "$expected" && ! -s "$tmp/out" ]] || {
			echo "failed $mode $sample: ${codes[*]}" >&2
			exit 1
		}
	done
done
if require_absent $'a\nb' <<<"clean"; then exit 1; fi
require_absent "001" line <<<"1"
require_absent "$marker" line <<<"prefix$marker"
require_absent "$marker" resume <<<"$marker"
require_absent "$marker" resume <<<"$resume other"
if require_absent "$marker" <"$tmp" 2>/dev/null; then exit 1; fi
if (absence_failed "privacy") >"$tmp/out" 2>&1; then exit 1; fi
[[ $(cat "$tmp/out") == 'FAIL: forbidden match or incomplete input in privacy' ]]
echo "PASS: absence checks drain matches, reject source errors and keep diagnostics private"

# Exercise the actual readers with a fake kubectl and no cluster state.
state=$tmp
GATEWAY=fixture
sed -n '/^delete_gateway_replica() {/,/^}/p; /^gateway_logs() (/,/^)/p' "$(dirname "$0")/lib.sh" >"$tmp/readers"
# shellcheck disable=SC1091
. "$tmp/readers"
lk() {
	case "$1" in
		get) echo replica ;;
		delete) return 0 ;;
		logs) if [[ $2 == -f ]]; then echo archive; return 7; fi
			cat "$state/live"; return "$rc" ;;
	esac
}
delete_gateway_replica sample
if wait "$gw_reader"; then exit 1; fi
[[ $gw_deleted == replica ]]
rc=0
: >"$state/live"
if gateway_logs sample | require_absent "$marker"; then exit 1; fi
echo current >"$state/live"
gateway_logs sample | require_absent "$marker"
rc=7
if gateway_logs sample | require_absent "$marker"; then exit 1; fi
rc=0
: >"$state/gateway-deleted-replica.log"
if gateway_logs sample | require_absent "$marker"; then exit 1; fi
echo "PASS: deleted reader status, empty archive, empty and failing live stream"

sed -n '/^privacy_pods() {/,/^}/p; /^pod_logs() {/,/^}/p; /^pod_files_with_secret() {/,/^}/p' "$(dirname "$0")/lib.sh" >"$tmp/pod-readers"
# shellcheck disable=SC1091
. "$tmp/pod-readers"
admin=fixture remote=fixture REMOTE_LABEL=fixture mcp_secret=$marker
adminctl() {
	case "$*" in
		*" get pods "*) echo 'ns pod'; return "$rc" ;;
		*" wait "*) return "$wait_rc" ;;
		*" logs "*) cat "$state/live"; return "$rc" ;;
		*" exec "*) return "$rc" ;;
		*) return 1 ;;
	esac
}
wait_rc=0
pod_logs ns pod | require_absent "$marker"
wait_rc=1
if pod_logs ns pod >/dev/null; then exit 1; fi
wait_rc=0
rc=7
if pod_logs ns pod >/dev/null || pod_files_with_secret ns pod || privacy_pods >/dev/null; then exit 1; fi
rc=0
: >"$state/live"
if pod_logs ns pod >/dev/null; then exit 1; fi
echo "PASS: reject unready, empty or failed pod sources"

gitlab_state=$tmp gitlab_api=fixture
curl() { printf '%s' "$http_status"; return "$rc"; }
http_status=404
branch_absent /test
rc=7
if branch_absent /test; then exit 1; fi
rc=0
for http_status in 200 403 500; do
	if branch_absent /test; then exit 1; fi
done
if no_log_match 'bad' "$tmp/missing" || no_log_match 'bad' "$state/live"; then exit 1; fi
echo clean >"$state/live"
no_log_match 'bad' "$state/live"
echo bad >>"$state/live"
if no_log_match 'bad' "$state/live"; then exit 1; fi
echo "PASS: require explicit branch absence and reject failed or empty log checks"
sed -n '/^managed_pods() {/,/^}/p; /^no_managed_pods() {/,/^}/p' "$(dirname "$0")/lib.sh" >"$tmp/preflight"
# shellcheck disable=SC1091
. "$tmp/preflight"
run_sandboxes() { printf '%s' "$fixture"; return "$rc"; }
sandbox_live() { [[ $1 == Running ]]; }
fixture='' rc=7
if no_managed_pods; then exit 1; fi
rc=0
no_managed_pods
fixture=$'one Terminated\n'
no_managed_pods
fixture=$'one Running\ntwo Terminated\n'
if no_managed_pods; then exit 1; fi
echo "PASS: a failed listing cannot certify an empty pool"

# Exercise the real readers with no API credentials or cluster.
sed -n '/^default_admin() {/,/^}/p; /^run_sandboxes() {/,/^}/p; /^pod_gone() {/,/^}/p; /^manager_forgot() {/,/^}/p; /^delete_managed_pods() {/,/^}/p; /^port_free() {/,/^}/p' "$(dirname "$0")/lib.sh" >"$tmp/guards"
# shellcheck disable=SC1091
. "$tmp/guards"
adminctl() { echo kind-sandbox-dev; seq 100000; return "$rc"; }
rc=0
default_admin
rc=7
if default_admin; then exit 1; fi
curl() { return "$rc"; }
port_free loopback
for rc in 0 22 28 52; do
	if port_free loopback; then exit 1; fi
done
inventory() { echo "$fixture"; return "$rc"; }
rc=0
for fixture in '' '{}' '{"pods":null}' '{"pods":[{}]}' '{"pods":[{"id":"old","phase":"held"}]}'; do
	if manager_forgot old; then exit 1; fi
done
fixture='{"pods":[{"id":"old","phase":"failed"}]}'
manager_forgot old
fixture='{"pods":[]}'
manager_forgot old
rc=7
if manager_forgot old; then exit 1; fi
echo "PASS: read all contexts and require successful status, fresh inventory and free listener"

run=fixture
sbx() {
	if [ "$1" = DELETE ]; then touch "$tmp/deleted"; return 7; fi
	echo "$fixture"
	return "$rc"
}
fixture='{"items":[],"pagination":{"totalItems":0,"hasNextPage":false}}'
if no_managed_pods || pod_gone old || delete_managed_pods; then exit 1; fi
rc=0
no_managed_pods
pod_gone old
delete_managed_pods
for fixture in '' '{}' '{"items":[],"pagination":{"totalItems":1,"hasNextPage":true}}' '{"items":[{"id":"old"}],"pagination":{"totalItems":1,"hasNextPage":false}}'; do
	if no_managed_pods || pod_gone old || delete_managed_pods; then exit 1; fi
done
[ ! -e "$tmp/deleted" ]
fixture='{"items":[{"id":"old","status":{"state":"Running"}}],"pagination":{"totalItems":1,"hasNextPage":false}}'
if pod_gone old || delete_managed_pods; then exit 1; fi
[ -e "$tmp/deleted" ]
echo "PASS: empty, partial, invalid and failed listings, live Pod and failed deletion"

ts1=x ts2=y
lease_pod() { echo "$1"; }
sbx() {
	case "$2" in
		/live-pods) echo "$live_fixture" ;;
		*) printf '{"id":"%s","status":{"state":"Running"},"extensions":{"generation":"1"}}' "${2##*/}" ;;
	esac
	return "$rc"
}
live_fixture='{"pods":[{"sandboxId":"x","generation":1,"uid":"u1"},{"sandboxId":"y","generation":1,"uid":"u2"}]}'
printf 'ns a u1\nns b u2\n' >"$state/privacy-pods"
mcp_owners >/dev/null
rc=7
if mcp_owners >/dev/null; then exit 1; fi
rc=0
printf 'ns a u1\nns c u3\n' >"$state/privacy-pods"
if mcp_owners >/dev/null; then exit 1; fi
printf 'ns a u1\nns b u2\n' >"$state/privacy-pods"
saved=$live_fixture
for live_fixture in "${saved/u2/u1}" "${saved/1,/2,}" '{}'; do
	if mcp_owners >/dev/null; then exit 1; fi
done
adminctl() { echo u1; return "$rc"; }
pod_uid_matches ns a u1
if pod_uid_matches ns a u2; then exit 1; fi
rc=7
if pod_uid_matches ns a u1; then exit 1; fi
echo "PASS: require each owner generation in the checked UID set and reject replacements"
