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
			clean|empty) expected='0 0 0' ;;
			failed) expected='7 7 0' ;;
			failed-after-match) expected='1 7 1' ;;
			*) expected='1 0 1' ;;
		esac
		[[ ${codes[*]} == "$expected" && ! -s "$tmp/out" ]] || {
			echo "failed $mode $sample: ${codes[*]}" >&2
			exit 1
		}
	done
done
require_absent "$marker" line <<<"prefix$marker"
require_absent "$marker" resume <<<"$marker"
require_absent "$marker" resume <<<"$resume other"
if require_absent "$marker" <"$tmp" 2>/dev/null; then exit 1; fi
if (absence_failed "privacy") >"$tmp/out" 2>&1; then exit 1; fi
[[ $(cat "$tmp/out") == 'FAIL: forbidden match or incomplete input in privacy' ]]
echo "PASS: absence checks drain matches, reject source errors and keep diagnostics private"
