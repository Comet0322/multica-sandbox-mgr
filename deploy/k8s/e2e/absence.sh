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
