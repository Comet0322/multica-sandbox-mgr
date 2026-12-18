#!/usr/bin/env bash
# export.sh IMAGE@sha256:... GENERATION OUTDIR PROVIDER...
set -euo pipefail
image=${1:?}
generation=${2:?}
out=${3:?}
shift 3
[[ $image =~ @sha256:[0-9a-f]{64}$ && $generation =~ ^[1-9][0-9]*$ && $# -gt 0 ]]
env_args=()
if [[ -n ${SKILL_OPENCODE_CONFIG:-} ]]; then
	[[ $SKILL_OPENCODE_CONFIG =~ ^/etc/multica-sandbox/home-template/[.]config/opencode/[a-zA-Z0-9_-]+[.]json$ ]]
	env_args+=(--env "OPENCODE_CONFIG=$SKILL_OPENCODE_CONFIG")
fi
mkdir -p "$out"
stage=$(mktemp -d "$out/.scan.XXXXXX")
trap 'rm -rf "$stage"' EXIT
# The template and config files are part of the immutable image. Bind the
# config pin to the image and the discovery settings used by this exporter.
run() {
	docker run --rm --network none --read-only --cap-drop ALL --security-opt=no-new-privileges \
		--tmpfs /home/pod:uid=1001,gid=2000,mode=0700 --user 1001:2000 \
		"${env_args[@]}" --entrypoint /bin/sh "$image" -eu -c '
		export HOME="$POD_DAEMON_HOME" TMPDIR="$POD_DAEMON_HOME/tmp"
		mkdir -p "$TMPDIR"
		cp -R "$POD_DAEMON_HOME_TEMPLATE"/. "$HOME"/
		skills=/etc/multica-sandbox/home-template/.claude/skills
		if [ -d "$skills" ]; then
			mkdir -p "$HOME/.claude"
			cp -R "$skills" "$HOME/.claude/skills"
		fi
		cd "$HOME"
		[ -z "${OPENCODE_CONFIG:-}" ] || [ -r "$OPENCODE_CONFIG" ]
		if [ "$1" = --config ]; then
			printf "%s\\n" "$2" "$HOME" "$POD_DAEMON_HOME_TEMPLATE" "$skills" "${OPENCODE_CONFIG:-}"
			exit
		fi
		exec /usr/local/bin/multica daemon export-local-skills --provider "$1"
	' scan "$@"
}
config=$(run --config "${image##*@}" | sha256sum | cut -d' ' -f1)
for provider in "$@"; do
	[[ $provider =~ ^[a-z0-9][a-z0-9_-]*$ && ! -e "$stage/$provider.scan" ]]
	run "$provider" >"$stage/$provider.scan"
	jq -es --arg p "$provider" '
		if length == 1 and .[0].supported == true and (.[0].skills | type == "array") and
		   all(.[0].skills[]; .provider == $p) then {($p): .[0]} else error("incomplete scan") end
	' "$stage/$provider.scan" >"$stage/$provider.result"
done
jq -s --arg image "${image##*@}" --arg config "sha256:$config" \
	'{image_digest:$image,config_digest:$config,providers:add}' "$stage"/*.result >"$stage/inventory.json"
checksum=$(sha256sum "$stage/inventory.json" | cut -d' ' -f1)
printf '{"image_digest":"%s","config_digest":"sha256:%s","inventory_digest":"sha256:%s","generation":%s}\n' \
	"${image##*@}" "$config" "$checksum" "$generation" >"$stage/release.json"
mv "$stage/inventory.json" "$out/"
mv "$stage/release.json" "$out/"
