#!/usr/bin/env bash
# export.sh IMAGE@sha256:... CONFIG_DIGEST GENERATION OUTDIR SCANNER [ARG...]
# SCANNER is a release-built Linux executable. Its arguments select providers
# and output format. Only stdout is included in the inventory checksum.
set -euo pipefail
image=${1:?}
config=${2:?}
generation=${3:?}
out=${4:?}
scanner=$(realpath "${5:?}")
shift 5
[[ $image =~ @sha256:[0-9a-f]{64}$ && $config =~ ^sha256:[0-9a-f]{64}$ && $generation =~ ^[1-9][0-9]*$ && -x $scanner ]]
mkdir -p "$out"
stage=$(mktemp -d "$out/.scan.XXXXXX")
trap 'rm -rf "$stage"' EXIT
docker run --rm --network none --read-only --cap-drop ALL --security-opt=no-new-privileges \
	--tmpfs /home/pod:uid=1001,gid=2000,mode=0700 --user 1001:2000 \
	--mount "type=bind,source=$scanner,target=/scanner,readonly" \
	--entrypoint /bin/sh "$image" -eu -c '
	export HOME="$POD_DAEMON_HOME" TMPDIR="$POD_DAEMON_HOME/tmp"
	mkdir -p "$TMPDIR"
	cp -R "$POD_DAEMON_HOME_TEMPLATE"/. "$HOME"/
	skills=/etc/multica-sandbox/home-template/.claude/skills
	if [ -d "$skills" ]; then
		mkdir -p "$HOME/.claude"
		cp -R "$skills" "$HOME/.claude/skills"
	fi
	cd "$HOME"
	exec /scanner "$@"
' scan "$@" >"$stage/inventory.json"
jq -e --arg image "${image##*@}" --arg config "$config" \
	'.image_digest == $image and .config_digest == $config and (.providers | length > 0)' "$stage/inventory.json" >/dev/null
checksum=$(sha256sum "$stage/inventory.json" | cut -d' ' -f1)
printf '{"image_digest":"%s","config_digest":"%s","inventory_digest":"sha256:%s","generation":%s}\n' \
	"${image##*@}" "$config" "$checksum" "$generation" >"$stage/release.json"
mv "$stage/inventory.json" "$out/"
mv "$stage/release.json" "$out/"
