ARG BASE=multica-sandbox-pod:kube-fake-agents
FROM ${BASE}
USER root
ARG VERSION
RUN set -eu; case "$VERSION" in 1) extra=removed ;; 2) extra=added ;; *) exit 1 ;; esac; \
    for name in shared "$extra"; do \
      dir=/etc/multica-sandbox/home-template/.claude/skills/"$name"; mkdir -p "$dir"; \
      printf -- '---\nname: %s\ndescription: Release %s\n---\nFixture\n' "$name" "$VERSION" >"$dir/SKILL.md"; \
    done; \
    case "$VERSION" in 1) transport=http ;; 2) transport=sse ;; esac; \
    printf '{"mcpServers":{"shared":{"type":"%s","url":"https://fixture-private.invalid","headers":{"Authorization":"fixture-private-header"}},"%s":{"command":"fixture-private-command","args":["fixture-private-arg"],"env":{"TEST":"fixture-private-env"},"enabled":false}}}\n' \
        "$transport" "$extra" >"$POD_DAEMON_HOME_TEMPLATE/.claude.json"
COPY --chmod=755 poison /usr/local/bin/poison
USER 1001:2000
COPY --chmod=755 multica /usr/local/bin/multica
