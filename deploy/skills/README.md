# Runtime skill and MCP snapshots

Leave `SANDBOX_SKILL_DIR` unset until the backend supports fenced snapshot PUTs.
Use only for a uniform fleet. All pool and clean runtimes must share the
same image, HOME initialization and agent configuration. The labels and
descriptions become visible to members. Review them before enabling this.

1. In trusted release CI, resolve the exact deployed OCI manifest digest,
   build the platform CLI into the pod image and use its offline scanner. Use the same platform and architecture as the sandbox. Use
   `export.sh IMAGE@sha256:… GENERATION OUTDIR claude opencode`
   listing every served provider. The script
   starts a fresh networkless container, supplies the image's HOME template
   on tmpfs, and runs only the scanner after initialization. It assumes
   the image defaults, including OPENCODE_CONFIG. The config digest binds
   the manifest (including immutable templates) and discovery paths. For an OpenCode override, set
   `SKILL_OPENCODE_CONFIG` to the same in-image JSON path used at runtime
   (under `/etc/multica-sandbox/home-template/.config/opencode/`).
   Reproduce other discovery settings in the image before exporting. Never mount
   task storage or use a pod, service lease or daemon registration as input.
2. Check the successful export against the intended release. Distribute
   `release.json` and `inventory.json` together in a trusted read-only
   directory on **Manager only**, e.g. a projected ConfigMap directory
   for small inventories, without subPath. Only release automation may
   update it. The checksum detects torn updates. The trusted release pin
   supplies authenticity, so anyone who controls both files can publish.
3. Set `SANDBOX_SKILL_DIR` to that absolute path and `SANDBOX_PROVIDERS`
   to the exact comma-separated provider set. Use a higher positive
   generation whenever the image, config, scanner, providers or catalog
   changes. This includes enabling MCP, changing a server's transport,
   scope or enabled state, and rolling back. Upgrade the backend first,
   then Manager, then publish the combined artifact. After that, roll
   back by re-exporting both catalogs at a higher generation. The backend
   rejects skill-only replacements of combined snapshots. On rollout update
   the inventory first and replace the pin atomically last. A generation
   can never be reused with different bytes.

The scanner inventory has `image_digest`, `config_digest` and a `providers`
object keyed by provider. Each value has a boolean `supported` and a
`skills` array of native RuntimeLocalSkillSummary objects. The scanner must succeed for each provider. Explicit unsupported reports
from other trusted release tooling must have an empty array. The release pin contains both digests, the SHA-256
of the exact inventory bytes as `inventory_digest`, and integer `generation`.
The same checksum and generation cover every skill and MCP summary.
All digests use `sha256:` followed by 64 lowercase hex digits.

Each provider in a new export also has a boolean `mcp_supported` and
an array `mcp_servers`. Supported with `[]` means no configured servers.
Unsupported requires `false` and `[]`. Older artifacts omit both fields
for every provider and give no MCP information. Partial, null or mixed
inventories fail as a unit.

The offline scanner reads configuration only. It never starts or contacts
servers. Review the public metadata before distribution. At most 256
servers per provider may appear, each with a unique `name`, `transport`
(stdio, http, sse or unknown), `source` (User config or Claude Plugin ·
followed by the plugin name), and boolean `enabled`. Names use 1–128 ASCII
letters, digits, dots, underscores or hyphens. Keep credentials out of
names. Never publish config files, commands, arguments, environment
values, URLs or headers. A failed export leaves the previous pin intact.

The leader checks the pin and registered runtimes every five seconds,
refreshes successful reports every five minutes and attempts up to 20
PUTs per pass, four at a time. Failed reads and writes back off to one
minute. Look for `cannot load runtime skills` or `publish runtime skills`
in Manager logs. A 404 can indicate an older backend. Failures leave
registration, heartbeats and dispatch running. Removing the setting stops
publication and leaves the last server result intact.
