# Runtime skill snapshots

Leave `SANDBOX_SKILL_DIR` unset until the backend supports fenced snapshot PUTs.
Use only for a uniform fleet. All pool and clean runtimes must share the
same image, HOME initialization and agent configuration. The labels and
descriptions become visible to members. Review them before enabling this.

1. In trusted release CI, resolve the exact deployed OCI manifest digest,
   pin the effective config digest and build the platform's Linux offline
   scanner. Use the same platform and architecture as the sandbox. Use
   `export.sh IMAGE@sha256:… CONFIG_DIGEST GENERATION OUTDIR SCANNER [ARG...]`
   with the scanner's JSON export arguments for every provider. The script
   starts a fresh networkless container, supplies the image's HOME template
   on tmpfs, and runs only the scanner after initialization. It assumes
   the image defaults, including OPENCODE_CONFIG. For overrides, reproduce
   the effective immutable configuration in the exporter first. Never mount
   task storage or use a pod, service lease or daemon registration as input.
2. Check the successful export against the intended release. Distribute
   `release.json` and `inventory.json` together in a trusted read-only
   directory on **Manager only**, e.g. a projected ConfigMap directory
   for small inventories, without subPath. Only release automation may
   update it. The checksum detects torn updates. The trusted release pin
   supplies authenticity, so anyone who controls both files can publish.
3. Set `SANDBOX_SKILL_DIR` to that absolute path and `SANDBOX_PROVIDERS`
   to the exact comma-separated provider set. Use a positive increasing
   generation for each change, including a rollback. On rollout update
   the inventory first and replace the pin atomically last. A generation
   can never be reused with different bytes.

The scanner inventory has `image_digest`, `config_digest` and a `providers`
object keyed by provider. Each value has a boolean `supported` and a
`skills` array of name and description summaries. An unsupported provider
must have an empty array. The release pin contains both digests, the SHA-256
of the exact inventory bytes as `inventory_digest`, and integer `generation`.
All digests use `sha256:` followed by 64 lowercase hex digits.

The leader checks the pin and registered runtimes every five seconds,
refreshes successful reports every five minutes and attempts up to 20
PUTs per pass, four at a time. Failed reads and writes back off to one
minute. Look for `cannot load runtime skills` or `publish runtime skills`
in Manager logs. A 404 can indicate an older backend. Failures leave
registration, heartbeats and dispatch running. Removing the setting stops
publication and leaves the last server result intact.
