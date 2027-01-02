# Loom plugin

This package provides the Loom skill and persistent safety rules. The bundled
MCP configuration is intentionally an empty, valid placeholder until the
T-860 endpoint and the approved per-attempt credential proxy are available.
Configure only the transport documented by the final Loom release. Do not put
PATs in this package, MCP server environment entries, process arguments, or
child-process environments.

The plugin can be loaded from this checkout through the root
`.agents/plugins.json` manifest. For Dot upload or offline validation, run
`scripts/package-loom-plugin.sh [output.zip]`. The archive contains the plugin
contents at its root, including `plugin.json`.

See `COMPATIBILITY.md` for the current integration limits and validation
status. The Mac `agy plugin validate` check is pending a follow-up task on the
published attempt branch.
