# Compatibility and current limits

## Supported package layout

- Native Antigravity plugin manifest at `plugin.json`.
- MCP configuration at `mcp_config.json`, with no `variables` declarations.
- Rules at `rules/AGENTS.md` and the skill at `skills/loom/SKILL.md`.
- Skill references are bundled under `skills/loom/references/` and linked from
  the skill for progressive disclosure.
- Repository discovery uses `.agents/plugins.json` with `./plugins`. The
  downloadable archive is rooted at the contents of `plugins/loom/` so it can
  be uploaded or extracted as a standalone plugin directory.

## MCP setup

`mcp_config.json` currently contains an empty `mcpServers` object. T-860 is
blocked pending an approved isolated test setup, so its final MCP endpoint
and the per-attempt credential proxy contract are not yet available on this
baseline. The placeholder avoids guessing an endpoint or placing credentials
in a plugin. It also avoids declaring Antigravity `variables`, which would
leave an installed plugin disabled pending interactive configuration.

After T-860 publishes its final tool surface, review its server endpoint and
authentication instructions before changing this file. Do not inherit a
machine-wide MCP configuration automatically. Do not place a real PAT in this
package, in `mcpServers.*.env`, or in a child process argument or environment.

## Validation status

The package script and archive contents are checked locally on this branch.
The real-device `agy plugin validate` check on Mac with agy 1.5.25 has not been
run here. Wally is expected to dispatch that follow-up against the pushed
attempt branch. This package does not claim that check passed.
