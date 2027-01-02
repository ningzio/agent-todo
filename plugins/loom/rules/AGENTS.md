# Loom safety rules

- Use only Loom tools exposed by the configured, authorized MCP connection.
  Read the live tool list before relying on an operation name or argument.
- Keep all execution calls bound to the active task, attempt, fence, and
  revision. Use idempotency keys for creation and submission operations when
  required by the tool contract.
- Treat artifact metadata as a reference. Fetch or upload bytes only through
  the authorized Loom MCP or HTTP flow, then verify size and SHA-256.
- Never place a real PAT in plugin files, MCP server environment entries,
  process arguments, or child-process environments. Do not inherit host-global
  MCP servers into an execution session.
- Preserve human approval gates. Do not use permission-bypass flags or
  unrestricted approval settings to evade them.
- A notification is not a durable result. Recover state through Loom event or
  workflow tools and avoid rerunning a committed submission after a lost reply.
