---
name: agenttodo-credentials
description: Respect credential, host and authorization boundaries throughout the assignment.
---
Respect the assigned permissions and all human gates. Do not read .env or credential files, dump environments, search for token variable names or access credential endpoints. Do not scan the filesystem or internal networks. Use only configured connections and existing authentication helpers. Never put secrets in prompts, briefs, commands, logs, commits or attachments. Stop and request clarification on unclear authorization, redaction, destructive operations or unexpected baseline conflicts. Never bypass a denial.
