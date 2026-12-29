---
name: agenttodo-brief
description: Give each child enough information to work without the parent session.
---
Each child needs a self-contained instruction and measurable acceptance. State the goal, exact input and scope, allowed paths, exclusions, dependencies, checks, expected result and evidence to return. Include essential facts directly. Task IDs, chats, parent scratch paths and links alone are insufficient. Refer to accessible attachments by id and hash. Assign explicit permissions and a reachable route. For example, adapt this independent reader only when Cue is authorized:
```json
{"node_key":"inspect","permission_mode":"readonly","required_permissions":["task.claim","task.submit","code.read"],"legacy_stage_config":{"name":"inspect","role":"reviewer","default_executor":"cue"},"instruction":"Read README.md at the bound checkpoint. Check whether the install section names Python 3.12. Leave the checkout unchanged.","acceptance":"Report the heading, observed Python version or absence, and the checked commit."}
```
