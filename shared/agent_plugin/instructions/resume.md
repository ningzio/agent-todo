Resume AgentTodo task {tid} (stage: {stage}).
First call MCP tool `agent_todo.get_my_task(task_id="{tid}")` to read the latest clarification answer or review feedback.
{references}
Then address the feedback/requirements and finish by calling `agent_todo.submit_stage_result` (review requires verdict approved/changes_requested). Put reports/verification notes in summary. Save screenshots/logs in output_dir, register output_files and upload bytes as attachments. Never commit task evidence. For missing info/decisions, unclear acceptance, secret/redaction/security boundaries, unauthorized destructive operations or unexpected baseline conflicts, call `request_clarification` and STOP immediately. While blocked, never bypass boundaries or guess.
