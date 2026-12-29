---
name: agenttodo-attempt
description: Start and checkpoint a fenced Requirement Node claimed by the worker.
---
First call get_my_requirement_graph_node with the assigned task_id, node_id, attempt_id, fence and worker_id. Check node.instruction, node.acceptance, permissions, approval conditions, current_delivery and prior feedback. The worker already claimed this Node. Work only within this Node’s contract. Do not claim another task, call the legacy task-level submit_stage_result or transition the root task.
If get_my_requirement_graph_node returns stale_attempt, retry that read once with the same task_id, node_id, attempt_id and fence, omitting worker_id. Use only the worker identity confirmed by the claim. If still stale or authorization is revoked, stop. Never guess identifiers or re-arm a batch.
Report concrete checkpoints with report_requirement_graph_progress using the same fenced identity and a message covering completed work, evidence and next step. Heartbeats renew the lease without a fixed run deadline. Silence can trigger a warning and a blocked attempt with the last checkpoint. Leave a recoverable checkpoint before long checks. The scheduler owns execution retries (at most two for new graphs).
