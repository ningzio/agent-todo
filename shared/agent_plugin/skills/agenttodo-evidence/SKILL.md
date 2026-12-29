---
name: agenttodo-evidence
description: Verify each criterion and attach evidence to the live Node before completion.
---
Map each criterion to a check, observed result and limitations. Keep evidence in the writable Node output directory when provided, outside Git. Upload bytes before completion with upload_requirement_graph_node_evidence using task_id, node_id, attempt_id, fence, filename, content_base64, expected_size and expected_sha256. Verify the returned attachment id, size and digest. A local path alone is insufficient. When acceptance asks for evidence, completion is held until a structured evidence attachment is present. For get_attachment decode pages separately, verify chunk_sha256 and returned_bytes, follow next_offset until null and verify the assembled size and sha256.
