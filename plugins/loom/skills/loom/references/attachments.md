# Loom artifact references and transfer

## Reference shape

Treat an artifact reference as metadata used for discovery and authorization.
Carry the values returned by Loom without changing them:

- `artifact_id`
- SHA-256 digest
- byte size
- media type

Check that the task, project, and owner context grants access before reading
or writing bytes. Do not guess an artifact identifier or construct a download
URL.

## HTTP transfer

When Loom returns a direct HTTP transfer instruction or signed URL, use that
exact instruction for the matching artifact and operation. Keep authentication
in the authorized Loom flow. Do not put PATs in a plugin, command-line
argument, `mcpServers.*.env`, or child-process environment. Do not log signed
URLs or authorization headers in reports.

After transfer, compare the actual byte count and SHA-256 with the reference.
If either differs, stop using that content and report the mismatch.

## Chunked transfer

Use the artifact read or write tools present in the live MCP tool list. T-860
specifies chunked operations with `offset` and `length`, but its task
description does not define final artifact tool names. Do not guess them.

For a read, request the next range using the returned offset or the documented
next offset until the server indicates there is no more data. Reassemble bytes
in order and verify the final size and digest. For a write, retain the exact
artifact and transfer identity, send each range once as specified, and verify
the final receipt before reporting success.

## Worker directories

- Pre-pulled task inputs belong under `.loom/inputs/` in the task workspace.
- Files produced for upload belong under `.loom/outputs/`.
- Keep the artifact reference and transfer receipt associated with the task.
- Do not claim an output was uploaded based only on its presence on disk.
