# Osaka Codex pilot

Existing workers use `codex_provider = "exec"`. Keep the Osaka and Mac CPA
defaults during evaluation. The optional transport supports only Codex CLI
0.174.0 and gpt-6.3-astra. Use a dedicated operator-provisioned Codex home
outside checkouts, task scratch and the default Codex home. The operator
provides the keyruo provider's server-side authentication there. Never put
provider credentials in worker TOML, command arguments, task text or evidence.
The worker fixes the Responses base URL to https://api.keyruo.com/v1 and
does not read or copy authentication files. Configure no additional MCP
servers or permission overrides in the pilot home.

Example top-level settings for an isolated worker after operator approval

```toml
codex_provider = "keyruo"
keyruo_codex_home = "/srv/agent-todo/pilot-codex"
keyruo_task_ids = ["T-example"]
```

Only fresh Codex attempts with an exact task ID and explicit matching model
enter the pilot. An allowlisted graph ID covers every eligible Codex Node,
so use single-stage tasks for the canary. Existing exec threads stay on exec.
Each attempt owns a stdio process group and a single thread, keeping concurrent
tasks, cancellation and crashes independent. A new attempt can resume the same
task and stage in the pilot home. The daemon retains its normal claim, timeout,
publication and finalization responsibilities. A failed turn never triggers
automatic cross-provider replay. Check for partial writes before retrying.

The worker compares the initialize identity and thread policy before sending
the prompt. Codex handles in-sandbox actions and authorized automatic review.
The worker declines residual approval and elicitation requests, returns no
user answers and fails on unknown requests. Run
`uv run pytest -vs tests/test_app_server*.py` on the pinned host before
enabling. Both integration tests must run. A skip is insufficient for rollout.
The generated complete schema digest pins the reviewed protocol. For upgrades,
review the schema and rerun policy, shell, resume, cancellation and failure
tests before changing the pin.

## Bounded evaluation and rollback

1. Wally verifies the isolated route and sets an upstream hard request budget
   of at most 20 minus all previously spent validation calls. Count every
   request including probes, tool continuations, failures and retries. Disable
   Hub retries and use concurrency one. A task allowlist does not cap requests.
   Stop if a reliable request count or quota is unavailable.
2. Run one minimal question and one scratch file check first. Verify the file,
   terminal state, Hub MCP availability, interruption and child cleanup. Only
   then admit a few equivalent low-risk tasks one at a time within the balance.
3. Record task, attempt, provider, version, outcome, error class, elapsed
   seconds, request count and usage. Use the worker log and session reference
   fields `elapsed_sec`, `item_counts` and `token_usage`. The latter carries
   the last response and cumulative thread totals. Subtract the prior total
   on resume. Missing usage is unknown. Include aborted attempts from the log.
   Compare successes / attempts, median and worst elapsed time, cumulative
   input, cached input, output and total tokens per successful task with
   matched CPA tasks using the same model and workload. Check remaining quota.
4. Stop on a provider block, version/schema drift, policy mismatch, exec
   regression, runaway usage or the request ceiling. Drain the pilot and set
   `codex_provider = "exec"` for the next operator-controlled start. This
   restores CPA with a fresh full prompt for old pilot sessions. Keep Mac
   unchanged. Wally owns rollout after independent review and measured comparison.
