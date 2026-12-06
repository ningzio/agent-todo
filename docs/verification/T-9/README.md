# T-9 dashboard refresh verification

Verified on December 6, 2026. Baseline: `ac92ef1`; the T-8 redesign was not present
in this task's base. The implementation uses the existing Tailwind slate palette,
border, radius, spacing and button typography.

The refresh button requests the existing `/api/ui/overview` endpoint with
`cache: "no-store"`, updating both tasks and workers. Only those two data regions
are replaced. The header and modal DOM remain intact, including an open task
detail or unsaved task form. This baseline has no filter controls; refresh does
not reset the existing application state.

While a request is running, the button is disabled, its label becomes `刷新中`,
and its SVG rotates (respecting reduced-motion preferences). The adjacent local
`HH:MM:SS` timestamp changes only after a successful update. Errors appear in an
inline alert; previously loaded data and the successful timestamp are retained.

## Checks

- `uv run pytest -v`: **65 passed, 1 skipped**. The skip is the existing optional
  Antigravity SDK check on a host without that SDK.
- Playwright Chromium: **passed at 1440 × 1000 and 390 × 1000**. Checks cover
  tasks and worker status updates, loading/disabled state, duplicate-request
  coalescing, unchanged detail DOM, unsaved form values and focus, timestamp
  behavior, HTTP/network/malformed-data errors, retry after initial failure,
  automatic polling, polling paused for modals, and expired-login recovery.
- Refreshes cause no document navigation. Assertions check document width and
  button content width, and the screenshots were visually inspected for clipping,
  wrapping and overflow. On mobile, the refresh/timestamp pair occupies its own
  row; individual button labels stay on one line.
- No API, MCP, data-model or Python dependency changes.

The browser check serves the real dashboard HTML locally and intercepts API
requests with synthetic tasks and workers. It does not contact the production
dashboard or use real credentials.

```bash
uv run --with playwright python -m playwright install chromium
uv run --with playwright python tests/browser/dashboard_refresh.py --screenshots /tmp/agent-todo-T-9
```

Before editing the baseline, the same script's `--baseline` option captured the
two before screenshots. Playwright remains an optional QA dependency supplied by
`uv run --with`; it is not added to server/worker dependencies.

## Screenshots

| Width | Before | After |
| --- | --- | --- |
| 1440 | [Before](before-1440.png) | [After](after-1440.png) |
| 390 | [Before](before-390.png) | [After](after-390.png) |

Additional mobile states: [refresh in progress](loading-390.png),
[visible network failure retaining prior data](failure-390.png).
