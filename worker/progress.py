"""Real-time subprocess line streaming and throttled worker progress reporter."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Callable
from typing import Any

log = logging.getLogger("agent_todo.worker.progress")


def one_line(text: str, max_len: int = 180) -> str:
    """Collapse whitespace/newlines into a single bounded line."""
    clean = " ".join((text or "").split())
    if len(clean) <= max_len:
        return clean
    return clean[: max_len - 1].rstrip() + "…"


async def iter_stream_lines(
    stream: asyncio.StreamReader,
    *,
    chunk_size: int = 65536,
    max_line_bytes: int = 2 * 1024 * 1024,
) -> AsyncIterator[str]:
    """Read lines from an asyncio StreamReader without hitting 64 KiB readline limits."""
    buf = bytearray()
    oversized = False
    while True:
        chunk = await stream.read(chunk_size)
        if not chunk:
            if buf and not oversized:
                yield bytes(buf).decode("utf-8", errors="replace")
            break

        start = 0
        while True:
            nl = chunk.find(b"\n", start)
            if nl == -1:
                tail = chunk[start:]
                if not oversized:
                    if len(buf) + len(tail) > max_line_bytes:
                        oversized = True
                        buf.clear()
                    else:
                        buf.extend(tail)
                break

            part = chunk[start:nl]
            if oversized:
                oversized = False
                buf.clear()
            elif len(buf) + len(part) > max_line_bytes:
                buf.clear()
            else:
                if buf:
                    buf.extend(part)
                    raw_line = bytes(buf)
                    buf.clear()
                else:
                    raw_line = part
                yield raw_line.decode("utf-8", errors="replace")
            start = nl + 1


class ProgressReporter:
    """Coalesces and throttles live agent output events to the Hub API."""

    def __init__(
        self,
        hub: Any,
        *,
        task_id: str,
        worker_id: str,
        stage: str | None = None,
        interval_sec: float = 15.0,
        clock: Callable[[], float] | None = None,
    ) -> None:
        self.hub = hub
        self.task_id = task_id
        self.worker_id = worker_id
        self.stage = stage
        self.interval_sec = max(0.0, float(interval_sec))
        self._clock = clock or time.monotonic

        self._wakeup = asyncio.Event()
        self._pending_msg: str | None = None
        self._pending_kind: str | None = None
        self._last_sent_at: float | None = None
        self._last_sent_msg: str | None = None
        self._stopped = False
        self._task: asyncio.Task[None] | None = None

    def start(self) -> None:
        if self._task is None and not self._stopped:
            self._task = asyncio.create_task(
                self._run(), name=f"progress-{self.task_id}"
            )

    def emit(self, message: str, kind: str | None = None) -> None:
        if self._stopped:
            return
        clean = one_line(message, max_len=240)
        if not clean:
            return
        self._pending_msg = clean
        self._pending_kind = kind
        self._wakeup.set()

    async def _run(self) -> None:
        try:
            while not self._stopped:
                await self._wakeup.wait()
                self._wakeup.clear()
                if self._stopped:
                    break

                if self._last_sent_at is not None and self.interval_sec > 0:
                    remaining = self.interval_sec - (self._clock() - self._last_sent_at)
                    if remaining > 0:
                        await asyncio.sleep(remaining)
                if self._stopped:
                    break

                msg = self._pending_msg
                kind = self._pending_kind
                self._pending_msg = None
                self._pending_kind = None
                if not msg or msg == self._last_sent_msg:
                    continue

                self._last_sent_at = self._clock()
                try:
                    await self.hub.report_progress(
                        self.task_id,
                        worker_id=self.worker_id,
                        message=msg,
                        stage=self.stage,
                        event_kind=kind,
                    )
                    self._last_sent_msg = msg
                except asyncio.CancelledError:
                    raise
                except Exception as exc:  # noqa: BLE001
                    log.debug(
                        "progress report failed for %s: %s", self.task_id, exc
                    )
        except asyncio.CancelledError:
            raise

    async def stop(self) -> None:
        self._stopped = True
        self._wakeup.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
