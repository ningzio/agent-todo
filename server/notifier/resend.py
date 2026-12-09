from __future__ import annotations

import asyncio
import hashlib
import logging
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

import httpx

from ..db import Database, iso, now_dt
from .base import EmailMessage, SendResult

log = logging.getLogger("agent_todo.notifier.resend")


@dataclass(frozen=True)
class ResendCredential:
    api_key: str = field(repr=False)
    from_addr: str

    @property
    def fingerprint(self) -> str:
        return hashlib.sha256(self.api_key.encode()).hexdigest()


class ResendEmailProvider:
    """Ordered Resend credentials with persistent, fingerprint-only cooldowns."""

    name = "resend"
    API_URL = "https://api.resend.com/emails"
    SHORT_COOLDOWN = timedelta(minutes=10)

    def __init__(
        self,
        api_key: str,
        default_from: str,
        client: httpx.AsyncClient | None = None,
        *,
        credentials: list[tuple[str, str]] | None = None,
        db: Database | None = None,
    ) -> None:
        self._credentials = [
            ResendCredential(key, sender)
            for key, sender in (credentials if credentials is not None else [(api_key, default_from)])
        ]
        self.default_from = default_from
        self._client = client
        self._db = db
        # Direct provider users can omit a DB; the Hub always supplies its database.
        self._health: dict[str, dict[str, Any]] = {}
        self._send_lock = asyncio.Lock()

    def _get_health(self, fingerprint: str) -> dict[str, Any]:
        if self._db is not None:
            return self._db.get_resend_key_health(fingerprint) or {}
        return self._health.get(fingerprint, {})

    def _set_health(
        self, fingerprint: str, *, status: str, cooldown_until: str | None,
        last_error_type: str | None,
    ) -> None:
        fields = dict(status=status, cooldown_until=cooldown_until, last_error_type=last_error_type)
        if self._db is not None:
            self._db.set_resend_key_health(fingerprint, **fields)
        else:
            self._health[fingerprint] = fields

    @staticmethod
    def _error_type(resp: httpx.Response) -> str:
        # Provider errors can echo credentials or mail content. Inspect only in
        # memory, and persist/log fixed categories instead of their free text.
        text = resp.text.lower()
        if resp.status_code == 429 or (
            "quota" in text and any(word in text for word in ("exceed", "reached", "limit"))
        ):
            return "quota"
        if resp.status_code >= 500:
            return "server"
        if resp.status_code in {401, 403}:
            return "authentication"
        return "request"

    async def send(self, msg: EmailMessage) -> SendResult:
        async with self._send_lock:
            client = self._client or httpx.AsyncClient(timeout=20)
            try:
                return await self._send(msg, client)
            finally:
                if self._client is None:
                    await client.aclose()

    async def _send(self, msg: EmailMessage, client: httpx.AsyncClient) -> SendResult:
        headers: dict[str, str] = {}
        if msg.message_id:
            headers["Message-ID"] = msg.message_id
        if msg.in_reply_to:
            headers["In-Reply-To"] = msg.in_reply_to
        if msg.references:
            headers["References"] = " ".join(msg.references)
        payload: dict = {
            "to": [msg.to],
            "subject": msg.subject,
            "text": msg.text_body,
            "headers": headers,
        }
        if msg.html_body:
            payload["html"] = msg.html_body

        retry_times: list[datetime] = []
        previous: tuple[int, str] | None = None
        last_error = "all keys cooling down"
        for index, credential in enumerate(self._credentials, start=1):
            health = self._get_health(credential.fingerprint)
            now = now_dt().astimezone(timezone.utc)
            until = health.get("cooldown_until")
            if until and datetime.fromisoformat(until) > now:
                retry_times.append(datetime.fromisoformat(until))
                previous = (index, health["last_error_type"])
                continue

            if previous:
                log.warning(
                    "Resend switching to key %d: previous_key=%d reason=%s",
                    index, previous[0], previous[1],
                )
            request_headers = {"Authorization": f"Bearer {credential.api_key}"}
            if msg.idempotency_key:
                request_headers["Idempotency-Key"] = msg.idempotency_key
            try:
                resp = await client.post(
                    self.API_URL,
                    json={**payload, "from": msg.from_addr or credential.from_addr},
                    headers=request_headers,
                )
            except httpx.HTTPError:
                error_type = "network"
                last_error = "resend network error"
            else:
                if 200 <= resp.status_code < 300:
                    # Any 2xx is accepted: do not resend if its JSON is malformed.
                    try:
                        body = resp.json()
                    except ValueError:
                        body = {}
                    provider_id = body.get("id", "") if isinstance(body, dict) else ""
                    self._set_health(
                        credential.fingerprint, status="healthy", cooldown_until=None,
                        last_error_type=health.get("last_error_type"),
                    )
                    return SendResult(
                        provider=self.name,
                        provider_msg_id=provider_id if isinstance(provider_id, str) else "",
                    )
                error_type = self._error_type(resp)
                last_error = f"resend {resp.status_code}: {error_type}"

            now = now_dt().astimezone(timezone.utc)
            retry_at = (
                (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
                if error_type == "quota" else now + self.SHORT_COOLDOWN
            )
            self._set_health(
                credential.fingerprint, status="cooling_down", cooldown_until=iso(retry_at),
                last_error_type=error_type,
            )
            retry_times.append(retry_at)
            previous = (index, error_type)
            log.warning(
                "Resend key %d cooling down: reason=%s cooldown_until=%s",
                index, error_type, iso(retry_at),
            )

        return SendResult(
            provider=self.name, ok=False, retryable=True,
            error=f"resend pool unavailable: {last_error}",
            retry_at=iso(min(retry_times)) if retry_times else iso(now_dt() + self.SHORT_COOLDOWN),
        )
