"""Provider-agnostic email interface."""

from __future__ import annotations

from typing import Protocol

from pydantic import BaseModel, Field


class EmailMessage(BaseModel):
    to: str
    subject: str
    text_body: str
    html_body: str | None = None
    from_addr: str | None = None
    message_id: str | None = None  # RFC 5322 Message-ID, e.g. <task-T-1-3@host>
    in_reply_to: str | None = None
    references: list[str] = Field(default_factory=list)
    idempotency_key: str | None = None


class SendResult(BaseModel):
    provider: str
    provider_msg_id: str = ""
    ok: bool = True
    error: str | None = None
    retryable: bool = False
    retry_at: str | None = None


class EmailProvider(Protocol):
    name: str

    async def send(self, msg: EmailMessage) -> SendResult: ...
