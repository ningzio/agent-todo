from __future__ import annotations

import logging

from .base import EmailMessage, SendResult

log = logging.getLogger("agent_todo.email")


class ConsoleEmailProvider:
    """Logs the email instead of sending it (dev / default)."""

    name = "console"

    def __init__(self) -> None:
        self.sent: list[EmailMessage] = []

    async def send(self, msg: EmailMessage) -> SendResult:
        self.sent.append(msg)
        log.info(
            "[console-email] to=%s subject=%s in_reply_to=%s\n%s",
            msg.to,
            msg.subject,
            msg.in_reply_to,
            msg.text_body,
        )
        return SendResult(provider=self.name, provider_msg_id=msg.message_id or "console")
