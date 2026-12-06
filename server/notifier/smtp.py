from __future__ import annotations

from email.message import EmailMessage as MimeMessage
from email.utils import make_msgid

import aiosmtplib

from .base import EmailMessage, SendResult


class SMTPEmailProvider:
    """Plain SMTP: STARTTLS (587) or implicit TLS (465). For a self-hosted MTA later."""

    name = "smtp"

    def __init__(
        self,
        host: str,
        port: int,
        username: str,
        password: str,
        default_from: str,
        use_tls: bool = True,
        use_ssl: bool = False,
    ) -> None:
        self.host, self.port = host, port
        self.username, self.password = username, password
        self.default_from = default_from
        self.use_tls, self.use_ssl = use_tls, use_ssl

    def build_mime(self, msg: EmailMessage) -> MimeMessage:
        m = MimeMessage()
        m["From"] = msg.from_addr or self.default_from
        m["To"] = msg.to
        m["Subject"] = msg.subject
        m["Message-ID"] = msg.message_id or make_msgid()
        if msg.in_reply_to:
            m["In-Reply-To"] = msg.in_reply_to
        if msg.references:
            m["References"] = " ".join(msg.references)
        m.set_content(msg.text_body)
        if msg.html_body:
            m.add_alternative(msg.html_body, subtype="html")
        return m

    async def send(self, msg: EmailMessage) -> SendResult:
        mime = self.build_mime(msg)
        try:
            await aiosmtplib.send(
                mime,
                hostname=self.host,
                port=self.port,
                username=self.username or None,
                password=self.password or None,
                use_tls=self.use_ssl,
                start_tls=self.use_tls and not self.use_ssl,
            )
        except Exception as e:  # noqa: BLE001 - surface any transport error
            return SendResult(provider=self.name, ok=False, error=str(e))
        return SendResult(provider=self.name, provider_msg_id=mime["Message-ID"])
