from __future__ import annotations

import httpx

from .base import EmailMessage, SendResult


class ResendEmailProvider:
    """Sends through the Resend HTTPS API (port 443; avoids blocked SMTP ports)."""

    name = "resend"
    API_URL = "https://api.resend.com/emails"

    def __init__(
        self,
        api_key: str,
        default_from: str,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.api_key = api_key
        self.default_from = default_from
        self._client = client

    async def send(self, msg: EmailMessage) -> SendResult:
        headers: dict[str, str] = {}
        if msg.message_id:
            headers["Message-ID"] = msg.message_id
        if msg.in_reply_to:
            headers["In-Reply-To"] = msg.in_reply_to
        if msg.references:
            headers["References"] = " ".join(msg.references)
        payload: dict = {
            "from": msg.from_addr or self.default_from,
            "to": [msg.to],
            "subject": msg.subject,
            "text": msg.text_body,
            "headers": headers,
        }
        if msg.html_body:
            payload["html"] = msg.html_body
        try:
            client = self._client or httpx.AsyncClient(timeout=20)
            try:
                resp = await client.post(
                    self.API_URL,
                    json=payload,
                    headers={"Authorization": f"Bearer {self.api_key}"},
                )
            finally:
                if self._client is None:
                    await client.aclose()
        except httpx.HTTPError as e:
            return SendResult(provider=self.name, ok=False, error=f"http error: {e}")
        if resp.status_code >= 300:
            return SendResult(
                provider=self.name,
                ok=False,
                error=f"resend {resp.status_code}: {resp.text[:300]}",
            )
        return SendResult(provider=self.name, provider_msg_id=resp.json().get("id", ""))
