from __future__ import annotations

from ..config import Settings
from ..db import Database
from .base import EmailProvider
from .console import ConsoleEmailProvider
from .resend import ResendEmailProvider
from .smtp import SMTPEmailProvider


def create_email_provider(settings: Settings, db: Database | None = None) -> EmailProvider:
    kind = settings.email_provider.lower()
    if kind == "resend":
        return ResendEmailProvider(
            settings.resend_api_key, settings.email_from,
            credentials=settings.parsed_resend_credentials(), db=db,
        )
    if kind == "smtp":
        return SMTPEmailProvider(
            settings.smtp_host,
            settings.smtp_port,
            settings.smtp_username,
            settings.smtp_password,
            settings.email_from,
            use_tls=settings.smtp_use_tls,
            use_ssl=settings.smtp_use_ssl,
        )
    if kind == "console":
        return ConsoleEmailProvider()
    raise ValueError(f"unknown EMAIL_PROVIDER {settings.email_provider!r}")
