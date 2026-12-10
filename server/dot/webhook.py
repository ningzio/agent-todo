"""MCP Events webhook signing and SSRF-safe HTTPS delivery."""
from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import http.client
import ipaddress
import inspect
import json
import secrets
import socket
import ssl
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable
from urllib.parse import SplitResult, urlsplit, urlunsplit

MAX_EVENT_BYTES = 256 * 1024
MAX_RESPONSE_BYTES = 64 * 1024
CALLBACK_TIMEOUT_SECONDS = 10
MIN_SECRET_BYTES = 24
MAX_SECRET_BYTES = 64


class WebhookError(Exception):
    def __init__(self, reason: str, *, retryable: bool = False, status_code: int | None = None):
        super().__init__(reason)
        self.reason = reason
        self.retryable = retryable
        self.status_code = status_code


@dataclass(frozen=True)
class WebhookResponse:
    status_code: int
    body: bytes = b""


def validate_callback_url(value: str) -> SplitResult:
    if (not value or len(value) > 4096 or any(ord(char) < 32 or char.isspace() for char in value)):
        raise WebhookError("invalid_callback_url")
    try:
        parsed = urlsplit(value)
        port = parsed.port
    except ValueError:
        raise WebhookError("invalid_callback_url") from None
    if (parsed.scheme != "https" or not parsed.hostname or parsed.username is not None
            or parsed.password is not None or parsed.fragment or port == 0):
        raise WebhookError("invalid_callback_url")
    return parsed


def decode_signing_secret(secret: str) -> bytes:
    if not isinstance(secret, str) or not secret.startswith("whsec_"):
        raise WebhookError("invalid_signing_secret")
    try:
        key = base64.b64decode(secret[6:], validate=True)
    except (ValueError, base64.binascii.Error):
        raise WebhookError("invalid_signing_secret") from None
    if not MIN_SECRET_BYTES <= len(key) <= MAX_SECRET_BYTES:
        raise WebhookError("invalid_signing_secret")
    return key


def encode_event(event: dict) -> bytes:
    try:
        body = json.dumps(event, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
    except (TypeError, ValueError):
        raise WebhookError("invalid_event_payload") from None
    if len(body) > MAX_EVENT_BYTES:
        raise WebhookError("payload_too_large", status_code=413)
    return body


def _signature(secret: str, webhook_id: str, timestamp: str, body: bytes) -> str:
    key = decode_signing_secret(secret)
    signed = webhook_id.encode("utf-8") + b"." + timestamp.encode("ascii") + b"." + body
    digest = hmac.digest(key, signed, hashlib.sha256)
    return "v1," + base64.b64encode(digest).decode("ascii")


def signed_headers(subscription_id: str, webhook_id: str, body: bytes,
                   secrets_to_sign: list[str]) -> dict[str, str]:
    timestamp = str(int(time.time()))
    signatures = [_signature(secret, webhook_id, timestamp, body) for secret in secrets_to_sign]
    if not signatures:
        raise WebhookError("missing_signing_secret")
    return {
        "Content-Type": "application/json",
        "webhook-id": webhook_id,
        "webhook-timestamp": timestamp,
        "webhook-signature": " ".join(signatures),
        "X-MCP-Subscription-Id": subscription_id,
    }


def _resolve_public_addresses(host: str, port: int) -> tuple[str, ...]:
    try:
        records = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    except OSError:
        raise WebhookError("callback_dns_failed", retryable=True) from None
    addresses: list[str] = []
    for record in records:
        address = record[4][0]
        try:
            parsed = ipaddress.ip_address(address)
        except ValueError:
            raise WebhookError("callback_dns_failed", retryable=True) from None
        if not parsed.is_global:
            raise WebhookError("callback_destination_not_public")
        normalized = str(parsed)
        if normalized not in addresses:
            addresses.append(normalized)
    if not addresses:
        raise WebhookError("callback_dns_failed", retryable=True)
    return tuple(addresses)


class _PinnedHTTPSConnection(http.client.HTTPSConnection):
    def __init__(self, host: str, port: int, addresses: tuple[str, ...], timeout: int):
        super().__init__(host, port, timeout=timeout, context=ssl.create_default_context())
        self.addresses = addresses

    def connect(self) -> None:
        failures = []
        for address in self.addresses:
            try:
                sock = socket.create_connection((address, self.port), self.timeout)
                self.sock = self._context.wrap_socket(sock, server_hostname=self.host)
                return
            except OSError as exc:
                failures.append(exc)
        raise OSError("unable to connect to validated callback address") from (failures[-1] if failures else None)


def _safe_post(url: str, body: bytes, headers: dict[str, str]) -> WebhookResponse:
    parsed = validate_callback_url(url)
    host = parsed.hostname or ""
    port = parsed.port or 443
    addresses = _resolve_public_addresses(host, port)
    authority_host = f"[{host}]" if ":" in host else host
    authority = authority_host if port == 443 else f"{authority_host}:{port}"
    request_target = urlunsplit(("", "", parsed.path or "/", parsed.query, ""))
    request_headers = {**headers, "Host": authority, "Connection": "close"}
    connection = _PinnedHTTPSConnection(host, port, addresses, CALLBACK_TIMEOUT_SECONDS)
    try:
        connection.request("POST", request_target, body=body, headers=request_headers)
        response = connection.getresponse()
        response_body = response.read(MAX_RESPONSE_BYTES + 1)
        if len(response_body) > MAX_RESPONSE_BYTES:
            response_body = response_body[:MAX_RESPONSE_BYTES]
        return WebhookResponse(response.status, response_body)
    except WebhookError:
        raise
    except Exception:
        raise WebhookError("callback_unreachable", retryable=True) from None
    finally:
        connection.close()


def _classify_status(status_code: int) -> WebhookError:
    if 300 <= status_code < 400:
        return WebhookError("callback_redirect_blocked", status_code=status_code)
    if status_code == 410:
        return WebhookError("callback_gone", status_code=status_code)
    if status_code == 413:
        return WebhookError("payload_too_large", status_code=status_code)
    retryable = status_code in {408, 425, 429} or status_code >= 500
    return WebhookError("callback_http_error", retryable=retryable, status_code=status_code)


class DotWebhookClient:
    def __init__(self, transport: Callable[[str, bytes, dict[str, str]], WebhookResponse] | None = None):
        self.transport = transport

    async def _post(self, url: str, body: bytes, headers: dict[str, str]) -> WebhookResponse:
        validate_callback_url(url)
        try:
            if self.transport is None:
                return await asyncio.wait_for(
                    asyncio.to_thread(_safe_post, url, body, headers),
                    timeout=CALLBACK_TIMEOUT_SECONDS + 2,
                )
            result = self.transport(url, body, headers)
            if inspect.isawaitable(result):
                result = await result
            return result
        except WebhookError:
            raise
        except Exception:
            raise WebhookError("callback_unreachable", retryable=True) from None

    async def verify_callback(self, subscription_id: str, url: str, secret: str) -> None:
        decode_signing_secret(secret)
        challenge = secrets.token_urlsafe(32)
        body = json.dumps({"type": "verification", "challenge": challenge},
                          separators=(",", ":")).encode("utf-8")
        webhook_id = "msg_verification_" + secrets.token_hex(16)
        headers = signed_headers(subscription_id, webhook_id, body, [secret])
        response = await self._post(url, body, headers)
        if not 200 <= response.status_code < 300:
            raise _classify_status(response.status_code)
        try:
            result = json.loads(response.body)
        except (ValueError, UnicodeDecodeError):
            raise WebhookError("challenge_failed") from None
        received = result.get("challenge") if isinstance(result, dict) else None
        if not isinstance(received, str) or not hmac.compare_digest(received, challenge):
            raise WebhookError("challenge_failed")

    async def deliver(self, subscription: dict, event: dict) -> WebhookResponse:
        if subscription.get("delivery_mode") != "webhook":
            raise WebhookError("local_delivery")
        body = encode_event(event)
        webhook_id = event.get("eventId")
        if not isinstance(webhook_id, str) or not webhook_id:
            raise WebhookError("invalid_event_payload")
        signing_secrets = [subscription.get("signing_secret")]
        previous = subscription.get("previous_signing_secret")
        if previous and subscription.get("previous_secret_expires_at", "") > datetime.now(timezone.utc).isoformat():
            signing_secrets.append(previous)
        if not signing_secrets[0]:
            raise WebhookError("missing_signing_secret")
        headers = signed_headers(subscription["id"], webhook_id, body, signing_secrets)
        response = await self._post(subscription["callback_url"], body, headers)
        if not 200 <= response.status_code < 300:
            raise _classify_status(response.status_code)
        return response
