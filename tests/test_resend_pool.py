from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
import pytest

from server.config import Settings
from server.db import Database, iso
from server.notifier.base import EmailMessage
from server.notifier.factory import create_email_provider
from server.notifier.resend import ResendEmailProvider

KEYS = ["re_test_first_not_a_secret", "re_test_second_not_a_secret"]
SENDERS = ["first@example.test", "second@other.test"]
START = datetime(2026, 12, 9, 12, 34, 56, tzinfo=timezone.utc)


def fingerprint(key):
    return hashlib.sha256(key.encode()).hexdigest()


def message():
    return EmailMessage(
        to="recipient@example.test", subject="private subject", text_body="private body",
        message_id="<notification@todo.test>", in_reply_to="<root@todo.test>",
        references=["<root@todo.test>"], idempotency_key="agent-todo/test-event",
    )


def pool(db, client):
    return ResendEmailProvider(
        "ignored-legacy-key", SENDERS[0], client=client,
        credentials=list(zip(KEYS, SENDERS)), db=db,
    )


def test_resend_environment_pool_precedes_legacy_and_maps_senders(monkeypatch):
    monkeypatch.setenv("RESEND_API_KEY", "ignored-legacy-key")
    monkeypatch.setenv("RESEND_API_KEYS", f" {KEYS[0]} , {KEYS[1]} ")
    monkeypatch.setenv("RESEND_FROM_ADDRESSES", f" , {SENDERS[1]} ")
    settings = Settings(email_from=SENDERS[0], _env_file=None)
    assert settings.parsed_resend_credentials() == list(zip(KEYS, SENDERS))
    assert all(key not in repr(settings) for key in KEYS)


def test_resend_environment_legacy_fallback(monkeypatch):
    monkeypatch.delenv("RESEND_API_KEYS", raising=False)
    monkeypatch.delenv("RESEND_FROM_ADDRESSES", raising=False)
    monkeypatch.setenv("RESEND_API_KEY", KEYS[0])
    settings = Settings(email_from=SENDERS[0], _env_file=None)
    assert settings.parsed_resend_credentials() == [(KEYS[0], SENDERS[0])]


@pytest.mark.parametrize("keys,senders", [
    ("", None), ("one,,two", None), ("same,same", None), ("one,two", "only-one@test"),
])
def test_resend_rejects_ambiguous_pool_without_echoing_keys(keys, senders):
    settings = Settings(resend_api_keys=keys, resend_from_addresses=senders, _env_file=None)
    with pytest.raises(ValueError) as exc:
        settings.parsed_resend_credentials()
    assert "RESEND_" in str(exc.value)
    assert "one,two" not in str(exc.value)


@pytest.mark.parametrize("status,body", [
    (429, {"name": "rate_limit_exceeded"}),
    (403, {"name": "daily_quota_exceeded"}),
    (400, {"message": "Sending quota exceeded"}),
])
async def test_quota_failover_accepts_once_and_redacts(stack, monkeypatch, caplog, status, body):
    monkeypatch.setattr("server.notifier.resend.now_dt", lambda: START)
    attempts = []
    msg = message()

    def handler(request):
        attempts.append(request)
        if len(attempts) == 1:
            return httpx.Response(status, json={**body, "detail": KEYS[0] + msg.text_body + msg.to})
        return httpx.Response(200, json={"id": "accepted-second"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        provider = pool(stack.db, client)
        result = await provider.send(msg)
    assert result.ok and result.provider_msg_id == "accepted-second"
    assert len(attempts) == 2
    for index, request in enumerate(attempts):
        payload = json.loads(request.content)
        assert request.headers["authorization"] == f"Bearer {KEYS[index]}"
        assert request.headers["idempotency-key"] == msg.idempotency_key
        assert payload["from"] == SENDERS[index]
        assert payload["to"] == [msg.to]
        assert payload["headers"] == {
            "Message-ID": msg.message_id, "In-Reply-To": msg.in_reply_to,
            "References": msg.in_reply_to,
        }
    health = stack.db.get_resend_key_health(fingerprint(KEYS[0]))
    assert health["status"] == "cooling_down"
    assert health["last_error_type"] == "quota"
    assert health["cooldown_until"] == "2026-12-10T00:00:00+00:00"
    assert stack.db.get_resend_key_health(fingerprint(KEYS[1]))["status"] == "healthy"
    assert "switching to key 2" in caplog.text and "reason=quota" in caplog.text
    assert all(value not in caplog.text for value in KEYS + [msg.to, msg.subject, msg.text_body])
    assert all(key not in repr(provider._credentials) for key in KEYS)
    for path in Path(stack.settings.db_path).parent.glob("t.db*"):
        assert all(key.encode() not in path.read_bytes() for key in KEYS)


@pytest.mark.parametrize("failure,category", [(503, "server"), ("network", "network")])
async def test_short_cooldown_fails_over(stack, monkeypatch, caplog, failure, category):
    monkeypatch.setattr("server.notifier.resend.now_dt", lambda: START)
    attempts = []

    def handler(request):
        attempts.append(request)
        if len(attempts) == 1:
            if failure == "network":
                raise httpx.ReadTimeout(KEYS[0] + message().text_body, request=request)
            return httpx.Response(failure, text=KEYS[0] + message().text_body)
        return httpx.Response(200, json={"id": "accepted"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        assert (await pool(stack.db, client).send(message())).ok
    health = stack.db.get_resend_key_health(fingerprint(KEYS[0]))
    assert health["last_error_type"] == category
    assert health["cooldown_until"] == iso(START + timedelta(minutes=10))
    assert len(attempts) == 2
    assert KEYS[0] not in caplog.text and message().text_body not in caplog.text


async def test_cooldowns_survive_reopen_skip_until_expiry_and_recover(tmp_path, monkeypatch):
    clock = [START]
    monkeypatch.setattr("server.notifier.resend.now_dt", lambda: clock[0])
    attempts = []
    recovering = [False]

    def handler(request):
        key = request.headers["authorization"].removeprefix("Bearer ")
        attempts.append(key)
        if recovering[0]:
            return httpx.Response(200, json={"id": "accepted"})
        return httpx.Response(429 if key == KEYS[0] else 503)

    path = str(tmp_path / "health.db")
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        db = Database(path)
        result = await pool(db, client).send(message())
        assert not result.ok and result.retryable
        assert result.retry_at == iso(START + timedelta(minutes=10))
        db.close()
        db = Database(path)
        try:
            restarted = pool(db, client)
            clock[0] += timedelta(minutes=9)
            assert not (await restarted.send(message())).ok
            assert attempts == KEYS  # reopening did not reset either cooldown
            # Reordering the configuration must not change which key is cooling down.
            reordered = ResendEmailProvider(
                "", SENDERS[0], client=client, db=db,
                credentials=list(reversed(list(zip(KEYS, SENDERS)))),
            )
            assert not (await reordered.send(message())).ok
            assert attempts == KEYS
            recovering[0] = True
            clock[0] = START + timedelta(minutes=10)
            assert (await restarted.send(message())).ok
            assert attempts == KEYS + [KEYS[1]]
            clock[0] = datetime(2026, 12, 10, tzinfo=timezone.utc)
            assert (await restarted.send(message())).ok
            assert attempts == KEYS + [KEYS[1], KEYS[0]]
            health = db.get_resend_key_health(fingerprint(KEYS[0]))
            assert health["status"] == "healthy" and health["cooldown_until"] is None
            assert health["last_error_type"] == "quota"
        finally:
            db.close()


async def test_legacy_single_key_factory_still_sends(settings, stack):
    settings = settings.model_copy(update={
        "email_provider": "resend", "resend_api_key": KEYS[0],
        "resend_api_keys": None, "resend_from_addresses": None, "email_from": SENDERS[0],
    })
    attempts = []

    def handler(request):
        attempts.append(request)
        return httpx.Response(200, json={"id": "legacy"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        provider = create_email_provider(settings, stack.db)
        provider._client = client
        assert (await provider.send(message())).provider_msg_id == "legacy"
    assert len(attempts) == 1
    assert attempts[0].headers["authorization"] == f"Bearer {KEYS[0]}"
    assert json.loads(attempts[0].content)["from"] == SENDERS[0]


async def test_accepted_non_json_response_does_not_fall_through_to_next_key(stack):
    attempts = []

    def handler(request):
        attempts.append(request)
        return httpx.Response(202, text="accepted")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        assert (await pool(stack.db, client).send(message())).ok
    assert len(attempts) == 1
