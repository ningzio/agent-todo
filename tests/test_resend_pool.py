from __future__ import annotations

import hashlib
import json
import sqlite3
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


@pytest.fixture
def frozen_clock(monkeypatch):
    clock = [START]
    for module in ("server.db", "server.notifier.dispatcher", "server.notifier.resend"):
        monkeypatch.setattr(f"{module}.now_dt", lambda: clock[0])
    return clock


def block_task(stack, tid=None):
    from shared.models import TaskCreate

    if tid is None:
        tid = stack.engine.create_task(TaskCreate(title="outbox failover"))["id"]
    stack.engine.claim("w", ["codex", "antigravity"])
    stack.engine.request_clarification(tid, "test decision")
    return tid


async def test_outbox_failover_records_one_success_with_overlapping_drains(stack, frozen_clock):
    import asyncio

    attempts = []

    async def handler(request):
        attempts.append(request)
        await asyncio.sleep(0)
        if request.headers["authorization"] == f"Bearer {KEYS[0]}":
            return httpx.Response(429, json={"name": "daily_quota_exceeded"})
        return httpx.Response(200, json={"id": "one-accepted-email"})

    tid = block_task(stack)
    blocked = stack.db.get_task(tid)
    assert stack.notifier.maybe_enqueue_for_task(blocked, "blocked") is None
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        stack.notifier.provider = pool(stack.db, client)
        assert sorted(await asyncio.gather(
            stack.notifier.process_outbox_once(), stack.notifier.process_outbox_once(),
        )) == [0, 1]
        assert await stack.notifier.process_outbox_once() == 0
    row = stack.db.list_outbox()[0]
    assert row["status"] == "sent" and row["provider_msg_id"] == "one-accepted-email"
    assert row["error"] is None and row["sent_at"] == iso(START)
    assert stack.db.count_sent_since(tid, iso(START - timedelta(minutes=10))) == 1
    assert len([e for e in stack.db.list_events(tid) if e["event_type"] == "notified"]) == 1
    assert len(attempts) == 2
    assert attempts[0].headers["idempotency-key"] == attempts[1].headers["idempotency-key"]


async def test_all_keys_fail_outbox_survives_without_consuming_guard_then_drains_safely(
    stack, frozen_clock,
):
    attempts = []
    recovering = [False]

    def handler(request):
        attempts.append(request)
        if recovering[0]:
            return httpx.Response(200, json={"id": f"accepted-{len(attempts)}"})
        return httpx.Response(429 if len(attempts) == 1 else 503)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        stack.notifier.provider = pool(stack.db, client)
        tid = None
        for i in range(3):
            tid = block_task(stack, tid)
            assert await stack.notifier.process_outbox_once() == 0
            if i < 2:
                stack.engine.answer_clarification(tid, "continue")
        rows = stack.db.list_outbox()
        assert len(attempts) == 2  # later pending messages skip both cooling keys
        assert len(rows) == 3 and all(row["status"] == "pending" for row in rows)
        assert all(row["sent_at"] is None and row["provider_msg_id"] is None for row in rows)
        assert stack.db.count_sent_since(tid, iso(START - timedelta(minutes=10))) == 0
        assert stack.db.get_task(tid)["needs_human"] is False
        assert not [e for e in stack.db.list_events(tid) if e["event_type"] == "notified"]
        assert await stack.notifier.process_outbox_once() == 0
        assert len(attempts) == 2

        recovering[0] = True
        frozen_clock[0] += timedelta(minutes=10)
        # Earlier reminders belong to prior blocked-state revisions and are
        # superseded; only the current clarification is useful to deliver.
        assert await stack.notifier.process_outbox_once() == 1
        rows = stack.db.list_outbox()
        assert [row["status"] for row in rows] == ["sent", "superseded", "superseded"]
        assert rows[1]["superseded_reason"].startswith("state_reentered:blocked:")
        assert rows[2]["superseded_reason"].startswith("state_reentered:blocked:")
        assert stack.db.count_sent_since(tid, iso(frozen_clock[0] - timedelta(minutes=10))) == 1
        assert all(row["error"] is None for row in rows if row["status"] == "sent")
        superseded = [e for e in stack.db.list_events(tid) if e["event_type"] == "notification_superseded"]
        assert len(superseded) == 2
        frozen_clock[0] += timedelta(minutes=10)
        assert await stack.notifier.process_outbox_once() == 0
        assert await stack.notifier.process_outbox_once() == 0
        assert [row["status"] for row in stack.db.list_outbox()] == ["sent", "superseded", "superseded"]
        assert len(attempts) == 3  # two key failures and only the current reminder accepted


async def test_pending_outbox_and_idempotency_survive_dispatcher_restart(stack, frozen_clock):
    from server.notifier.dispatcher import NotificationDispatcher

    attempts = []
    recovering = [False]

    def handler(request):
        attempts.append(request)
        return httpx.Response(200, json={"id": "recovered"}) if recovering[0] else httpx.Response(503)

    tid = block_task(stack)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        stack.notifier.provider = pool(stack.db, client)
        assert await stack.notifier.process_outbox_once() == 0
        db = Database(stack.settings.db_path)
        try:
            restarted = NotificationDispatcher(db, stack.settings, pool(db, client))
            assert await restarted.process_outbox_once() == 0
            assert len(attempts) == 2
            frozen_clock[0] += timedelta(minutes=10)
            recovering[0] = True
            assert await restarted.process_outbox_once() == 1
            assert await restarted.process_outbox_once() == 0
            assert attempts[0].headers["idempotency-key"] == attempts[-1].headers["idempotency-key"]
            assert stack.db.list_outbox()[0]["status"] == "sent"
            assert stack.db.count_sent_since(tid, iso(START)) == 1
        finally:
            db.close()


async def test_unexpected_resend_exception_keeps_pending_and_never_logs_secrets(
    stack, frozen_clock, caplog,
):
    class CrashingResend:
        name = "resend"

        async def send(self, msg):
            raise RuntimeError(KEYS[0] + msg.to + msg.text_body)

    tid = block_task(stack)
    stack.notifier.provider = CrashingResend()
    assert await stack.notifier.process_outbox_once() == 0
    row = stack.db.list_outbox()[0]
    assert row["status"] == "pending" and row["sent_at"] is None
    assert row["error"] == "resend send exception"
    assert stack.db.count_sent_since(tid, iso(START - timedelta(minutes=10))) == 0
    assert KEYS[0] not in caplog.text and row["body"] not in caplog.text
    assert row["recipient"] not in caplog.text


def test_old_outbox_migration_preserves_rows_dedup_and_digest_exemption(tmp_path):
    path = str(tmp_path / "legacy.db")
    with sqlite3.connect(path) as conn:
        conn.execute(
            "CREATE TABLE notifications_outbox ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, task_id TEXT NOT NULL,"
            "trigger_event TEXT NOT NULL, recipient TEXT NOT NULL,"
            "subject TEXT NOT NULL, body TEXT NOT NULL, message_id TEXT, in_reply_to TEXT,"
            "status TEXT NOT NULL DEFAULT 'pending', dedup_key TEXT UNIQUE, provider TEXT,"
            "provider_msg_id TEXT, scheduled_for TEXT NOT NULL, sent_at TEXT, error TEXT,"
            "created_at TEXT NOT NULL)"
        )
        for kind, scheduled in [("immediate", START), ("digest", START + timedelta(hours=2))]:
            conn.execute(
                "INSERT INTO notifications_outbox(task_id, trigger_event, recipient, subject,"
                " body, dedup_key, message_id, scheduled_for, created_at) VALUES (?,?,?,?,?,?,?,?,?)",
                ("T-legacy", "in_review" if kind == "digest" else "blocked",
                 "recipient@example.test", kind, "body", kind,
                 f"<{kind}@todo.test>", iso(scheduled), iso(START)),
            )
    db = Database(path)
    try:
        rows = db.list_outbox()
        assert len(rows) == 2 and all(row["status"] == "pending" for row in rows)
        assert {r["subject"]: r["cooldown_exempt"] for r in rows} == {"immediate": 0, "digest": 1}
        duplicate = {**rows[0], "cooldown_exempt": True}
        assert db.insert_outbox(duplicate) is None
        assert len(db.list_outbox()) == 2
        immediate = next(r for r in rows if r["subject"] == "immediate")
        db.update_outbox(immediate["id"], scheduled_for=iso(START + timedelta(minutes=10)))
    finally:
        db.close()
    # Migration is repeatable and does not reinterpret later retry schedules.
    db = Database(path)
    try:
        assert {r["subject"]: r["cooldown_exempt"] for r in db.list_outbox()} == {
            "immediate": 0, "digest": 1,
        }
    finally:
        db.close()


async def test_delayed_digest_remains_exempt_after_pending_retries(stack, frozen_clock):
    from shared.models import TaskCreate

    tid = stack.engine.create_task(TaskCreate(title="digest", notify_policy="digest"))["id"]
    stack.engine.claim("w", ["codex", "antigravity"])
    stack.engine.submit_stage_result(tid, "done")
    digest = stack.db.list_outbox()[0]
    assert digest["cooldown_exempt"] == 1
    stack.settings.notify_max_per_window = 1
    stack.db.insert_outbox({
        "task_id": tid, "trigger_event": "blocked", "recipient": "recipient@example.test",
        "subject": "earlier", "body": "body", "status": "sent", "scheduled_for": iso(START),
    })
    earlier = stack.db.list_outbox()[0]
    frozen_clock[0] = START + timedelta(minutes=stack.settings.digest_interval_minutes)
    stack.db.update_outbox(earlier["id"], sent_at=iso(frozen_clock[0]))

    attempts = []
    recovering = [False]

    def handler(request):
        attempts.append(request)
        return httpx.Response(200, json={"id": "digest"}) if recovering[0] else httpx.Response(503)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        stack.notifier.provider = pool(stack.db, client)
        assert await stack.notifier.process_outbox_once() == 0
        assert len(attempts) == 2  # digest is attempted despite the sent count
        retrying = next(r for r in stack.db.list_outbox() if r["id"] == digest["id"])
        assert retrying["status"] == "pending" and retrying["cooldown_exempt"] == 1
        frozen_clock[0] += timedelta(minutes=10)
        stack.db.update_outbox(earlier["id"], sent_at=iso(frozen_clock[0]))
        recovering[0] = True
        assert await stack.notifier.process_outbox_once() == 1
        assert len(attempts) == 3
        assert all(r["status"] == "sent" for r in stack.db.list_outbox())


async def test_all_quota_errors_retain_outbox_until_next_utc_midnight(stack, frozen_clock):
    attempts = []
    recovering = [False]

    def handler(request):
        attempts.append(request)
        if recovering[0]:
            return httpx.Response(200, json={"id": "tomorrow"})
        return httpx.Response(429, json={"name": "daily_quota_exceeded"})

    tid = block_task(stack)
    midnight = datetime(2026, 12, 10, tzinfo=timezone.utc)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        stack.notifier.provider = pool(stack.db, client)
        assert await stack.notifier.process_outbox_once() == 0
        row = stack.db.list_outbox()[0]
        assert row["status"] == "pending" and row["scheduled_for"] == iso(midnight)
        frozen_clock[0] = midnight - timedelta(microseconds=1)
        assert await stack.notifier.process_outbox_once() == 0
        assert len(attempts) == 2
        assert stack.db.count_sent_since(tid, iso(START - timedelta(minutes=10))) == 0
        frozen_clock[0] = midnight
        recovering[0] = True
        assert await stack.notifier.process_outbox_once() == 1
        assert await stack.notifier.process_outbox_once() == 0
        assert len(attempts) == 3
        assert stack.db.list_outbox()[0]["status"] == "sent"
