"""Independent senders share durable ownership, including restart recovery."""
from __future__ import annotations

import asyncio
import sqlite3
from datetime import timedelta

import pytest

from server.db import Database, iso, now_dt
from server.notifier.base import SendResult
from server.notifier.dispatcher import NotificationDispatcher
from shared.models import TaskCreate


def enqueue(stack):
    task = stack.engine.create_task(TaskCreate(title="delivery ownership"))
    stack.engine.claim("worker", ["codex"])
    stack.engine.submit_stage_result(task["id"], "ready")
    return stack.db.due_outbox()[0]


async def test_independent_dispatchers_cannot_deliver_the_same_row(stack):
    enqueue(stack)
    entered, release = asyncio.Event(), asyncio.Event()

    class SlowRecipient:
        name = "non_idempotent"
        received = []

        async def send(self, message):
            self.received.append(message)
            entered.set()
            await release.wait()
            return SendResult(ok=True, provider=self.name)

    provider = SlowRecipient()
    other_db = Database(stack.settings.db_path)
    first = NotificationDispatcher(stack.db, stack.settings, provider)
    second = NotificationDispatcher(other_db, stack.settings, provider)
    sending = asyncio.create_task(first.process_outbox_once())
    try:
        await asyncio.wait_for(entered.wait(), 2)
        assert await asyncio.wait_for(second.process_outbox_once(), 2) == 0
    finally:
        release.set()
        await sending
        other_db.close()
    assert len(provider.received) == 1
    assert stack.db.list_outbox()[0]["status"] == "sent"


async def test_cancelled_sender_is_recoverable_after_lease_expiry(stack, monkeypatch):
    row = enqueue(stack)
    entered = asyncio.Event()

    class InterruptedRecipient:
        name = "interrupted"

        async def send(self, message):
            entered.set()
            await asyncio.Event().wait()

    first = NotificationDispatcher(stack.db, stack.settings, InterruptedRecipient())
    sending = asyncio.create_task(first.process_outbox_once())
    await asyncio.wait_for(entered.wait(), 2)
    sending.cancel()
    with pytest.raises(asyncio.CancelledError):
        await sending
    claimed = stack.db.query_one("SELECT * FROM notifications_outbox WHERE id=?", (row["id"],))
    assert claimed["claim_token"] and claimed["claim_expires_at"]
    assert "claim_token" not in stack.db.list_outbox()[0]

    other_db = Database(stack.settings.db_path)
    try:
        second = NotificationDispatcher(other_db, stack.settings, stack.provider)
        assert await second.process_outbox_once() == 0
        later = now_dt() + timedelta(minutes=10)
        monkeypatch.setattr("server.db.now_dt", lambda: later)
        assert await second.process_outbox_once() == 1
        recovered = other_db.query_one("SELECT * FROM notifications_outbox WHERE id=?", (row["id"],))
        assert recovered["status"] == "sent" and recovered["claim_token"] is None
        assert recovered["id"] == row["id"]
    finally:
        other_db.close()


def test_expired_owner_cannot_update_reclaimed_row(stack, monkeypatch):
    row = enqueue(stack)
    first = stack.db.claim_outbox(row["id"])
    assert first
    later = now_dt() + timedelta(minutes=10)
    monkeypatch.setattr("server.db.now_dt", lambda: later)
    second = stack.db.claim_outbox(row["id"])
    assert second and first["claim_token"] != second["claim_token"]
    assert not stack.db.finish_outbox_claim(row["id"], first["claim_token"], status="sent")
    assert stack.db.finish_outbox_claim(row["id"], second["claim_token"], status="failed")
    assert stack.db.query_one("SELECT status FROM notifications_outbox WHERE id=?", (row["id"],))["status"] == "failed"


def test_future_and_nonpending_rows_cannot_be_claimed(stack):
    row = enqueue(stack)
    stack.db.update_outbox(row["id"], scheduled_for=iso(now_dt() + timedelta(days=1)))
    assert stack.db.claim_outbox(row["id"]) is None
    stack.db.update_outbox(row["id"], status="failed", scheduled_for=iso(now_dt() - timedelta(seconds=1)))
    assert stack.db.claim_outbox(row["id"]) is None


def test_existing_outbox_schema_gets_delivery_claim_columns_without_row_loss(stack):
    row = enqueue(stack)
    with sqlite3.connect(stack.settings.db_path) as conn:
        schema = conn.execute("SELECT sql FROM sqlite_master WHERE name='notifications_outbox'").fetchone()[0]
        columns = [c[1] for c in conn.execute("PRAGMA table_info(notifications_outbox)")
                   if c[1] not in {"claim_token", "claim_expires_at"}]
        values = conn.execute(f"SELECT {','.join(columns)} FROM notifications_outbox WHERE id=?", (row["id"],)).fetchone()
        conn.execute("DROP TABLE notifications_outbox")
        conn.execute(schema[:schema.rfind(")")].rstrip() + ")")
        conn.execute(f"INSERT INTO notifications_outbox ({','.join(columns)}) VALUES ({','.join('?' for _ in columns)})", values)
    reopened = Database(stack.settings.db_path)
    try:
        restored = reopened.query_one("SELECT * FROM notifications_outbox WHERE id=?", (row["id"],))
        assert restored["id"] == row["id"] and restored["status"] == "pending"
        assert restored["claim_token"] is None and restored["claim_expires_at"] is None
        claimed = reopened.claim_outbox(row["id"])
        assert claimed and claimed["claim_token"]
    finally:
        reopened.close()
