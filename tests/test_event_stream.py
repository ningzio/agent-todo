from __future__ import annotations

import asyncio
import json
import sqlite3
import threading

import httpx
import pytest

from server.auth import COOKIE_NAME, session_cookie_value
from server.db import Database
from server.event_bus import EventBus, event_page, public_event
from server.main import create_app
from shared.models import TaskCreate


def test_nested_commit_publishes_committed_ids_after_unlock(tmp_path):
    published = []
    db = None

    def committed(ids):
        assert db._depth == 0
        read = []
        thread = threading.Thread(target=lambda: read.append(db.event_head()))
        thread.start()
        thread.join(timeout=1)
        assert not thread.is_alive(), "callback held database lock"
        with sqlite3.connect(db.path) as other:
            assert [r[0] for r in other.execute("SELECT id FROM task_events ORDER BY id")] == list(ids)
        published.append(ids)

    db = Database(str(tmp_path / "events.db"), on_events_committed=committed)
    try:
        with db.transaction():
            first = db.add_event("T-1", "test", "created")
            with pytest.raises(RuntimeError), db.transaction():
                db.add_event("T-1", "test", "progress", "rolled back inner")
                raise RuntimeError
            with db.transaction():
                second = db.add_event("T-2", "test", "progress", "committed")
            assert not published
        assert published == [(first, second)]
        assert db.get_event("T-2", second)["content"] == "committed"
        with pytest.raises(RuntimeError), db.transaction():
            db.add_event("T-1", "test", "progress")
            with db.transaction():
                db.add_event("T-2", "test", "progress")
            raise RuntimeError
        assert published == [(first, second)]
        assert db.event_head() == second
    finally:
        db.close()


def test_wire_contract_is_metadata_only_and_stage_compatible():
    row = {"id": 7, "task_id": "T-1", "event_type": "stage_completed",
           "actor": "private@example.com", "content": "secret",
           "payload": {"stage": "dev", "role": "reviewer", "status": "queued", "needs_human": True,
                       "from_stage": "dev", "to_stage": "qc_verify", "content": "secret",
                       "artifacts": {"secret": 1}, "content_base64": "secret", "email": "private@example.com"}}
    assert public_event(row) == {
        "id": 7, "type": "task.stage.changed", "task_id": "T-1",
        "payload": {"source_event_type": "stage_completed", "stage": "dev", "stage_id": "dev",
                    "stage_role": "reviewer", "status": "queued", "needs_human": True,
                    "from_stage": "dev", "to_stage": "qc_verify"},
    }
    assert public_event({**row, "task_id": "_system"}) is None
    invalid = {"stage": "private@example.com", "stage_role": {"secret": 1}, "status": "secret", "needs_human": "secret"}
    event = public_event({**row, "event_type": "secret@example.com", "payload": invalid})
    assert event["type"] == "task.event" and event["payload"] == {}
    assert public_event({**row, "payload": {"stage_id": "qc_verify", "stage_role": "ui"}})["payload"]["stage_id"] == "qc_verify"
    for source in ("notification_failed", "notification_retry"):
        event = public_event({**row, "event_type": source,
                              "payload": {"outbox_id": 5, "provider": "smtp", "error": "private diagnostic"}})
        assert event["type"] == "task.notification.changed"
        assert event["payload"] == {"source_event_type": source}


async def test_bus_coalesces_thread_wakeups_and_releases_slots():
    bus = EventBus()
    subscription = bus.subscribe()
    await asyncio.to_thread(lambda: [bus.publish((i,)) for i in range(1, 2001)])
    await asyncio.wait_for(subscription.wakeup.wait(), 1)
    assert subscription.pending and bus.connection_count == 1
    subscription.clear()
    assert not subscription.wakeup.is_set()
    bus.publish((2001,))
    await asyncio.wait_for(subscription.wakeup.wait(), 1)
    subscription.close()
    subscription.close()
    bus.publish((2002,))
    assert bus.connection_count == 0


class Stream:
    """Exercise real ASGI streaming without ASGITransport buffering forever."""
    def __init__(self, app, cookie="", query="", headers=()):
        self.app = app
        self.incoming = asyncio.Queue()
        self.outgoing = asyncio.Queue()
        self.scope = {"type": "http", "asgi": {"version": "3.0", "spec_version": "2.3"},
                      "http_version": "1.1", "method": "GET", "scheme": "http",
                      "path": "/api/ui/events/stream", "raw_path": b"/api/ui/events/stream",
                      "query_string": query.encode(), "root_path": "",
                      "headers": [(b"host", b"test"), (b"cookie", cookie.encode()), *headers],
                      "server": ("test", 80), "client": ("127.0.0.1", 1234)}

    async def start(self):
        self.incoming.put_nowait({"type": "http.request", "body": b"", "more_body": False})
        self.task = asyncio.create_task(self.app(self.scope, self.incoming.get, self.outgoing.put))
        self.response = await self.message()
        return self

    async def message(self):
        return await asyncio.wait_for(self.outgoing.get(), 2)

    async def body(self):
        return (await self.message())["body"].decode()

    async def event(self):
        while True:
            body = await self.body()
            if body.startswith("id:"):
                lines = body.splitlines()
                event = json.loads(lines[1].removeprefix("data: "))
                assert event["id"] == int(lines[0].removeprefix("id: "))
                return event

    async def close(self):
        self.incoming.put_nowait({"type": "http.disconnect"})
        await asyncio.wait_for(self.task, 2)


async def login(client):
    response = await client.post("/api/auth/login", json={"token": "adm"})
    assert response.status_code == 200
    return f"{COOKIE_NAME}={client.cookies.get(COOKIE_NAME)}"


async def test_replay_pages_order_gaps_and_duplicate_wakeups(settings):
    app = create_app(settings)
    db = app.state.db
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            cookie = await login(client)
            start = db.add_event("T-1", "test", "created")
            expected = []
            with db.transaction():
                for i in range(220):
                    expected.append(db.add_event(f"T-{i % 2 + 1}", "private@example.com", "progress", "secret"))
                    db.add_event("_system", "system", "artifact_cleanup", "secret")
                gap = db.add_event("T-1", "test", "progress")
                db._conn.execute("DELETE FROM task_events WHERE id=?", (gap,))
                expected.append(db.add_event("T-1", "test", "stage_advanced"))
            ids, cursor = [], start
            while True:
                response = await client.get("/api/ui/events", params={"after_id": cursor, "limit": 37})
                page = response.json()
                assert response.headers["cache-control"] == "no-store"
                ids.extend(event["id"] for event in page["events"])
                assert page["next_after_id"] > cursor
                cursor = page["next_after_id"]
                if not page["has_more"]:
                    break
            assert ids == expected and cursor == db.event_head()
            stream = await Stream(app, cookie, f"after_id={start}").start()
            try:
                assert stream.response["status"] == 200
                assert await stream.body() == ": connected\n\n"
                assert [ (await stream.event())["id"] for _ in expected] == expected
                app.state.event_bus.publish(tuple(expected))
                next_id = db.add_event("T-1", "test", "progress")
                assert (await stream.event())["id"] == next_id
                # A second connection resumes after its last ID, across the gap.
                resumed = await Stream(app, cookie, "after_id=0", [(b"last-event-id", str(expected[-1]).encode())]).start()
                try:
                    assert await resumed.body() == ": connected\n\n"
                    assert (await resumed.event())["id"] == next_id
                finally:
                    await resumed.close()
            finally:
                await stream.close()
            assert app.state.event_bus.connection_count == 0
    db.close()


async def test_stream_auth_validation_limit_heartbeat_and_cleanup(settings, monkeypatch):
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            for path in ("/api/ui/events", "/api/ui/events/stream?token=adm"):
                assert (await client.get(path)).status_code == 401
            cookie = await login(client)
            for query in ("after_id=-1", "after_id=9223372036854775808", "limit=501", "limit=0"):
                assert (await client.get("/api/ui/events?" + query)).status_code == 422
            for invalid in ("-1", "secret", "", "9223372036854775808"):
                assert (await client.get("/api/ui/events/stream", headers={"Last-Event-ID": invalid})).status_code == 422
            assert (await client.get("/api/ui/events/stream", headers={"Origin": "http://other"})).status_code == 403
            monkeypatch.setattr("server.event_bus.HEARTBEAT_SECONDS", .03)
            streams = [await Stream(app, cookie).start() for _ in range(64)]
            try:
                assert app.state.event_bus.connection_count == 64
                response = await client.get("/api/ui/events/stream")
                assert response.status_code == 429 and response.headers["retry-after"] == "5"
                assert await streams[0].body() == ": connected\n\n"
                assert await streams[0].body() == ": heartbeat\n\n"
                headers = dict(streams[0].response["headers"])
                assert headers[b"cache-control"] == b"no-cache, no-transform"
                assert headers[b"x-accel-buffering"] == b"no"
            finally:
                for stream in streams:
                    await stream.close()
            assert app.state.event_bus.connection_count == 0
            await client.post("/api/auth/logout")
            assert (await client.get("/api/ui/events/stream")).status_code == 401
    app.state.db.close()


async def test_secure_cookie_origin_uses_public_https_and_normalizes_authority(settings):
    secure_settings = settings.model_copy(update={"cookie_secure": True})
    app = create_app(secure_settings)
    cookie = f"{COOKIE_NAME}={session_cookie_value(secure_settings.admin_token)}"
    async with app.router.lifespan_context(app):
        for origin, expected_status in (
            ("https://test", 200),
            ("https://TEST:443", 200),
            ("http://test", 403),
            ("https://other", 403),
            ("https://test:not-a-port", 403),
            ("https://test:", 403),
            ("https://test/path", 403),
            ("https://test?", 403),
            ("https://test#", 403),
            ("", 403),
        ):
            stream = Stream(app, cookie, headers=[(b"origin", origin.encode())])
            try:
                await stream.start()
                assert stream.response["status"] == expected_status, origin
            finally:
                await stream.close()
            assert app.state.event_bus.connection_count == 0
    app.state.db.close()


async def test_insecure_cookie_origin_normalizes_default_http_port(settings):
    app = create_app(settings.model_copy(update={"cookie_secure": False}))
    cookie = f"{COOKIE_NAME}={session_cookie_value(settings.admin_token)}"
    async with app.router.lifespan_context(app):
        stream = Stream(app, cookie, headers=[(b"origin", b"HTTP://TEST:80")])
        try:
            await stream.start()
            assert stream.response["status"] == 200
        finally:
            await stream.close()
        assert app.state.event_bus.connection_count == 0
    app.state.db.close()


async def test_rollback_emits_no_frame_and_cancel_releases(settings, monkeypatch):
    app = create_app(settings)
    monkeypatch.setattr("server.event_bus.HEARTBEAT_SECONDS", .08)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            stream = await Stream(app, await login(client)).start()
            assert await stream.body() == ": connected\n\n"
            with pytest.raises(RuntimeError), app.state.db.transaction():
                app.state.db.add_event("T-1", "test", "progress")
                raise RuntimeError
            assert await stream.body() == ": heartbeat\n\n"
            stream.task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await stream.task
            assert app.state.event_bus.connection_count == 0
    app.state.db.close()


async def test_slow_send_times_out_without_blocking_writes(settings, monkeypatch):
    app = create_app(settings)
    monkeypatch.setattr("server.event_bus.SEND_TIMEOUT_SECONDS", .03)
    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
            stream = Stream(app, await login(client))
            stream.incoming.put_nowait({"type": "http.request", "body": b"", "more_body": False})
            blocked = asyncio.Event()

            async def slow_send(message):
                if message["type"] == "http.response.body":
                    blocked.set()
                    await asyncio.Future()

            task = asyncio.create_task(app(stream.scope, stream.incoming.get, slow_send))
            await asyncio.wait_for(blocked.wait(), 1)
            app.state.engine.create_task(TaskCreate(title="write during slow send"))
            await asyncio.wait_for(task, 1)
            assert app.state.event_bus.connection_count == 0
    app.state.db.close()
