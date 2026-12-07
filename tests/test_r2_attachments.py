from __future__ import annotations

import io
import sqlite3
from urllib.parse import parse_qs, urlsplit

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError
from fastapi.testclient import TestClient
from pydantic import SecretStr

from server.attachments import AttachmentStore
from server.config import Settings
from server.db import Database
from server.main import create_app
from server.migrate_attachments import migrate
from server.r2 import configured_r2
from shared.models import TaskCreate

from test_attachments import upload
from test_cleanup import old_task
from test_mcp_and_api import WORKER, call


class MemoryS3:
    """Network substitute; use boto's real signer to exercise query/header encoding."""

    def __init__(self):
        self.objects = {}
        self.reads = []
        self.puts = []
        self.fail_put = False
        self.fail_delete = False
        self.corrupt_read = False
        self.signer = boto3.client(
            "s3", endpoint_url="https://test.r2.cloudflarestorage.com", region_name="auto",
            aws_access_key_id="test-id", aws_secret_access_key="test-secret",
            config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
        )

    @staticmethod
    def error(operation):
        return ClientError({"Error": {"Code": "AccessDenied", "Message": "must-not-leak-sdk-details"}}, operation)

    def put_object(self, **kwargs):
        self.puts.append(kwargs)
        self.objects[kwargs["Key"]] = kwargs["Body"]
        if self.fail_put:
            raise self.error("PutObject")

    def get_object(self, **kwargs):
        self.reads.append(kwargs)
        data = self.objects[kwargs["Key"]]
        if "Range" in kwargs:
            start, end = kwargs["Range"][6:].split("-")
            data = data[int(start):int(end) + 1]
        return {"Body": io.BytesIO(b"corrupt" if self.corrupt_read else data)}

    def delete_object(self, **kwargs):
        if self.fail_delete:
            raise self.error("DeleteObject")
        self.objects.pop(kwargs["Key"], None)

    def generate_presigned_url(self, *args, **kwargs):
        return self.signer.generate_presigned_url(*args, **kwargs)


@pytest.fixture
def s3(settings, monkeypatch):
    client = MemoryS3()
    settings.r2_endpoint = "https://test.r2.cloudflarestorage.com"
    settings.r2_access_key_id = SecretStr("test-id")
    settings.r2_secret_access_key = SecretStr("test-secret")
    settings.r2_bucket = "attachments-test"
    monkeypatch.setattr("server.r2.boto3.client", lambda *args, **kwargs: client)
    return client


def test_r2_mcp_upload_chunks_and_dashboard_auth_before_signing(settings, s3, monkeypatch):
    app = create_app(settings)
    with TestClient(app) as client:
        tid = call(client, "/mcp/muse", "muse-tok", "create_task", {"title": "R2"})["id"]
        client.post("/api/workers/claim", headers=WORKER, json={"worker_id": "mac", "capabilities": ["codex"]})
        record = call(client, "/mcp/agent", "agent-tok", "upload_attachment", {
            "task_id": tid, **upload(b"abcdef", "测试 image.png").model_dump(),
        })
        assert record["storage_backend"] == "r2"
        assert s3.objects[record["storage_key"]] == b"abcdef"
        assert not app.state.engine.attachments.task_dir(tid).exists()
        assert s3.puts[0]["Metadata"] == {"sha256": record["sha256"]}
        chunk = call(client, "/mcp/muse", "muse-tok", "get_attachment", {
            "task_id": tid, "attachment_id": record["id"], "offset": 2, "length": 2,
        })
        assert chunk["content_base64"] == "Y2Q=" and chunk["next_offset"] == 4
        assert s3.reads[-1]["Range"] == "bytes=2-3"
        assert app.state.engine.get_attachment(tid, record["id"], 6)["content_base64"] == ""

        def must_not_read(*args, **kwargs):
            pytest.fail("Dashboard must sign without fetching R2 bytes")
        monkeypatch.setattr(s3, "get_object", must_not_read)
        url = f"/api/ui/tasks/{tid}/attachments/{record['id']}"
        for preview in (False, True):
            for token in ("", "agent-tok", "muse-tok", "work-tok"):
                assert client.get(url, params={"preview": int(preview)},
                                  headers={"Authorization": f"Bearer {token}"}).status_code == 401
            response = client.get(url, params={"preview": int(preview)},
                                  headers={"Authorization": "Bearer adm"}, follow_redirects=False)
            assert response.status_code == 302 and response.content == b""
            assert response.headers["cache-control"] == "no-store"
            assert response.headers["referrer-policy"] == "no-referrer"
            signed = urlsplit(response.headers["location"])
            params = parse_qs(signed.query)
            assert signed.hostname == "test.r2.cloudflarestorage.com"
            assert signed.path == f"/attachments-test/{record['storage_key']}"
            assert params["X-Amz-Expires"] == ["300"]
            assert params["X-Amz-Algorithm"] == ["AWS4-HMAC-SHA256"]
            assert params["response-content-type"] == ["image/png" if preview else "application/octet-stream"]
            assert params["response-content-disposition"][0].startswith("inline;" if preview else "attachment;")
            assert "%E6%B5%8B%E8%AF%95%20image.png" in params["response-content-disposition"][0]
            assert params["response-cache-control"] == ["private, no-store"]
        text = app.state.engine.upload_attachment(tid, upload(b"log", "log.txt", "text/plain"))
        assert client.get(f"/api/ui/tasks/{tid}/attachments/{text['id']}?preview=1",
                          headers={"Authorization": "Bearer adm"}).status_code == 415
        other = app.state.engine.create_task(TaskCreate(title="other"))["id"]
        assert client.get(url.replace(tid, other), headers={"Authorization": "Bearer adm"}).status_code == 400
    app.state.db.close()


def test_r2_upload_atomicity_quota_and_sanitized_sdk_errors(settings, s3, monkeypatch):
    app = create_app(settings)
    engine, db = app.state.engine, app.state.db
    tid = engine.create_task(TaskCreate(title="rollback"))["id"]
    engine.claim("mac", ["codex"])
    settings.attachment_max_task_bytes = 3
    with pytest.raises(ValueError, match="per-task limit"):
        engine.submit_stage_result(tid, "report", attachments=[upload(b"12"), upload(b"34")])
    assert s3.puts == [] and db.list_attachments(tid) == []
    s3.fail_put = True
    with pytest.raises(ValueError, match="^R2 attachment put_object failed$"):
        engine.upload_attachment(tid, upload(b"ok"))
    assert not s3.objects and not db.list_attachments(tid)
    s3.fail_put = False
    def fail(*args, **kwargs):
        raise RuntimeError("stage failure")
    monkeypatch.setattr(engine, "_advance", fail)
    with pytest.raises(RuntimeError, match="stage failure"):
        engine.submit_stage_result(tid, "report", attachments=[upload(b"ok")])
    assert not s3.objects and not db.list_attachments(tid)
    assert db.get_task(tid)["status"] == "running"
    db.close()


def test_migration_verifies_every_copy_is_resumable_and_keeps_originals(stack, s3):
    # stack was created before s3 configured Settings: these are legacy local files.
    tid = stack.engine.create_task(TaskCreate(title="legacy"))["id"]
    stack.engine.claim("mac", ["codex"])
    records = [stack.engine.upload_attachment(tid, upload(data)) for data in (b"legacy", b"")]
    store = AttachmentStore(stack.db, stack.settings)
    assert migrate(store)["attachment_count"] == 2
    assert not s3.puts and all(a["storage_backend"] == "local" for a in stack.db.list_attachments(tid))
    s3.corrupt_read = True
    report = migrate(store, execute=True)
    assert len(report["errors"]) == 2 and report["attachment_count"] == 0
    assert all(a["storage_backend"] == "local" for a in stack.db.list_attachments(tid))
    s3.corrupt_read = False
    report = migrate(store, execute=True)
    assert not report["errors"] and report["attachment_count"] == 2
    assert report["total_bytes"] == 6 and report["local_originals_retained"]
    for record in records:
        assert store.file_path(record).exists()
        current, data = store.read(tid, record["id"], 0, None)
        assert current["storage_backend"] == "r2"
        assert data == store.file_path(record).read_bytes()
    puts = len(s3.puts)
    assert migrate(store, execute=True)["attachment_count"] == 0
    assert len(s3.puts) == puts
    # Losing config must never silently serve a retained local copy of an R2 record.
    local = AttachmentStore(stack.db, Settings(attachment_root=str(store.root), _env_file=None))
    with pytest.raises(ValueError, match="R2 configuration required"):
        local.read(tid, records[0]["id"], 0, None)


def test_migration_rejects_changed_local_file(stack, s3):
    tid = stack.engine.create_task(TaskCreate(title="bad source"))["id"]
    stack.engine.claim("mac", ["codex"])
    record = stack.engine.upload_attachment(tid, upload(b"original"))
    store = AttachmentStore(stack.db, stack.settings)
    store.file_path(record).write_bytes(b"changed")
    assert "local attachment size/SHA-256 mismatch" in migrate(store, execute=True)["errors"][0]["error"]
    assert not s3.puts and stack.db.get_attachment(tid, record["id"])["storage_backend"] == "local"


@pytest.mark.parametrize("cleanup_during_copy", [False, True])
def test_migration_releases_write_lock_for_network_and_rechecks_cleanup(stack, s3, monkeypatch, cleanup_during_copy):
    tid = stack.engine.create_task(TaskCreate(title="concurrent migration"))["id"]
    stack.engine.claim("mac", ["codex"])
    record = stack.engine.upload_attachment(tid, upload(b"source"))
    store = AttachmentStore(stack.db, stack.settings)
    other = Database(stack.settings.db_path)
    other._conn.execute("PRAGMA busy_timeout=10")
    put = s3.put_object
    def concurrent_write(**kwargs):
        put(**kwargs)
        # A different connection must be able to write while R2 I/O is in flight.
        other.add_event(tid, "test", "progress_reported", "concurrent heartbeat")
        if cleanup_during_copy:
            other.delete_attachments(tid)
    monkeypatch.setattr(s3, "put_object", concurrent_write)
    try:
        result = migrate(store, execute=True)
        assert not result["errors"]
        assert store.file_path(record).exists()
        if cleanup_during_copy:
            assert not s3.objects and not stack.db.list_attachments(tid)
        else:
            assert stack.db.get_attachment(tid, record["id"])["storage_backend"] == "r2"
    finally:
        other.close()


def test_r2_cleanup_dry_run_failure_retry_and_retained_local_copy(settings, s3):
    app = create_app(settings)
    engine, db = app.state.engine, app.state.db
    task = old_task(engine, db)
    tid = task["id"]
    record = db.list_attachments(tid)[0]
    directory = engine.attachments.task_dir(tid)
    directory.mkdir(parents=True)
    engine.attachments.file_path(record).write_bytes(b"123456")
    plan = engine.cleanup.run()
    item = plan["items"][0]
    assert item["local_bytes"] == item["r2_bytes"] == 6
    assert item["estimated_bytes"] == 12
    assert item["r2_objects"] == [{"attachment_id": record["id"], "bucket": settings.r2_bucket,
                                   "key": record["storage_key"], "size_bytes": 6}]
    assert record["storage_key"] in s3.objects and directory.exists()
    s3.fail_delete = True
    result = engine.cleanup.run(False, plan["confirmation"])
    assert result["results"][0]["error"] == "R2 attachment delete_object failed"
    assert db.list_attachments(tid) and directory.exists() and s3.objects
    s3.fail_delete = False
    plan = engine.cleanup.run()
    result = engine.cleanup.run(False, plan["confirmation"])
    assert result["released_bytes"] == 12
    assert not directory.exists() and not s3.objects and not db.list_attachments(tid)
    assert db.get_task(tid)["result_summary"] == "permanent report"
    assert engine.cleanup.run()["items"] == []
    db.close()


def test_missing_r2_config_blocks_cleanup_without_losing_records(settings, s3):
    app = create_app(settings)
    engine, db = app.state.engine, app.state.db
    task = old_task(engine, db)
    engine.attachments.r2 = None
    report = engine.cleanup.run()
    assert report["items"] == [] and "R2 configuration required" in report["errors"][0]["error"]
    assert s3.objects and db.list_attachments(task["id"])
    db.close()


def test_local_schema_upgrade_and_r2_config_validation(tmp_path):
    path = str(tmp_path / "legacy.db")
    with sqlite3.connect(path) as conn:
        conn.execute("CREATE TABLE task_attachments (id TEXT PRIMARY KEY, task_id TEXT, name TEXT, "
                     "media_type TEXT, size_bytes INTEGER, sha256 TEXT, created_at TEXT)")
        conn.execute("INSERT INTO task_attachments VALUES ('old', 'T-1', 'old.png', 'image/png', 3, 'hash', 'time')")
    db = Database(path)
    assert db.list_attachments("T-1")[0]["storage_backend"] == "local"
    db.close()
    db = Database(path)  # additive schema upgrade is repeatable
    assert db.list_attachments("T-1")[0]["storage_key"] is None
    db.close()
    settings = Settings(_env_file=None)
    assert configured_r2(settings) is None
    settings.r2_secret_access_key = SecretStr("private-secret")
    with pytest.raises(ValueError, match="R2 requires") as error:
        configured_r2(settings)
    assert "private-secret" not in str(error.value) and "private-secret" not in repr(settings)
    with pytest.raises(ValueError):
        Settings(attachment_url_ttl_seconds=3601, _env_file=None)
