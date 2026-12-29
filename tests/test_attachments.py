from __future__ import annotations

import base64
import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from server.config import Settings
from server.db import Database
from server.engine import EngineError, TaskEngine
from server.main import create_app
from shared.models import AttachmentUpload, TaskCreate

from test_mcp_and_api import WORKER, call, rpc


def upload(data=b"image-bytes", name="shot.png", mime="image/png"):
    return AttachmentUpload(filename=name, content_base64=base64.b64encode(data).decode(), media_type=mime)


def running(stack):
    task = stack.engine.create_task(TaskCreate(title="attachments"))
    stack.engine.claim("mac", ["codex"])
    return task["id"]


def test_attachment_mcp_roundtrip_and_protected_dashboard_download(settings):
    app = create_app(settings)
    with TestClient(app) as client:
        tid = call(client, "/mcp/muse", "muse-tok", "create_task", {"title": "screenshots"})["id"]
        client.post("/api/workers/claim", headers=WORKER, json={"worker_id": "mac", "capabilities": ["codex"]})
        payload = upload(b"\x89PNG\r\n\x00image", "../../private\\shot.png").model_dump()
        first = call(client, "/mcp/agent", "agent-tok", "upload_attachment", {"task_id": tid, **payload})
        second = call(client, "/mcp/agent", "agent-tok", "upload_attachment", {"task_id": tid, **payload})
        assert first["name"] == second["name"] == "shot.png"
        assert first["id"] != second["id"]
        assert first["size_bytes"] == 12 and first["media_type"] == "image/png"
        path = Path(settings.attachment_root) / tid / first["id"]
        assert path.read_bytes() == b"\x89PNG\r\n\x00image"
        assert (path.stat().st_mode & 0o777) == 0o600
        listed = call(client, "/mcp/muse", "muse-tok", "list_attachments", {"task_id": tid})
        assert [a["id"] for a in listed] == [first["id"], second["id"]]
        data = b""
        offset = 0
        while offset is not None:
            chunk = call(client, "/mcp/muse", "muse-tok", "get_attachment", {
                "task_id": tid, "attachment_id": first["id"], "offset": offset, "length": 3,
            })
            data += base64.b64decode(chunk["content_base64"])
            offset = chunk["next_offset"]
        assert data == path.read_bytes()
        assert chunk["sha256"] == hashlib.sha256(data).hexdigest()
        detail = call(client, "/mcp/muse", "muse-tok", "get_task_detail", {"task_id": tid})
        assert len(detail["attachments"]) == 2
        url = f"/api/ui/tasks/{tid}/attachments/{first['id']}"
        for token in (None, "agent-tok", "muse-tok", "work-tok"):
            assert client.get(url, headers={"Authorization": f"Bearer {token}"} if token else {}).status_code == 401
            assert client.get(url + "?preview=1", headers={"Authorization": f"Bearer {token}"} if token else {}).status_code == 401
        client.post("/api/auth/login", json={"token": "adm"})
        assert len(client.get(f"/api/ui/tasks/{tid}").json()["attachments"]) == 2
        downloaded = client.get(url)
        assert downloaded.content == data
        assert downloaded.headers["content-type"] == "application/octet-stream"
        assert downloaded.headers["content-disposition"].startswith("attachment;")
        assert downloaded.headers["x-content-type-options"] == "nosniff"
        assert downloaded.headers["content-security-policy"] == "sandbox"
        preview = client.get(url + "?preview=1")
        assert preview.content == data
        assert preview.headers["content-type"] == "image/png"
        assert preview.headers["content-disposition"].startswith("inline;")
        assert preview.headers["x-content-type-options"] == "nosniff"
        assert preview.headers["cache-control"] == "no-store"
        assert "sandbox" not in preview.headers["content-security-policy"]
        # Lowering upload quotas must not truncate existing downloads.
        original_limit = settings.attachment_max_file_bytes
        settings.attachment_max_file_bytes = 1
        assert client.get(url).content == data
        settings.attachment_max_file_bytes = original_limit
        assert client.get(f"/static/{tid}/{first['id']}").status_code == 404
        # Stage uploads are persisted before the notification is rendered.
        result = call(client, "/mcp/agent", "agent-tok", "submit_stage_result", {
            "task_id": tid, "summary": "complete report is stored here",
            "attachments": [upload(b"secret-log-content", "report.txt", "text/plain").model_dump()],
        })
        assert result["status"] == "in_review"
        body = app.state.db.list_outbox()[0]["body"]
        assert "Attachments: 3" in body
        assert "secret-log-content" not in body and "report.txt" not in body
        other = call(client, "/mcp/muse", "muse-tok", "create_task", {"title": "other"})["id"]
        bad = rpc(client, "/mcp/muse", "muse-tok", "tools/call", {"name": "get_attachment", "arguments": {
            "task_id": other, "attachment_id": first["id"],
        }}).json()["result"]
        assert bad["isError"] and "not found" in str(bad["content"])
    app.state.db.close()


@pytest.mark.parametrize("media_type,data,name", [
    ("image/jpeg", b"\xff\xd8\xffjpeg", "shot.jpg"),
    ("image/webp", b"RIFFimageWEBP", "shot.webp"),
    ("image/svg+xml", b'<svg xmlns="http://www.w3.org/2000/svg"><script>alert(1)</script></svg>', "shot.svg"),
    ("text/html", b"<script>alert(1)</script>", "report.html"),
    ("application/octet-stream", b"opaque", "archive.zip"),
])
def test_preview_uses_extension_types_and_keeps_active_content_restricted(settings, media_type, data, name):
    app = create_app(settings)
    with TestClient(app) as client:
        tid = app.state.engine.create_task(TaskCreate(title="preview"))["id"]
        other = app.state.engine.create_task(TaskCreate(title="other"))["id"]
        app.state.engine.claim("mac", ["codex"])
        attachment = app.state.engine.upload_attachment(tid, upload(data, name, media_type))
        url = f"/api/ui/tasks/{tid}/attachments/{attachment['id']}"
        auth = {"Authorization": "Bearer adm"}
        response = client.get(url + "?preview=1", headers=auth)
        if media_type.startswith("image/"):
            assert response.status_code == 200
            assert response.content == data
            assert response.headers["content-type"] == media_type
            assert f"filename*=UTF-8''{name}" in response.headers["content-disposition"]
            if media_type == "image/svg+xml":
                assert response.headers["content-security-policy"].startswith("sandbox;")
            else:
                assert response.headers["content-security-policy"].startswith("default-src 'none';")
                assert "sandbox" not in response.headers["content-security-policy"]
        elif media_type == "text/html":
            assert response.status_code == 200
            assert response.headers["content-type"].startswith("text/html")
            assert "sandbox allow-scripts" in response.headers["content-security-policy"]
        else:
            assert response.status_code == 415
        download = client.get(url + "?preview=0", headers=auth)
        assert download.status_code == 200 and download.content == data
        assert download.headers["content-type"] == "application/octet-stream"
        assert download.headers["content-disposition"].startswith("attachment;")
        assert download.headers["content-security-policy"] == "sandbox"
        assert client.get(f"/api/ui/tasks/{other}/attachments/{attachment['id']}?preview=1", headers=auth).status_code == 400
    app.state.db.close()


def test_attachment_limits_and_invalid_data_are_atomic(stack):
    tid = running(stack)
    stack.settings.attachment_max_file_bytes = 4
    stack.settings.attachment_max_task_bytes = 6
    for value, message in [
        (upload(b"12345"), "single-file limit"),
        (AttachmentUpload(filename="log", content_base64="!!"), "valid base64"),
        (upload(b"hi", mime="text/plain\r\ninjected"), "media type"),
    ]:
        with pytest.raises(ValueError, match=message):
            stack.engine.upload_attachment(tid, value)
    assert stack.engine.list_attachments(tid) == []
    with pytest.raises(ValueError, match="per-task limit"):
        stack.engine.submit_stage_result(tid, "rejected", attachments=[upload(b"1234"), upload(b"567")])
    assert stack.engine.list_attachments(tid) == []
    assert stack.db.get_task(tid)["status"] == "running"
    assert stack.db.get_task(tid)["result_summary"] is None
    first = stack.engine.upload_attachment(tid, upload(b"1234"))
    with pytest.raises(ValueError, match="per-task limit"):
        stack.engine.upload_attachment(tid, upload(b"567"))
    stack.engine.submit_stage_result(tid, "accepted", attachments=[upload(b"56")])
    assert sum(a["size_bytes"] for a in stack.engine.list_attachments(tid)) == 6
    assert stack.engine.get_attachment(tid, first["id"])["content_base64"] == "MTIzNA=="
    with pytest.raises(EngineError, match="expected running"):
        stack.engine.upload_attachment(tid, upload(b"x"))
    for offset, length in [(-1, 1), (0, 0), (0, 1024 * 1024 + 1)]:
        with pytest.raises(EngineError, match="offset"):
            stack.engine.get_attachment(tid, first["id"], offset, length)


def test_media_preview_supports_ranges_and_download_remains_attachment(settings):
    app = create_app(settings)
    with TestClient(app) as client:
        tid = app.state.engine.create_task(TaskCreate(title="media"))["id"]
        app.state.engine.claim("mac", ["codex"])
        data = b"0123456789"
        attachment = app.state.engine.upload_attachment(tid, upload(data, "clip.mp4", "video/mp4"))
        url = f"/api/ui/tasks/{tid}/attachments/{attachment['id']}"
        auth = {"Authorization": "Bearer adm"}
        response = client.get(url + "?preview=1", headers={**auth, "Range": "bytes=2-5"})
        assert response.status_code == 206
        assert response.content == b"2345"
        assert response.headers["content-range"] == "bytes 2-5/10"
        assert response.headers["accept-ranges"] == "bytes"
        assert response.headers["content-type"] == "video/mp4"
        assert response.headers["content-disposition"].startswith("inline;")
        assert client.get(url, headers=auth).headers["content-disposition"].startswith("attachment;")
        assert client.get(url + "?preview=1", headers={**auth, "Range": "bytes=50-60"}).status_code == 416
    app.state.db.close()


def test_upload_rollback_removes_files_if_stage_transition_fails(stack, monkeypatch):
    tid = running(stack)
    def fail(*args, **kwargs):
        raise RuntimeError("notification failure")
    monkeypatch.setattr(stack.engine, "_advance", fail)
    with pytest.raises(RuntimeError, match="notification failure"):
        stack.engine.submit_stage_result(tid, "report", attachments=[upload()])
    assert stack.engine.list_attachments(tid) == []
    assert not list(stack.engine.attachments.task_dir(tid).iterdir())
    assert stack.db.get_task(tid)["result_summary"] is None


def test_concurrent_uploads_share_a_transactional_task_quota(stack):
    tid = running(stack)
    stack.settings.attachment_max_task_bytes = 6
    db2 = Database(stack.settings.db_path)
    other = TaskEngine(db2, stack.settings, stack.notifier)
    def add(engine):
        try:
            return engine.upload_attachment(tid, upload(b"1234"))
        except ValueError as exc:
            return str(exc)
    try:
        with ThreadPoolExecutor(2) as pool:
            results = list(pool.map(add, [stack.engine, other]))
        assert sum(isinstance(r, dict) for r in results) == 1
        assert any("per-task limit" in str(r) for r in results)
        assert len(stack.engine.list_attachments(tid)) == 1
        assert len(list(stack.engine.attachments.task_dir(tid).iterdir())) == 1
    finally:
        db2.close()


def test_attachment_storage_rejects_git_and_symlink_paths(stack, tmp_path):
    tid = running(stack)
    outside = tmp_path / "outside"
    outside.mkdir()
    root = Path(stack.settings.attachment_root)
    root.mkdir()
    (root / tid).symlink_to(outside, target_is_directory=True)
    with pytest.raises(ValueError, match="symlink"):
        stack.engine.upload_attachment(tid, upload(name="../escape.png"))
    assert list(outside.iterdir()) == []
    (root / tid).unlink()
    record = stack.engine.upload_attachment(tid, upload(name="<script>bad</script>"))
    file = root / tid / record["id"]
    file.unlink()
    file.symlink_to(tmp_path / "private")
    with pytest.raises(ValueError, match="symlink"):
        stack.engine.get_attachment(tid, record["id"])
    repo = tmp_path / "repo"
    (repo / ".git").mkdir(parents=True)
    with pytest.raises(ValueError, match="outside git"):
        TaskEngine(stack.db, Settings(attachment_root=str(repo / "attachments"), _env_file=None), stack.notifier)
    alias = tmp_path / "alias"
    alias.symlink_to(outside, target_is_directory=True)
    with pytest.raises(ValueError, match="symlink"):
        TaskEngine(stack.db, Settings(attachment_root=str(alias / "attachments"), _env_file=None), stack.notifier)


def test_large_attachment_resumes_in_bounded_agent_mcp_responses(settings):
    app = create_app(settings.model_copy(update={"agent_mcp_tokens": "cue=test-cue"}))
    with TestClient(app) as client:
        engine = app.state.engine
        tid = engine.create_task(TaskCreate(title="large attachment"))["id"]
        engine.claim("mac", ["codex"])
        data = (bytes(range(256)) * 1403)[:358933]
        digest = hashlib.sha256(data).hexdigest()
        record = engine.upload_attachment(tid, upload(data))
        args = {"task_id": tid, "attachment_id": record["id"]}
        detail = call(client, "/mcp/agent", "test-cue", "get_task_detail", {"task_id": tid})
        assert detail["attachment_content"]["max_chunk_bytes"] == 12288
        for who, limit in (("test-cue", 12288), ("agent-tok", 1048576)):
            failed = rpc(client, "/mcp/agent", who, "tools/call", {
                "name": "get_attachment", "arguments": {**args, "length": limit + 1},
            }).json()["result"]
            assert failed["isError"] and str(limit) in failed["structuredContent"]["error"]["message"]
        received = bytearray()
        while True:
            response = rpc(client, "/mcp/agent", "test-cue", "tools/call", {
                "name": "get_attachment", "arguments": args,
            })
            # FastMCP sends both text and structured content through the bridge.
            assert len(response.content) < 65536
            result = response.json()["result"]
            chunk = result["structuredContent"]
            assert json.loads(result["content"][0]["text"]) == chunk
            assert chunk["size_bytes"] == len(data) and chunk["sha256"] == digest
            assert chunk["offset"] == len(received)
            raw = base64.b64decode(chunk["content_base64"], validate=True)
            assert 0 < len(raw) == chunk["returned_bytes"] <= 12288
            assert hashlib.sha256(raw).hexdigest() == chunk["chunk_sha256"]
            received.extend(raw)
            if chunk["next_offset"] is None:
                break
            assert chunk["next_offset"] == len(received)
            args.update(offset=chunk["next_offset"], expected_size=len(data), expected_sha256=digest)
        assert received == data and hashlib.sha256(received).hexdigest() == digest
        resume = call(client, "/mcp/muse", "muse-tok", "get_attachment", {**args, "offset": 49140})
        assert base64.b64decode(resume["content_base64"]) == data[49140:resume["next_offset"]]


def test_attachment_read_rejects_invalid_resume_and_corruption(stack):
    tid = running(stack)
    read = stack.engine.get_attachment
    aid = stack.engine.upload_attachment(tid, upload(b"abcdef"))["id"]
    with pytest.raises(EngineError, match="offset"):
        read(tid, aid, 7)
    assert read(tid, aid, 6)["next_offset"] is None
    for key, value in [("expected_size", 5), ("expected_sha256", "0" * 64)]:
        with pytest.raises(EngineError, match=key):
            read(tid, aid, 3, **{key: value})
    path = Path(stack.settings.attachment_root) / tid / aid
    for broken, reason in [(b"abc", "size"), (b"abcdefg", "size"), (b"ABCdef", "SHA-256")]:
        path.write_bytes(broken)
        with pytest.raises(ValueError, match=reason):
            read(tid, aid, 3, 3)
