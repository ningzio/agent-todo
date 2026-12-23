"""Synthetic Cue MCP uploads: encoding variants, attribution and safe errors."""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import random
import string
import struct
import zlib

import pytest
from fastapi.testclient import TestClient

from server.main import create_app
from shared.models import AttachmentUpload, TaskCreate, WorkerHeartbeatRequest
from shared.requirement_graph import RequirementNodeSpec

from test_mcp_and_api import call, rpc


def png_bytes(size: int) -> bytes:
    """A complete PNG, with real compressed RGB pixels and a sized text chunk."""
    width, height = (128, 186) if size >= 72_227 else (16, 16)
    pixels = random.Random(697).randbytes(width * height * 3)
    raw = b"".join(
        b"\0" + pixels[start:start + width * 3]
        for start in range(0, len(pixels), width * 3)
    )

    def chunk(kind, data):
        return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))

    compressed = zlib.compress(raw)
    assert zlib.decompress(compressed) == raw
    header = b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 2, 0, 0, 0))
    body = chunk(b"IDAT", compressed)
    end = chunk(b"IEND", b"")
    padding_size = size - len(header + body + end) - 12
    text = b"Comment\0" + b"x" * (padding_size - 8)
    result = header + body + chunk(b"tEXt", text) + end
    assert len(result) == size
    return result


@pytest.fixture(scope="module", params=[72_227, 73_729, 1_577], ids=["72227B", "73729B", "1577B"])
def png(request):
    return png_bytes(request.param)


@pytest.fixture
def cue_upload(settings):
    app = create_app(settings)
    with TestClient(app) as client:
        engine = app.state.engine
        engine.heartbeat(WorkerHeartbeatRequest(
            worker_id="mac-local", capabilities=["cue", "macos"],
            executor_concurrency={"cue": 1},
        ))
        task = engine.create_task(TaskCreate(title="Synthetic Cue screenshot", repo="agent-todo", draft=True))
        engine.create_requirement_graph_draft(task["id"])
        permissions = ["task.claim", "task.submit", "code.read"]
        engine.edit_requirement_graph_draft(task["id"], 0, [RequirementNodeSpec(
            node_key="cue_qc", instruction="Synthetic upload only.", acceptance="Upload screenshot evidence.",
            workspace_policy="none", code_input="none", required_capabilities=["cue", "macos"],
            required_permissions=permissions,
            legacy_stage_config={"name": "cue_qc", "role": "qc", "default_executor": "cue"},
        )])
        engine.approve_proposal(task["id"])
        state = engine.seal_requirement_graph(task["id"], 1)
        node_id = state["graph"]["nodes"][0]["node_id"]
        claim = engine.claim_requirement_graph_node(task["id"], node_id, "mac-local", executor="cue")
        identity = {"task_id": task["id"], "node_id": node_id,
                    "attempt_id": claim["attempt_id"], "fence": claim["fence"]}
        yield client, engine, identity
    app.state.db.close()


def encoding_variant(encoded, variant):
    if variant == "data-uri":
        return "data:image/png;base64," + encoded
    if variant == "ascii-whitespace":
        return " \t\r\n" + " \t\r\n\v\f".join(encoded[i:i + 76] for i in range(0, len(encoded), 76)) + "\f"
    if variant == "urlsafe":
        assert "+" in encoded and "/" in encoded
        return encoded.translate(str.maketrans("+/", "-_"))
    if variant == "unpadded":
        return encoded.rstrip("=")
    if variant == "combined":
        return " \tdata:image/png;base64,\r\n" + encoding_variant(
            encoding_variant(encoding_variant(encoded, "urlsafe"), "unpadded"), "ascii-whitespace",
        )
    assert variant == "standard"
    return encoded


@pytest.mark.parametrize("tool", ["upload_requirement_graph_node_evidence", "upload_attachment"])
@pytest.mark.parametrize("variant", ["standard", "data-uri", "ascii-whitespace", "urlsafe", "unpadded", "combined"])
def test_cue_png_encoding_roundtrip(cue_upload, png, variant, tool):
    client, engine, identity = cue_upload
    # The encoded quota applies to the normalized body, even exactly at the byte limit.
    engine.settings.attachment_max_file_bytes = len(png)
    args = identity if tool == "upload_requirement_graph_node_evidence" else {
        key: identity[key] for key in ("task_id", "attempt_id")
    }
    result = call(client, "/mcp/agent", "agent-tok", tool, {
        **args, "filename": "cue.png", "media_type": "image/png",
        "expected_size": len(png), "expected_sha256": hashlib.sha256(png).hexdigest(),
        "content_base64": encoding_variant(base64.b64encode(png).decode("ascii"), variant),
    })
    assert result["size_bytes"] == len(png)
    assert result["sha256"] == hashlib.sha256(png).hexdigest()
    assert result["node_id"] == identity["node_id"]
    assert result["attempt_id"] == identity["attempt_id"]
    record = engine.list_attachments(identity["task_id"])[0]
    assert record["id"] == result["id"]
    assert record["node_id"] == identity["node_id"]
    assert record["attempt_id"] == identity["attempt_id"]
    assert engine.attachments.file_path(record).read_bytes() == png
    artifact = engine.get_requirement_graph_state(identity["task_id"])["graph"]["artifacts"][0]
    assert artifact["artifact_id"] == result["id"]
    assert artifact["sha256"] == result["sha256"]
    assert artifact["node_id"] == identity["node_id"]
    assert artifact["attempt_id"] == identity["attempt_id"]


@pytest.mark.parametrize("size", [3_072, 8_191, 8_192, 8_193, 12_003, 72_227])
@pytest.mark.parametrize("variant", ["standard", "data-uri", "ascii-whitespace", "urlsafe", "unpadded", "combined"])
def test_png_size_and_encoding_variants_roundtrip_through_storage_and_pages(stack, size, variant):
    task_id = stack.engine.create_task(TaskCreate(title="Synthetic attachment byte integrity"))["id"]
    stack.engine.claim("mac", ["codex"])
    source = png_bytes(size)
    digest = hashlib.sha256(source).hexdigest()
    encoded = encoding_variant(base64.b64encode(source).decode("ascii"), variant)

    record = stack.engine.upload_attachment(task_id, AttachmentUpload(
        filename="synthetic.png", media_type="image/png", content_base64=encoded,
        expected_size=size, expected_sha256=digest,
    ))

    assert record["size_bytes"] == size
    assert record["sha256"] == digest
    stored_record = stack.engine.list_attachments(task_id)[0]
    assert stored_record["size_bytes"] == size
    assert stored_record["sha256"] == digest
    stored = stack.engine.attachments.file_path(record).read_bytes()
    assert len(stored) == size
    assert hashlib.sha256(stored).hexdigest() == digest
    assert stored == source
    assert stored.endswith(b"\x00\x00\x00\x00IEND\xaeB`\x82")

    chunks = []
    offset = 0
    while True:
        page = stack.engine.get_attachment(task_id, record["id"], offset=offset, length=8_192)
        chunk = base64.b64decode(page["content_base64"], validate=True)
        assert page["offset"] == offset
        assert page["size_bytes"] == size
        assert page["sha256"] == digest
        chunks.append(chunk)
        expected_next = offset + len(chunk)
        assert page["next_offset"] == (expected_next if expected_next < size else None)
        if page["next_offset"] is None:
            break
        assert page["next_offset"] > offset
        offset = page["next_offset"]

    reread = b"".join(chunks)
    assert reread == source
    assert len(reread) == size
    assert hashlib.sha256(reread).hexdigest() == digest
    assert reread.endswith(b"\x00\x00\x00\x00IEND\xaeB`\x82")


def test_12003_byte_png_truncated_by_six_base64_chars_is_rejected(stack):
    task_id = stack.engine.create_task(TaskCreate(title="Synthetic truncated PNG"))["id"]
    stack.engine.claim("mac", ["codex"])
    source = png_bytes(12_003)
    encoded = base64.b64encode(source).decode("ascii")
    truncated = encoded[:-6]
    assert len(source) == 12_003
    assert len(encoded) == 16_004 and len(truncated) == 15_998
    assert len(truncated) % 4 == 2

    with pytest.raises(ValueError, match="expected_size"):
        stack.engine.upload_attachment(task_id, AttachmentUpload(
            filename="synthetic.png", media_type="image/png", content_base64=truncated,
            expected_size=12_003, expected_sha256=hashlib.sha256(source).hexdigest(),
        ))
    assert stack.engine.list_attachments(task_id) == []
    assert not stack.engine.attachments.task_dir(task_id).exists()


def test_expected_sha256_mismatch_is_rejected_before_storage(stack):
    task_id = stack.engine.create_task(TaskCreate(title="Synthetic attachment digest mismatch"))["id"]
    stack.engine.claim("mac", ["codex"])
    source = png_bytes(3_072)
    with pytest.raises(ValueError, match="expected_sha256"):
        stack.engine.upload_attachment(task_id, AttachmentUpload(
            filename="synthetic.png", content_base64=base64.b64encode(source).decode("ascii"),
            expected_size=len(source), expected_sha256="0" * 64,
        ))
    assert stack.engine.list_attachments(task_id) == []
    assert not stack.engine.attachments.task_dir(task_id).exists()


INVALID_ENCODINGS = [
    pytest.param("PRIVATESTART!PRIVATEEND", id="invalid-character"),
    pytest.param("PRIVATESTART PRIVATEEND\u00a0", id="unicode-whitespace"),
    pytest.param("PRIVATESTART PRIVATEEND\u2603", id="non-ascii"),
    pytest.param("PRIVATESTART=PRIVATEEND", id="embedded-padding"),
    pytest.param("=PRIVATESTARTPRIVATEEND", id="leading-padding"),
    pytest.param("PRIVATESTARTPRIVATEEND===", id="excess-padding"),
    pytest.param("PRIVATESTARTPRIVATEENDAA=", id="padding-after-full-quartet"),
    pytest.param("PRIVATESTARTPRIVATEENDAA====", id="excess-padding-full-quartet"),
    pytest.param("PRIVATESTARTPRIVATEEND" + "A" * 3, id="length-mod-one"),
    pytest.param("PRIVATESTART\\nPRIVATEEND", id="literal-json-escape"),
    pytest.param("data:image/png,PRIVATESTARTPRIVATEEND", id="non-base64-data-uri"),
    pytest.param("data:image/png;base64,PRIVATESTART!PRIVATEEND", id="invalid-data-uri-body"),
    pytest.param("", id="truncated-png"),  # Populated from a complete synthetic image below.
]


def diagnostics_from(message):
    return json.loads(message.split("diagnostics=", 1)[1])


@pytest.mark.parametrize("encoded", INVALID_ENCODINGS)
def test_invalid_mcp_upload_reports_only_statistics(cue_upload, caplog, encoded):
    client, engine, identity = cue_upload
    if not encoded:
        encoded = base64.b64encode(png_bytes(72_227)).decode("ascii")[:-3]
        assert len(encoded) % 4 == 1
    with caplog.at_level(logging.WARNING):
        response = rpc(client, "/mcp/agent", "agent-tok", "tools/call", {
            "name": "upload_requirement_graph_node_evidence",
            "arguments": {**identity, "filename": "private.png", "content_base64": encoded},
        })
    assert response.status_code == 200
    result = response.json()["result"]
    assert result["isError"]
    message = result["structuredContent"]["error"]["message"]
    assert "valid base64" in message
    stats = diagnostics_from(message)
    assert stats["content_base64_length"] == len(encoded)
    assert stats["length_mod_4"] == len(encoded) % 4
    assert stats["ascii_whitespace_count"] == sum(c in " \t\r\n\v\f" for c in encoded)
    assert stats["standard_character_count"] == sum(c in string.ascii_letters + string.digits + "+/" for c in encoded)
    assert stats["urlsafe_character_count"] == sum(c in "-_" for c in encoded)
    assert stats["padding_count"] == encoded.count("=")
    assert stats["has_data_uri_prefix"] == encoded.startswith("data:")
    assert stats["standard_character_count"] + stats["urlsafe_character_count"] + stats["other_character_count"] + stats["ascii_whitespace_count"] + stats["padding_count"] == len(encoded)
    for field in ("padding_position", "first_character_class", "last_character_class"):
        assert isinstance(stats[field], str)
    for field in ("task_id", "node_id", "attempt_id"):
        assert stats[field] == identity[field]
    own_logs = [r.getMessage() for r in caplog.records if r.name == "agent_todo.attachments"]
    assert len(own_logs) == 1
    assert diagnostics_from(own_logs[0]) == stats
    # Check the wire response AND every captured logger, including MCP tracebacks.
    visible = response.text + caplog.text
    for private in (encoded, "PRIVATESTART", "PRIVATEEND", encoded[:24], encoded[-24:]):
        assert private not in visible
    assert engine.list_attachments(identity["task_id"]) == []
    assert engine.get_requirement_graph_state(identity["task_id"])["graph"]["artifacts"] == []
    assert not engine.attachments.task_dir(identity["task_id"]).exists()


@pytest.mark.parametrize("encoded,expected", [
    (" \tAB-_!===\r\n", {"content_base64_length": 12, "length_mod_4": 0,
                          "ascii_whitespace_count": 4, "standard_character_count": 2,
                          "urlsafe_character_count": 2, "other_character_count": 1,
                          "padding_count": 3, "padding_position": "trailing",
                          "has_data_uri_prefix": False,
                          "first_character_class": "ascii_whitespace",
                          "last_character_class": "ascii_whitespace"}),
    ("=PRIVATESTART!PRIVATEEND", {"padding_position": "leading", "first_character_class": "padding",
                                "last_character_class": "standard"}),
    ("-PRIVATESTART=PRIVATEEND_", {"padding_position": "embedded", "first_character_class": "urlsafe",
                                 "last_character_class": "urlsafe"}),
    ("\u2603PRIVATESTART!PRIVATEEND@", {"padding_position": "none", "first_character_class": "non_ascii",
                                 "last_character_class": "other_ascii"}),
])
def test_diagnostic_categories_are_precise(stack, encoded, expected):
    task_id = stack.engine.create_task(TaskCreate(title="Diagnostic categories"))["id"]
    stack.engine.claim("mac", ["codex"])
    with pytest.raises(ValueError) as error:
        stack.engine.upload_attachment(task_id, AttachmentUpload(filename="bytes", content_base64=encoded))
    stats = diagnostics_from(str(error.value))
    assert {key: stats[key] for key in expected} == expected


def test_normalized_encoding_keeps_decoded_and_task_quotas(stack):
    task_id = stack.engine.create_task(TaskCreate(title="Normalized upload quotas"))["id"]
    stack.engine.claim("mac", ["codex"])
    stack.settings.attachment_max_file_bytes = 4
    stack.settings.attachment_max_task_bytes = 6
    # Five bytes share the same encoded length as four; decoded-byte checks still apply.
    too_large = AttachmentUpload(filename="bytes", content_base64="data:;base64, MTIzNDU")
    with pytest.raises(ValueError, match="single-file limit"):
        stack.engine.upload_attachment(task_id, too_large)
    small = AttachmentUpload(filename="bytes", content_base64="data:;base64, MTIzNA")
    stack.engine.upload_attachment(task_id, small)
    with pytest.raises(ValueError, match="per-task limit"):
        stack.engine.upload_attachment(task_id, small)
    assert len(stack.engine.list_attachments(task_id)) == 1


def test_legacy_upload_and_stage_errors_include_claim_context(stack, caplog):
    task_id = stack.engine.create_task(TaskCreate(title="Legacy diagnostic context"))["id"]
    stack.engine.claim("mac", ["codex"])
    task = stack.db.get_task(task_id)
    attempt_id = task["session_refs"][task["current_stage"]]["claim_id"]
    invalid = AttachmentUpload(filename="private.txt", content_base64="PRIVATESTART!PRIVATEEND")
    for operation in (
        lambda: stack.engine.upload_attachment(task_id, invalid),
        lambda: stack.engine.submit_stage_result(task_id, "rejected", attachments=[invalid]),
    ):
        with caplog.at_level(logging.WARNING), pytest.raises(ValueError) as error:
            operation()
        stats = diagnostics_from(str(error.value))
        assert stats["task_id"] == task_id
        assert stats["attempt_id"] == attempt_id
        assert stats["node_id"] is None
        assert "PRIVATESTART" not in str(error.value) + caplog.text
    assert stack.db.get_task(task_id)["status"] == "running"
    assert stack.engine.list_attachments(task_id) == []


@pytest.mark.parametrize("content", ["YQ", "YQ=", "YQ==", "YWI", "YWI="])
def test_missing_or_partial_padding_is_unambiguous(stack, content):
    task_id = stack.engine.create_task(TaskCreate(title="Padding"))["id"]
    stack.engine.claim("mac", ["codex"])
    record = stack.engine.upload_attachment(task_id, AttachmentUpload(filename="bytes", content_base64=content))
    assert stack.engine.attachments.file_path(record).read_bytes() == (b"ab" if content.startswith("YW") else b"a")
