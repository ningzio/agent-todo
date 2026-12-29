"""Hub-local, quota-limited attachments. Transport is bytes, never worker paths."""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import logging
import mimetypes
import os
import re
import unicodedata
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator
from uuid import uuid4

from shared.models import AttachmentUpload
from shared.storage import controlled_path, task_directory_name

from .config import Settings
from .db import Database, now_iso


log = logging.getLogger("agent_todo.attachments")
_ASCII_WHITESPACE = " \t\r\n\v\f"
_REMOVE_ASCII_WHITESPACE = str.maketrans("", "", _ASCII_WHITESPACE)
_STANDARD_BASE64 = frozenset("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/")
_BASE64_DATA_URI_PREFIX = re.compile(r"\Adata:[^,\r\n]*;base64,", re.IGNORECASE | re.ASCII)


def _normalize_base64(value: str) -> str:
    """Only reversible transport variants; leave alphabet validation to b64decode."""
    value = value.lstrip(_ASCII_WHITESPACE)
    prefix = _BASE64_DATA_URI_PREFIX.match(value)
    if prefix:
        value = value[prefix.end():]
    value = value.translate(_REMOVE_ASCII_WHITESPACE).translate(str.maketrans("-_", "+/"))
    if len(value) % 4 in {2, 3}:
        value += "=" * ((-len(value)) % 4)
    return value


def _base64_character_class(value: str) -> str:
    if not value:
        return "empty"
    if value in _STANDARD_BASE64:
        return "standard"
    if value in "-_":
        return "urlsafe"
    if value == "=":
        return "padding"
    if value in _ASCII_WHITESPACE:
        return "ascii_whitespace"
    return "other_ascii" if value.isascii() else "non_ascii"


def _base64_diagnostics(value: str) -> dict[str, Any]:
    """Statistics describe the original input, never characters or excerpts."""
    whitespace = standard = urlsafe = other = padding = 0
    for char in value:
        if char in _STANDARD_BASE64:
            standard += 1
        elif char in "-_":
            urlsafe += 1
        elif char == "=":
            padding += 1
        elif char in _ASCII_WHITESPACE:
            whitespace += 1
        else:
            other += 1
    compact = value.translate(_REMOVE_ASCII_WHITESPACE)
    position = "none"
    if padding:
        if not compact.strip("="):
            position = "only_padding"
        elif "=" not in compact.rstrip("="):
            position = "trailing"
        elif "=" not in compact.lstrip("="):
            position = "leading"
        else:
            position = "embedded"
    return {
        "content_base64_length": len(value), "length_mod_4": len(value) % 4,
        "ascii_whitespace_count": whitespace, "standard_character_count": standard,
        "urlsafe_character_count": urlsafe, "other_character_count": other,
        "padding_count": padding, "padding_position": position,
        "has_data_uri_prefix": value.lstrip(_ASCII_WHITESPACE)[:5].lower() == "data:",
        "first_character_class": _base64_character_class(value[:1]),
        "last_character_class": _base64_character_class(value[-1:]),
    }


# Do not trust uploader-provided MIME types for active content. Keep this
# allowlist in sync with attachmentPreviewType() in the dashboard.
PREVIEW_TYPES = {
    **dict.fromkeys((".png",), "image/png"),
    **dict.fromkeys((".jpg", ".jpeg"), "image/jpeg"),
    ".gif": "image/gif", ".webp": "image/webp", ".avif": "image/avif",
    ".bmp": "image/bmp", ".ico": "image/x-icon", ".svg": "image/svg+xml",
    ".pdf": "application/pdf", ".html": "text/html", ".htm": "text/html",
    ".mp3": "audio/mpeg", ".wav": "audio/wav", ".ogg": "audio/ogg",
    ".oga": "audio/ogg", ".m4a": "audio/mp4", ".aac": "audio/aac",
    ".flac": "audio/flac", ".opus": "audio/ogg",
    ".mp4": "video/mp4", ".webm": "video/webm", ".ogv": "video/ogg",
    ".mov": "video/quicktime", ".m4v": "video/mp4",
    ".md": "text/markdown", ".markdown": "text/markdown",
    ".json": "application/json",
    **dict.fromkeys((
        ".txt", ".log", ".csv", ".tsv", ".xml", ".yaml", ".yml", ".toml",
        ".ini", ".cfg", ".conf", ".py", ".js", ".mjs", ".cjs", ".ts",
        ".tsx", ".jsx", ".css", ".scss", ".sh", ".bash", ".zsh", ".sql",
        ".c", ".h", ".cpp", ".hpp", ".cc", ".cs", ".java", ".go", ".rs",
        ".rb", ".php", ".swift", ".kt", ".diff", ".patch", ".rst",
    ), "text/plain"),
}
IMAGE_MIME_TYPES = {mime for mime in PREVIEW_TYPES.values() if mime.startswith("image/")}
# Keyboard events in an opaque-origin frame do not reach the dashboard. This
# document-start bridge sends only a close request; the parent checks its source.
HTML_PREVIEW_PREFIX = b'''<!doctype html><meta charset="utf-8"><script>
addEventListener('keydown', function(event) {
  if (event.key === 'Escape') parent.postMessage({type: 'agenthub:preview-escape'}, '*');
}, true);
</script>'''


def preview_media_type(record: dict[str, Any]) -> str | None:
    suffix = Path(record["name"]).suffix.lower()
    if suffix:
        return PREVIEW_TYPES.get(suffix)
    # Preserve existing extensionless image attachments, but never promote an
    # unknown extension (such as .zip) based on its supplied MIME type.
    mime = record["media_type"].lower()
    return mime if mime in IMAGE_MIME_TYPES else None


def preview_csp(media_type: str) -> str:
    if media_type == "text/html":
        # Opaque origin even on direct navigation; scripts cannot use the Hub's
        # DOM/storage, authenticated network requests, forms, or nested frames.
        return ("sandbox allow-scripts; default-src 'none'; script-src 'unsafe-inline'; "
                "style-src 'unsafe-inline'; img-src data: blob:; font-src data:; "
                "media-src data: blob:; connect-src 'none'; frame-src 'none'; "
                "form-action 'none'; base-uri 'none'")
    if media_type == "image/svg+xml" or media_type.startswith("text/") or media_type == "application/json":
        return "sandbox; default-src 'none'; style-src 'unsafe-inline'; img-src data:; base-uri 'none'; form-action 'none'"
    return "default-src 'none'; base-uri 'none'"


def byte_range(value: str, size: int) -> tuple[int, int] | None:
    """One media byte range; ignore other units/multipart, reject invalid bounds."""
    if not value.startswith("bytes=") or "," in value:
        return None
    match = re.fullmatch(r"bytes=(\d*)-(\d*)", value)
    if not match or not any(match.groups()) or size == 0:
        raise ValueError("invalid byte range")
    start, end = match.groups()
    if not start:
        if int(end) == 0:
            raise ValueError("invalid byte range")
        return max(0, size - int(end)), size - 1
    first, last = int(start), min(int(end), size - 1) if end else size - 1
    if first >= size or last < first:
        raise ValueError("unsatisfiable byte range")
    return first, last


def safe_filename(filename: str) -> str:
    filename = unicodedata.normalize("NFC", filename.replace("\\", "/").split("/")[-1])
    clean = "".join(c if c.isalnum() or c in "-_. " else "_" for c in filename)
    return clean.strip(" .")[:180] or "attachment"


class AttachmentStore:
    def __init__(self, db: Database, settings: Settings):
        self.db = db
        self.settings = settings
        root = Path(settings.attachment_root).expanduser().absolute()
        self.root = controlled_path(root, root, outside_git=True)

    def task_dir(self, task_id: str) -> Path:
        return controlled_path(
            self.root, self.root / task_directory_name(task_id), outside_git=True
        )

    def file_path(self, record: dict[str, Any]) -> Path:
        if not re.fullmatch(r"[0-9a-f]{32}", record["id"]):
            raise ValueError("invalid attachment id")
        return controlled_path(self.root, self.task_dir(record["task_id"]) / record["id"])

    @contextmanager
    def add_many(
        self, task_id: str, uploads: list[AttachmentUpload],
        *, node_id: str | None = None, attempt_id: str | None = None,
    ) -> Iterator[list[dict[str, Any]]]:
        """Caller holds the DB transaction, including any stage transition.

        Quotas are checked before writing. On a failed transition, remove
        every newly written file as well as letting SQLite roll back metadata.
        """
        decoded: list[tuple[str, str, bytes, str]] = []
        used = sum(a["size_bytes"] for a in self.db.list_attachments(task_id))
        for upload in uploads:
            limit = self.settings.attachment_max_file_bytes
            encoded = _normalize_base64(upload.content_base64)
            if len(encoded) > 4 * ((limit + 2) // 3):
                raise ValueError(f"attachment exceeds single-file limit ({limit} bytes)")
            try:
                body = encoded.rstrip("=")
                # validate=True alone accepts excess padding after full quartets.
                if len(encoded) % 4 or "=" in body or len(encoded) - len(body) > 2:
                    raise ValueError("invalid base64 length or padding")
                data = base64.b64decode(encoded, validate=True)
            except (ValueError, binascii.Error):
                diagnostics = {
                    **_base64_diagnostics(upload.content_base64),
                    "task_id": task_id, "node_id": node_id, "attempt_id": attempt_id,
                }
                message = "attachment content must be valid base64; diagnostics=" + json.dumps(
                    diagnostics, sort_keys=True,
                )
                log.warning("%s", message)
                raise ValueError(message) from None
            if len(data) > limit:
                raise ValueError(f"attachment exceeds single-file limit ({limit} bytes)")
            if upload.expected_size is not None and len(data) != upload.expected_size:
                raise ValueError("attachment byte count does not match expected_size")
            digest = hashlib.sha256(data).hexdigest()
            if (upload.expected_sha256 is not None
                    and digest != upload.expected_sha256.lower()):
                raise ValueError("attachment SHA-256 does not match expected_sha256")
            used += len(data)
            if used > self.settings.attachment_max_task_bytes:
                raise ValueError(
                    f"attachments exceed per-task limit ({self.settings.attachment_max_task_bytes} bytes)"
                )
            name = safe_filename(upload.filename)
            mime = upload.media_type or mimetypes.guess_type(name)[0] or "application/octet-stream"
            if not re.fullmatch(r"[\w!#$&^_.+-]+/[\w!#$&^_.+-]+", mime, flags=re.ASCII):
                raise ValueError("invalid attachment media type")
            decoded.append((name, mime, data, digest))

        written: list[Path] = []
        records = []
        try:
            if decoded:
                self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
                self.task_dir(task_id).mkdir(parents=True, exist_ok=True, mode=0o700)
            for name, mime, data, digest in decoded:
                record = {
                    "id": uuid4().hex, "task_id": task_id, "name": name,
                    "media_type": mime, "size_bytes": len(data),
                    "sha256": digest, "created_at": now_iso(),
                }
                path = self.file_path(record)
                fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                written.append(path)
                with os.fdopen(fd, "wb") as stream:
                    stream.write(data)
                self.db.insert_attachment(record)
                records.append(record)
            yield records
        except BaseException:
            for path in written:
                path.unlink(missing_ok=True)
            raise

    def read(self, task_id: str, attachment_id: str, offset: int, length: int | None,
             *, verify: bool = False) -> tuple[dict[str, Any], bytes]:
        record = self.db.get_attachment(task_id, attachment_id)
        if record is None:
            raise ValueError("attachment not found (or already cleaned)")
        path = self.file_path(record)
        # O_NOFOLLOW also protects the final component between validation/open.
        try:
            with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb") as stream:
                size = record["size_bytes"]
                if verify and os.fstat(stream.fileno()).st_size != size:
                    raise ValueError("attachment size differs from stored size_bytes")
                if verify:
                    # Dot permits an empty terminal page past EOF. The engine
                    # checks the requested offset against this same record.
                    offset = min(offset, size)
                stream.seek(offset)
                data = stream.read(size if length is None else length)
                if verify:
                    if len(data) != min(size - offset, length if length is not None else size):
                        raise ValueError("incomplete attachment read, retry from the same offset")
                    # Verify the whole file at completion, including resumed reads.
                    # Use the same descriptor and avoid rehashing it on every page.
                    if offset + len(data) == size:
                        stream.seek(0)
                        if hashlib.file_digest(stream, "sha256").hexdigest() != record["sha256"]:
                            raise ValueError("attachment SHA-256 differs from stored sha256")
                return record, data
        except FileNotFoundError as exc:
            raise ValueError("attachment content is no longer available") from exc
