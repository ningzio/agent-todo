"""Quota-limited local/R2 attachments. Transport is bytes, never worker paths."""

from __future__ import annotations

import base64
import binascii
import hashlib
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
from .r2 import R2Storage, configured_r2

log = logging.getLogger("agent_todo.attachments")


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
        self.r2 = configured_r2(settings)

    def task_dir(self, task_id: str) -> Path:
        return controlled_path(
            self.root, self.root / task_directory_name(task_id), outside_git=True
        )

    def file_path(self, record: dict[str, Any]) -> Path:
        if not re.fullmatch(r"[0-9a-f]{32}", record["id"]):
            raise ValueError("invalid attachment id")
        return controlled_path(self.root, self.task_dir(record["task_id"]) / record["id"])

    @staticmethod
    def object_key(record: dict[str, Any]) -> str:
        if not re.fullmatch(r"[0-9a-f]{32}", record["id"]):
            raise ValueError("invalid attachment id")
        return f"attachments/{task_directory_name(record['task_id'])}/{record['id']}"

    def r2_location(self, record: dict[str, Any]) -> tuple[R2Storage, str]:
        if self.r2 is None:
            raise ValueError("R2 configuration required for this attachment")
        if record["storage_bucket"] != self.r2.bucket:
            raise ValueError("R2 attachment bucket does not match configuration")
        key = self.object_key(record)
        if record["storage_key"] != key:
            raise ValueError("invalid R2 attachment key")
        return self.r2, key

    def get_record(self, task_id: str, attachment_id: str) -> dict[str, Any]:
        record = self.db.get_attachment(task_id, attachment_id)
        if record is None:
            raise ValueError("attachment not found (or already cleaned)")
        if record["storage_backend"] not in {"local", "r2"}:
            raise ValueError("unsupported attachment storage backend")
        return record

    def download_url(self, record: dict[str, Any], preview: bool) -> str | None:
        if record["storage_backend"] == "local":
            return None
        backend, key = self.r2_location(record)
        return backend.presign(key, record, preview)

    @contextmanager
    def add_many(
        self, task_id: str, uploads: list[AttachmentUpload]
    ) -> Iterator[list[dict[str, Any]]]:
        """Caller holds the DB transaction, including any stage transition.

        Quotas are checked before writing. On a failed transition, remove
        every newly written file as well as letting SQLite roll back metadata.
        """
        decoded: list[tuple[str, str, bytes]] = []
        used = sum(a["size_bytes"] for a in self.db.list_attachments(task_id))
        for upload in uploads:
            limit = self.settings.attachment_max_file_bytes
            if len(upload.content_base64) > 4 * ((limit + 2) // 3):
                raise ValueError(f"attachment exceeds single-file limit ({limit} bytes)")
            try:
                data = base64.b64decode(upload.content_base64, validate=True)
            except (ValueError, binascii.Error) as exc:
                raise ValueError("attachment content must be valid base64") from exc
            if len(data) > limit:
                raise ValueError(f"attachment exceeds single-file limit ({limit} bytes)")
            used += len(data)
            if used > self.settings.attachment_max_task_bytes:
                raise ValueError(
                    f"attachments exceed per-task limit ({self.settings.attachment_max_task_bytes} bytes)"
                )
            name = safe_filename(upload.filename)
            mime = upload.media_type or mimetypes.guess_type(name)[0] or "application/octet-stream"
            if not re.fullmatch(r"[\w!#$&^_.+-]+/[\w!#$&^_.+-]+", mime, flags=re.ASCII):
                raise ValueError("invalid attachment media type")
            decoded.append((name, mime, data))

        written: list[dict[str, Any]] = []
        records = []
        try:
            if decoded and self.r2 is None:
                self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
                self.task_dir(task_id).mkdir(parents=True, exist_ok=True, mode=0o700)
            for name, mime, data in decoded:
                record = {
                    "id": uuid4().hex, "task_id": task_id, "name": name,
                    "media_type": mime, "size_bytes": len(data),
                    "sha256": hashlib.sha256(data).hexdigest(), "created_at": now_iso(),
                    "storage_backend": "r2" if self.r2 else "local",
                    "storage_bucket": self.r2.bucket if self.r2 else None,
                    "storage_key": None,
                }
                if self.r2:
                    record["storage_key"] = self.object_key(record)
                    # Include uncertain PUT results in rollback cleanup too.
                    written.append(record)
                    self.r2.put(record["storage_key"], record, data)
                else:
                    path = self.file_path(record)
                    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
                    written.append(record)
                    with os.fdopen(fd, "wb") as stream:
                        stream.write(data)
                self.db.insert_attachment(record)
                records.append(record)
            yield records
        except BaseException:
            for record in written:
                try:
                    if record["storage_backend"] == "r2":
                        backend, key = self.r2_location(record)
                        backend.delete(key)
                    else:
                        self.file_path(record).unlink(missing_ok=True)
                except (ValueError, OSError):
                    log.error("Attachment rollback cleanup failed for %s", record["id"])
            raise

    def read(self, task_id: str, attachment_id: str, offset: int, length: int | None) -> tuple[dict[str, Any], bytes]:
        record = self.get_record(task_id, attachment_id)
        if record["storage_backend"] == "r2":
            backend, key = self.r2_location(record)
            return record, backend.read(key, record["size_bytes"], offset, length)
        path = self.file_path(record)
        # O_NOFOLLOW also protects the final component between validation/open.
        try:
            with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb") as stream:
                stream.seek(offset)
                return record, stream.read(record["size_bytes"] if length is None else length)
        except FileNotFoundError as exc:
            raise ValueError("attachment content is no longer available") from exc
