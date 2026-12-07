"""Resumable local -> R2 copy; switch metadata only after a full GET/hash check."""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from typing import Any

from .attachments import AttachmentStore
from .config import Settings
from .db import Database


def migrate(store: AttachmentStore, *, execute: bool = False) -> dict[str, Any]:
    if store.r2 is None:
        raise ValueError("R2 configuration is required for migration")
    records = store.db.local_attachments()
    report: dict[str, Any] = {"dry_run": not execute, "local_originals_retained": True,
                              "items": [], "errors": []}
    for record in records:
        item = {"task_id": record["task_id"], "attachment_id": record["id"],
                "size_bytes": record["size_bytes"], "sha256": record["sha256"],
                "storage_backend": "r2", "bucket": store.r2.bucket,
                "key": store.object_key(record)}
        try:
            # Read a consistent source, but never hold SQLite's write lock during
            # network I/O: large migrations must not starve worker heartbeats.
            with store.db.transaction():
                current = store.db.get_attachment(record["task_id"], record["id"])
                if current is None or current["storage_backend"] != "local":
                    continue
                _, data = store.read(record["task_id"], record["id"], 0, None)
                if len(data) != record["size_bytes"] or hashlib.sha256(data).hexdigest() != record["sha256"]:
                    raise ValueError("local attachment size/SHA-256 mismatch")
            if execute:
                store.r2.put(item["key"], record, data)
                copied = store.r2.read(item["key"], record["size_bytes"], 0, None)
                if len(copied) != len(data) or hashlib.sha256(copied).hexdigest() != record["sha256"]:
                    raise ValueError("R2 attachment size/SHA-256 mismatch; local record retained")
                with store.db.transaction():
                    # Cleanup or another migrator may have acted during the copy.
                    current = store.db.get_attachment(record["task_id"], record["id"])
                    if current is not None and current["storage_backend"] == "local":
                        store.db.move_attachment_to_r2(record["task_id"], record["id"],
                                                     store.r2.bucket, item["key"])
                if current is None:
                    store.r2.delete(item["key"])
                    continue
            report["items"].append({**item, "verified": True})
        except (ValueError, OSError) as exc:
            report["errors"].append({**item, "error": str(exc)})
    report["attachment_count"] = len(report["items"])
    report["total_bytes"] = sum(i["size_bytes"] for i in report["items"])
    return report


def cli() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", action="store_true", help="Copy to R2, verify and switch records (default: dry-run)")
    args = parser.parse_args()
    settings = Settings()
    db = Database(settings.db_path)
    try:
        report = migrate(AttachmentStore(db, settings), execute=args.execute)
        print(json.dumps(report, ensure_ascii=False, indent=2))
        if report["errors"]:
            sys.exit(1)
    finally:
        db.close()


if __name__ == "__main__":
    cli()
