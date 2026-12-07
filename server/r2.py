"""Private R2 objects and S3 SigV4 URLs. Never log credentials or signed URLs."""

from __future__ import annotations

from contextlib import closing
from typing import Any
from urllib.parse import quote, urlsplit

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from .config import Settings


class R2StorageError(ValueError):
    pass


def content_disposition(name: str, preview: bool = False) -> str:
    return f"{'inline' if preview else 'attachment'}; filename*=UTF-8''{quote(name, safe='')}"


class R2Storage:
    def __init__(self, settings: Settings):
        endpoint = urlsplit(settings.r2_endpoint)
        if (endpoint.scheme != "https" or not endpoint.hostname or endpoint.username
                or endpoint.password or endpoint.query or endpoint.fragment):
            raise ValueError("R2_ENDPOINT must be an HTTPS S3 endpoint without credentials or query parameters")
        self.bucket = settings.r2_bucket
        self.ttl = settings.attachment_url_ttl_seconds
        self.client = boto3.client(
            "s3", endpoint_url=settings.r2_endpoint, region_name="auto",
            aws_access_key_id=settings.r2_access_key_id.get_secret_value(),
            aws_secret_access_key=settings.r2_secret_access_key.get_secret_value(),
            config=Config(
                signature_version="s3v4", s3={"addressing_style": "path"},
                connect_timeout=5, read_timeout=30, retries={"max_attempts": 2},
                request_checksum_calculation="when_required",
                response_checksum_validation="when_required",
            ),
        )

    def _call(self, operation: str, **params: Any) -> Any:
        try:
            return getattr(self.client, operation)(Bucket=self.bucket, **params)
        except (BotoCoreError, ClientError):
            # SDK exception strings can contain request details. Expose only the
            # operation, never request URLs, credentials or signed query strings.
            raise R2StorageError(f"R2 attachment {operation} failed") from None

    def put(self, key: str, record: dict[str, Any], data: bytes) -> None:
        self._call(
            "put_object", Key=key, Body=data, ContentType=record["media_type"],
            ContentDisposition=content_disposition(record["name"]),
            CacheControl="private, no-store", Metadata={"sha256": record["sha256"]},
        )

    def read(self, key: str, size: int, offset: int, length: int | None) -> bytes:
        if offset >= size and size != 0:
            return b""
        end = size - 1 if length is None else min(size - 1, offset + length - 1)
        params = {"Range": f"bytes={offset}-{end}"} if size else {}
        response = self._call("get_object", Key=key, **params)
        try:
            with closing(response["Body"]) as body:
                return body.read()
        except (BotoCoreError, OSError):
            raise R2StorageError("R2 attachment read failed") from None

    def delete(self, key: str) -> None:
        self._call("delete_object", Key=key)

    def presign(self, key: str, record: dict[str, Any], preview: bool) -> str:
        try:
            return self.client.generate_presigned_url(
                "get_object", Params={
                    "Bucket": self.bucket, "Key": key,
                    "ResponseContentDisposition": content_disposition(record["name"], preview),
                    "ResponseContentType": record["media_type"].lower() if preview else "application/octet-stream",
                    "ResponseCacheControl": "private, no-store",
                }, ExpiresIn=self.ttl, HttpMethod="GET",
            )
        except (BotoCoreError, ClientError):
            raise R2StorageError("R2 attachment signing failed") from None


def configured_r2(settings: Settings) -> R2Storage | None:
    values = [settings.r2_endpoint, settings.r2_bucket,
              settings.r2_access_key_id.get_secret_value(),
              settings.r2_secret_access_key.get_secret_value()]
    if not any(values):
        return None
    if not all(values):
        raise ValueError("R2 requires R2_ENDPOINT, R2_BUCKET, R2_ACCESS_KEY_ID and R2_SECRET_ACCESS_KEY")
    return R2Storage(settings)
