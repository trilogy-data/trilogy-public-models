"""Upload to, and read back from, the public models bucket.

Signs with ``GOOGLE_HMAC_KEY`` / ``GOOGLE_HMAC_SECRET`` when they are set, which
is how the trilogy-cloud job authenticates, and otherwise uses Application
Default Credentials (``gcloud auth application-default login``).

Scripts importing this need ``boto3`` and ``google-cloud-storage``.
"""

from __future__ import annotations

import hashlib
import os
import re
import urllib.error
import urllib.request
from email.message import Message
from pathlib import Path
from uuid import uuid4

BUCKET = "trilogy_public_models"
PUBLIC_URL = "https://storage.googleapis.com"
# GCS defaults public objects to an hour of edge caching, which would have a
# refresh build its aggregates from the files it just replaced.
CACHE_CONTROL = "public, max-age=300"
# What GCS applies to a public object with no Cache-Control of its own.
DEFAULT_MAX_AGE = 3600


def fresh_url(object_name: str, bucket: str = BUCKET) -> str:
    """Public URL that bypasses the edge cache."""
    return f"{PUBLIC_URL}/{bucket}/{object_name}?fresh={uuid4().hex}"


def _put_hmac(
    path: Path, bucket: str, object_name: str, cache_control: str, key: str, secret: str
) -> None:
    import boto3
    from botocore.config import Config

    client = boto3.client(
        "s3",
        endpoint_url=PUBLIC_URL,
        aws_access_key_id=key,
        aws_secret_access_key=secret,
        region_name="auto",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
            retries={"mode": "standard", "total_max_attempts": 3},
        ),
    )
    with path.open("rb") as body:
        client.put_object(
            Bucket=bucket,
            Key=object_name,
            Body=body,
            CacheControl=cache_control,
            ContentType="application/octet-stream",
        )


def _put_adc(
    path: Path, bucket: str, object_name: str, cache_control: str, project: str | None
) -> None:
    from google.cloud import storage

    blob = storage.Client(project=project).bucket(bucket).blob(object_name)
    blob.cache_control = cache_control
    blob.upload_from_filename(str(path), timeout=None)


def upload(
    path: Path,
    object_name: str,
    *,
    bucket: str = BUCKET,
    cache_control: str = CACHE_CONTROL,
    project: str | None = None,
) -> None:
    key, secret = os.getenv("GOOGLE_HMAC_KEY"), os.getenv("GOOGLE_HMAC_SECRET")
    if key and secret:
        _put_hmac(path, bucket, object_name, cache_control, key, secret)
    else:
        _put_adc(path, bucket, object_name, cache_control, project)


def md5_hex(path: Path) -> str:
    with path.open("rb") as fd:
        return hashlib.file_digest(fd, "md5").hexdigest()


def _head(object_name: str, bucket: str) -> Message | None:
    """Headers of the stored object, past the edge cache; None when absent."""
    request = urllib.request.Request(fresh_url(object_name, bucket), method="HEAD")
    try:
        with urllib.request.urlopen(request, timeout=30) as resp:
            return resp.headers
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return None
        raise


def is_published(path: Path, object_name: str, bucket: str = BUCKET) -> bool:
    """Whether the bucket already holds exactly these bytes."""
    headers = _head(object_name, bucket)
    # The ETag is the md5 of an object uploaded in one piece.
    return headers is not None and headers.get("ETag", "").strip('"') == md5_hex(path)


def cache_lifetime(object_name: str, bucket: str = BUCKET) -> int:
    """Seconds the edge cache may go on serving this object once it is replaced.

    Edge nodes cache independently, so seeing the new copy on one says nothing
    about the next; only waiting this long does."""
    headers = _head(object_name, bucket)
    if headers is None:
        return 0
    cache_control = headers.get("Cache-Control", "")
    if "no-cache" in cache_control or "no-store" in cache_control:
        return 0
    match = re.search(r"max-age=(\d+)", cache_control)
    return int(match.group(1)) if match else DEFAULT_MAX_AGE
