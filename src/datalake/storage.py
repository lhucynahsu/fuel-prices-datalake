"""Thin wrapper around the S3-compatible object storage (SeaweedFS)."""
from __future__ import annotations

import json
import logging
from functools import lru_cache

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

from datalake import config

log = logging.getLogger(__name__)


@lru_cache(maxsize=1)
def client():
    s3 = boto3.client(
        "s3",
        endpoint_url=config.S3_ENDPOINT,
        aws_access_key_id=config.S3_ACCESS_KEY,
        aws_secret_access_key=config.S3_SECRET_KEY,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )
    try:
        s3.head_bucket(Bucket=config.BUCKET)
    except ClientError:
        log.info("Creating bucket %s", config.BUCKET)
        try:
            s3.create_bucket(Bucket=config.BUCKET)
        except ClientError as exc:
            # Parallel tasks may create the bucket at the same time on first start
            if exc.response.get("Error", {}).get("Code") not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
                raise
    return s3


def put_json(key: str, payload) -> None:
    """Write (or overwrite) a JSON object: re-running a job never duplicates data."""
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    client().put_object(Bucket=config.BUCKET, Key=key, Body=body, ContentType="application/json")
    log.info("Wrote s3://%s/%s (%d bytes)", config.BUCKET, key, len(body))


def put_bytes(key: str, body: bytes, content_type: str = "application/octet-stream") -> None:
    client().put_object(Bucket=config.BUCKET, Key=key, Body=body, ContentType=content_type)
    log.info("Wrote s3://%s/%s (%d bytes)", config.BUCKET, key, len(body))


def get_bytes(key: str) -> bytes:
    return client().get_object(Bucket=config.BUCKET, Key=key)["Body"].read()


def list_keys(prefix: str) -> list[str]:
    keys: list[str] = []
    paginator = client().get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=config.BUCKET, Prefix=prefix):
        keys.extend(obj["Key"] for obj in page.get("Contents", []))
    return keys


def exists(prefix: str) -> bool:
    resp = client().list_objects_v2(Bucket=config.BUCKET, Prefix=prefix, MaxKeys=1)
    return resp.get("KeyCount", 0) > 0


def list_date_versions(layer: str, group: str, entity: str) -> list[str]:
    """Sorted list of the date partitions available for an entity."""
    prefix = config.lake_key(layer, group, entity, "")
    resp = client().get_paginator("list_objects_v2").paginate(
        Bucket=config.BUCKET, Prefix=prefix, Delimiter="/"
    )
    versions = []
    for page in resp:
        for cp in page.get("CommonPrefixes", []):
            versions.append(cp["Prefix"][len(prefix):].strip("/"))
    return sorted(versions)
