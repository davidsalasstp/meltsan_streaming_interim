"""
SAM Lambda: S3 ObjectCreated on staging CDC CSV → Iceberg merge.

Locally, `make merge` calls `run_merge` with the same code path (no real
Lambda runtime required). Production Glue would replace this function.
"""

from __future__ import annotations

import json
import os
import sys
import tempfile
from pathlib import Path
from urllib.parse import unquote_plus

# Allow importing merge/ when run from repo or packaged under /var/task
_ROOT = Path(__file__).resolve().parents[2]
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

import boto3

from merge.iceberg_io import load_catalog, load_state, merge_cdc_files, warehouse_path

ENDPOINT = os.environ.get("AWS_ENDPOINT_URL", "http://127.0.0.1:4566")
BUCKET = os.environ.get("POC_STAGING_BUCKET", "poc-dms-staging")
PREFIX = os.environ.get("POC_CDC_PREFIX", "cdc/spei/sp_ord_pago_hist/")


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("AWS_ENDPOINT_URL") or None,
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "test"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "test"),
    )


def _download_keys(keys: list[str], bucket: str) -> list[str]:
    client = s3_client()
    paths = []
    tmp = Path(tempfile.mkdtemp(prefix="poc-dms-cdc-"))
    for key in keys:
        dest = tmp / Path(key).name
        client.download_file(bucket, key, str(dest))
        paths.append(str(dest))
    return paths


def _list_new_keys(bucket: str, prefix: str) -> list[str]:
    client = s3_client()
    state = load_state()
    processed = set(state.get("processed_keys", []))
    keys = []
    token = None
    while True:
        kwargs = {"Bucket": bucket, "Prefix": prefix}
        if token:
            kwargs["ContinuationToken"] = token
        resp = client.list_objects_v2(**kwargs)
        for obj in resp.get("Contents", []):
            key = obj["Key"]
            if key.endswith(".csv") and Path(key).name not in processed:
                keys.append(key)
        if not resp.get("IsTruncated"):
            break
        token = resp.get("NextContinuationToken")
    return sorted(keys)


def run_merge(event: dict | None = None) -> dict:
    """
    Merge CDC from S3 staging into the local Iceberg warehouse.

    If the event lists S3 records, only those keys are processed.
    Otherwise all unprocessed CSV objects under the CDC prefix are merged.
    """
    warehouse_path().mkdir(parents=True, exist_ok=True)
    bucket = BUCKET
    keys: list[str] = []

    if event and event.get("Records"):
        for rec in event["Records"]:
            s3 = rec.get("s3", {})
            bucket = s3.get("bucket", {}).get("name", bucket)
            key = unquote_plus(s3.get("object", {}).get("key", ""))
            if key.endswith(".csv"):
                keys.append(key)
    else:
        keys = _list_new_keys(bucket, PREFIX)

    if not keys:
        return {"ok": True, "message": "no new CDC files", "files": 0}

    local_paths = _download_keys(keys, bucket)
    catalog = load_catalog()
    summary = merge_cdc_files(catalog, local_paths)
    summary["ok"] = True
    summary["keys"] = keys
    return summary


def handler(event, context):  # noqa: ARG001
    result = run_merge(event if isinstance(event, dict) else {})
    print(json.dumps(result))
    return {"statusCode": 200, "body": json.dumps(result)}


if __name__ == "__main__":
    raw = sys.stdin.read().strip()
    evt = json.loads(raw) if raw else {}
    print(json.dumps(run_merge(evt), indent=2))
