#!/usr/bin/env python3
"""Wait until Postgres and LocalStack S3 buckets are ready."""

from __future__ import annotations

import os
import sys
import time

import boto3
import psycopg2

DSN = os.environ.get(
    "POC_PG_DSN", "host=127.0.0.1 port=5433 dbname=spei user=spei password=spei"
)
ENDPOINT = os.environ.get("AWS_ENDPOINT_URL", "http://127.0.0.1:4566")
BUCKET = os.environ.get("POC_STAGING_BUCKET", "poc-dms-staging")


def pg_ok() -> bool:
    try:
        conn = psycopg2.connect(DSN, connect_timeout=2)
        conn.close()
        return True
    except Exception:
        return False


def s3_ok() -> bool:
    try:
        client = boto3.client(
            "s3",
            endpoint_url=ENDPOINT,
            region_name="us-east-1",
            aws_access_key_id="test",
            aws_secret_access_key="test",
        )
        client.head_bucket(Bucket=BUCKET)
        return True
    except Exception:
        return False


def main() -> int:
    for _ in range(40):
        if pg_ok() and s3_ok():
            print("Postgres and LocalStack S3 ready.")
            return 0
        time.sleep(2)
    print("Timed out waiting for services.", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
