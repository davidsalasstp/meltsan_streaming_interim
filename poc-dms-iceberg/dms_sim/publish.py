#!/usr/bin/env python3
"""
Drain dms_cdc_outbox into DMS-shaped CSV files on LocalStack S3 (staging).

Also writes a local mirror under staging/ for inspection without AWS tooling.
"""

from __future__ import annotations

import argparse
import csv
import io
import os
from datetime import datetime, timezone
from pathlib import Path

import boto3
import psycopg2
from psycopg2.extras import RealDictCursor

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_DSN = os.environ.get(
    "POC_PG_DSN", "host=127.0.0.1 port=5433 dbname=spei user=spei password=spei"
)
BUCKET = os.environ.get("POC_STAGING_BUCKET", "poc-dms-staging")
ENDPOINT = os.environ.get("AWS_ENDPOINT_URL", "http://127.0.0.1:4566")
PREFIX = "cdc/spei/sp_ord_pago_hist"

CSV_COLUMNS = [
    "Op",
    "AR_H_CHANGE_SEQ",
    "fecha_operacion",
    "id",
    "tipo_orden",
    "estado",
    "clave_rastreo",
    "monto",
    "empresa",
]


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=ENDPOINT,
        region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        aws_access_key_id=os.environ.get("AWS_ACCESS_KEY_ID", "test"),
        aws_secret_access_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "test"),
    )


def fetch_unpublished(conn):
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            """
            SELECT change_seq, op, fecha_operacion, id, tipo_orden,
                   estado, clave_rastreo, monto, empresa
            FROM public.dms_cdc_outbox
            WHERE published_at IS NULL
            ORDER BY change_seq
            """
        )
        return cur.fetchall()


def mark_published(conn, seqs):
    if not seqs:
        return
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE public.dms_cdc_outbox
            SET published_at = now()
            WHERE change_seq = ANY(%s)
            """,
            (list(seqs),),
        )
    conn.commit()


def rows_to_csv(rows) -> str:
    buf = io.StringIO()
    writer = csv.DictWriter(buf, fieldnames=CSV_COLUMNS)
    writer.writeheader()
    for r in rows:
        writer.writerow(
            {
                "Op": r["op"],
                "AR_H_CHANGE_SEQ": r["change_seq"],
                "fecha_operacion": r["fecha_operacion"].isoformat()
                if hasattr(r["fecha_operacion"], "isoformat")
                else r["fecha_operacion"],
                "id": r["id"],
                "tipo_orden": r["tipo_orden"],
                "estado": r["estado"],
                "clave_rastreo": r["clave_rastreo"],
                "monto": r["monto"],
                "empresa": r["empresa"],
            }
        )
    return buf.getvalue()


def publish(dsn: str = DEFAULT_DSN, bucket: str = BUCKET) -> str | None:
    conn = psycopg2.connect(dsn)
    try:
        rows = fetch_unpublished(conn)
        if not rows:
            print("No unpublished outbox rows.")
            return None
        body = rows_to_csv(rows)
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        seq_lo = rows[0]["change_seq"]
        seq_hi = rows[-1]["change_seq"]
        key = f"{PREFIX}/cdc_{ts}_{seq_lo}_{seq_hi}.csv"

        local_dir = ROOT / "staging" / PREFIX
        local_dir.mkdir(parents=True, exist_ok=True)
        local_path = local_dir / Path(key).name
        local_path.write_text(body)

        client = s3_client()
        client.put_object(Bucket=bucket, Key=key, Body=body.encode("utf-8"))
        mark_published(conn, [r["change_seq"] for r in rows])
        print(f"Published {len(rows)} rows → s3://{bucket}/{key}")
        print(f"Local mirror: {local_path}")
        return key
    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser(description="Flush DMS outbox to staging S3")
    parser.add_argument("--dsn", default=DEFAULT_DSN)
    parser.add_argument("--bucket", default=BUCKET)
    args = parser.parse_args()
    publish(dsn=args.dsn, bucket=args.bucket)


if __name__ == "__main__":
    main()
