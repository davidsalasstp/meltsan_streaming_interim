#!/usr/bin/env python3
"""One-time bulk unload of sp_ord_pago_hist from Postgres into Iceberg."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pandas as pd
import psycopg2

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from merge.iceberg_io import load_catalog, overwrite_all  # noqa: E402
from merge.logic import TABLE_COLS  # noqa: E402

DSN = os.environ.get(
    "POC_PG_DSN", "host=127.0.0.1 port=5433 dbname=spei user=spei password=spei"
)


def main():
    conn = psycopg2.connect(DSN)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT fecha_operacion, id, tipo_orden, estado,
                       clave_rastreo, monto, empresa
                FROM public.sp_ord_pago_hist
                ORDER BY fecha_operacion, id, tipo_orden
                """
            )
            rows = cur.fetchall()
            cols = [d[0] for d in cur.description]
    finally:
        conn.close()

    df = pd.DataFrame(rows, columns=cols)
    df["fecha_operacion"] = pd.to_datetime(df["fecha_operacion"]).dt.date.astype(str)
    catalog = load_catalog()
    overwrite_all(catalog, df[TABLE_COLS])
    print(f"Bulk loaded {len(df)} rows into Iceberg spei.sp_ord_pago_hist")


if __name__ == "__main__":
    main()
