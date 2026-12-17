#!/usr/bin/env python3
"""Compare Iceberg current state to Postgres for sp_ord_pago_hist."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pandas as pd
import psycopg2

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from merge.iceberg_io import load_catalog, read_table  # noqa: E402
from merge.logic import KEYS, TABLE_COLS  # noqa: E402

DSN = os.environ.get(
    "POC_PG_DSN", "host=127.0.0.1 port=5433 dbname=spei user=spei password=spei"
)


def normalize(df: pd.DataFrame) -> pd.DataFrame:
    out = df[TABLE_COLS].copy()
    out["fecha_operacion"] = pd.to_datetime(out["fecha_operacion"]).dt.date.astype(str)
    out["id"] = out["id"].astype("int64")
    out["tipo_orden"] = out["tipo_orden"].astype(str)
    out["estado"] = out["estado"].astype(str)
    out["clave_rastreo"] = out["clave_rastreo"].astype(str)
    out["monto"] = out["monto"].astype("float64").round(2)
    out["empresa"] = out["empresa"].astype("int64")
    return out.sort_values(KEYS).reset_index(drop=True)


def main() -> int:
    conn = psycopg2.connect(DSN)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT fecha_operacion, id, tipo_orden, estado,
                       clave_rastreo, monto, empresa
                FROM public.sp_ord_pago_hist
                """
            )
            rows = cur.fetchall()
            cols = [d[0] for d in cur.description]
        pg = pd.DataFrame(rows, columns=cols)
    finally:
        conn.close()

    ice = read_table(load_catalog())
    left = normalize(pg)
    right = normalize(ice)
    if left.equals(right):
        print(f"Parity OK: {len(left)} rows match Postgres ↔ Iceberg.")
        return 0

    print("Parity FAILED.")
    print("--- Postgres ---")
    print(left.to_string(index=False))
    print("--- Iceberg ---")
    print(right.to_string(index=False))
    merged = left.merge(right, on=KEYS, how="outer", indicator=True, suffixes=("_pg", "_ice"))
    print("--- Diff ---")
    print(merged[merged["_merge"] != "both"].to_string(index=False))
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
