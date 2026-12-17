"""
Latest-wins merge of DMS-shaped CDC rows into a current-state table.

Ordering key: AR_H_CHANGE_SEQ (DMS change sequence stand-in).
Op: I / U upsert; D removes the primary key.
"""

from __future__ import annotations

from typing import Iterable

import pandas as pd

KEYS = ["fecha_operacion", "id", "tipo_orden"]
PAYLOAD_COLS = ["estado", "clave_rastreo", "monto", "empresa"]
TABLE_COLS = KEYS + PAYLOAD_COLS
OP_COL = "Op"
SEQ_COL = "AR_H_CHANGE_SEQ"


def _normalize_keys(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    out["fecha_operacion"] = pd.to_datetime(out["fecha_operacion"]).dt.date.astype(str)
    out["id"] = out["id"].astype("int64")
    out["tipo_orden"] = out["tipo_orden"].astype(str)
    return out


def latest_per_key(cdc: pd.DataFrame) -> pd.DataFrame:
    """Keep the highest AR_H_CHANGE_SEQ event per primary key."""
    if cdc.empty:
        return cdc.iloc[0:0].copy()
    required = KEYS + [OP_COL, SEQ_COL]
    missing = [c for c in required if c not in cdc.columns]
    if missing:
        raise ValueError(f"CDC frame missing columns: {missing}")
    ordered = _normalize_keys(cdc).sort_values(SEQ_COL, kind="mergesort")
    return ordered.groupby(KEYS, as_index=False, sort=False).tail(1).reset_index(drop=True)


def apply_cdc(current: pd.DataFrame, cdc: pd.DataFrame) -> pd.DataFrame:
    """
    Fold CDC into current state.

    Returns the full table after applying latest events (deletes removed,
    inserts/updates upserted). Touched partitions are whatever fecha_operacion
    values appear in the result vs the previous current — callers may rewrite
    only those partitions into Iceberg.
    """
    if current is None or current.empty:
        base = pd.DataFrame(columns=TABLE_COLS)
    else:
        base = _normalize_keys(current)[TABLE_COLS].copy()

    latest = latest_per_key(cdc)
    if latest.empty:
        return base.reset_index(drop=True)

    latest = latest.copy()
    latest[OP_COL] = latest[OP_COL].astype(str).str.upper()

    deletes = latest[latest[OP_COL] == "D"][KEYS]
    upserts = latest[latest[OP_COL].isin(["I", "U"])]

    if not deletes.empty:
        merged = base.merge(deletes, on=KEYS, how="left", indicator=True)
        base = merged[merged["_merge"] == "left_only"].drop(columns=["_merge"])

    if not upserts.empty:
        ups = _normalize_keys(upserts)
        for col in PAYLOAD_COLS:
            if col not in ups.columns:
                ups[col] = pd.NA
        ups = ups[TABLE_COLS]
        if base.empty:
            base = ups.copy()
        else:
            base = base.merge(ups[KEYS], on=KEYS, how="left", indicator=True)
            base = base[base["_merge"] == "left_only"].drop(columns=["_merge"])
            base = pd.concat([base, ups], ignore_index=True)

    return base.sort_values(KEYS).reset_index(drop=True)


def partitions_from_cdc(cdc: pd.DataFrame) -> list[str]:
    if cdc is None or cdc.empty:
        return []
    return sorted(set(_normalize_keys(cdc)["fecha_operacion"].astype(str)))


def read_dms_csv(paths: Iterable[str]) -> pd.DataFrame:
    frames = []
    for path in paths:
        frames.append(pd.read_csv(path, dtype=str))
    if not frames:
        return pd.DataFrame(columns=TABLE_COLS + [OP_COL, SEQ_COL])
    df = pd.concat(frames, ignore_index=True)
    if SEQ_COL in df.columns:
        df[SEQ_COL] = pd.to_numeric(df[SEQ_COL], errors="coerce")
    if "id" in df.columns:
        df["id"] = pd.to_numeric(df["id"], errors="coerce")
    if "monto" in df.columns:
        df["monto"] = pd.to_numeric(df["monto"], errors="coerce")
    if "empresa" in df.columns:
        df["empresa"] = pd.to_numeric(df["empresa"], errors="coerce")
    return df
