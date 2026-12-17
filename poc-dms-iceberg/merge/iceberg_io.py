"""
Local Iceberg warehouse I/O for sp_ord_pago_hist via pyiceberg.

Warehouse root defaults to ./warehouse (file://). Catalog metadata lives in
SQLite beside the table data — stands in for Glue Data Catalog in prod.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Optional

import pandas as pd
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.expressions import EqualTo, Or
from pyiceberg.partitioning import PartitionField, PartitionSpec
from pyiceberg.schema import Schema
from pyiceberg.table.sorting import SortOrder
from pyiceberg.transforms import IdentityTransform
from pyiceberg.types import (
    DateType,
    DoubleType,
    LongType,
    NestedField,
    StringType,
)

from merge.logic import TABLE_COLS, apply_cdc, partitions_from_cdc, read_dms_csv

NAMESPACE = ("spei",)
TABLE_NAME = "sp_ord_pago_hist"
FULL_NAME = "spei.sp_ord_pago_hist"
STATE_FILE = "_merge_state.json"

HIST_SCHEMA = Schema(
    NestedField(1, "fecha_operacion", DateType(), required=True),
    NestedField(2, "id", LongType(), required=True),
    NestedField(3, "tipo_orden", StringType(), required=True),
    NestedField(4, "estado", StringType(), required=True),
    NestedField(5, "clave_rastreo", StringType(), required=True),
    NestedField(6, "monto", DoubleType(), required=True),
    NestedField(7, "empresa", LongType(), required=True),
)

PARTITION_SPEC = PartitionSpec(
    PartitionField(
        source_id=1,
        field_id=1000,
        transform=IdentityTransform(),
        name="fecha_operacion",
    )
)


def warehouse_path(root: Optional[Path] = None) -> Path:
    return (root or Path(__file__).resolve().parents[1] / "warehouse").resolve()


def load_catalog(root: Optional[Path] = None) -> SqlCatalog:
    wh = warehouse_path(root)
    wh.mkdir(parents=True, exist_ok=True)
    catalog = SqlCatalog(
        "poc",
        **{
            "uri": f"sqlite:///{wh / 'catalog.db'}",
            "warehouse": wh.as_uri(),
        },
    )
    try:
        catalog.create_namespace(NAMESPACE)
    except Exception:
        pass
    return catalog


def ensure_table(catalog: SqlCatalog):
    try:
        return catalog.load_table(FULL_NAME)
    except Exception:
        return catalog.create_table(
            identifier=FULL_NAME,
            schema=HIST_SCHEMA,
            partition_spec=PARTITION_SPEC,
            sort_order=SortOrder(),
        )


_ARROW_SCHEMA = pa.schema(
    [
        pa.field("fecha_operacion", pa.date32(), nullable=False),
        pa.field("id", pa.int64(), nullable=False),
        pa.field("tipo_orden", pa.string(), nullable=False),
        pa.field("estado", pa.string(), nullable=False),
        pa.field("clave_rastreo", pa.string(), nullable=False),
        pa.field("monto", pa.float64(), nullable=False),
        pa.field("empresa", pa.int64(), nullable=False),
    ]
)


def _to_arrow(df: pd.DataFrame) -> pa.Table:
    if df.empty:
        return pa.Table.from_pydict(
            {name: [] for name in TABLE_COLS},
            schema=_ARROW_SCHEMA,
        )
    work = df[TABLE_COLS].copy()
    work["fecha_operacion"] = pd.to_datetime(work["fecha_operacion"]).dt.date
    work["id"] = work["id"].astype("int64")
    work["tipo_orden"] = work["tipo_orden"].astype(str)
    work["estado"] = work["estado"].astype(str)
    work["clave_rastreo"] = work["clave_rastreo"].astype(str)
    work["monto"] = work["monto"].astype("float64")
    work["empresa"] = work["empresa"].astype("int64")
    table = pa.Table.from_pandas(work, preserve_index=False, schema=_ARROW_SCHEMA)
    return table.cast(_ARROW_SCHEMA)


def read_table(catalog: SqlCatalog) -> pd.DataFrame:
    table = ensure_table(catalog)
    scan = table.scan()
    arrow = scan.to_arrow()
    if arrow.num_rows == 0:
        return pd.DataFrame(columns=TABLE_COLS)
    df = arrow.to_pandas()
    df["fecha_operacion"] = pd.to_datetime(df["fecha_operacion"]).dt.date.astype(str)
    return df[TABLE_COLS]


def overwrite_all(catalog: SqlCatalog, df: pd.DataFrame) -> None:
    table = ensure_table(catalog)
    table.overwrite(_to_arrow(df))


def overwrite_partitions(catalog: SqlCatalog, full_after: pd.DataFrame, partitions: list[str]) -> None:
    """
    Rewrite only the listed fecha_operacion partitions from full_after.
    Rows for other partitions stay as-is in Iceberg.
    """
    if not partitions:
        return
    table = ensure_table(catalog)
    current = read_table(catalog)
    keep = current[~current["fecha_operacion"].isin(partitions)] if not current.empty else current
    part_rows = full_after[full_after["fecha_operacion"].isin(partitions)] if not full_after.empty else full_after
    combined = pd.concat([keep, part_rows], ignore_index=True) if not keep.empty else part_rows
    # Prefer partition overwrite when the API supports a filter; fall back to full overwrite.
    try:
        exprs = [EqualTo("fecha_operacion", p) for p in partitions]
        overwrite_filter = exprs[0] if len(exprs) == 1 else Or(*exprs)
        subset = full_after[full_after["fecha_operacion"].isin(partitions)]
        table.overwrite(_to_arrow(subset), overwrite_filter=overwrite_filter)
    except Exception:
        table.overwrite(_to_arrow(combined))


def state_path(root: Optional[Path] = None) -> Path:
    return warehouse_path(root) / STATE_FILE


def load_state(root: Optional[Path] = None) -> dict:
    path = state_path(root)
    if not path.exists():
        return {"processed_keys": []}
    return json.loads(path.read_text())


def save_state(state: dict, root: Optional[Path] = None) -> None:
    path = state_path(root)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(state, indent=2, sort_keys=True) + "\n")


def merge_cdc_files(
    catalog: SqlCatalog,
    cdc_paths: list[str],
    root: Optional[Path] = None,
) -> dict:
    """Apply DMS CSV files into Iceberg; returns a small summary dict."""
    cdc = read_dms_csv(cdc_paths)
    current = read_table(catalog)
    after = apply_cdc(current, cdc)
    parts = partitions_from_cdc(cdc)
    overwrite_partitions(catalog, after, parts if parts else list(after["fecha_operacion"].unique()) if not after.empty else [])
    state = load_state(root)
    processed = set(state.get("processed_keys", []))
    processed.update(Path(p).name for p in cdc_paths)
    state["processed_keys"] = sorted(processed)
    save_state(state, root)
    return {
        "files": len(cdc_paths),
        "cdc_rows": int(len(cdc)),
        "partitions": parts,
        "rows_after": int(len(after)),
    }
