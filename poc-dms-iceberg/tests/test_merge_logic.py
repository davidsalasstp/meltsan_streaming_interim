"""Unit tests for DMS CDC latest-wins merge (no Docker required)."""

from __future__ import annotations

import pandas as pd
import pytest

from merge.logic import KEYS, apply_cdc, latest_per_key, partitions_from_cdc


def _cdc(rows):
    return pd.DataFrame(rows)


def test_latest_per_key_keeps_highest_seq():
    cdc = _cdc(
        [
            {
                "Op": "I",
                "AR_H_CHANGE_SEQ": 1,
                "fecha_operacion": "2026-11-10",
                "id": 1,
                "tipo_orden": "E",
                "estado": "LQ",
                "clave_rastreo": "A",
                "monto": 10,
                "empresa": 1,
            },
            {
                "Op": "U",
                "AR_H_CHANGE_SEQ": 3,
                "fecha_operacion": "2026-11-10",
                "id": 1,
                "tipo_orden": "E",
                "estado": "CN",
                "clave_rastreo": "A",
                "monto": 10,
                "empresa": 1,
            },
            {
                "Op": "U",
                "AR_H_CHANGE_SEQ": 2,
                "fecha_operacion": "2026-11-10",
                "id": 1,
                "tipo_orden": "E",
                "estado": "TLQ",
                "clave_rastreo": "A",
                "monto": 10,
                "empresa": 1,
            },
        ]
    )
    latest = latest_per_key(cdc)
    assert len(latest) == 1
    assert latest.iloc[0]["estado"] == "CN"
    assert int(latest.iloc[0]["AR_H_CHANGE_SEQ"]) == 3


def test_apply_cdc_insert_update_delete():
    current = pd.DataFrame(
        [
            {
                "fecha_operacion": "2026-11-10",
                "id": 1,
                "tipo_orden": "E",
                "estado": "LQ",
                "clave_rastreo": "KEEP",
                "monto": 1.0,
                "empresa": 1,
            },
            {
                "fecha_operacion": "2026-11-10",
                "id": 2,
                "tipo_orden": "E",
                "estado": "LQ",
                "clave_rastreo": "GONE",
                "monto": 2.0,
                "empresa": 1,
            },
        ]
    )
    cdc = _cdc(
        [
            {
                "Op": "U",
                "AR_H_CHANGE_SEQ": 10,
                "fecha_operacion": "2026-11-10",
                "id": 1,
                "tipo_orden": "E",
                "estado": "CN",
                "clave_rastreo": "KEEP",
                "monto": 1.5,
                "empresa": 1,
            },
            {
                "Op": "D",
                "AR_H_CHANGE_SEQ": 11,
                "fecha_operacion": "2026-11-10",
                "id": 2,
                "tipo_orden": "E",
                "estado": "LQ",
                "clave_rastreo": "GONE",
                "monto": 2.0,
                "empresa": 1,
            },
            {
                "Op": "I",
                "AR_H_CHANGE_SEQ": 12,
                "fecha_operacion": "2026-11-11",
                "id": 3,
                "tipo_orden": "R",
                "estado": "LQ",
                "clave_rastreo": "NEW",
                "monto": 9.0,
                "empresa": 2,
            },
        ]
    )
    after = apply_cdc(current, cdc)
    assert len(after) == 2
    row1 = after[(after["id"] == 1) & (after["tipo_orden"] == "E")].iloc[0]
    assert row1["estado"] == "CN"
    assert float(row1["monto"]) == 1.5
    assert (after["id"] == 2).sum() == 0
    assert (after["id"] == 3).sum() == 1


def test_delete_wins_when_latest():
    current = pd.DataFrame(
        [
            {
                "fecha_operacion": "2026-11-10",
                "id": 1,
                "tipo_orden": "E",
                "estado": "LQ",
                "clave_rastreo": "X",
                "monto": 1.0,
                "empresa": 1,
            }
        ]
    )
    cdc = _cdc(
        [
            {
                "Op": "U",
                "AR_H_CHANGE_SEQ": 1,
                "fecha_operacion": "2026-11-10",
                "id": 1,
                "tipo_orden": "E",
                "estado": "CN",
                "clave_rastreo": "X",
                "monto": 1.0,
                "empresa": 1,
            },
            {
                "Op": "D",
                "AR_H_CHANGE_SEQ": 2,
                "fecha_operacion": "2026-11-10",
                "id": 1,
                "tipo_orden": "E",
                "estado": "CN",
                "clave_rastreo": "X",
                "monto": 1.0,
                "empresa": 1,
            },
        ]
    )
    after = apply_cdc(current, cdc)
    assert after.empty


def test_empty_cdc_noop():
    current = pd.DataFrame(
        [
            {
                "fecha_operacion": "2026-11-10",
                "id": 1,
                "tipo_orden": "E",
                "estado": "LQ",
                "clave_rastreo": "X",
                "monto": 1.0,
                "empresa": 1,
            }
        ]
    )
    after = apply_cdc(current, pd.DataFrame())
    assert len(after) == 1
    assert list(after.columns) == KEYS + ["estado", "clave_rastreo", "monto", "empresa"]


def test_partitions_from_cdc():
    cdc = _cdc(
        [
            {
                "Op": "I",
                "AR_H_CHANGE_SEQ": 1,
                "fecha_operacion": "2026-11-10",
                "id": 1,
                "tipo_orden": "E",
            },
            {
                "Op": "D",
                "AR_H_CHANGE_SEQ": 2,
                "fecha_operacion": "2026-11-12",
                "id": 2,
                "tipo_orden": "R",
            },
        ]
    )
    assert partitions_from_cdc(cdc) == ["2026-11-10", "2026-11-12"]


def test_missing_columns_raise():
    with pytest.raises(ValueError, match="missing columns"):
        latest_per_key(pd.DataFrame([{"Op": "I", "id": 1}]))
