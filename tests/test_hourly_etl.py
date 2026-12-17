"""ETL 1.2 tests on synthetic data only (no real accounts, names, RFC or CURP)."""
from decimal import Decimal
from pathlib import Path

import openpyxl
from pyspark.sql.types import (
    DecimalType, IntegerType, LongType, StringType, StructField, StructType,
)

ROOT = Path(__file__).resolve().parents[1]

INT_COLS = {
    "id", "fecha_operacion", "tipo_pago", "ins_operante", "ins_contraparte",
    "tipo_cuenta_beneficiario", "tipo_cuenta_ordenante", "referencia_numerica",
    "tipo_cta_emisor_remesa", "causa_devolucion", "error", "medio_entrega", "tipo_operacion",
}
LONG_COLS = {"ts_liquidacion", "ts_captura", "ts_devolucion", "ts_entrega", "ts_confirmacion"}

# 2026-11-03 15:04:05 UTC
TS = 1793718245000


def ordenes_schema(mat):
    fields = [StructField("tipo", StringType())]
    for c in mat.ORDENES_COLS:
        if c in INT_COLS:
            t = IntegerType()
        elif c in LONG_COLS:
            t = LongType()
        elif c == "monto":
            t = DecimalType(19, 2)
        elif c == "fecha_op_original":
            t = DecimalType(8, 0)
        else:
            t = StringType()
        fields.append(StructField(c, t))
    return StructType(fields)


def op(**kw):
    base = {
        "tipo": "E", "fecha_operacion": 20261103, "tipo_pago": 1, "estado": "LQ",
        "empresa": "EMPRESA_A", "ins_operante": 90646, "ins_contraparte": 40002,
        "monto": Decimal("100.00"), "ts_liquidacion": TS, "ts_captura": TS,
        "clave_rastreo": "SYNTH0001", "rfc_curp_ordenante": "XAXX010101000",
        "rfc_curp_beneficiario": "XEXX010101000", "cuenta_beneficiario": "000000000000000001",
    }
    base.update(kw)
    return base


def df_of(spark, mat, rows):
    schema = ordenes_schema(mat)
    return spark.createDataFrame([tuple(r.get(f.name) for f in schema) for r in rows], schema)


def empty(spark, mat):
    return df_of(spark, mat, [])


def base(etl, spark, mat, e=(), r=(), h=(), estado_filter="rn"):
    return etl.build_ordenes_base(
        df_of(spark, mat, list(e)), df_of(spark, mat, list(r)), df_of(spark, mat, list(h)),
        estado_filter=estado_filter,
    )


def by_id(df):
    return {row["id"]: row for row in df.collect()}


# ---------------------------------------------------------------------------
# Layout
# ---------------------------------------------------------------------------

def test_layout_matches_workbook(etl):
    ws = openpyxl.load_workbook(ROOT / "Información Layout Meltsan.xlsx", data_only=True).worksheets[0]
    rows = [r for r in ws.iter_rows(min_row=2, values_only=True) if r[0]]
    nuevos = [r[0].split()[0] for r in rows if r[2] == "Nuevo"]
    assert len(rows) == 63 and len(nuevos) == 32
    assert etl.LAYOUT_V12_EXTRA[2:] == nuevos
    assert len(etl.LAYOUTS["1.1"]) == 31
    assert len(etl.LAYOUTS["1.2"]) == 65
    assert len(set(etl.LAYOUTS["1.2"])) == 65


def test_source_columns_cover_every_new_field(mat):
    # every "Nuevo" field, including idCliente (= empresa), is read from the operations tables
    for c in ("ts_captura", "empresa", "cuenta_liquidadora", "ts_confirmacion", "fecha_op_original"):
        assert c in mat.ORDENES_COLS
    assert "empresa" in mat.ORDENES_COLS  # idCliente maps to o.empresa


# ---------------------------------------------------------------------------
# build_ordenes_base
# ---------------------------------------------------------------------------

def test_day_row_wins_over_history(etl, spark, mat):
    df, _ = base(etl, spark, mat,
                 e=[op(id=1, estado="LQ")],
                 h=[op(id=1, estado="D"), op(id=2, estado="LQ", fecha_operacion=20261101)])
    rows = by_id(df)
    assert rows[1]["estado"] == "LQ"
    assert rows[2]["fecha_operacion"] == 20261101
    assert df.count() == 2


def test_pld_ordenes_dia_column_names(etl, spark, mat):
    df, _ = base(etl, spark, mat, e=[op(id=1, rfc_cep="XAXX010101000", nombre_cliente_cep="SINTETICO")])
    row = df.collect()[0]
    assert row["rfc_curp_cep"] == "XAXX010101000" and row["nombre_cep"] == "SINTETICO"
    assert "rfc_cep" not in df.columns and "nombre_cliente_cep" not in df.columns


def test_estado_filter_rn(etl, spark, mat):
    df, _ = base(etl, spark, mat,
                 e=[op(id=1, estado="C"), op(id=2, estado="TCL", ts_liquidacion=None),
                    op(id=3, estado="TCL"), op(id=4, estado="XD")],
                 r=[op(id=5, tipo="R", estado="XD"), op(id=6, tipo="R", estado="CN")])
    assert set(by_id(df)) == {3, 5}


def test_estado_filter_none(etl, spark, mat):
    df, _ = base(etl, spark, mat, e=[op(id=1, estado="C")], estado_filter="none")
    assert set(by_id(df)) == {1}


def test_considerar_estudio(etl, spark, mat):
    df, _ = base(etl, spark, mat, e=[op(id=1, tipo_pago=1), op(id=2, tipo_pago=13)])
    rows = by_id(df)
    assert rows[1]["estudiar_operacion"] == 1 and rows[2]["estudiar_operacion"] == 0


def test_devolucion_updates_original_and_is_not_sent(etl, spark, mat):
    # STP sends a tipo 16 devolución (E) of an operation it received (R) two days earlier
    df, unmatched = base(
        etl, spark, mat,
        e=[op(id=10, tipo_pago=16, clave_rastreo="DEV0001", clave_rastreo_dev="ORIG0001",
              fecha_op_original=Decimal(20261101))],
        h=[op(id=20, tipo="R", clave_rastreo="ORIG0001", fecha_operacion=20261101, estado="LQ")],
    )
    rows = by_id(df)
    assert set(rows) == {20}
    assert rows[20]["estado"] == "RE"
    assert unmatched.count() == 0


def test_devolucion_tipo_0_sets_d_with_clave_rastreo_fallback(etl, spark, mat):
    df, _ = base(
        etl, spark, mat,
        e=[op(id=11, tipo_pago=0, clave_rastreo="ORIG0002", clave_rastreo_dev=None,
              fecha_op_original=Decimal(20261103))],
        r=[op(id=21, tipo="R", clave_rastreo="ORIG0002", estado="LQ")],
    )
    assert by_id(df)[21]["estado"] == "D"


def test_devolucion_without_original_is_counted(etl, spark, mat):
    df, unmatched = base(
        etl, spark, mat,
        e=[op(id=12, tipo_pago=24, clave_rastreo="DEV0003", clave_rastreo_dev="OLD0003",
              fecha_op_original=Decimal(20250101))],
    )
    assert df.count() == 0 and unmatched.count() == 1


# ---------------------------------------------------------------------------
# Transforms
# ---------------------------------------------------------------------------

def refs(spark):
    df_inst = spark.createDataFrame([(90646, "STP"), (40002, "BANCO B")], "clave int, nombre string")
    df_cfg = spark.createDataFrame([("EMPRESA_A", "1234", "", 1)],
                                   "empresa string, prefijo string, subprefijo string, participante_indirecto int")
    df_datos = spark.createDataFrame([("EMPRESA_A", "AAA010101AAA")], "empresa string, rfc_ord string")
    df_cuentas = spark.createDataFrame([("000000000000000001", "BBB010101BBB")], "num_cuenta string, rfc string")
    return df_inst, df_cfg, df_datos, df_cuentas


def test_transform_e_layout_12(etl, spark, mat):
    df_inst, df_cfg, _, _ = refs(spark)
    df, _ = base(etl, spark, mat,
                 e=[op(id=1, fecha_op_original=Decimal(20261101), cuenta_liquidadora="000000000000000009")])
    out = etl.transform_tipo_e(df, df_inst, df_cfg, "1.2")
    assert out.columns == etl.LAYOUTS["1.2"]
    row = out.collect()[0]
    assert row["idCliente"] == "EMPRESA_A"               # decision 2026-11-09: o.empresa
    assert row["tsCaptura"] == "03/11/2026 15:04:05"
    assert row["fechaOpOriginal"] == "01/11/2026"
    assert row["empresa"] == "EMPRESA_A"
    assert row["CuentaLiquidadora"] == "000000000000000009"
    assert row["dsBancoOrigen"] == "STP" and row["considerada"] == 1
    assert row["prefijo"] == "1234" and row["subPrefijo"] == "0"


def test_transform_r_keeps_v1_rules(etl, spark, mat):
    df_inst, df_cfg, df_datos, df_cuentas = refs(spark)
    df, _ = base(etl, spark, mat, r=[op(id=2, tipo="R", tipo_pago=13)])
    out = etl.transform_tipo_r(df, df_inst, df_cfg, df_datos, df_cuentas, "1.2")
    row = out.collect()[0]
    assert row["cveBancoOrigen"] == 40002 and row["cveBancoDestino"] == 90646   # swapped
    assert row["idPersona"] == "BBB010101BBB"            # participante_indirecto = 1 → pld_cuentas.rfc
    assert row["tipooperacionId"] == "01" and row["considerada"] == 2
    assert row["idCliente"] == "EMPRESA_A"


def test_layout_11_is_v1(etl, spark, mat):
    df_inst, df_cfg, df_datos, df_cuentas = refs(spark)
    df, _ = base(etl, spark, mat, e=[op(id=1)], r=[op(id=2, tipo="R")])
    e = etl.transform_tipo_e(df, df_inst, df_cfg, "1.1")
    r = etl.transform_tipo_r(df, df_inst, df_cfg, df_datos, df_cuentas, "1.1")
    assert e.columns == r.columns == etl.LAYOUT_V11


def test_devolucion_finds_original_in_older_history_only(etl, spark, mat):
    # tipo 24 (extemporaneous) devolución today; its original is outside the window.
    # Only the original is added from the old history, never the rest of its day.
    window_e = [op(id=13, tipo_pago=24, clave_rastreo="DEV0004", clave_rastreo_dev="OLD0004",
                   fecha_op_original=Decimal(20250115))]
    old = [op(id=30, tipo="R", clave_rastreo="OLD0004", fecha_operacion=20250115, estado="LQ"),
           op(id=31, tipo="R", clave_rastreo="OTHER0005", fecha_operacion=20250115, estado="LQ")]
    df, unmatched = etl.build_ordenes_base(
        df_of(spark, mat, window_e), empty(spark, mat), empty(spark, mat),
        df_hist_all=df_of(spark, mat, old),
    )
    rows = by_id(df)
    assert set(rows) == {30}
    assert rows[30]["estado"] == "RE"
    assert unmatched.count() == 0
