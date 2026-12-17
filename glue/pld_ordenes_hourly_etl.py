"""
PLD Ordenes — Hourly ETL Pipeline, ETL 1.2
Glue 4.0 PySpark Job with Iceberg support

Reads the current-state tables Job 1 (cdc_materialize) keeps from the CDC events,
classifies records by CEP completeness, tracks state via Iceberg on S3, and generates
pipe-delimited CSV files. Processes respuesta files uploaded by the consumer to update
acceptance/rejection status and retries rejected records for up to 7 days.

ETL 1.2 changes against v1:
  - No JDBC: the source is Debezium CDC from Enlace Financiero (spei).
  - The operations are rebuilt from sp_ord_pago / sp_ord_pago_rec / sp_ord_pago_hist
    (build_ordenes_base) instead of the trigger-filled pld_ordenes_dia, applying
    the "RN - Operaciones Meltsan" rules (final definition 31/01/2025). What the
    on-prem procedures p_pld_ordenes_dia_er / _er_upd did is Steps 3-10, as in v1.
  - --LAYOUT_VERSION 1.2 adds the 34 fields of "Información Layout Meltsan.xlsx"
    that v1 does not send; 1.1 keeps v1's 31 columns for the parity run.
    idCliente is o.empresa (decision 2026-11-09; not SICLI).
  - Estado changes on already-complete records (devoluciones, rule R4) produce an
    update record (--TRACK_ESTADO_CHANGES, default true).
"""

import sys
import json
import logging
from datetime import datetime, timedelta, timezone

import boto3
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import Window
from pyspark.sql.functions import (
    col, lit, when, coalesce, current_timestamp,
    from_unixtime, date_format, to_date, to_timestamp, regexp_replace,
    get_json_object, row_number,
)
from pyspark.sql.utils import AnalysisException

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logger = logging.getLogger("pld_ordenes_etl")
logger.setLevel(logging.INFO)

# ---------------------------------------------------------------------------
# CSV layout
# ---------------------------------------------------------------------------
# 1.1 — v1's 31 columns (layout.xlsx), unchanged so the parity run can be diffed.
LAYOUT_V11 = [
    "codOper", "cveTipoOrden", "sucursalId", "idPersona",
    "cveTipoPago", "tipooperacionId", "instrmonetarioId",
    "dsOperacion", "fechaOperacionCntr", "horaOperacion",
    "montoMnCntr", "montoCntr", "monedaId",
    "cveBancoOrigen", "dsBancoOrigen", "cveBancoDestino", "dsBancoDestino",
    "dsNombreDepositante", "dsNombreBeneficiario",
    "cuentaBeneficiario", "cuentaOrdenante",
    "claveRastreo", "fechaOperacion",
    "prefijo", "subPrefijo", "considerada",
    "latitud", "longitud", "estado",
    "nombreCep", "rfcCurpCep",
]

# 1.2 — appended in the order of "Información Layout Meltsan.xlsx", names as in its
# "Meltsan request" column. The first two are rows marked "Existente" that v1 folds
# into idPersona; the other 32 are the rows marked "Nuevo".
LAYOUT_V12_EXTRA = [
    "rfcCurpBeneficiario", "rfcCurpOrdenante",
    "tsCaptura", "empresa", "idCliente",
    "tipoCuentaBeneficiario", "tipoCuentaOrdenante",
    "nombreParticipanteInd", "cuentaParticipanteInd", "rfcParticipanteInd",
    "nomReceptorIndirecto", "referenciaNumerica", "referenciaCobranza",
    "claveRastreoDev", "fechaOpOriginal",
    "nomBeneficiarioRemesa", "tipoCtaEmisorRemesa", "cuentaEmisorRemesa",
    "rfcCurpEmisorRemesa", "identificadorRemesa",
    "nomProveedorExtranjero", "nomProveedorNacional",
    "nombreBeneficiario2", "rfcCurpBeneficiario2", "CuentaLiquidadora",
    "razon_rechazo", "causa_devolucion", "error", "medio_entrega", "tipo_operacion",
    "email_beneficiario", "ts_devolucion", "ts_entrega", "ts_confirmacion",
]

LAYOUTS = {"1.1": LAYOUT_V11, "1.2": LAYOUT_V11 + LAYOUT_V12_EXTRA}

ICEBERG_TABLE = "pld_ordenes_tracking_v12"   # separate from v1's pld_ordenes_tracking

# ---------------------------------------------------------------------------
# Business rules — sheet "RN - Operaciones Meltsan", final definition 31/01/2025
# (reference/Operaciones Meltsan (1).xlsx)
# ---------------------------------------------------------------------------
# R1. considerar_estudio = Sí
TIPOS_CONSIDERAR = set(range(1, 13)) | {15} | set(range(19, 23)) | set(range(25, 37)) | {666}

# R2/R3. Estados of each table the sheet lists for Meltsan (counted ones plus the
# D / RE / TCL / TD updates). TCL only with ts_liquidacion not null.
ESTADOS_E = {"LQ", "D", "RE", "TLQ", "TCL", "TD"}
ESTADOS_R = {"LQ", "D", "XD", "CCE", "CCR", "CCO", "CXO", "EC", "RE", "XR", "TLQ", "TCL", "TD"}

# R4. Devoluciones are not sent; they set the original operation's estado.
DEVOLUCION_ESTADO = {0: "D", 16: "RE", 17: "RE", 18: "RE", 23: "RE", 24: "RE"}
ESTADOS_DEVOLUCION = {"LQ", "TLQ"}

# Code columns checked against their SPEI catalog (counted, never filtered).
CODE_CATALOGS = [
    ("tipo_cuenta_beneficiario", "sp_tipo_cuenta"),
    ("tipo_cuenta_ordenante",    "sp_tipo_cuenta"),
    ("medio_entrega",            "sp_medio_entrega"),
    ("tipo_operacion",           "sp_tipo_operacion"),
    ("causa_devolucion",         "sp_causas_devolucion"),
    ("estado",                   "sp_estado"),
    ("error",                    "sp_errores"),
    ("tipo_pago",                "sp_tipo_pago"),
]

# Response-tracking columns added to the Iceberg schema
RESP_TRACKING_COLS = [
    ("estatus_respuesta",       "string"),
    ("codigo_respuesta",        "string"),
    ("motivo_rechazo",          "string"),
    ("fecha_primera_respuesta", "timestamp"),
    ("fecha_ultima_respuesta",  "timestamp"),
    ("intentos_reenvio",        "int"),
]


# ===================================================================
# Helpers
# ===================================================================

def get_rds_credentials(secret_name: str) -> dict:
    """Read RDS credentials from Secrets Manager."""
    client = boto3.client("secretsmanager")
    resp = client.get_secret_value(SecretId=secret_name)
    return json.loads(resp["SecretString"])


def read_jdbc_table(spark, jdbc_url, jdbc_props, table_or_query):
    """Read a JDBC table or subquery."""
    return spark.read.jdbc(jdbc_url, table_or_query, properties=jdbc_props)


def emit_metric(name: str, value: float):
    """Emit a custom CloudWatch metric."""
    try:
        cw = boto3.client("cloudwatch")
        cw.put_metric_data(
            Namespace="PLD/OrdenesDia",
            MetricData=[{"MetricName": name, "Value": value, "Unit": "Count"}],
        )
    except Exception as exc:
        logger.warning("Failed to emit metric %s: %s", name, exc)


def write_csv_to_s3(df, bucket, key, run_ts_str, layout_cols):
    """Write pipe-delimited CSV to S3 as a single file.

    Spark writes distributed part files (no coalesce — avoids single-executor
    OOM), then boto3 merges them via S3 multipart upload streaming 5 MB chunks
    so at most one part file lives in executor memory at a time.
    """
    from pyspark.sql import functions as _F

    out = df.select(
        *[_F.when(_F.col(c).isNull(), _F.lit("")).otherwise(_F.col(c).cast("string")).alias(c)
          for c in layout_cols]
    )

    tmp_prefix = f"_csv_tmp/{run_ts_str}/{key.replace('/', '_')}"
    tmp_path = f"s3://{bucket}/{tmp_prefix}"

    # 32 partitions: halves per-task data vs the previous 16, reducing GC pressure.
    # AQE coalescing is disabled globally so these partitions are preserved.
    # Header is prepended during multipart merge below.
    out.repartition(32).write \
        .option("delimiter", "|") \
        .option("header", "false") \
        .option("quote", "") \
        .mode("overwrite") \
        .csv(tmp_path)

    s3 = boto3.client("s3")
    paginator = s3.get_paginator("list_objects_v2")

    part_keys = sorted([
        obj["Key"]
        for page in paginator.paginate(Bucket=bucket, Prefix=tmp_prefix + "/part-")
        for obj in page.get("Contents", [])
    ])
    if not part_keys:
        raise RuntimeError(f"No CSV part files under s3://{bucket}/{tmp_prefix}/")

    # S3 multipart upload: stream part files one at a time, emitting 5 MB chunks.
    # The last chunk may be smaller than 5 MB (S3 allows this for the final part).
    _MIN_PART = 5 * 1024 * 1024
    header_bytes = ("|".join(layout_cols) + "\n").encode("utf-8")

    mpu = s3.create_multipart_upload(Bucket=bucket, Key=key)
    upload_id = mpu["UploadId"]
    parts = []
    part_num = 1
    buf = header_bytes

    try:
        for pk in part_keys:
            buf += s3.get_object(Bucket=bucket, Key=pk)["Body"].read()
            while len(buf) >= _MIN_PART:
                chunk, buf = buf[:_MIN_PART], buf[_MIN_PART:]
                resp = s3.upload_part(
                    Bucket=bucket, Key=key, UploadId=upload_id,
                    PartNumber=part_num, Body=chunk,
                )
                parts.append({"PartNumber": part_num, "ETag": resp["ETag"]})
                part_num += 1
        if buf:
            resp = s3.upload_part(
                Bucket=bucket, Key=key, UploadId=upload_id,
                PartNumber=part_num, Body=buf,
            )
            parts.append({"PartNumber": part_num, "ETag": resp["ETag"]})
        s3.complete_multipart_upload(
            Bucket=bucket, Key=key, UploadId=upload_id, MultipartUpload={"Parts": parts},
        )
    except Exception:
        s3.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=upload_id)
        raise

    for page in paginator.paginate(Bucket=bucket, Prefix=tmp_prefix + "/"):
        for obj in page.get("Contents", []):
            s3.delete_object(Bucket=bucket, Key=obj["Key"])

    logger.info("Wrote CSV to s3://%s/%s", bucket, key)


def list_respuesta_files(bucket, respuesta_prefix, since_dt):
    """Return s3:// URIs for respuesta objects modified on or after since_dt (UTC-aware)."""
    s3 = boto3.client("s3")
    paginator = s3.get_paginator("list_objects_v2")
    files = []
    for page in paginator.paginate(Bucket=bucket, Prefix=respuesta_prefix):
        for obj in page.get("Contents", []):
            if obj["LastModified"] >= since_dt:
                files.append(f"s3://{bucket}/{obj['Key']}")
    return files


def _s3(bucket, *parts):
    """Build s3://bucket/path/ with trailing slash, skipping empty parts."""
    segments = [p.strip("/") for p in parts if p]
    path = "/".join(segments)
    return f"s3://{bucket}/{path}/" if path else f"s3://{bucket}/"


def _key(*parts):
    """Build an S3 key from segments, skipping empty parts (no leading slash)."""
    segments = [p.strip("/") for p in parts if p]
    return "/".join(segments)


# ===================================================================
# Field-cleaning helpers (applied in the CSV transformation step)
# ===================================================================

def clean_lat():
    """Strip single quotes, default 19.3701116."""
    raw = regexp_replace(col("o.latitud"), "'", "")
    return coalesce(
        when(raw.isNotNull() & (raw != lit("")), raw),
        lit("19.3701116"),
    ).alias("latitud")


def clean_lon():
    """Strip single quotes, default -99.1826995."""
    raw = regexp_replace(col("o.longitud"), "'", "")
    return coalesce(
        when(raw.isNotNull() & (raw != lit("")), raw),
        lit("-99.1826995"),
    ).alias("longitud")


def clean_prefijo(alias="prefijo"):
    return coalesce(
        when(col(f"cfg.{alias}").isNotNull() & (col(f"cfg.{alias}") != lit("")),
             col(f"cfg.{alias}")),
        lit("0"),
    ).alias(alias)


def fmt_fecha_op():
    """fecha_operacion (YYYYMMDD int) → DD/MM/YYYY string."""
    return date_format(
        to_date(col("o.fecha_operacion").cast("string"), "yyyyMMdd"),
        "dd/MM/yyyy",
    ).alias("fechaOperacion")


def fmt_ts_date():
    """ts_liquidacion (epoch ms) → DD/MM/YYYY."""
    return date_format(
        from_unixtime(col("o.ts_liquidacion") / 1000),
        "dd/MM/yyyy",
    ).alias("fechaOperacionCntr")


def fmt_ts_time():
    """ts_liquidacion (epoch ms) → HH:mm:ss."""
    return date_format(
        from_unixtime(col("o.ts_liquidacion") / 1000),
        "HH:mm:ss",
    ).alias("horaOperacion")


def fmt_epoch_ms(src, alias):
    """Epoch ms → DD/MM/YYYY HH:mm:ss (same clock as fechaOperacionCntr / horaOperacion)."""
    return date_format(
        from_unixtime(col(f"o.{src}") / 1000),
        "dd/MM/yyyy HH:mm:ss",
    ).alias(alias)


def fmt_yyyymmdd(src, alias):
    """YYYYMMDD number → DD/MM/YYYY."""
    return date_format(
        to_date(col(f"o.{src}").cast("int").cast("string"), "yyyyMMdd"),
        "dd/MM/yyyy",
    ).alias(alias)


def extra_cols(layout_version):
    """The LAYOUT_V12_EXTRA columns, in layout order; nothing for layout 1.1."""
    if layout_version == "1.1":
        return []
    exprs = {
        "rfcCurpBeneficiario":    col("o.rfc_curp_beneficiario"),
        "rfcCurpOrdenante":       col("o.rfc_curp_ordenante"),
        "tsCaptura":              fmt_epoch_ms("ts_captura", "tsCaptura"),
        "empresa":                col("o.empresa"),
        "idCliente":              col("o.empresa"),  # decision 2026-11-09: not SICLI
        "tipoCuentaBeneficiario": col("o.tipo_cuenta_beneficiario"),
        "tipoCuentaOrdenante":    col("o.tipo_cuenta_ordenante"),
        "nombreParticipanteInd":  col("o.nombre_participante_ind"),
        "cuentaParticipanteInd":  col("o.cuenta_participante_ind"),
        "rfcParticipanteInd":     col("o.rfc_participante_ind"),
        "nomReceptorIndirecto":   col("o.nom_receptor_indirecto"),
        "referenciaNumerica":     col("o.referencia_numerica"),
        "referenciaCobranza":     col("o.referencia_cobranza"),
        "claveRastreoDev":        col("o.clave_rastreo_dev"),
        "fechaOpOriginal":        fmt_yyyymmdd("fecha_op_original", "fechaOpOriginal"),
        "nomBeneficiarioRemesa":  col("o.nom_beneficiario_remesa"),
        "tipoCtaEmisorRemesa":    col("o.tipo_cta_emisor_remesa"),
        "cuentaEmisorRemesa":     col("o.cuenta_emisor_remesa"),
        "rfcCurpEmisorRemesa":    col("o.rfc_curp_emisor_remesa"),
        "identificadorRemesa":    col("o.identificador_remesa"),
        "nomProveedorExtranjero": col("o.nom_proveedor_extranjero"),
        "nomProveedorNacional":   col("o.nom_proveedor_nacional"),
        "nombreBeneficiario2":    col("o.nombre_beneficiario2"),
        "rfcCurpBeneficiario2":   col("o.rfc_curp_beneficiario2"),
        "CuentaLiquidadora":      col("o.cuenta_liquidadora"),
        "razon_rechazo":          col("o.razon_rechazo"),
        "causa_devolucion":       col("o.causa_devolucion"),
        "error":                  col("o.error"),
        "medio_entrega":          col("o.medio_entrega"),
        "tipo_operacion":         col("o.tipo_operacion"),
        "email_beneficiario":     col("o.email_beneficiario"),
        "ts_devolucion":          fmt_epoch_ms("ts_devolucion", "ts_devolucion"),
        "ts_entrega":             fmt_epoch_ms("ts_entrega", "ts_entrega"),
        "ts_confirmacion":        fmt_epoch_ms("ts_confirmacion", "ts_confirmacion"),
    }
    return [exprs[c].alias(c) for c in LAYOUT_V12_EXTRA]


# ===================================================================
# ETL 1.2 — rebuild the pld_ordenes_dia rows from the base tables
# ===================================================================

def _as_pld_ordenes_dia(df):
    """pld_ordenes_dia names and R1, so Steps 2-10 keep working unchanged."""
    return (
        df.withColumnRenamed("rfc_cep", "rfc_curp_cep")
        .withColumnRenamed("nombre_cliente_cep", "nombre_cep")
        # R1: 1 = estudiar, 0 = no (mapped to considerada 1 / 2 as in v1)
        .withColumn(
            "estudiar_operacion",
            when(col("tipo_pago").isin(sorted(TIPOS_CONSIDERAR)), lit(1)).otherwise(lit(0)),
        )
    )


def build_ordenes_base(df_e, df_r, df_hist, estado_filter="rn", df_hist_all=None):
    """Return (operations, unmatched devoluciones) with pld_ordenes_dia's column names.

    df_e / df_r / df_hist are the current state of sp_ord_pago, sp_ord_pago_rec and
    sp_ord_pago_hist inside the source window, all with a "tipo" column (E / R).
    df_hist_all (optional) is the whole history, searched only for the originals of
    devoluciones older than the window (extemporaneous devoluciones, rule R4).
    """
    # Day tables win over history: a row is only in history after session close,
    # but both can hold it briefly while the close is running.
    _keys = ["id", "tipo", "fecha_operacion"]
    w_key = Window.partitionBy(*_keys).orderBy(col("_prio"))
    df = _as_pld_ordenes_dia(
        df_e.unionByName(df_r).withColumn("_prio", lit(0))
        .unionByName(df_hist.withColumn("_prio", lit(1)))
        .withColumn("_rn", row_number().over(w_key))
        .filter(col("_rn") == 1)
        .drop("_rn", "_prio")
    )

    # R4: a devolución in LQ / TLQ points at the original (the other tipo) through
    # clave_rastreo_dev + fecha_op_original. The sheet writes clave_rastreo for
    # tipo 0, so tipo 0 falls back to it when clave_rastreo_dev is empty.
    is_dev = col("tipo_pago").isin(sorted(DEVOLUCION_ESTADO))
    estado_dev = when(col("tipo_pago") == 0, lit("D")).otherwise(lit("RE"))
    w_dev = Window.partitionBy("_o_tipo", "_o_clave", "_o_fecha").orderBy(col("_dev_id").desc())
    df_devs = (
        df.filter(is_dev & col("estado").isin(sorted(ESTADOS_DEVOLUCION)))
        .select(
            when(col("tipo") == "E", lit("R")).otherwise(lit("E")).alias("_o_tipo"),
            when(col("tipo_pago") == 0, coalesce(col("clave_rastreo_dev"), col("clave_rastreo")))
            .otherwise(col("clave_rastreo_dev"))
            .alias("_o_clave"),
            col("fecha_op_original").cast("int").alias("_o_fecha"),
            estado_dev.alias("_o_estado"),
            col("id").alias("_dev_id"),
        )
        .withColumn("_rn", row_number().over(w_dev))
        .filter(col("_rn") == 1)
        .drop("_rn")
    )

    df_ops = df.filter(~is_dev)
    _match = (
        (col("o.tipo") == col("d._o_tipo"))
        & (col("o.clave_rastreo") == col("d._o_clave"))
        & (col("o.fecha_operacion") == col("d._o_fecha"))
    )
    if df_hist_all is not None:
        # Only the originals themselves are added, never the rest of their day.
        df_old = (
            df_hist_all.alias("o").join(df_devs.alias("d"), _match, "left_semi")
            .join(df.select(*_keys), on=_keys, how="left_anti")
        )
        df_ops = df_ops.unionByName(_as_pld_ordenes_dia(df_old).filter(~is_dev))
    df_ops = (
        df_ops.alias("o")
        .join(df_devs.alias("d"), _match, "left")
        .select(
            *[col(f"o.{c}") for c in df_ops.columns if c != "estado"],
            coalesce(col("d._o_estado"), col("o.estado")).alias("estado"),
        )
    )
    # Devoluciones whose original is in neither the window nor df_hist_all.
    df_unmatched = df_devs.alias("d").join(df_ops.alias("o"), _match, "left_anti")

    if estado_filter == "rn":
        df_ops = df_ops.filter(
            ((col("tipo") == "E") & col("estado").isin(sorted(ESTADOS_E)))
            | ((col("tipo") == "R") & col("estado").isin(sorted(ESTADOS_R)))
        ).filter((col("estado") != "TCL") | col("ts_liquidacion").isNotNull())

    return df_ops, df_unmatched


def read_optional_table(spark, name):
    try:
        return spark.table(name)
    except AnalysisException:
        logger.warning("Optional input missing: %s", name)
        return None


def check_codes(spark, df, cdc_prefix):
    """Count codes Meltsan cannot decode against the SPEI catalogs (metric only)."""
    for code_col, catalog in CODE_CATALOGS:
        df_cat = read_optional_table(spark, f"{cdc_prefix}spei_{catalog}")
        if df_cat is None:
            continue
        unknown = (
            df.filter(col(code_col).isNotNull())
            .join(df_cat, col(code_col) == col("clave"), "left_anti")
            .count()
        )
        if unknown:
            logger.warning("  %d rows with %s not in %s", unknown, code_col, catalog)
        emit_metric(f"UnknownCode_{code_col}", float(unknown))


# ===================================================================
# CSV transformation — one function per tipo
# ===================================================================

def transform_tipo_e(df, df_inst, df_cfg, layout_version="1.1"):
    """Transform Tipo E (envios) records for CSV output."""
    df_e = df.filter(col("tipo") == "E").alias("o")
    return (
        df_e
        .join(df_inst.alias("io"), col("o.ins_operante") == col("io.clave"), "left")
        .join(df_inst.alias("ic"), col("o.ins_contraparte") == col("ic.clave"), "left")
        .join(df_cfg.alias("cfg"), col("o.empresa") == col("cfg.empresa"), "left")
        .select(
            col("o.id").alias("codOper"),
            col("o.tipo").alias("cveTipoOrden"),
            lit(1).alias("sucursalId"),
            col("o.rfc_curp_ordenante").alias("idPersona"),
            col("o.tipo_pago").alias("cveTipoPago"),
            lit("02").alias("tipooperacionId"),
            lit(3).alias("instrmonetarioId"),
            col("o.concepto_pago").alias("dsOperacion"),
            fmt_ts_date(),
            fmt_ts_time(),
            col("o.monto").alias("montoMnCntr"),
            col("o.monto").alias("montoCntr"),
            lit("MXN").alias("monedaId"),
            col("o.ins_operante").alias("cveBancoOrigen"),
            col("io.nombre").alias("dsBancoOrigen"),
            col("o.ins_contraparte").alias("cveBancoDestino"),
            col("ic.nombre").alias("dsBancoDestino"),
            col("o.nombre_ordenante").alias("dsNombreDepositante"),
            col("o.nombre_beneficiario").alias("dsNombreBeneficiario"),   # col 19
            col("o.cuenta_beneficiario").alias("cuentaBeneficiario"),
            col("o.cuenta_ordenante").alias("cuentaOrdenante"),
            col("o.clave_rastreo").alias("claveRastreo"),
            fmt_fecha_op(),
            clean_prefijo("prefijo"),
            clean_prefijo("subPrefijo"),
            when(col("o.estudiar_operacion").cast("boolean"), lit(1))       # col 26: 1=study, 2=not study
            .when(col("o.estudiar_operacion").isNotNull(), lit(2))
            .otherwise(lit(None))
            .alias("considerada"),
            clean_lat(),
            clean_lon(),
            col("o.estado"),
            col("o.nombre_cep").alias("nombreCep"),                       # col 30
            col("o.rfc_curp_cep").alias("rfcCurpCep"),                    # col 31
            *extra_cols(layout_version),                                  # cols 32-65 (1.2)
        )
    )


def transform_tipo_r(df, df_inst, df_cfg, df_datos, df_cuentas, layout_version="1.1"):
    """Transform Tipo R (recepciones) records for CSV output."""
    df_r = df.filter(col("tipo") == "R").alias("o")
    return (
        df_r
        .join(df_inst.alias("io"), col("o.ins_operante") == col("io.clave"), "left")
        .join(df_inst.alias("ic"), col("o.ins_contraparte") == col("ic.clave"), "left")
        .join(df_cfg.alias("cfg"), col("o.empresa") == col("cfg.empresa"), "left")
        .join(df_datos.alias("dg"), col("o.empresa") == col("dg.empresa"), "left")
        .join(
            df_cuentas.alias("cta"),
            col("o.cuenta_beneficiario") == col("cta.num_cuenta"),
            "left",
        )
        .select(
            col("o.id").alias("codOper"),
            col("o.tipo").alias("cveTipoOrden"),
            lit(1).alias("sucursalId"),
            when(col("cfg.participante_indirecto") == 0, col("dg.rfc_ord"))
            .when(col("cfg.participante_indirecto") == 1, col("cta.rfc"))
            .otherwise(lit(None))
            .alias("idPersona"),
            col("o.tipo_pago").alias("cveTipoPago"),
            lit("01").alias("tipooperacionId"),
            lit(3).alias("instrmonetarioId"),
            col("o.concepto_pago").alias("dsOperacion"),
            fmt_ts_date(),
            fmt_ts_time(),
            col("o.monto").alias("montoMnCntr"),
            col("o.monto").alias("montoCntr"),
            lit("MXN").alias("monedaId"),
            # Banks swapped for recepciones
            col("o.ins_contraparte").alias("cveBancoOrigen"),
            col("ic.nombre").alias("dsBancoOrigen"),
            col("o.ins_operante").alias("cveBancoDestino"),
            col("io.nombre").alias("dsBancoDestino"),
            col("o.nombre_ordenante").alias("dsNombreDepositante"),
            col("o.nombre_beneficiario").alias("dsNombreBeneficiario"),   # col 19
            col("o.cuenta_beneficiario").alias("cuentaBeneficiario"),
            col("o.cuenta_ordenante").alias("cuentaOrdenante"),
            col("o.clave_rastreo").alias("claveRastreo"),
            fmt_fecha_op(),
            clean_prefijo("prefijo"),
            clean_prefijo("subPrefijo"),
            when(col("o.estudiar_operacion").cast("boolean"), lit(1))       # col 26: 1=study, 2=not study
            .when(col("o.estudiar_operacion").isNotNull(), lit(2))
            .otherwise(lit(None))
            .alias("considerada"),
            clean_lat(),
            clean_lon(),
            col("o.estado"),
            col("o.nombre_cep").alias("nombreCep"),                       # col 30
            col("o.rfc_curp_cep").alias("rfcCurpCep"),                    # col 31
            *extra_cols(layout_version),                                  # cols 32-65 (1.2)
        )
    )


# ===================================================================
# Main
# ===================================================================

def main():
    # ---- Args ----
    args = getResolvedOptions(sys.argv, [
        "JOB_NAME",
        "S3_BUCKET",
        "S3_PREFIX",
        "CDC_DATABASE",
        "ROLLING_WINDOW_DAYS",
        "ICEBERG_DATABASE",
        "RESPUESTA_PREFIX",
        "RETRY_MAX_DAYS",
        "RETRY_MAX_COUNT",
    ])
    bucket       = args["S3_BUCKET"]
    prefix       = args["S3_PREFIX"]
    cdc_db       = args["CDC_DATABASE"]
    db_name      = args["ICEBERG_DATABASE"]
    window_days  = int(args["ROLLING_WINDOW_DAYS"])
    respuesta_prefix = args["RESPUESTA_PREFIX"]
    retry_max_days = int(args["RETRY_MAX_DAYS"])
    retry_max_count = int(args["RETRY_MAX_COUNT"])
    # Optional ETL 1.2 settings
    _v12_keys = [k for k in ("LAYOUT_VERSION", "ESTADO_FILTER", "TRACK_ESTADO_CHANGES", "ICEBERG_TABLE")
                 if f"--{k}" in sys.argv]
    _v12_args = getResolvedOptions(sys.argv, _v12_keys) if _v12_keys else {}
    layout_version = _v12_args.get("LAYOUT_VERSION", "1.1")
    if layout_version not in LAYOUTS:
        raise ValueError(f"LAYOUT_VERSION must be one of {sorted(LAYOUTS)}, got {layout_version}")
    layout_cols = LAYOUTS[layout_version]
    estado_filter = _v12_args.get("ESTADO_FILTER", "rn")            # "rn" or "none"
    track_estado = _v12_args.get("TRACK_ESTADO_CHANGES", "true").lower() == "true"
    iceberg_table = _v12_args.get("ICEBERG_TABLE", ICEBERG_TABLE)
    full_table = f"glue_catalog.{db_name}.{iceberg_table}"

    # Optional — override S3_PREFIX for CSV output without moving the Iceberg warehouse.
    # Defaults to S3_PREFIX when absent so existing jobs without this arg are unaffected.
    _csv_args = getResolvedOptions(sys.argv, ["CSV_PREFIX"]) if "--CSV_PREFIX" in sys.argv else {}
    csv_prefix = _csv_args.get("CSV_PREFIX", prefix)

    # Optional — defaults true; set to "false" to skip respuesta + retry processing (Steps 7-10)
    _reenvio_args = getResolvedOptions(sys.argv, ["REENVIO_ENABLED"]) if "--REENVIO_ENABLED" in sys.argv else {}
    reenvio_enabled = _reenvio_args.get("REENVIO_ENABLED", "true").lower() == "true"

    # ---- Spark init ----
    sc = SparkContext()
    glue_ctx = GlueContext(sc)
    spark = glue_ctx.spark_session
    job = Job(glue_ctx)
    job.init(args["JOB_NAME"], args)

    # Iceberg catalog
    spark.conf.set("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
    spark.conf.set("spark.sql.catalog.glue_catalog.warehouse", _s3(bucket, prefix, "iceberg"))
    spark.conf.set("spark.sql.catalog.glue_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
    spark.conf.set("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    # spark.sql.extensions is set automatically by Glue 4.0 with --datalake-formats iceberg

    # Prevent AQE from coalescing the repartitioned write partitions back to 1.
    # Default advisoryPartitionSizeInBytes (64 MB) causes AQE to collapse partitions
    # into 1-2 after the shuffle, negating repartition and reproducing Task 0 OOM.
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "false")

    # Match shuffle partitions to the write partition count so JOIN outputs are already
    # in 32 partitions, making repartition(32) before the CSV write a near-no-op
    # (no large shuffle read — each write task reads from only 32 map partitions).
    spark.conf.set("spark.sql.shuffle.partitions", "32")

    # spark.network.timeout and spark.executor.heartbeatInterval are static configs
    # (cannot be set post-SparkContext). Passed as --conf in extra_default_arguments
    # in terragrunt.hcl so Glue sets them during SparkContext initialization.

    # ---- Timestamps ----
    CST = timezone(timedelta(hours=-6))   # Mexico Central Time (UTC-06:00, no DST since 2023)
    now = datetime.now(CST)
    file_ts = now.strftime("%Y%m%d_%H%M")
    year, month, day = now.strftime("%Y"), now.strftime("%m"), now.strftime("%d")

    # ==================================================================
    # STEP 1 — Read the current state of the source tables (CDC)
    # ==================================================================
    # Job 1 (cdc_materialize) folds the Debezium change events into one Iceberg
    # table per source table in CDC_DATABASE. No source database is read here.
    logger.info("Step 1: Reading current-state tables from %s", cdc_db)
    min_fecha = int((now - timedelta(days=window_days)).strftime("%Y%m%d"))
    cdc = f"glue_catalog.{cdc_db}."

    df_hist = spark.table(f"{cdc}spei_sp_ord_pago_hist").withColumnRenamed("tipo_orden", "tipo")
    # ETL 1.2: rebuild the pld_ordenes_dia rows from the base tables (rules R1-R4)
    df_ordenes, df_dev_unmatched = build_ordenes_base(
        spark.table(f"{cdc}spei_sp_ord_pago").filter(col("fecha_operacion") >= min_fecha)
        .withColumn("tipo", lit("E")),
        spark.table(f"{cdc}spei_sp_ord_pago_rec").filter(col("fecha_operacion") >= min_fecha)
        .withColumn("tipo", lit("R")),
        df_hist.filter(col("fecha_operacion") >= min_fecha),
        estado_filter=estado_filter,
        df_hist_all=df_hist.filter(col("fecha_operacion") < min_fecha),
    )
    df_ordenes = df_ordenes.cache()

    # Exclude tipo_pago = 0: per Meltsan 0.0.12-SNAPSHOT, operations with tipo_pago = 0
    # are not subject to processing even when received and liquidated.  Artemis enforces
    # this rule at the application layer; we mirror it here so Cloud output is consistent.
    # Confirmed by Soporte N2, 2026-10-29. (In 1.2 tipo 0 rows are devoluciones, already
    # removed by R4; the filter is kept as a guard.)
    df_ordenes = df_ordenes.filter(col("tipo_pago") != 0)

    dev_unmatched = df_dev_unmatched.count()
    logger.info("  Devoluciones without original in the history: %d", dev_unmatched)
    emit_metric("DevolucionesSinOriginal", float(dev_unmatched))
    check_codes(spark, df_ordenes, cdc)

    df_inst    = spark.table(f"{cdc}spei_sp_instituciones")
    df_cfg     = spark.table(f"{cdc}spei_sp_config_empresas")
    df_datos   = spark.table(f"{cdc}spei_sp_datos_grales_empresa")
    df_cuentas = spark.table(f"{cdc}spei_pld_cuentas")

    ordenes_cols = df_ordenes.columns

    # ==================================================================
    # STEP 2 — Create Iceberg table if first run; migrate schema if needed
    # ==================================================================
    logger.info("Step 2: Ensuring Iceberg table exists")
    col_defs = ", ".join(f"{f.name} {f.dataType.simpleString()}" for f in df_ordenes.schema)
    meta_defs = (
        "estatus STRING, "
        "fecha_ingesta TIMESTAMP, "
        "fecha_trans_completa TIMESTAMP, "
        "fecha_trans_incompleta TIMESTAMP, "
        "fecha_trans_actualizada TIMESTAMP, "
        "estatus_respuesta STRING, "
        "codigo_respuesta STRING, "
        "motivo_rechazo STRING, "
        "fecha_primera_respuesta TIMESTAMP, "
        "fecha_ultima_respuesta TIMESTAMP, "
        "intentos_reenvio INT"
    )
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {full_table} (
            {col_defs}, {meta_defs}
        )
        USING iceberg
        PARTITIONED BY (fecha_operacion)
        LOCATION '{_s3(bucket, prefix, "iceberg", iceberg_table)}'
        TBLPROPERTIES ('format-version' = '2')
    """)

    # Add any response or source columns missing from tables created before them
    existing_cols = {f.name for f in spark.table(full_table).schema}
    missing_resp_cols = [(n, t) for n, t in RESP_TRACKING_COLS if n not in existing_cols]
    missing_resp_cols += [(f.name, f.dataType.simpleString()) for f in df_ordenes.schema
                          if f.name not in existing_cols]
    if missing_resp_cols:
        col_list = ", ".join(f"{n} {t}" for n, t in missing_resp_cols)
        spark.sql(f"ALTER TABLE {full_table} ADD COLUMNS ({col_list})")
        logger.info("Schema migration: added columns %s", [n for n, _ in missing_resp_cols])

    df_tracking = spark.table(full_table)

    # ==================================================================
    # STEP 3 — Classify records
    # ==================================================================
    logger.info("Step 3: Classifying records")
    ts_now = current_timestamp()

    # 3a. New records — not yet in Iceberg
    df_new = df_ordenes.join(
        df_tracking.select("id", "tipo", "fecha_operacion"),
        on=["id", "tipo", "fecha_operacion"],
        how="left_anti",
    )
    df_new = (
        df_new
        .withColumn(
            "estatus",
            when(col("rfc_curp_cep").isNotNull() & col("nombre_cep").isNotNull(),
                 lit("completa"))
            .otherwise(lit("incompleta")),
        )
        .withColumn("fecha_ingesta", ts_now)
        .withColumn("fecha_trans_completa",
                     when(col("estatus") == "completa", ts_now))
        .withColumn("fecha_trans_incompleta",
                     when(col("estatus") == "incompleta", ts_now))
        .withColumn("fecha_trans_actualizada", lit(None).cast("timestamp"))
        .withColumn("estatus_respuesta",       lit(None).cast("string"))
        .withColumn("codigo_respuesta",        lit(None).cast("string"))
        .withColumn("motivo_rechazo",          lit(None).cast("string"))
        .withColumn("fecha_primera_respuesta", lit(None).cast("timestamp"))
        .withColumn("fecha_ultima_respuesta",  lit(None).cast("timestamp"))
        .withColumn("intentos_reenvio",        lit(0).cast("int"))
    )
    new_count = df_new.count()
    logger.info("  New records: %d", new_count)

    # 3b. Updated records — previously incompleta, now changed (preserve response cols).
    # ETL 1.2: with TRACK_ESTADO_CHANGES, an estado change on any tracked record also
    # counts (devoluciones turn an already-sent original into D / RE, rule R4).
    df_incompleta = df_tracking if track_estado else df_tracking.filter(col("estatus") == "incompleta")

    # Detect a change in ANY source column (excluding join keys).
    # eqNullSafe treats NULL==NULL as equal and NULL!=value as different.
    _join_keys = {"id", "tipo", "fecha_operacion"}
    _compare_cols = [c for c in ordenes_cols if c not in _join_keys]
    _change_filter = ~col(f"src.{_compare_cols[0]}").eqNullSafe(col(f"tgt.{_compare_cols[0]}"))
    for _c in _compare_cols[1:]:
        _change_filter = _change_filter | ~col(f"src.{_c}").eqNullSafe(col(f"tgt.{_c}"))
    _change_filter = (col("tgt.estatus") == "incompleta") & _change_filter
    if track_estado:
        _change_filter = _change_filter | (
            (col("tgt.estatus") != "incompleta") & ~col("src.estado").eqNullSafe(col("tgt.estado"))
        )

    df_updated_joined = (
        df_ordenes.alias("src")
        .join(
            df_incompleta.alias("tgt"),
            (col("src.id") == col("tgt.id"))
            & (col("src.tipo") == col("tgt.tipo"))
            & (col("src.fecha_operacion") == col("tgt.fecha_operacion")),
            "inner",
        )
        .filter(_change_filter)
    )

    # Select source data + preserved target metadata (including response tracking columns)
    df_updated = (
        df_updated_joined
        .select(
            *[col(f"src.{c}").alias(c) for c in ordenes_cols],
            col("tgt.fecha_ingesta").alias("_tgt_ingesta"),
            col("tgt.fecha_trans_completa").alias("_tgt_completa"),
            col("tgt.fecha_trans_incompleta").alias("_tgt_incompleta"),
            col("tgt.estatus_respuesta").alias("_tgt_estatus_resp"),
            col("tgt.codigo_respuesta").alias("_tgt_codigo_resp"),
            col("tgt.motivo_rechazo").alias("_tgt_motivo"),
            col("tgt.fecha_primera_respuesta").alias("_tgt_fecha_primera"),
            col("tgt.fecha_ultima_respuesta").alias("_tgt_fecha_ultima"),
            col("tgt.intentos_reenvio").alias("_tgt_intentos"),
        )
        .withColumn("estatus", lit("actualizada"))
        .withColumn("fecha_ingesta", col("_tgt_ingesta"))
        .withColumn(
            "fecha_trans_completa",
            when(col("rfc_curp_cep").isNotNull() & col("nombre_cep").isNotNull(), ts_now)
            .otherwise(col("_tgt_completa")),
        )
        .withColumn("fecha_trans_incompleta", col("_tgt_incompleta"))
        .withColumn("fecha_trans_actualizada", ts_now)
        .withColumn("estatus_respuesta",       col("_tgt_estatus_resp"))
        .withColumn("codigo_respuesta",        col("_tgt_codigo_resp"))
        .withColumn("motivo_rechazo",          col("_tgt_motivo"))
        .withColumn("fecha_primera_respuesta", col("_tgt_fecha_primera"))
        .withColumn("fecha_ultima_respuesta",  col("_tgt_fecha_ultima"))
        .withColumn("intentos_reenvio",        col("_tgt_intentos"))
        .drop("_tgt_ingesta", "_tgt_completa", "_tgt_incompleta",
              "_tgt_estatus_resp", "_tgt_codigo_resp", "_tgt_motivo",
              "_tgt_fecha_primera", "_tgt_fecha_ultima", "_tgt_intentos")
    )
    updated_count = df_updated.count()
    logger.info("  Updated records: %d", updated_count)

    # ==================================================================
    # STEP 4 — Iceberg upsert (DataFrame-based, Glue 4.0 compatible)
    # ==================================================================
    if new_count + updated_count > 0:
        logger.info("Step 4: Upserting %d records into Iceberg", new_count + updated_count)
        df_to_upsert = df_new.unionByName(df_updated, allowMissingColumns=True)
        upsert_keys = df_to_upsert.select("id", "tipo", "fecha_operacion")

        # Only rebuild partitions that contain changes; untouched partitions are left as-is
        affected_dates = df_to_upsert.select("fecha_operacion").distinct()
        df_affected_kept = (
            df_tracking
            .join(affected_dates, on="fecha_operacion", how="inner")
            .join(upsert_keys, on=["id", "tipo", "fecha_operacion"], how="left_anti")
        )
        df_affected_kept.unionByName(df_to_upsert, allowMissingColumns=True).writeTo(full_table).overwritePartitions()
        logger.info("  Iceberg upsert complete")
    else:
        logger.info("Step 4: No new or updated records — skipping upsert")

    # ==================================================================
    # STEP 5 — Write update_ordenes_enviadas (updated records only)
    # ==================================================================
    logger.info("Step 5: Generating update_ordenes_enviadas CSV")

    if updated_count > 0:
        df_csv_ue = transform_tipo_e(df_updated, df_inst, df_cfg, layout_version)
        df_csv_ur = transform_tipo_r(df_updated, df_inst, df_cfg, df_datos, df_cuentas, layout_version)
        df_csv_upd = df_csv_ue.unionByName(df_csv_ur)

        key_upd = _key(csv_prefix, "update_ordenes_enviadas", year, month, day,
                       f"update_ordenes_enviadas_{file_ts}.csv")
        write_csv_to_s3(df_csv_upd, bucket, key_upd, file_ts, layout_cols)
        rows_upd = updated_count
    else:
        rows_upd = 0
        logger.info("  No updated records — skipping update_ordenes_enviadas CSV")

    # Reload tracking after upsert so Steps 7-9 see fresh state
    df_tracking = spark.table(full_table)

    # ==================================================================
    # STEPS 7-10 — Respuesta processing (gated by --REENVIO_ENABLED)
    # ==================================================================
    if reenvio_enabled:
        logger.info("Step 7: Scanning S3 for respuesta files (prefix=%s)", respuesta_prefix)
        since_dt = (now - timedelta(days=retry_max_days)).astimezone(timezone.utc)
        resp_files = list_respuesta_files(bucket, respuesta_prefix, since_dt)
        logger.info("  Found %d respuesta file(s)", len(resp_files))

        rows_aceptadas = 0
        rows_rechazadas = 0

        if resp_files:
            # ==================================================================
            # STEP 8 — Parse respuesta files and update Iceberg response columns
            # ==================================================================
            logger.info("Step 8: Parsing respuesta files and updating Iceberg")

            df_resp_raw = (
                spark.read
                .option("sep", "|")
                .option("header", "true")
                .option("multiLine", "true")
                .option("quote", '"')
                .option("escape", '"')
                .csv(resp_files)
            )

            # Parse response JSON; convert fechaOperacion DD/MM/YYYY → YYYYMMDD int for join
            df_resp = (
                df_resp_raw
                .withColumn("_codigo", get_json_object(col("response"), "$.codigo"))
                .withColumn("_motivo", get_json_object(col("response"), "$.errores[0]"))
                .withColumn(
                    "_fecha_op_int",
                    date_format(to_date(col("fechaOperacion"), "dd/MM/yyyy"), "yyyyMMdd").cast("int"),
                )
                .select(
                    col("codOper").cast("long").alias("_resp_id"),
                    col("cveTipoOrden").alias("_resp_tipo"),
                    col("_fecha_op_int").alias("_resp_fecha"),
                    col("_codigo"),
                    col("_motivo"),
                )
                .dropDuplicates(["_resp_id", "_resp_tipo", "_resp_fecha"])
            )

            # Join respuesta to tracking; skip records already marked aceptada (terminal)
            df_resp_joined = (
                df_tracking
                .filter(
                    col("estatus_respuesta").isNull()
                    | (col("estatus_respuesta") != lit("aceptada"))
                )
                .alias("tk")
                .join(
                    df_resp.alias("rp"),
                    (col("tk.id") == col("rp._resp_id"))
                    & (col("tk.tipo") == col("rp._resp_tipo"))
                    & (col("tk.fecha_operacion") == col("rp._resp_fecha")),
                    "inner",
                )
            )

            ts_now_resp = current_timestamp()
            tracking_cols = df_tracking.columns
            response_replace_set = {
                "estatus_respuesta", "codigo_respuesta", "motivo_rechazo",
                "fecha_primera_respuesta", "fecha_ultima_respuesta",
            }

            df_resp_updated = (
                df_resp_joined
                .select(
                    *[col(f"tk.{c}").alias(c) for c in tracking_cols
                      if c not in response_replace_set],
                    when(col("rp._codigo") == lit("00"), lit("aceptada"))
                    .otherwise(lit("rechazada"))
                    .alias("estatus_respuesta"),
                    col("rp._codigo").alias("codigo_respuesta"),
                    col("rp._motivo").alias("motivo_rechazo"),
                    when(col("tk.fecha_primera_respuesta").isNull(), ts_now_resp)
                    .otherwise(col("tk.fecha_primera_respuesta"))
                    .alias("fecha_primera_respuesta"),
                    ts_now_resp.alias("fecha_ultima_respuesta"),
                )
            )

            # Count before Iceberg write — re-evaluating df_resp_updated after the write
            # reads the new snapshot where aceptadas are excluded by the join filter,
            # causing rows_aceptadas to always be 0.
            resp_stats = df_resp_updated.groupBy("estatus_respuesta").count().collect()
            rows_aceptadas = next(
                (r["count"] for r in resp_stats if r["estatus_respuesta"] == "aceptada"), 0
            )
            rows_rechazadas = next(
                (r["count"] for r in resp_stats if r["estatus_respuesta"] == "rechazada"), 0
            )
            resp_count = rows_aceptadas + rows_rechazadas

            if resp_count > 0:
                logger.info(
                    "  Updating %d records with response data (aceptadas=%d rechazadas=%d)",
                    resp_count, rows_aceptadas, rows_rechazadas,
                )
                resp_keys = df_resp_updated.select("id", "tipo", "fecha_operacion")
                resp_affected_dates = df_resp_updated.select("fecha_operacion").distinct()
                df_resp_kept = (
                    df_tracking
                    .join(resp_affected_dates, on="fecha_operacion", how="inner")
                    .join(resp_keys, on=["id", "tipo", "fecha_operacion"], how="left_anti")
                )
                (
                    df_resp_kept
                    .unionByName(df_resp_updated, allowMissingColumns=True)
                    .writeTo(full_table)
                    .overwritePartitions()
                )
                logger.info("  Response Iceberg update complete")
            else:
                logger.info("  No matching records found for respuesta files")

            # Reload after response update
            df_tracking = spark.table(full_table)

        # ==================================================================
        # STEP 9 — Identify retry candidates
        # ==================================================================
        logger.info("Step 9: Finding retry candidates")
        # Compare in UTC so the timestamp literal matches Spark's internal UTC storage
        retry_cutoff_str = (
            (now - timedelta(days=retry_max_days))
            .astimezone(timezone.utc)
            .strftime("%Y-%m-%d %H:%M:%S")
        )

        df_retry_candidates = df_tracking.filter(
            (col("estatus_respuesta") == lit("rechazada"))
            & (col("fecha_primera_respuesta") >= lit(retry_cutoff_str).cast("timestamp"))
            & (col("intentos_reenvio") < lit(retry_max_count))
        ).cache()

        retry_count = df_retry_candidates.count()
        logger.info("  Retry candidates: %d", retry_count)

        # ==================================================================
        # STEP 10 — Write ordenes_enviadas (new records + retry records)
        # ==================================================================
        logger.info("Step 10: Generating ordenes_enviadas CSV")

        df_csv_parts = []

        if new_count > 0:
            df_csv_e = transform_tipo_e(df_new, df_inst, df_cfg, layout_version)
            df_csv_r = transform_tipo_r(df_new, df_inst, df_cfg, df_datos, df_cuentas, layout_version)
            df_csv_parts.append(df_csv_e.unionByName(df_csv_r))

        if retry_count > 0:
            df_csv_retry_e = transform_tipo_e(df_retry_candidates, df_inst, df_cfg, layout_version)
            df_csv_retry_r = transform_tipo_r(df_retry_candidates, df_inst, df_cfg, df_datos, df_cuentas, layout_version)
            df_csv_parts.append(df_csv_retry_e.unionByName(df_csv_retry_r))

        if df_csv_parts:
            df_csv_combined = df_csv_parts[0]
            for part in df_csv_parts[1:]:
                df_csv_combined = df_csv_combined.unionByName(part)

            key_new = _key(csv_prefix, "ordenes_enviadas", year, month, day,
                           f"ordenes_enviadas_{file_ts}.csv")
            write_csv_to_s3(df_csv_combined, bucket, key_new, file_ts, layout_cols)
            rows_new = new_count + retry_count
        else:
            rows_new = 0
            logger.info("  No new or retry records — skipping ordenes_enviadas CSV")

        # Increment intentos_reenvio for retry records now that they've been sent
        if retry_count > 0:
            logger.info("Step 10b: Incrementing intentos_reenvio for %d retried records", retry_count)
            retry_keys = df_retry_candidates.select("id", "tipo", "fecha_operacion")
            retry_affected_dates = df_retry_candidates.select("fecha_operacion").distinct()

            df_retry_incremented = df_retry_candidates.withColumn(
                "intentos_reenvio",
                coalesce(col("intentos_reenvio"), lit(0)) + lit(1),
            )
            df_non_retry_kept = (
                df_tracking
                .join(retry_affected_dates, on="fecha_operacion", how="inner")
                .join(retry_keys, on=["id", "tipo", "fecha_operacion"], how="left_anti")
            )
            (
                df_non_retry_kept
                .unionByName(df_retry_incremented, allowMissingColumns=True)
                .writeTo(full_table)
                .overwritePartitions()
            )
            logger.info("  intentos_reenvio increment complete")

    else:
        logger.info("Steps 7-9: REENVIO_ENABLED=false — skipping respuesta and retry processing")
        emit_metric("AceptadasCount", 0.0)
        emit_metric("RechazadasCount", 0.0)
        emit_metric("RetryCount", 0.0)
        rows_aceptadas = 0
        rows_rechazadas = 0
        retry_count = 0

        # ETL 1.2: v1 wrote no ordenes_enviadas file at all in this mode; the new
        # records are still written (without retries) so the parity run has a file.
        if new_count > 0:
            logger.info("Step 10: Generating ordenes_enviadas CSV (new records only)")
            df_csv_e = transform_tipo_e(df_new, df_inst, df_cfg, layout_version)
            df_csv_r = transform_tipo_r(df_new, df_inst, df_cfg, df_datos, df_cuentas, layout_version)
            key_new = _key(csv_prefix, "ordenes_enviadas", year, month, day,
                           f"ordenes_enviadas_{file_ts}.csv")
            write_csv_to_s3(df_csv_e.unionByName(df_csv_r), bucket, key_new, file_ts, layout_cols)
            rows_new = new_count
        else:
            rows_new = 0

    # ==================================================================
    # STEP 11 — Emit metrics & commit
    # ==================================================================
    emit_metric("NewRecordsCount",    float(new_count))
    emit_metric("UpdatedRecordsCount", float(rows_upd))
    emit_metric("AceptadasCount",     float(rows_aceptadas))
    emit_metric("RechazadasCount",    float(rows_rechazadas))
    emit_metric("RetryCount",         float(retry_count))

    logger.info(
        "Done — new=%d  updated=%d  aceptadas=%d  rechazadas=%d  retries=%d",
        new_count, rows_upd, rows_aceptadas, rows_rechazadas, retry_count,
    )
    job.commit()


if __name__ == "__main__":
    main()
