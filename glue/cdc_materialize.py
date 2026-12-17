"""
PLD Ordenes — CDC Materialize Job (Job 1 of 2), ETL 1.2
Glue 4.0 PySpark Job with Iceberg support

Replaces v1's JDBC raw ingest. Debezium (MSK Connect) captures the source tables of
Enlace Financiero (spei) into MSK; the Iceberg sink connector appends every change
event to one raw table per source table (database RAW_DATABASE, append-only, the
audit trail). This job folds the new raw events into one current-state table per
source table (database CDC_DATABASE): the latest event per primary key wins, deletes
remove the row. Job 2 (pld_ordenes_hourly_etl) reads the current-state tables.

Incremental: each run reads only the raw snapshots appended since the last run
(state kept in CDC_DATABASE._materialize_state). Zero reads from the source databases.

The column lists below are also the Debezium column.include.list of
connectors/dbz-spei-meltsan.properties; a test keeps them in sync.
"""

import sys
import logging

import boto3
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import Window
from pyspark.sql.functions import col, lit, row_number, current_timestamp, max as max_
from pyspark.sql.utils import AnalysisException

logger = logging.getLogger("cdc_materialize")
logger.setLevel(logging.INFO)

# Columns read from sp_ord_pago, sp_ord_pago_rec and sp_ord_pago_hist. All exist in
# the three tables (Diccionario_SPEI_2026).
ORDENES_COLS = [
    # v1 fields (the columns pld_ordenes_dia carries)
    "id", "fecha_operacion", "clave_rastreo", "empresa",
    "nombre_ordenante", "cuenta_ordenante", "rfc_curp_ordenante",
    "tipo_pago", "concepto_pago", "ts_liquidacion", "monto",
    "ins_operante", "ins_contraparte",
    "nombre_beneficiario", "cuenta_beneficiario", "rfc_curp_beneficiario",
    "estado", "latitud", "longitud", "rfc_cep", "nombre_cliente_cep",
    # new layout fields (Información Layout Meltsan.xlsx, rows marked "Nuevo")
    "ts_captura", "tipo_cuenta_beneficiario", "tipo_cuenta_ordenante",
    "nombre_participante_ind", "cuenta_participante_ind", "rfc_participante_ind",
    "nom_receptor_indirecto", "referencia_numerica", "referencia_cobranza",
    "clave_rastreo_dev", "fecha_op_original",
    "nom_beneficiario_remesa", "tipo_cta_emisor_remesa", "cuenta_emisor_remesa",
    "rfc_curp_emisor_remesa", "identificador_remesa",
    "nom_proveedor_extranjero", "nom_proveedor_nacional",
    "nombre_beneficiario2", "rfc_curp_beneficiario2", "cuenta_liquidadora",
    "razon_rechazo", "causa_devolucion", "error", "medio_entrega", "tipo_operacion",
    "email_beneficiario", "ts_devolucion", "ts_entrega", "ts_confirmacion",
]

# Captured tables: raw/current table name → source table, primary key (from the
# dictionaries), captured columns, partition column of the current-state table.
# Day tables are not partitioned: a delete carries only the key (REPLICA IDENTITY
# DEFAULT), so its fecha_operacion is unknown; they hold one day, so a full rewrite
# is cheap. History is partitioned and only touched partitions are rewritten.
_CATALOG = lambda: {"keys": ["clave"], "columns": ["clave", "descripcion"], "partition": None}
TABLES = {
    "spei_sp_ord_pago":       {"keys": ["id"], "columns": ORDENES_COLS, "partition": None},
    "spei_sp_ord_pago_rec":   {"keys": ["id"], "columns": ORDENES_COLS, "partition": None},
    "spei_sp_ord_pago_hist":  {"keys": ["fecha_operacion", "id", "tipo_orden"],
                               "columns": ORDENES_COLS + ["tipo_orden"], "partition": "fecha_operacion"},
    "spei_sp_instituciones":  {"keys": ["clave"], "columns": ["clave", "nombre"], "partition": None},
    "spei_sp_config_empresas": {"keys": ["id"], "partition": None,
                                "columns": ["id", "empresa", "prefijo", "subprefijo", "participante_indirecto"]},
    "spei_sp_datos_grales_empresa": {"keys": ["id"], "columns": ["id", "empresa", "rfc_ord"], "partition": None},
    "spei_pld_cuentas":       {"keys": ["num_cuenta"], "columns": ["num_cuenta", "rfc"], "partition": None},
    "spei_sp_tipo_pago":      _CATALOG(),
    "spei_sp_tipo_cuenta":    _CATALOG(),
    "spei_sp_medio_entrega":  _CATALOG(),
    "spei_sp_tipo_operacion": _CATALOG(),
    "spei_sp_causas_devolucion": _CATALOG(),
    "spei_sp_estado":         _CATALOG(),
    "spei_sp_errores":        _CATALOG(),
}

# Fields added to every event by the connectors (ExtractNewRecordState with prefix "__",
# KafkaMetadataTransform with nested=false). Names to confirm in the PoC (docs/03).
OP, DELETED, LSN = "__op", "__deleted", "__lsn"
K_PARTITION, K_OFFSET = "_kafka_metadata_partition", "_kafka_metadata_offset"

STATE_TABLE = "_materialize_state"


# ===================================================================
# Change folding (pure DataFrame logic, tested locally)
# ===================================================================

def latest_changes(df_raw, keys):
    """Latest event per key. Debezium keys the topic by primary key, so all events of
    a key are in one partition and the Kafka offset orders them."""
    w = Window.partitionBy(*keys).orderBy(col(K_PARTITION).desc(), col(K_OFFSET).desc())
    return df_raw.withColumn("_rn", row_number().over(w)).filter(col("_rn") == 1).drop("_rn")


def after_last_truncate(df_raw):
    """(events after the last TRUNCATE, True if there was one). A truncate empties the
    table, so older events and the current state no longer apply. How truncates reach
    the raw table through ExtractNewRecordState is to be confirmed in the PoC."""
    if OP not in df_raw.columns:
        return df_raw, False
    last = df_raw.filter(col(OP) == "t").agg(max_(col(K_OFFSET)).alias("o")).collect()[0]["o"]
    if last is None:
        return df_raw, False
    return df_raw.filter((col(OP) != "t") & (col(K_OFFSET) > last)), True


def fold_changes(df_current, df_raw, keys, columns, partition=None):
    """Return the rows to write back for the scope the new events touch: the whole
    table when unpartitioned, else only the partitions with changes."""
    df_raw, truncated = after_last_truncate(df_raw)
    latest = latest_changes(df_raw, keys)
    is_delete = (col(OP) == "d") if OP in latest.columns else lit(False)
    if DELETED in latest.columns:
        is_delete = is_delete | (col(DELETED).cast("string") == "true")
    upserts = latest.filter(~is_delete).select(*columns)

    if df_current is None or truncated:
        return upserts
    kept = df_current
    if partition:
        touched = latest.select(partition).distinct()
        kept = kept.join(touched, on=partition, how="inner")
    kept = kept.join(latest.select(*keys), on=keys, how="left_anti")
    return kept.select(*columns).unionByName(upserts)


# ===================================================================
# Main
# ===================================================================

def table_exists(spark, name):
    """Spark 3.3 (Glue 4.0) does not take catalog-qualified names in catalog.tableExists."""
    try:
        spark.table(name)
        return True
    except AnalysisException:
        return False


def emit_metric(name: str, value: float):
    try:
        boto3.client("cloudwatch").put_metric_data(
            Namespace="PLD/OrdenesDia",
            MetricData=[{"MetricName": name, "Value": value, "Unit": "Count"}],
        )
    except Exception as exc:
        logger.warning("Failed to emit metric %s: %s", name, exc)


def main():
    args = getResolvedOptions(sys.argv, [
        "JOB_NAME",
        "S3_BUCKET",
        "S3_PREFIX",
        "RAW_DATABASE",
        "CDC_DATABASE",
    ])
    bucket, prefix = args["S3_BUCKET"], args["S3_PREFIX"]
    raw_db, cdc_db = args["RAW_DATABASE"], args["CDC_DATABASE"]

    sc = SparkContext()
    glue_ctx = GlueContext(sc)
    spark = glue_ctx.spark_session
    job = Job(glue_ctx)
    job.init(args["JOB_NAME"], args)

    spark.conf.set("spark.sql.catalog.glue_catalog", "org.apache.iceberg.spark.SparkCatalog")
    spark.conf.set("spark.sql.catalog.glue_catalog.warehouse", f"s3://{bucket}/{prefix.strip('/')}/iceberg/")
    spark.conf.set("spark.sql.catalog.glue_catalog.catalog-impl", "org.apache.iceberg.aws.glue.GlueCatalog")
    spark.conf.set("spark.sql.catalog.glue_catalog.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

    state_table = f"glue_catalog.{cdc_db}.{STATE_TABLE}"
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {state_table} (
            table_name STRING, last_snapshot_id BIGINT, updated_at TIMESTAMP)
        USING iceberg TBLPROPERTIES ('format-version' = '2')
    """)
    state = {r["table_name"]: r["last_snapshot_id"] for r in spark.table(state_table).collect()}
    new_state = dict(state)

    for name, spec in TABLES.items():
        raw_table = f"glue_catalog.{raw_db}.{name}"
        cur_table = f"glue_catalog.{cdc_db}.{name}"
        if not table_exists(spark, raw_table):
            logger.warning("%s: raw table missing — connector not running yet", name)
            continue
        snaps = spark.sql(
            f"SELECT snapshot_id FROM {raw_table}.snapshots ORDER BY committed_at DESC LIMIT 1"
        ).collect()
        if not snaps:
            continue
        end_id, start_id = snaps[0]["snapshot_id"], state.get(name)
        if start_id == end_id:
            logger.info("%s: no new events", name)
            continue

        reader = spark.read.format("iceberg")
        if start_id is None:
            reader = reader.option("snapshot-id", end_id)            # first run: everything so far
        else:
            reader = (reader.option("start-snapshot-id", start_id)   # exclusive; append snapshots only
                      .option("end-snapshot-id", end_id))
        df_raw = reader.load(raw_table)
        events = df_raw.count()

        exists = table_exists(spark, cur_table)
        df_out = fold_changes(
            spark.table(cur_table) if exists else None,
            df_raw, spec["keys"], spec["columns"], spec["partition"],
        )
        if not exists:
            part = f"PARTITIONED BY ({spec['partition']})" if spec["partition"] else ""
            df_out.limit(0).createOrReplaceTempView("_schema")
            spark.sql(f"""
                CREATE TABLE {cur_table} USING iceberg {part}
                TBLPROPERTIES ('format-version' = '2') AS SELECT * FROM _schema
            """)
        if spec["partition"]:
            df_out.writeTo(cur_table).overwritePartitions()
        else:
            df_out.writeTo(cur_table).overwrite(lit(True))

        new_state[name] = end_id
        logger.info("%s: %d events folded (snapshots %s → %s)", name, events, start_id, end_id)
        emit_metric(f"CdcEvents_{name}", float(events))

    # One write of the state, after every table succeeded: a failed run re-reads the
    # same events next time, and folding them again gives the same result.
    rows = [(k, v) for k, v in new_state.items()]
    (spark.createDataFrame(rows, "table_name string, last_snapshot_id bigint")
        .withColumn("updated_at", current_timestamp())
        .writeTo(state_table).overwrite(lit(True)))

    job.commit()


if __name__ == "__main__":
    main()
