#!/usr/bin/env python3
"""Generate the MSK Connect connector configs from glue/cdc_materialize.py TABLES.

The captured tables and columns are defined once (TABLES); this writes them into the
Debezium column.include.list and the Iceberg sink routes, so the three never drift.

usage: python3 scripts/build_connectors.py      (writes connectors/*.properties)
"""
import importlib.util
import sys
import types
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
for name in ("awsglue", "awsglue.utils", "awsglue.context", "awsglue.job", "boto3",
             "pyspark", "pyspark.context", "pyspark.sql", "pyspark.sql.functions", "pyspark.sql.utils"):
    sys.modules.setdefault(name, types.ModuleType(name))
sys.modules["awsglue.utils"].getResolvedOptions = None
sys.modules["awsglue.context"].GlueContext = None
sys.modules["awsglue.job"].Job = None
sys.modules["pyspark.context"].SparkContext = None
sys.modules["pyspark.sql"].Window = None
sys.modules["pyspark.sql.utils"].AnalysisException = Exception
for f in ("col", "lit", "row_number", "current_timestamp", "max"):
    setattr(sys.modules["pyspark.sql.functions"], f, None)

spec = importlib.util.spec_from_file_location("cdc_materialize", ROOT / "glue" / "cdc_materialize.py")
mat = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mat)

RAW_DB = "meltsan_cdc_raw"
TOPIC_PREFIX = {"spei": "meltsan.spei"}


def source_tables(src):
    """[(raw table name, source table, columns)] for one source database."""
    return [(name, name[len(src) + 1:], spec["columns"])
            for name, spec in mat.TABLES.items() if name.startswith(src + "_")]


def debezium(src, header, extra):
    tables = source_tables(src)
    table_list = ",".join(f"public.{t}" for _, t, _ in tables)
    col_list = ",".join(f"public.{t}.{c}" for _, t, cols in tables for c in cols)
    return f"""{header}
connector.class=io.debezium.connector.postgresql.PostgresConnector
tasks.max=1

# --- Source ---------------------------------------------------------------
{extra}
database.port=5432
database.sslmode=verify-full
database.sslrootcert=/opt/certs/onprem-ca.pem
plugin.name=pgoutput
slot.name=dbz_meltsan_{src}
publication.name=dbz_meltsan_{src}
publication.autocreate.mode=disabled
topic.prefix={TOPIC_PREFIX[src]}
# GENERATED from glue/cdc_materialize.py TABLES by scripts/build_connectors.py. Do not edit by hand.
table.include.list={table_list}
# Only the columns the CSV needs leave the database (data minimization).
column.include.list={col_list}

# --- Snapshot (docs/03, "Initial load") ----------------------------------------
# Streaming starts first; the full initial load, including all of sp_ord_pago_hist,
# runs as incremental snapshots (chunks by primary key, no long transaction on the
# source), started by a row in the signal table.
snapshot.mode=no_data
signal.enabled.channels=source
signal.data.collection=public.debezium_signal
incremental.snapshot.chunk.size=5000

# --- Types -----------------------------------------------------------------
decimal.handling.mode=string
time.precision.mode=connect
include.unknown.datatypes=false

# --- Liveness (a quiet table set must not pin WAL) ---------------------------------
heartbeat.interval.ms=10000
heartbeat.action.query=INSERT INTO public.debezium_heartbeat (id, ts) VALUES (1, now()) ON CONFLICT (id) DO UPDATE SET ts = EXCLUDED.ts

# --- Throughput ----------------------------------------------------------------
max.batch.size=2048
max.queue.size=8192
poll.interval.ms=100
producer.override.compression.type=zstd
producer.override.batch.size=262144
producer.override.linger.ms=20
producer.override.acks=all
producer.override.enable.idempotence=true

# --- Event shape: flat row + change metadata (read by glue/cdc_materialize.py) ----
transforms=unwrap
transforms.unwrap.type=io.debezium.transforms.ExtractNewRecordState
transforms.unwrap.add.fields=op,table,lsn,source.ts_ms
transforms.unwrap.add.fields.prefix=__
transforms.unwrap.delete.handling.mode=rewrite
transforms.unwrap.drop.tombstones=true

# --- Topics (auto-create is off on the cluster) ----------------------------------
topic.creation.default.replication.factor=3
topic.creation.default.partitions=12
topic.creation.default.cleanup.policy=delete
topic.creation.default.retention.ms=604800000
topic.creation.default.min.insync.replicas=2

# --- Errors ------------------------------------------------------------------
errors.tolerance=none
errors.log.enable=true
errors.log.include.messages=false
"""


def props_regex(text):
    """A literal topic name as an anchored regex, escaped for a .properties file (\\. → \\\\.).
    Anchored so sp_ord_pago never also matches sp_ord_pago_rec / sp_ord_pago_hist."""
    return "^" + text.replace(".", "\\\\.") + "$"


def iceberg_sink():
    tables = source_tables("spei")
    names = ",".join(f"{RAW_DB}.{n}" for n, _, _ in tables)
    routes = "\n".join(
        f"iceberg.table.{RAW_DB}.{n}.route-regex="
        + props_regex(f"{TOPIC_PREFIX[n.split('_', 1)[0]]}.public.{t}")
        for n, t, _ in tables)
    return f"""# MSK Connect connector: stp-datalake-mskc-iceberg-meltsan (docs/03)
# Plugin: Apache Iceberg Kafka Connect sink (runtime + AWS bundle). Capacity: autoscaling 1 to 2 workers, 1 MCU.
# Service execution role: stp-datalake-role-mskc-iceberg-meltsan (read meltsan.* topics, write the raw
# bucket prefix, Glue database {RAW_DB}).
# Append-only: every change event becomes a row (the audit trail); glue/cdc_materialize.py folds them.
# Property and SMT names to verify against the packaged Iceberg version in the PoC.

connector.class=org.apache.iceberg.connect.IcebergSinkConnector
tasks.max=2
topics.regex=meltsan\\\\.spei\\\\.public\\\\..*

# GENERATED from glue/cdc_materialize.py TABLES by scripts/build_connectors.py. Do not edit by hand.
# Static routing on the topic name (added by KafkaMetadataTransform below), one table per topic.
iceberg.tables.dynamic-enabled=false
iceberg.tables.route-field=_kafka_metadata_topic
iceberg.tables={names}
{routes}
iceberg.tables.auto-create-enabled=true
iceberg.tables.evolve-schema-enabled=true
iceberg.tables.upsert-mode-enabled=false

iceberg.catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog
iceberg.catalog.warehouse=s3://stp-datalake-us-east-1-s3-meltsan/cdc-raw/
iceberg.catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO
iceberg.catalog.client.region=us-east-1

# Exactly-once commits every 5 minutes (the hourly CSV needs no more)
iceberg.control.commit.interval-ms=300000
iceberg.control.topic=meltsan.iceberg-control

# Kafka metadata as flat columns: cdc_materialize orders the events of a key by
# _kafka_metadata_partition / _kafka_metadata_offset.
transforms=kafkameta
transforms.kafkameta.type=org.apache.iceberg.connect.transforms.KafkaMetadataTransform
transforms.kafkameta.field_name=_kafka_metadata
transforms.kafkameta.nested=false

consumer.override.auto.offset.reset=earliest
errors.tolerance=none
errors.log.include.messages=false
"""


def main():
    out = ROOT / "connectors"
    out.mkdir(exist_ok=True)
    common = ("# Plugin: Debezium PostgreSQL 3.x (Kafka Connect 3.7.x, Java 17) + MSK config providers; "
              "fallback Debezium 2.7.x.\n# Capacity: provisioned, 1 worker, 1 MCU. A Debezium connector "
              "always runs a single task.\n# Placeholders in <angle brackets> are filled in IaC; secrets "
              "resolve at runtime (worker-config.properties).")
    (out / "dbz-spei-meltsan.properties").write_text(debezium(
        "spei",
        "# MSK Connect connector: stp-datalake-mskc-dbz-spei-meltsan (docs/03), Enlace Financiero (spei)\n" + common,
        "database.hostname=<PROD_SPEI_HOST>\ndatabase.dbname=spei\n"
        "database.user=${secretsmanager:stp-datalake-sm-dbz-spei-meltsan:username}\n"
        "database.password=${secretsmanager:stp-datalake-sm-dbz-spei-meltsan:password}"))
    (out / "iceberg-sink-meltsan.properties").write_text(iceberg_sink())
    # SICLI connector retired 2026-11-09 (idCliente = o.empresa).
    stale = out / "dbz-sicli-meltsan.properties"
    if stale.exists():
        stale.unlink()
        print("removed", stale.relative_to(ROOT))
    for f in sorted(out.glob("*.properties")):
        print("wrote", f.relative_to(ROOT))


if __name__ == "__main__":
    main()
