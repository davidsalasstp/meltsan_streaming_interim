"""
Aurora router probe (metadata only) — Meltsan ETL 1.2 interim DMS path.

Runs in Glue (DataLake) over stp-datalake-glue-conn-aurora-router-prod.
Checks whether the 14 SPEI tables needed for layout 1.2 exist on the Aurora
router, which columns are present vs ORDENES_COLS / catalogs, and size
estimates from pg_class (no SELECT of business rows, no PII in the report).

Outputs JSON to s3://<S3_BUCKET>/<REPORT_PREFIX>/aurora_router_probe.json
"""

import json
import logging
import sys
from datetime import datetime, timezone

import boto3
from awsglue.utils import getResolvedOptions

logger = logging.getLogger("aurora_router_probe")
logger.setLevel(logging.INFO)

# Same lists as glue/cdc_materialize.py (kept inline so this script is self-contained).
ORDENES_COLS = [
    "id", "fecha_operacion", "clave_rastreo", "empresa",
    "nombre_ordenante", "cuenta_ordenante", "rfc_curp_ordenante",
    "tipo_pago", "concepto_pago", "ts_liquidacion", "monto",
    "ins_operante", "ins_contraparte",
    "nombre_beneficiario", "cuenta_beneficiario", "rfc_curp_beneficiario",
    "estado", "latitud", "longitud", "rfc_cep", "nombre_cliente_cep",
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

NEEDED = {
    "sp_ord_pago": ORDENES_COLS,
    "sp_ord_pago_rec": ORDENES_COLS,
    "sp_ord_pago_hist": ORDENES_COLS + ["tipo_orden"],
    "sp_instituciones": ["clave", "nombre"],
    "sp_config_empresas": ["id", "empresa", "prefijo", "subprefijo", "participante_indirecto"],
    "sp_datos_grales_empresa": ["id", "empresa", "rfc_ord"],
    "pld_cuentas": ["num_cuenta", "rfc"],
    "sp_tipo_pago": ["clave", "descripcion"],
    "sp_tipo_cuenta": ["clave", "descripcion"],
    "sp_medio_entrega": ["clave", "descripcion"],
    "sp_tipo_operacion": ["clave", "descripcion"],
    "sp_causas_devolucion": ["clave", "descripcion"],
    "sp_estado": ["clave", "descripcion"],
    "sp_errores": ["clave", "descripcion"],
}

# Also report presence of the v1 trigger table (context only).
EXTRA = ("pld_ordenes_dia",)


def get_rds_credentials(secret_name: str) -> dict:
    client = boto3.client("secretsmanager")
    resp = client.get_secret_value(SecretId=secret_name)
    return json.loads(resp["SecretString"])


def main():
    args = getResolvedOptions(sys.argv, [
        "JOB_NAME",
        "SECRET_NAME",
        "S3_BUCKET",
        "REPORT_PREFIX",
    ])
    # psycopg2 is available when --additional-python-modules=psycopg2-binary
    import psycopg2
    from psycopg2.extras import RealDictCursor

    creds = get_rds_credentials(args["SECRET_NAME"])
    # Never log password / full DSN.
    logger.info(
        "Connecting host=%s port=%s dbname=%s user=%s",
        creds.get("host"), creds.get("port"), creds.get("dbname"), creds.get("username"),
    )

    conn = psycopg2.connect(
        host=creds["host"],
        port=int(creds.get("port", 5432)),
        dbname=creds["dbname"],
        user=creds["username"],
        password=creds["password"],
        connect_timeout=30,
        sslmode="require",
    )
    conn.set_session(readonly=True, autocommit=True)

    names = sorted(set(NEEDED) | set(EXTRA))
    report = {
        "probed_at_utc": datetime.now(timezone.utc).isoformat(),
        "purpose": "metadata-only presence/columns/size for Meltsan ETL 1.2 interim path",
        "database": creds.get("dbname"),
        "host": creds.get("host"),
        "tables": {},
        "summary": {},
    }

    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(
            """
            SELECT c.relname AS table_name,
                   n.nspname AS schema_name,
                   c.relkind,
                   c.reltuples::bigint AS est_rows,
                   pg_total_relation_size(c.oid) AS total_bytes,
                   pg_relation_size(c.oid) AS relation_bytes
            FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = 'public'
              AND c.relkind IN ('r', 'p')  -- ordinary + partitioned parent
              AND c.relname = ANY(%s)
            """,
            (names,),
        )
        by_name = {r["table_name"]: dict(r) for r in cur.fetchall()}

        cur.execute(
            """
            SELECT table_name, column_name, data_type, ordinal_position
            FROM information_schema.columns
            WHERE table_schema = 'public'
              AND table_name = ANY(%s)
            ORDER BY table_name, ordinal_position
            """,
            (names,),
        )
        cols_by_table = {}
        for r in cur.fetchall():
            cols_by_table.setdefault(r["table_name"], []).append(
                {"name": r["column_name"], "type": r["data_type"]}
            )

        # Partition count for hist if present
        hist_parts = None
        if "sp_ord_pago_hist" in by_name:
            cur.execute(
                """
                SELECT count(*)::bigint AS n_partitions
                FROM pg_inherits i
                JOIN pg_class child ON child.oid = i.inhrelid
                JOIN pg_class parent ON parent.oid = i.inhparent
                JOIN pg_namespace n ON n.oid = parent.relnamespace
                WHERE n.nspname = 'public' AND parent.relname = 'sp_ord_pago_hist'
                """
            )
            hist_parts = cur.fetchone()["n_partitions"]

    for name in names:
        meta = by_name.get(name)
        actual_cols = [c["name"] for c in cols_by_table.get(name, [])]
        needed_cols = NEEDED.get(name, [])
        entry = {
            "exists": meta is not None,
            "schema": (meta or {}).get("schema_name"),
            "relkind": (meta or {}).get("relkind"),
            "est_rows_pg_class": (meta or {}).get("est_rows"),
            "total_bytes": (meta or {}).get("total_bytes"),
            "relation_bytes": (meta or {}).get("relation_bytes"),
            "column_count": len(actual_cols),
            "columns": actual_cols,
        }
        if needed_cols:
            missing = [c for c in needed_cols if c not in actual_cols]
            entry["needed_column_count"] = len(needed_cols)
            entry["missing_needed_columns"] = missing
            entry["has_all_needed_columns"] = meta is not None and not missing
        if name == "sp_ord_pago_hist":
            entry["n_partitions"] = hist_parts
        report["tables"][name] = entry

    needed_present = [t for t in NEEDED if report["tables"][t]["exists"]]
    needed_missing = [t for t in NEEDED if not report["tables"][t]["exists"]]
    col_gaps = {
        t: report["tables"][t]["missing_needed_columns"]
        for t in needed_present
        if report["tables"][t].get("missing_needed_columns")
    }
    report["summary"] = {
        "needed_tables_present": needed_present,
        "needed_tables_missing": needed_missing,
        "needed_tables_with_column_gaps": col_gaps,
        "pld_ordenes_dia_exists": report["tables"].get("pld_ordenes_dia", {}).get("exists"),
        "limitation_still_present": bool(needed_missing) or bool(col_gaps),
    }

    conn.close()

    key = f"{args['REPORT_PREFIX'].strip('/')}/aurora_router_probe.json"
    body = json.dumps(report, indent=2, default=str)
    boto3.client("s3").put_object(
        Bucket=args["S3_BUCKET"],
        Key=key,
        Body=body.encode("utf-8"),
        ContentType="application/json",
    )
    logger.info("Wrote s3://%s/%s", args["S3_BUCKET"], key)
    logger.info("SUMMARY %s", json.dumps(report["summary"]))
    # Print summary only (no column dumps in CloudWatch if huge)
    print("PROBE_SUMMARY=" + json.dumps(report["summary"]))


if __name__ == "__main__":
    main()
