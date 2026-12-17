# CLAUDE.md

Guidance for Claude Code when working in `meltsan_etl_1.2/`.
The workspace-level `/home/davidsalas/Proyectos/CLAUDE.md` (AWS guidance and secret safety) also applies and takes precedence.

## What this project is

**ETL 1.2**, the "in the middle" version of the Meltsan PLD operations feed:

- **v1** (`../meltsan/`, deployed): hourly Glue jobs read the trigger-filled `pld_ordenes_dia` from the production Aurora router over JDBC and send 31 columns.
- **ETL 1.2** (here):
  - Debezium on MSK Connect replicates 14 tables of Enlace Financiero (`spei`) into DataLake by CDC (`idCliente` = `o.empresa`);
  - Glue folds the changes into current-state tables;
  - PySpark replaces the trigger and writes the same CSV, on the same bucket Meltsan reads, with all 65 columns of `Información Layout Meltsan.xlsx`.
- **v2** (`../meltsan-streaming/`): the CDC streaming proposal (Databricks, Kafka delivery). **Do not modify it from this work.** The user considers it final as defined. 1.2 reuses its capture designs as adapted copies.

Start with [README.md](README.md). How the proposal got here: [docs/00-context.md](docs/00-context.md). The email that frames it: [docs/06-correo-cdc.md](docs/06-correo-cdc.md).

**Accounts**: DataLake `886623862477` / **`mx-central-1`** for the Debezium + MSK capture bus and Iceberg (decision 2026-11-27; dual landing 2026-12-01; profile `886623862477_sysAdmins`). mx-prod `992886031090` / `mx-central-1` for DMS day → Aurora router, DE Aurora full-column hist (Kafka JDBC sink), Meltsan CSV (profile `prod-MeltsanDeveloper-992886031090`). us-east-1 Meltsan jobs may still exist until cutover.

## Status and decisions

- **2026-11-03.** Folder created as a separate proposal. The v1 scripts were copied into `glue/` and changed there. The first version read the Aurora router over JDBC and proposed a DMS change. **Superseded on 2026-11-04.**
- **2026-11-04.** The user's email sets the direction; decisions:
  - **CDC with Debezium on Amazon MSK Connect**, inside DataLake. The router, its DMS tasks and its JDBC connection leave the path: extraction latency, about one hour to restore DMS.
  - **Full history** of `sp_ord_pago_hist`, loaded by incremental snapshots.
  - **Procedures `02_p_pld_ordenes_dia_er.sql` / `03_p_pld_ordenes_dia_er_upd.sql`** in `../meltsan` are the logic to replicate. The code that fills `pld_ordenes_dia` is in no repository; its decisions come from the RN rules.
  - The DataLake copies `spei2-dwh`, `odp`, `sicli` (`dev-sis-tra-pag-op`) are written by **Talend** and are not trusted.
  - `idCliente` from SICLI `solicitud_moral`, captured by CDC (4 columns).
- **2026-11-09.** Capture scope for the first phase: **SPEI only**. `idCliente` is `o.empresa` (not SICLI). SICLI connector, `db/02`, and the SICLI network path are dropped.
- **2026-11-11.** Interim path (doc 10): process in mx-prod next to DMS; Meltsan CSV in mx-prod only; Hist option A includes S3 staging before Iceberg.
- **2026-11-22.** Interim deploy locked (docs 10 + [11](docs/11-mx-prod-deploy-checklist.md)): account `992886031090` / `mx-central-1`; Hist A only; S3 staging; **CDC first** then **~3 months** bulk while CDC runs; codes-only catalogs; Debezium DataLake remains longer-term. **Superseded on 2026-11-26 for hist path.**
- **2026-11-26.** Interim hist switches to **Option B**: DE-owned **provisioned** Aurora (same shape as router, not Serverless) in `992886031090` / `mx-central-1` holds **full-column** `sp_ord_pago_hist` only; day/refs stay on router; DMS **CDC-only** from Enlace **production primary**; **full** manual bulk while CDC runs (`ON CONFLICT DO NOTHING`); other teams may read DE Aurora. Checklist: [11](docs/11-mx-prod-deploy-checklist.md).
- **2026-11-27.** **Start the long-term DataLake / Iceberg path now** in DataLake `886623862477` / **`mx-central-1`** (regional DataLake footprint available). Phase 1: Debezium on MSK Connect for **`sp_ord_pago_hist` only** → MSK → Iceberg; CDC first, then full hist (~216 GB) via incremental snapshots or manual S3/Iceberg bulk while CDC runs. Interim Option B (DE Aurora + DMS hist) **deferred** for Meltsan. Owner asks: [12](docs/12-datalake-mx-debezium-asks.md).
- **2026-12-01.** **Hist dual landing:** Debezium + MSK stay in DataLake; Iceberg = Meltsan columns; **DE Aurora full-column hist in mx-prod via Postgres/JDBC sink** (not DMS). Day/refs stay on DMS → Aurora router; day-on-Debezium shown as phase 2. Diagram: [docs/diagrams/prod-mx-debezium-dual-landing.drawio](docs/diagrams/prod-mx-debezium-dual-landing.drawio). Necessities: [14](docs/14-prod-architecture-necessities.md).
- **Blocking** (docs/05 + [12](docs/12-datalake-mx-debezium-asks.md) + [14](docs/14-prod-architecture-necessities.md)):
  - Debezium: Q11 host/`wal_level`, Q15 network, **Q15b** DataLake `mx-central-1` CIDRs, Q16 hist size, hist-only publication/slot.
  - Dual landing: Iceberg sink + cross-account Postgres/JDBC sink → DE Aurora; bulk contracts for both landings.
  - DMS hist Option B apply path superseded; DE Aurora target reopened as Kafka sink consumer.

When the user records a decision, add it here with the date and update the docs that depend on it.

## Rules

- **Read-only by default** against AWS and the databases. Creating or changing anything needs explicit user approval.
- **Never query production databases from this workstation.** `db/` SQL is for the DBA, through their change process.
- **Never write** into `../meltsan/`, `../meltsan-streaming/`, `../stp-infra-live/`, `../stp-infra-modules/` or `stp-infra-live-aml`. Infra changes are proposals in `docs/` for their owners.
- **Secrets.** Never read secret values. Connector configs use `${secretsmanager:<secret>:<key>}`; the jobs read nothing from databases.
- **PII.** The operations hold names, RFC/CURP and accounts.
  - Debezium DataLake path: only the captured columns leave the source (`column.include.list`).
  - DE Aurora hist (dual landing): **all columns** of `sp_ord_pago_hist` via Kafka JDBC sink for multi-team JDBC; access via grants and Secrets Manager only — never read secret values from the workstation.
  - Tests and examples use synthetic data only.
  - The parity comparison is counts per column, and no row-level output leaves S3.
  - `reference/Operaciones Meltsan (1).xlsx` has example values that look real: never copy them. Its sheet "Ejemplo STp a STP" was not opened.
  - `../meltsan/indaa-13.json` holds account balances: unrelated, don't use.
- **Names.** No em dashes in AWS resource names or descriptions. Follow `stp-datalake-us-east-1-<svc>-<name>`, roles `stp-datalake-role-<name>`, secrets `stp-datalake-sm-<name>`. Glue and Iceberg names use underscores.
- **Single source of truth: `TABLES` in `glue/cdc_materialize.py`** (tables, keys, captured columns).
  - After changing it, run `python3 scripts/build_connectors.py` and update the publications in `db/` and doc 01. The tests fail until all of them agree.
  - `LAYOUT_V12_EXTRA` in Job 2 = workbook order (a test checks it) = doc 02.
- **Verify, don't guess.** Open PoC items are listed at the end of doc 03: Debezium on MSK Connect versions, sink property names, truncate handling, connector restart.

## Domain notes

- **Day tables.** `sp_ord_pago` (E) and `sp_ord_pago_rec` (R) have PK `id` and no tipo column. At session close their rows move to `sp_ord_pago_hist`, PK (`fecha_operacion`, `id`, `tipo_orden`), as DELETE plus INSERT (or TRUNCATE: Q17).
- **Keys.** `sp_config_empresas` and `sp_datos_grales_empresa` have PK `id`, not `empresa`. `pld_cuentas`: `num_cuenta`; catalogs: `clave`.
- **CEP.** `rfc_cep` and `nombre_cliente_cep` in the base tables; `rfc_curp_cep` and `nombre_cep` in `pld_ordenes_dia`. Job 2 renames them.
- **RN rules** (sheet "RN - Operaciones Meltsan", 31/01/2025):
  - R1, `considerar_estudio`: tipos 1 to 12, 15, 19 to 22, 25 to 36, 666.
  - R2, R3: estados per table.
  - R4: devoluciones (0, 16, 17, 18, 23, 24 in LQ / TLQ) are not sent and set the original (other tipo, `clave_rastreo_dev` + `fecha_op_original`, searched in the full history) to D (tipo 0) or RE.
- **`idCliente`.** Operation `empresa` (`o.empresa`). Decision 2026-11-09; SICLI is not replicated for this feed.
- **Procedures 02 vs v1.** 02 classifies a row as `incompleta` only when both CEP fields are null. v1 treats any row without both as `incompleta`. 1.2 keeps v1's rule (parity target).
- **v1 quirks found:**
  - with `REENVIO_ENABLED=false` v1 writes no `ordenes_enviadas` file (fixed in 1.2);
  - v1 re-sends only `incompleta` records (1.2 adds estado changes);
  - the deployed S3 script lacks the `tipo_pago != 0` filter that the repositories have.

## Commands

```bash
python3 -m py_compile glue/*.py scripts/*.py
python3 scripts/build_connectors.py                 # regenerate connectors/ from TABLES

# tests: a venv with pyspark 3.5.x, pytest, openpyxl; Java 17
python -m pytest -q -p no:cacheprovider tests

# dictionaries
pdftotext -layout Diccionario_SPEI_2026.pdf - | less
pdftotext -layout Diccionario_SICLI_2026.pdf - | less

# read-only AWS (DataLake)
export AWS_PROFILE=886623862477_sysAdmins AWS_DEFAULT_REGION=us-east-1
aws glue get-job --job-name stp-datalake-glue-meltsan-pld-ordenes-etl --query 'Job.DefaultArguments'
aws kafka list-clusters-v2 --query 'ClusterInfoList[].ClusterName'
```
