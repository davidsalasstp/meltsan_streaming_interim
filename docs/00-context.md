# 00. Context: where ETL 1.2 sits

ETL 1.2 is the "in the middle" proposal between the batch ETL in production (v1) and the CDC streaming proposal (v2):

- **From v2** it takes the capture: Debezium on MSK Connect, reading Enlace Financiero by CDC directly into DataLake (SPEI only for 1.2; SICLI dropped 2026-11-09).
- **From v1** it keeps the delivery: hourly Glue jobs, Iceberg tracking, and the same CSV on the same infrastructure Meltsan consumes.
- **In between**, PySpark replaces the on-prem trigger that fills `pld_ordenes_dia`, and the file gains the fields of `Información Layout Meltsan.xlsx` that v1 doesn't send.

## The three versions

| | v1 (production) | **ETL 1.2 (this folder)** | v2 (proposal) |
|---|---|---|---|
| Folder | `~/Proyectos/meltsan` | `~/Proyectos/meltsan_etl_1.2` | `~/Proyectos/meltsan-streaming` |
| Source | `pld_ordenes_dia` on the Aurora router (`mx-central-1`), filled by an on-prem trigger and copied by DMS, read over JDBC | Enlace Financiero (`spei`) by **Debezium CDC into DataLake**; 14 tables, captured columns only; `idCliente` = `o.empresa` | The same capture style, more tables (F2, F3; includes SICLI) |
| Transport | Glue JDBC, hourly | MSK → Iceberg sink → Glue, hourly file | MSK → Databricks |
| Processing | Glue (31 columns) | Glue: `cdc_materialize` + `pld_ordenes_hourly_etl` (65 columns) | Databricks medallion |
| Delivery to Meltsan | CSV in S3 | **The same CSV, the same bucket** | Kafka topics with a contract |
| Business rules | Whatever the trigger did | RN R1 to R4, explicit and tested | RN R1 to R4 in Databricks gold |
| Status | Deployed (DataLake `886623862477`) | Proposal and code, not deployed | Proposal, not deployed. **Not modified by this work.** |

## How the proposal got here

### 2026-11-03: the first version, kept on JDBC

The user asked for a middle option that modifies v1 to send the whole layout. The first decision was to read only through v1's JDBC connection, because the Talend copies in DataLake can't be trusted. That version found that the router replica lacks the operations tables, and proposed adding them through the production DMS task. That finding is kept in [01](01-tables-to-replicate.md).

### 2026-11-04: the email and the decisions

The user's email ([06](06-correo-cdc.md)) set the direction: CDC into DataLake, PySpark replacing the trigger, the same CSV on the same infrastructure. The reasons it gives for leaving the router:

- extraction latency on the router JDBC path, cause not yet found, which could get worse with the new sources;
- about one hour for infrastructure to restore DMS after it stops;
- changing the trigger on Enlace Financiero is not acceptable: it runs before every insert and would add load;
- the Talend copies in DataLake (`spei2-dwh`, `odp`, `sicli` on `dev-sis-tra-pag-op`) have a low degree of confidence in their integrity.

Decisions recorded with the user:

| Topic | Decision |
|---|---|
| CDC tool | **Debezium on Amazon MSK Connect**, inside DataLake |
| History | **All of `sp_ord_pago_hist`** is replicated |
| Logic to replicate | **Procedures `02_p_pld_ordenes_dia_er.sql` and `03_p_pld_ordenes_dia_er_upd.sql`** in `~/Proyectos/meltsan`. v1's Glue job already does what they do; the code that fills `pld_ordenes_dia` itself is in no repository, so its decisions come from the RN rules |
| `idCliente` | From the operation `empresa` (decision 2026-11-09; SICLI not used) |
| Code location | Copies in `meltsan_etl_1.2/glue/`; `~/Proyectos/meltsan` and `stp-infra-live` untouched |

### 2026-11-11 / 2026-11-22: interim mx-prod path

While Debezium in DataLake remains the longer-term design, an **interim** path processes next to existing DMS in production account `992886031090` / `mx-central-1`. On 2026-11-22 Hist option A (Iceberg + S3 staging, ~3 months bulk) was locked; **superseded on 2026-11-26**.

### 2026-11-26: interim Hist option B

Day tables stay on the Aurora router. Hist is a DE-owned **provisioned** Aurora (same shape as the router, not Serverless) holding **full-column** `sp_ord_pago_hist` only: DMS **CDC-only** from Enlace production primary, then **full** manual bulk while CDC runs. Meltsan CSV stays in mx-prod; other teams may read the DE Aurora. Details: [10](10-interim-mx-prod-dms.md), deploy checklist [11](11-mx-prod-deploy-checklist.md).

### 2026-11-27: start Debezium / Iceberg in DataLake `mx-central-1`

DataLake account `886623862477` is available in **`mx-central-1`**. Next deploy is the long-term capture path there: Debezium on MSK Connect → MSK → Iceberg, **phase 1 = `sp_ord_pago_hist` only**, CDC first then full hist (~216 GB). Interim Option B is **deferred** for Meltsan. Owner asks: [12](12-datalake-mx-debezium-asks.md).

### 2026-12-01: hist dual landing (Iceberg + DE Aurora via Kafka)

Capture stays in DataLake. Hist lands on **Iceberg** (Meltsan columns) and on **DE Aurora in mx-prod** (full columns) via a Postgres/JDBC sink — not DMS. Day/refs remain on DMS → Aurora router; day-on-Debezium is phase 2 (dashed on the diagram). Goals and necessities: [14](14-prod-architecture-necessities.md). Diagram: [diagrams/prod-mx-debezium-dual-landing.drawio](diagrams/prod-mx-debezium-dual-landing.drawio).

## v1, as deployed (read-only check, 2026-11-03)

| Job | Schedule | Reads | Writes |
|---|---|---|---|
| `stp-datalake-glue-meltsan-pld-ordenes-raw-ingest` | hourly | `pld_ordenes_dia` (1-day window), `sp_instituciones`, `sp_config_empresas`, `sp_datos_grales_empresa`, `pld_cuentas`, through `stp-datalake-glue-conn-aurora-router-prod` | Parquet, `s3://stp-datalake-us-east-1-s3-meltsan/raw/pld-ordenes/` |
| `stp-datalake-glue-meltsan-pld-ordenes-etl` | hourly (conditional) | the raw Parquet; Meltsan's response files | 31-column CSVs; Iceberg `spei_pld_db.pld_ordenes_tracking` |
| `stp-datalake-glue-meltsan-traspasos-prod-etl` | daily 03:00 UTC | `sp_traspasos_cuentas_spei_hist` and references, through the router | tipo 666 CSV (Q13) |
| `stp-datalake-glue-pld-cuentas-prod-etl` | trigger never activated | `pld_cuentas` | `spei_pld_db.pld_cuentas` (last written 2026-09-18) |

Observations:

- v1 **does** track Meltsan's responses (`estatus_respuesta`, up to 7 retries). It has no daily reconciliation.
- The deployed S3 script lacks the 2026-10-29 `tipo_pago != 0` filter that `~/Proyectos/meltsan/glue/` and `stp-infra-live` have. 1.2 started from the newer version.
- With `REENVIO_ENABLED=false`, v1 writes no `ordenes_enviadas` file at all. Fixed in 1.2.
- v1's raw folder `pld_cuentas/` held no objects on 2026-11-03, although the ETL joins it for the R `idPersona`. Worth checking in the current CSVs.

## The workbook

`Información Layout Meltsan.xlsx` has **63 rows: 31 "Existente" and 32 "Nuevo"**. The field-by-field mapping is in [02](02-layout-mapping.md).

- v1 sends 29 of the existing rows as 31 columns. `rfcCurpBeneficiario` and `rfcCurpOrdenante` are folded into `idPersona`.
- 31 of the 32 new fields are columns of `sp_ord_pago`, `sp_ord_pago_rec` and `sp_ord_pago_hist`. None is in `pld_ordenes_dia`.
- `idCliente` is `o.empresa` (decision 2026-11-09).

## Out of scope

The datalake gap check also found that the account lacks `cd_codi`, `fc_configuracion_pi`, the day table `sp_traspasos`, and most of the SICLI tables the v2 design needs for F2 and F3. ETL 1.2 is about the F1 operations file. Those belong to v2.
