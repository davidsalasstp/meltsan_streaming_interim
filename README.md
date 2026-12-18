# meltsan_etl_1.2

The "in the middle" proposal for the Meltsan PLD operations feed:

- **CDC.** Debezium on Amazon MSK Connect replicates 14 tables of Enlace Financiero (`spei`) into DataLake.
- **PySpark replaces the trigger.** It rebuilds the "ordenes enviadas" file (tipos E and R) from those tables, instead of from the trigger-filled `pld_ordenes_dia`.
- **The whole layout.** The file carries all of [`Información Layout Meltsan.xlsx`](Información%20Layout%20Meltsan.xlsx): 65 columns instead of 31. `idCliente` is `o.empresa`.
- **Same delivery.** The CSV is the same file on the same bucket Meltsan consumes today.

It sits between v1 (`../meltsan/`, deployed) and the streaming proposal (`../meltsan-streaming/`, which is not modified here).

| | |
|---|---|
| **Status** | Proposal plus code, not deployed. **Next:** Debezium hist dual landing — Iceberg (Meltsan cols) + DE Aurora full-column via Kafka sink ([14](docs/14-prod-architecture-necessities.md), [diagram](docs/diagrams/prod-mx-debezium-dual-landing.drawio)). |
| **Source (phase 1)** | Debezium CDC of `sp_ord_pago_hist` in DataLake → Iceberg + cross-account JDBC sink → DE Aurora; day/refs via DMS → Aurora router. Not Talend / SICLI. |
| **Hist apply** | DMS Option B superseded; DE Aurora fed by Postgres/JDBC sink from MSK ([10](docs/10-interim-mx-prod-dms.md) for historical Option B). |
| **Accounts** | DataLake `886623862477` / **`mx-central-1`** (capture). mx-prod `992886031090` / `mx-central-1` (router, DE Aurora, Meltsan CSV). Profile `886623862477_sysAdmins`. |
| **Blocked on** | Q11 host/`wal_level`; Q15 / Q15b; Q16; MSK Connect + Iceberg + JDBC sinks; DBA hist-only publication/slot |
| **Email** | [docs/06-correo-cdc.md](docs/06-correo-cdc.md) (Spanish; refresh CIDRs for `mx-central-1` when Q15b lands) |
| **IaC proposal** | Debezium: [docs/infra/](docs/infra/) adapted to `stp-datalake-mx-central-1-*`. Owner asks: [12](docs/12-datalake-mx-debezium-asks.md). Necessities: [14](docs/14-prod-architecture-necessities.md). |

## Answers in one place

| Question | Short answer | Detail |
|---|---|---|
| Which tables are replicated? | Enlace Financiero: `sp_ord_pago`, `sp_ord_pago_rec`, `sp_ord_pago_hist` (full history), `sp_instituciones`, `sp_config_empresas`, `sp_datos_grales_empresa`, `pld_cuentas` and 7 code catalogs. Captured columns only. | [01](docs/01-tables-to-replicate.md) |
| What replaces the trigger? | Procedures 02/03 of `../meltsan` are the logic to replicate, and v1's Glue job already carries them. `build_ordenes_base()` rebuilds the `pld_ordenes_dia` rows with RN rules R1 to R4. | [01](docs/01-tables-to-replicate.md), [04](docs/04-etl-design.md) |
| Which fields are added? | The workbook has 63 rows, 31 existing and 32 new. All 32 new fields come from the operations tables; `idCliente` is `o.empresa`. `rfcCurpBeneficiario` and `rfcCurpOrdenante` are added too. | [02](docs/02-layout-mapping.md) |
| How does CDC work here? | Debezium (`snapshot.mode=no_data`, then incremental snapshots for the initial load) → MSK → Iceberg sink appends every change → Glue `cdc_materialize` folds the changes into current-state tables → Glue `pld_ordenes_hourly_etl` writes the CSV | [03](docs/03-cdc-design.md) |
| What changes in the jobs? | Job 1 is new (`cdc_materialize`). Job 2 reads the current-state tables, applies R1 to R4, re-sends estado changes, and writes layout `1.1` (31 columns, for parity) or `1.2` (65). | [04](docs/04-etl-design.md) |
| What does it cost? | About 740 USD a month before storage: MSK, two MSK Connect connectors, one more Glue job | [03](docs/03-cdc-design.md) |
| What is open? | Production SPEI host, network, history size, the session-close mechanics, Meltsan readiness, layout details | [05](docs/05-open-questions.md) |
| What do we ask DBA/Infra next? | Debezium hist dual landing in DataLake `mx-central-1`; CDC first + ~216 GB bulk; JDBC sink → DE Aurora | [12](docs/12-datalake-mx-debezium-asks.md), [14](docs/14-prod-architecture-necessities.md) |
| Prod architecture / reuse? | Goals, necessities checklist, SFTP mapping, draw.io | [14](docs/14-prod-architecture-necessities.md), [diagram](docs/diagrams/prod-mx-debezium-dual-landing.drawio) |
| DMS hist Option B? | Superseded for Meltsan apply; DE Aurora remains as Kafka sink target | [10](docs/10-interim-mx-prod-dms.md), [14](docs/14-prod-architecture-necessities.md) |
| Staging account for isolated PoC? | Request sibling DataLake staging (synthetic data; no Enlace/prod) | [15](docs/15-datalake-staging-account-request.md) |

## Layout

```
CLAUDE.md                          guidance for Claude Code in this folder
README.md                          this page
Información Layout Meltsan.xlsx    the layout (input)
Diccionario_SPEI_2026.pdf          Enlace Financiero / SPEI dictionary (input)
Diccionario_SICLI_2026.pdf         SICLI dictionary (input; not used for CDC)
reference/                         RN rules workbook, estatus catalog, Envío doc (copies, input)
docs/
  00-context.md                    v1 / 1.2 / v2, how the proposal got here, decisions
  01-tables-to-replicate.md        the 14 SPEI tables, keys and columns; why not the router
  02-layout-mapping.md             63 workbook rows → table.column, format, CSV column
  03-cdc-design.md                 Debezium, MSK, Iceberg sink, folding, initial load, network, cost
  04-etl-design.md                 the two Glue jobs, procedures 02/03 mapping, arguments, rollout, tests
  05-open-questions.md             open and closed questions
  06-correo-cdc.md                 the email to DBA / Infra (Spanish)
  07-aws-inventory.md              read-only DataLake inventory (gaps)
  08-handoff-capture.md            owner handoff: apply order, secrets, snapshots, alarms
  09-aurora-router-probe.md        router probe (day tables present; hist missing)
  10-interim-mx-prod-dms.md        interim: process in mx-prod on DMS + Iceberg hist
  11-mx-prod-deploy-checklist.md   deploy: CDC-first, IAM, DBA/Infra asks, runbook (Option B; deferred)
  12-datalake-mx-debezium-asks.md  DBA/Infra asks for Debezium hist → Iceberg in DataLake mx-central-1
  13-justificacion-debezium-msk.md justificación (ES): Debezium+MSK vs solo AWS / vendor lock
  13-justificacion-debezium-msk.docx misma justificación en Template_2026 (STP)
  14-prod-architecture-necessities.md  prod goals, dual landing, necessities, SFTP reuse
  15-datalake-staging-account-request.md  request: isolated DataLake staging account for CDC PoC
  16-staging-mx-poc-inventory.md  staging 599790101024 mx-central-1 inventory + IAM gaps for CDC PoC
  17-staging-meltsan-developer-iam-ask.md  Identity: MeltsanDeveloper day-2 verify + Glue UDF P2
  18-staging-poc-config-lock.md  Infra: lock proven Debezium/JDBC/Iceberg settings into TG
  19-staging-dba-checklist.md  DBA: dress-rehearse Enlace hist asks on spei_poc (mx)
  diagrams/prod-mx-debezium-dual-landing.drawio  AWS architecture (hist dual landing)
  diagrams/sftp-meltsan-cdc-shared.drawio        SFTP Lucidchart + Meltsan CDC combined
  diagrams/interim-mx-prod-dms.drawio  historical interim DMS Option A/B
  other/Copy of SFTP _ Propuesta de Arquitectura.json  Lucidchart export (+ Meltsan CDC page)
  infra/                           Terragrunt + msk-connect module proposals for owners
connectors/                        MSK Connect configs (Debezium SPEI generated, Iceberg sink, worker)
connectors/staging-poc/            Proven staging PoC connector props (see doc 18)
db/01_spei_prereqs.sql             DBA: discovery, publication, slot, initial-load signals
glue/cdc_materialize.py            Job 1: change events → current-state tables (TABLES is the source of truth)
glue/pld_ordenes_hourly_etl.py     Job 2: v1's job, rebuilt on the CDC tables
scripts/build_connectors.py        regenerates connectors/*.properties from TABLES
tests/                             local PySpark tests, synthetic data
```

## Commands

```bash
python3 -m py_compile glue/*.py scripts/*.py
python3 scripts/build_connectors.py                 # after any change to TABLES
python -m pytest -q -p no:cacheprovider tests       # venv with pyspark 3.5.x, pytest, openpyxl; Java 17
diff -u ../meltsan/glue/pld_ordenes_hourly_etl.py glue/pld_ordenes_hourly_etl.py
```
