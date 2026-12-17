# 05. Open questions

**Blocking** means ETL 1.2 can't produce a correct file, or can't run, until it is answered. Closed questions are listed at the end.

| # | Question | Why it matters | Owner | Blocking |
|---|---|---|---|---|
| Q11 | Which host is the **production** Enlace Financiero (`spei`)? Is `wal_level = logical` on it, and is there headroom for one more slot? `10.5.100.4` is pre-prod (PoC only). | The Debezium source, network routes, firewall. | DBA / Infra | **Yes** |
| Q15 | Network: routes from the DataLake **`mx-central-1`** private subnets to the SPEI host, through the hub-dc TGW (networking account `102504185242`) and the VPN, plus on-prem firewall rules and `pg_hba`. (us-east-1 CIDRs in older docs are not the default for this stack.) | Nothing connects without it. | Infra / Networking | **Yes** |
| Q15b | Exact DataLake `mx-central-1` VPC CIDR and private subnet ranges for MSK Connect ENIs (for routes + `pg_hba`). | Phase 1 Debezium in-region ([12](12-datalake-mx-debezium-asks.md)). | Infra | **Yes** |
| Q16 | Size of `sp_ord_pago_hist` (`db/01` Part A): rows and bytes per partition. When can its initial load run? | The full-history decision: MSK storage during the load, the duration, S3 storage. | DBA / Data engineering | For the plan |
| Q17 | Is the day-table cleanup at session close a DELETE or a TRUNCATE? | How the current-state tables follow it (doc 03). | DBA | For the PoC |
| Q1 | The code that inserts into `pld_ordenes_dia` is not in any repository. Procedures 02/03 are the logic to replicate (decided), so its estado filter, `estudiar_operacion` and CEP source are derived from the RN rules. | The parity run measures any difference; PLD signs it off. | PLD / DBA | For parity sign-off |
| Q5 | Is `tsCaptura` one column (`DD/MM/YYYY HH:mm:ss`) or two (`fechaCaptura`, `horaCaptura`)? The same for `ts_devolucion`, `ts_entrega`, `ts_confirmacion`. And which time zone: `from_unixtime` uses the Spark session zone, UTC on Glue by default, and v1's `horaOperacion` makes the same call. | Meltsan's parser; possibly an offset in v1's file today. | Meltsan / PLD | For layout 1.2 |
| Q6 | For the six "Solicitar definición" fields: codes (sent today) or catalog descriptions? | A join against the replicated catalogs. | Meltsan / PLD | No |
| Q7 | Is Meltsan's consumer ready for 65 columns? Their table copy `mts_hoperacionescntr` (May 2026) lacks at least 14 new columns, and the last 9 workbook names are snake_case. Also: `idCliente` is now the string `empresa` (was an int from SICLI). | The switch to 1.2. | Meltsan | For the switch |
| Q8 | `considerada`: v1 sends `1` / `2`; the definition sheet says `1` / `0`. | Kept as v1. | Meltsan / PLD | No |
| Q9 | Tipo 0: the RN sheet matches the original by `clave_rastreo = clave_rastreo`, the other devoluciones by `clave_rastreo_dev`. Is that intended? | The code falls back to `clave_rastreo` for tipo 0. | PLD | No |
| Q10 | F1 asks for all states; the RN sheet lists estados per table. Which wins? | `--ESTADO_FILTER rn` or `none`. | PLD / Compliance | For go-live |
| Q12 | Who owns the deployment (MSK, MSK Connect, Glue units in `stp-infra-live`), and who is on call for the connectors? | Recovery time is the email's concern; the runbook needs an owner. | Data engineering / Infra | For the PoC |
| Q13 | Tipo 666 (`sp_traspasos_cuentas_spei_hist`) stays in the separate traspasos job, which still reads the router. Should it move into CDC and into this file? | One source and one file for Meltsan. | PLD / Meltsan | No |
| Q14 | How long are the raw change events (`meltsan_cdc_raw`, the audit trail) kept? | S3 storage and evidence for CNBV. | Compliance | No |

## Closed on 2026-11-04

| Question | Answer |
|---|---|
| Where is the trigger? Was it `query_pld_ord_dia.sql`? | Procedures 02/03 in `~/Proyectos/meltsan` are the logic to replicate. `query_pld_ord_dia.sql`, listed in v1's CLAUDE.md, is not in the folder. |
| Which CDC tool? | Debezium on Amazon MSK Connect, inside DataLake. |
| How much history? | All of `sp_ord_pago_hist`. |
| Who writes `dev-sis-tra-pag-op` (`spei2-dwh`, `odp`, `sicli`)? | Talend. Low confidence in integrity; not used. |
| Q2 / Q3 (live DMS tasks, DMS on the partitioned history) | No longer relevant: the router and DMS are out of the path. |

## Closed on 2026-11-09

| Question | Answer |
|---|---|
| Q4 (SICLI host / `solicitud_moral` for `idCliente`) | N/A. `idCliente` is `o.empresa`. SICLI is not replicated for this feed. |

## Closed on 2026-11-22 (interim mx-prod path)

These closed open items from [10](10-interim-mx-prod-dms.md) for the interim deploy. Hist path A answers below were **superseded on 2026-11-26**. They do **not** replace Debezium decisions above for the longer-term DataLake path.

| Question | Answer (2026-11-22) |
|---|---|
| Hist option A vs B | **A** (Iceberg). B deferred. → superseded 2026-11-26 |
| Staging form | **S3 raw CDC** only (`Op`, `AR_H_CHANGE_SEQ`). → N/A under B |
| How much hist for interim bulk | **~3 months** by `fecha_operacion`. → superseded |
| Load order | **CDC first**, then bulk while CDC runs (no-gap). → kept |
| Catalogs on router | **Codes-only** until DMS fills empty shells. → kept |
| Which account | Production `992886031090` / `mx-central-1`. → kept |

## Closed on 2026-11-26 (interim Hist option B)

| Question | Answer |
|---|---|
| Hist option A vs B | **B** (DE-owned Aurora). A deferred. |
| DE Aurora shape | **Provisioned** like router (`aurora-postgresql` 17.x); not Serverless v2. |
| Hist columns | **All columns** of `sp_ord_pago_hist` (multi-team). |
| DMS hist | **CDC-only** from Enlace **production primary**; no DMS full load. |
| How much hist for bulk | **Full** hist (~216 GB), manual, while CDC runs. |
| Day + refs | Stay on Aurora router. |
| Deploy checklist | [11](11-mx-prod-deploy-checklist.md). |

## Closed on 2026-11-27 (DataLake `mx-central-1` Debezium first)

| Question | Answer |
|---|---|
| Next deploy path | Long-term **Debezium → MSK → Iceberg** in DataLake `886623862477` / **`mx-central-1`**, not interim Option B first. |
| Phase 1 tables | **`sp_ord_pago_hist` only**; day/refs stay on router until later. |
| Bulk ~216 GB | Compatible: CDC first, then incremental snapshots **or** manual S3/Iceberg bulk while CDC runs ([12](12-datalake-mx-debezium-asks.md)). |
| Interim Option B | **Deferred** for Meltsan hist (docs 10/11 kept as reference). |
