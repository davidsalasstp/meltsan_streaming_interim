# 09. Aurora router probe (2026-11-11)

Metadata-only Glue Python Shell job against `stp-datalake-glue-conn-aurora-router-prod` (secret resolved in-job; no credentials in this doc).

| | |
|---|---|
| Job | `stp-datalake-glue-meltsan-aurora-router-probe` |
| Script | `scripts/aurora_router_probe.py` → `s3://stp-datalake-us-east-1-s3-datos/script/meltsan/pld-ordenes/aurora_router_probe.py` |
| Report | `s3://stp-datalake-us-east-1-s3-meltsan/probe/aurora-router/aurora_router_probe.json` |
| Host | Aurora router RO `…rds-router…mx-central-1`, DB `spei` |

## Result

**Day tables are on the router now.** The old “`sp_ord_pago` only on MSK / not on Aurora” limitation no longer holds for Meltsan’s JDBC path.

| Table | On router? | Notes |
|---|---|---|
| `sp_ord_pago` | Yes | ~110 cols, ~427k est rows, ~3.2 GB; **all** `ORDENES_COLS` present |
| `sp_ord_pago_rec` | Yes | ~114 cols, ~972k est rows, ~2.2 GB; **all** `ORDENES_COLS` present |
| `sp_ord_pago_hist` | **No** | Still the main gap for R4 / post-close |
| `sp_instituciones`, `sp_config_empresas`, `sp_datos_grales_empresa`, `pld_cuentas` | Yes | Usable |
| `sp_tipo_pago`, `sp_tipo_cuenta`, `sp_causas_devolucion`, `sp_estado` | Relation exists | Empty shells (~24 KB, **0 columns** visible) — treat as unusable until DMS fills them |
| `sp_medio_entrega`, `sp_tipo_operacion`, `sp_errores` | **No** | Still missing |
| `pld_ordenes_dia` | Yes | v1 path still works (~1.8 GB, ~1.4M est rows) |

`summary.limitation_still_present = true` because of hist + catalog gaps, not because of day-table absence.

## Interim implication

Glue can read **full-column** `sp_ord_pago` / `sp_ord_pago_rec` from the same connection Meltsan uses today. Blocking items for a DMS/JDBC interim 1.2 remain: land **`sp_ord_pago_hist`** (offline bulk + incremental), and fix/add the catalog tables (or skip catalogs if Meltsan accepts codes only).
