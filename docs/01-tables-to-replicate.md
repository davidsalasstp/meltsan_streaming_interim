# 01. Tables to replicate with CDC

**Question.** Which tables have to be replicated into DataLake to build the "ordenes enviadas" file (tipos E and R, all 65 columns) from the tables themselves, instead of from `pld_ordenes_dia`?

**Answer:** 14 tables, all from Enlace Financiero (database `spei`). Only the columns listed are captured. SICLI is not replicated (decision 2026-11-09: `idCliente` = `o.empresa`).

This is the list in the email ([06](06-correo-cdc.md)). The single source of truth in code is `TABLES` in [`glue/cdc_materialize.py`](../glue/cdc_materialize.py). The connectors, the DBA publications and the tests are kept in sync with it.

## Enlace Financiero (`spei`)

| Table | Primary key | Columns captured | Used for |
|---|---|---|---|
| `sp_ord_pago` | `id` | the 51 of `ORDENES_COLS` | Tipo E operations of the day |
| `sp_ord_pago_rec` | `id` | the same 51 | Tipo R operations of the day |
| `sp_ord_pago_hist` | (`fecha_operacion`, `id`, `tipo_orden`) | the same 51 + `tipo_orden` | **Full history** (decision 2026-11-04). Covers rows after session close, late estado and CEP changes, and the originals of devoluciones of any age (rule R4) |
| `sp_instituciones` | `clave` | `clave`, `nombre` | `dsBancoOrigen`, `dsBancoDestino` |
| `sp_config_empresas` | `id` | `id`, `empresa`, `prefijo`, `subprefijo`, `participante_indirecto` | `prefijo`, `subPrefijo`, the R `idPersona` rule |
| `sp_datos_grales_empresa` | `id` | `id`, `empresa`, `rfc_ord` | R `idPersona` when `participante_indirecto = 0` |
| `pld_cuentas` | `num_cuenta` | `num_cuenta`, `rfc` | R `idPersona` when `participante_indirecto = 1` |
| `sp_tipo_pago`, `sp_tipo_cuenta`, `sp_medio_entrega`, `sp_tipo_operacion`, `sp_causas_devolucion`, `sp_estado`, `sp_errores` | `clave` | `clave`, `descripcion` | Code catalogs: counting codes Meltsan could not decode, and the descriptions if Meltsan asks for them (Q6) |

The 51 operation columns:

- 21 behind v1's 31 fields, CEP `rfc_cep` and `nombre_cliente_cep` included;
- 30 for the new fields.

`empresa` is among the 21 and also supplies `idCliente` (decision 2026-11-09). All of the new fields exist with the same names in the three tables (`Diccionario_SPEI_2026.pdf`). The type differences don't affect the file: `email_beneficiario` is `varchar(20)` in `sp_ord_pago_rec` and `varchar(512)` in the others, and `ts_confirmacion` is `numeric(14,0)` in `sp_ord_pago` and `bigint` in the others.

Every primary key column is in the captured list, which a test checks. Otherwise deletes couldn't be applied.

## Not replicated

- **SICLI / `solicitud_moral`.** Dropped 2026-11-09: `idCliente` is `o.empresa`, not a SICLI join.
- **`pld_ordenes_dia`.** This is the point of the change: its trigger on Enlace Financiero is not touched.
- **`sp_ord_cep`.** CEP is in the operations tables' own columns.
- **`sp_instituciones_pld`, `pld_cuentas_pld`.** These are the on-prem copies used by procedures 02/03. The originals above serve the same purpose.
- **The Talend copies in DataLake** (`spei2-dwh`, `odp`, `sicli` on `dev-sis-tra-pag-op`). They have a low degree of confidence in their integrity (the email), and they are never read.

## Why not the Aurora router (finding of 2026-11-03)

The first version of this proposal kept v1's JDBC connection, `stp-datalake-glue-conn-aurora-router-prod`. The router replica doesn't hold the operations tables. Per the production DMS definition (`stp-infra-live/stp/production-ou/production/mx-central-1/aws-prod-1/dms/terragrunt.hcl`, commit `6b64c5a0`):

| DMS task | Tables written to Aurora `spei` |
|---|---|
| `spei-full-cdc-tables-migration` | `cd_codi`, `crypto_cuenta`, `sp_datos_grales_empresa`, `ef_configuracion`, `ef_instituciones`, `rn_empresas`, `sp_config_empresas`, `sp_instituciones`, `h2h_empresa_webservice`, `sp_saldo_banxico`, `sp_saldo_banxico_b`, `sp_saldo_cuenta`, `sp_traspasos` |
| `spei-full-cdc-table-pld-cuentas-migration` | `pld_cuentas`, `pld_ordenes_dia`, `sp_traspasos_cuentas_spei_hist` |
| `spei-full-cdc-ord-pago-migration` | `sp_ord_pago`, 14 columns, **to MSK topic `prd.postgres.orders.cdc`, not to Aurora** |

The 2026-10-15 observation by `u_etl` in `document-based-etl` agrees: there is no `sp_ord_pago*` on the router. Adding the tables through DMS was the first plan. The email of 2026-11-04 dropped the router instead, for its extraction latency and the roughly one-hour DMS recovery, and chose CDC directly into DataLake ([03](03-cdc-design.md)).

## The logic that replaces the trigger

Decision of 2026-11-04: **the procedures `02_p_pld_ordenes_dia_er.sql` and `03_p_pld_ordenes_dia_er_upd.sql` (in `~/Proyectos/meltsan`) are the logic to replicate.** v1's Glue job already does what they do, and 1.2 keeps it. Doc 04 maps each part.

The code that inserts into `pld_ordenes_dia` itself isn't in any repository. Three of its outputs are therefore derived by 1.2 from the documented rules, not copied:

| What `pld_ordenes_dia` decided | ETL 1.2 |
|---|---|
| Which estados are copied | RN sheet lists R2 and R3 per table (`--ESTADO_FILTER rn`); `none` sends every estado |
| `estudiar_operacion` | R1: 1 when `tipo_pago` is in the "considerar_estudio = Sí" list |
| `rfc_curp_cep`, `nombre_cep` | `rfc_cep`, `nombre_cliente_cep` of the operation (in `pld_ordenes_dia` they are `varchar(255)`, in the base tables `varchar(18)` and `varchar(40)`) |

The parity run (doc 04) measures any difference against v1's file before the switch.
