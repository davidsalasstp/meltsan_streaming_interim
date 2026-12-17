# 04. ETL 1.2 design

There are two Glue jobs in DataLake, chained by a conditional trigger, writing the CSV to the same bucket and prefixes Meltsan reads today:

1. **`cdc_materialize`** ([`glue/cdc_materialize.py`](../glue/cdc_materialize.py)), new. It folds the Debezium change events into current-state tables. It replaces v1's JDBC raw ingest.
2. **`pld_ordenes_hourly_etl`** ([`glue/pld_ordenes_hourly_etl.py`](../glue/pld_ordenes_hourly_etl.py)). v1's job, copied on 2026-11-03 from `~/Proyectos/meltsan/glue/` (the same as `stp-infra-live`, with the 2026-10-29 `tipo_pago != 0` filter), and then changed.

Run `diff -u ../meltsan/glue/pld_ordenes_hourly_etl.py glue/pld_ordenes_hourly_etl.py` to see every change to Job 2.

## What replaces procedures 02 and 03

Decided on 2026-11-04: the on-prem procedures in `~/Proyectos/meltsan` are the logic to replicate. v1's Glue job already carries them, and 1.2 keeps that.

| On-prem (Enlace Financiero) | ETL 1.2 |
|---|---|
| Trigger that fills `pld_ordenes_dia` | `build_ordenes_base()`: day tables + history, rules R1 to R4 (below) |
| `p_merge_pld_cuentas_pld` (01) → `pld_cuentas_pld` | CDC current table `meltsan_cdc.spei_pld_cuentas` |
| `pld_ordenes_envio` (tracking) | Iceberg `spei_pld_db.pld_ordenes_tracking_v12` |
| `p_pld_ordenes_dia_er` (02), step 1: new rows, `completa` when both CEP fields are present, `incompleta` when both are absent | Step 3a. v1 marks every row without both CEP fields `incompleta`. 02 leaves a row with exactly one CEP field unclassified, so it is never sent as new. 1.2 keeps v1's rule, since parity is against v1's file. |
| 02, step 2: `t_pld_ordenes_dia_ER`, the hourly E and R rows with the 31-column mapping | `transform_tipo_e` / `transform_tipo_r` + Step 10 (`ordenes_enviadas`) |
| `p_pld_ordenes_dia_er_upd` (03): rows not yet `completa` whose CEP or estado changed → `t_pld_ordenes_dia_ER_upd` | Step 3b + Step 5 (`update_ordenes_enviadas`). v1 compares every column of incomplete rows. 1.2 also catches **estado** changes on complete rows (`--TRACK_ESTADO_CHANGES`, below). |

## Job 1: `cdc_materialize`

- **Input:** `meltsan_cdc_raw.<source>_<table>`, written by the Iceberg sink. Append-only: every change event is a row with the captured columns, Debezium's `__op`, `__lsn`, `__deleted` and the Kafka metadata.
- **Output:** `meltsan_cdc.<source>_<table>`, one row per primary key, the latest version, with deletes applied.
- **Incremental:** it reads only the snapshots appended since the last run (`start-snapshot-id` / `end-snapshot-id`). The last processed snapshot per table is in `meltsan_cdc._materialize_state`, written once after every table succeeded.
- **Folding** (`fold_changes`, tested):
  - the latest event per key by Kafka offset;
  - deletes remove the key;
  - a truncate empties the table (to confirm in the PoC);
  - day tables and catalogs are rewritten whole;
  - history rewrites only the `fecha_operacion` partitions it touched.
- **Arguments:** `--S3_BUCKET`, `--S3_PREFIX` (Iceberg warehouse of the current tables), `--RAW_DATABASE meltsan_cdc_raw`, `--CDC_DATABASE meltsan_cdc`.
- **Metrics:** `CdcEvents_<table>`.

## Job 2: `pld_ordenes_hourly_etl`

### Step 1: `build_ordenes_base()` replaces `pld_ordenes_dia`

It reads `meltsan_cdc`: the day tables (as tipo `E` and `R`) and history (`tipo_orden` as `tipo`) within `ROLLING_WINDOW_DAYS`. It returns `pld_ordenes_dia`'s column names, so Steps 2 to 10 keep working.

1. **Union and dedupe.** One row per (`id`, `tipo`, `fecha_operacion`); the day row wins during session close.
2. **Names.** `rfc_cep` → `rfc_curp_cep`; `nombre_cliente_cep` → `nombre_cep`.
3. **R1.** `estudiar_operacion` = 1 for `tipo_pago` 1 to 12, 15, 19 to 22, 25 to 36 and 666; else 0. It becomes `considerada` 1 or 2, as in v1.
4. **R4, devoluciones.**
   - A row with `tipo_pago` in 0, 16, 17, 18, 23 or 24 and estado `LQ` / `TLQ` is a devolución.
   - Its original is the row of the other tipo with `clave_rastreo = clave_rastreo_dev` and `fecha_operacion = fecha_op_original`. Tipo 0 falls back to `clave_rastreo`, as the sheet writes it.
   - The original's estado becomes `D` (tipo 0) or `RE`. The devolución isn't sent.
   - Originals older than the window are searched in the **full history** (`df_hist_all`), and only the original itself is added, never the rest of its day.
   - What isn't found goes to metric `DevolucionesSinOriginal`.
5. **R2 and R3 estado filter** (`--ESTADO_FILTER rn`, the default). E keeps LQ, D, RE, TLQ, TCL and TD; R keeps LQ, D, XD, CCE, CCR, CCO, CXO, EC, RE, XR, TLQ, TCL and TD. TCL needs `ts_liquidacion`. `none` sends every estado (Q10).
6. **v1's `tipo_pago != 0` guard**, kept.
7. **`check_codes()`.** Codes missing from their catalog go to metric `UnknownCode_<column>`. It never filters.

### Step 3: estado changes after a record is complete

With `--TRACK_ESTADO_CHANGES true` (the default), an estado change on a `completa` or `actualizada` record also writes an `update_ordenes_enviadas` row. That is how R4 reaches Meltsan for an original sent days before.

### Steps 5 and 10: layout

`--LAYOUT_VERSION`:

- `1.1` (the default) is v1's 31 columns, for the parity run.
- `1.2` appends the 34 columns of doc 02, for 65.

### `REENVIO_ENABLED=false`

v1 writes **no** `ordenes_enviadas` file in this mode, because Step 10 sat inside the response branch. 1.2 still writes the new records, without retries.

## Job arguments

| Job | Argument | Value |
|---|---|---|
| 1 | `--RAW_DATABASE`, `--CDC_DATABASE` | `meltsan_cdc_raw`, `meltsan_cdc` |
| 1 | `--S3_BUCKET`, `--S3_PREFIX` | `stp-datalake-us-east-1-s3-meltsan`, `cdc` |
| 2 | `--CDC_DATABASE` | `meltsan_cdc` |
| 2 | `--ROLLING_WINDOW_DAYS` | `7`. There's no load on the source any more, so v1's 1-day extract window no longer limits it. |
| 2 | `--S3_PREFIX`, `--CSV_PREFIX`, `--RESPUESTA_PREFIX` | Separate prefixes during parity; v1's (`meltsan/pld-ordenes`, `Operaciones_enviadas/enviadas`, `Operaciones_enviadas/recibidas`) at the switch |
| 2 | `--ICEBERG_DATABASE` | `spei_pld_db` |
| 2 | `--LAYOUT_VERSION` | `1.1` for parity, then `1.2` |
| 2 | `--ESTADO_FILTER`, `--TRACK_ESTADO_CHANGES` | `rn`, `true` |
| 2 | `--REENVIO_ENABLED` | `false` during parity, `true` at the switch |

The Glue job definitions themselves are new units in `stp-infra-live` by their owner. The memory rule applies: `update-job` needs Role, Command and GlueVersion in every call.

## Rollout

1. **Prerequisites.** The DBA runs `db/01` and `db/02` Part A; data engineering reviews them. Part B is applied, then the network routes and firewall (doc 03).
2. **Infrastructure.** MSK, MSK Connect (three connectors), Glue databases and jobs. Nothing sends to Meltsan yet.
3. **Initial load.** The signals of `db/01` Part C (references, day tables, then the full history, outside business hours), and `db/02` Part C.
4. **Parity (layout 1.1).** At least 5 business days beside v1, on separate prefixes, `REENVIO_ENABLED=false`. Compare per hour, inside DataLake (Athena or Glue), **counts only, no row-level output leaving S3**:
   - keys in both files, keys only in v1, keys only in 1.2, by estado and `tipo_pago`;
   - field differences on common keys, per column.

   Expected differences, which PLD explains and signs off:
   - estados the trigger left out;
   - devoluciones (R4);
   - CEP values, if the trigger reads them from elsewhere.
5. **Meltsan readiness** for 65 columns (Q7).
6. **Switch.** v1's prefixes, `REENVIO_ENABLED=true`, `LAYOUT_VERSION=1.2`. Stop v1's two jobs. The router and DMS are no longer used by Meltsan.

## Tests

`tests/` runs on local PySpark with **synthetic** rows only:

```bash
<venv>/bin/pip install pyspark==3.5.3 pytest openpyxl
<venv>/bin/python -m pytest -q -p no:cacheprovider tests
```

There are 23 tests.

- **Job 2** (`test_hourly_etl.py`):
  - the layout against the workbook;
  - day-over-history dedupe;
  - the estado filter, both `rn` and `none`;
  - R1;
  - R4: tipo 16, tipo 0 with fallback, an original only in older history, and an original nowhere;
  - `prepare_clientes`;
  - the E and R transforms in both layouts.
- **Job 1** (`test_cdc.py`):
  - latest event per key;
  - deletes;
  - session close;
  - partition scope;
  - truncate.
- **Sync checks:**
  - the connector configs capture exactly `TABLES` and their keys;
  - the sink routes every table;
  - the DBA publications list exactly `TABLES`.

**Not covered locally:** the Glue runtime (Iceberg reads and writes, incremental reads, the response files and retries), MSK and the connectors. The PoC and the parity run cover them. Glue 4.0 runs Spark 3.3; the tests use 3.5.3. The functions used exist in both.
