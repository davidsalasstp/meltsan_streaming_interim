# 18. Staging PoC config lock (Infra ask)

**Audience:** Infra / DE applying `stp-infra-live` Meltsan CDC PoC  
**Account:** `599790101024` · **Region:** `mx-central-1`  
**Date:** 2026-12-17  
**Source of truth in this repo:** [`connectors/staging-poc/`](../connectors/staging-poc/)  
**Related:** [16](16-staging-mx-poc-inventory.md) §9, [17](17-staging-meltsan-developer-iam-ask.md)

Live connectors were tuned by hand during the PoC. Terragrunt units still carry the pre-PoC settings. **Do not re-apply the old HCL** without the deltas below — a recreate would regress JDBC/Iceberg.

This repo does **not** modify `stp-infra-live` (owner apply). Paste the blocks into the named units and open a live PR.

---

## 1. Debezium — `msk-connect/connector/dbz-spei-cdc-poc`

File: `…/msk-connect/connector/dbz-spei-cdc-poc/terragrunt.hcl` → `connector_configuration`

| Key | Was | Lock to |
|-----|-----|---------|
| `decimal.handling.mode` | `string` | **`double`** |
| `publication.autocreate.mode` | (often `filtered`) | **`disabled`** (publication created by [`db/02`](../db/02_spei_poc_staging_bootstrap.sql)) |
| `key.converter` | (worker default) | `org.apache.kafka.connect.json.JsonConverter` |
| `key.converter.schemas.enable` | `false` | **`true`** |
| `value.converter` | (worker default) | `org.apache.kafka.connect.json.JsonConverter` |
| `value.converter.schemas.enable` | `false` | **`true`** |

Keep: `snapshot.mode=no_data`, slot/pub `dbz_meltsan_poc_hist`, hist-only `table.include.list`.

Live PoC also uses `topic.prefix=meltsan.poc.spei.v2` (monto cutover; see §4). Terragrunt may still say `meltsan.poc.spei` — lock to **`meltsan.poc.spei.v2`** (or recreate the old topic cleanly before reverting).

---

## 2. JDBC — `msk-connect/connector/jdbc-spei-historica`

| Key | Was | Lock to |
|-----|-----|---------|
| `pk.mode` | `record_key` | **`record_value`** |
| `delete.enabled` | `true` | **`false`** |
| `fields.whitelist` | (missing) | see [`jdbc-spei-historica.properties`](../connectors/staging-poc/jdbc-spei-historica.properties) |
| converters / `schemas.enable` | schemaless | **same as Debezium (`true`)** |

**Secret:** `stp-staging-mx-central-1-sm-jdbc-spei-historica` must not contain `FILL_IN_*`. Role `meltsan_cdc_sink` on `spei_historica` must match the secret (already fixed in PoC).

---

## 3. Iceberg — plugin + IAM + connector

### 3.a Custom plugin

MSK Connect plugins are **immutable copies** of the S3 object at create time. After rebuilding [`scripts/build_msk_connect_plugins.sh`](../scripts/build_msk_connect_plugins.sh):

1. Upload `iceberg-sink.zip` to `s3://…-s3-meltsan-cdc-poc/plugins/`
2. Create a **new** custom plugin name (`…-iceberg-sink-vN`)
3. Point the connector unit at that ARN/revision

Working runtime: Tabular `IcebergSinkConnector` + `iceberg-aws-bundle` + thin MSK config provider (no dual loose AWS SDK).

### 3.b IAM — `global/iam/policy/mskc-iceberg-meltsan-cdc-poc`

Add to the MSK statement (alongside existing `WriteData` / `WriteDataIdempotently`):

```text
kafka-cluster:DescribeTransactionalId
kafka-cluster:AlterTransactionalId
```

Without these: `TransactionalIdAuthorizationException` on Iceberg commit coordinator.

### 3.c Connector config

Ensure `iceberg.tables=meltsan_cdc_raw_poc.sp_ord_pago_hist` (or equivalent) is set — required by the Tabular sink. Warehouse: `s3://stp-staging-mx-central-1-s3-meltsan-cdc-poc/cdc-raw/`.

---

## 4. `monto` — cutover (done 2026-12-17)

**Locked:** Debezium `decimal.handling.mode=double` + JDBC `fields.whitelist` **includes `monto`**.

Why not `string`? Confluent JDBC binds Connect STRING → Postgres `varchar`; target column is `numeric` → upsert fails.

**Applied (option A — bump prefix, no topic delete tool needed):**

1. Debezium `topic.prefix` → `meltsan.poc.spei.v2` (fresh topic; only double-encoded events).
2. JDBC + Iceberg `topics` → `meltsan.poc.spei.v2.public.sp_ord_pago_hist`; JDBC whitelist adds `monto`.
3. Insert + incremental signal: [`db/04_spei_poc_monto_cutover_insert.sql`](../db/04_spei_poc_monto_cutover_insert.sql).
4. **Verified:** `spei_historica.public.sp_ord_pago_hist` row `POCTRACK0009` with `monto=999.99`.

Orphan topic `meltsan.poc.spei.public.sp_ord_pago_hist` can be deleted later (optional cleanup).

**Do not use `precise` (bytes)** for this JDBC path unless the sink decodes decimal bytes.

**Prod DataLake / Iceberg-only** may keep `string` if Job 1 casts explicitly; dual landing to Postgres should standardize on `double` from day one.

---

## 5. Validation after Infra apply

```bash
export AWS_PROFILE=AWSAdministratorAccess-599790101024   # or MeltsanDeveloper once doc 17 P2 lands
export AWS_DEFAULT_REGION=mx-central-1

aws kafkaconnect list-connectors --query \
  'connectors[?contains(connectorName, `meltsan`) || contains(connectorName, `spei`)].{n:connectorName,s:connectorState}'

# Debezium config spot-check
# decimal.handling.mode=double, schemas.enable=true, publication.autocreate.mode=disabled
```

Synthetic check: insert into `spei_poc.public.sp_ord_pago_hist`, confirm Iceberg parquet/Glue and JDBC hist row (with `monto` after §4).

---

## Revision

| Date | Change |
|------|--------|
| 2026-12-17 | Initial lock from verified PoC; monto cutover options A/B |
| 2026-12-17 | Monto cutover applied: topic.prefix `…v2`, whitelist includes monto; POCTRACK0009 verified |
