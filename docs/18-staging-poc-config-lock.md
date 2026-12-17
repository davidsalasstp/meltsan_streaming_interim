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

## 4. `monto` — recommended approach (item 2)

**Best long-term:** keep Debezium `decimal.handling.mode=double` (locked above) and **include `monto` in `fields.whitelist`** once the Kafka topic no longer contains older `string`-encoded events.

Why not leave `string`? Confluent JDBC binds Connect STRING → Postgres `varchar` expression; target column is `numeric` → upsert fails.

**Clean cutover on the existing PoC topic:**

1. Confirm Debezium already runs with `decimal.handling.mode=double` and schemas enabled.
2. Either:
   - **A (preferred for PoC):** delete/recreate topic `meltsan.poc.spei.public.sp_ord_pago_hist` (or bump `topic.prefix`), recreate JDBC consumer offsets by connector recreate, re-signal incremental snapshot + a test INSERT; then add `monto` to whitelist; or
   - **B (no topic delete):** keep `monto` out of whitelist until retention expires old partitions / all poison offsets are past; use `errors.tolerance=all` only as a temporary bridge (hides real failures).
3. Re-verify: insert a row with a distinctive `clave_rastreo`, check `spei_historica.public.sp_ord_pago_hist.monto`.

**Do not use `precise` (bytes) for this JDBC path** unless the sink is also taught to decode decimal bytes — extra complexity for no PoC gain.

**Prod DataLake / Iceberg-only path** may keep `string` if Job 1 casts explicitly; dual landing to Postgres should standardize on `double` (or a single typed contract) from day one.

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
