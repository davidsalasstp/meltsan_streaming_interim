# 03. CDC design: Debezium on MSK Connect into DataLake

Decided on 2026-11-04: CDC with **Debezium on Amazon MSK Connect**, inside DataLake (`886623862477`, `us-east-1`).

The design reuses `meltsan-streaming` (v2) for the capture and transport layer: MSK, Debezium and the Iceberg sink. It then stops there. There is no Databricks and there are no Meltsan topics. A Glue job folds the change events, and the existing CSV job produces the same file on the same infrastructure Meltsan consumes today. v2 itself is not modified; its docs are referenced below for the details they already cover.

## Flow

```
Enlace Financiero (spei, on-prem)
        │ pgoutput slot dbz_meltsan_spei
        ▼
  MSK Connect: dbz-spei-meltsan          (hub-dc TGW + VPN)
        └──────────────► Amazon MSK  (topics meltsan.spei.public.*)
                              │
                              ▼
               MSK Connect: iceberg-sink-meltsan
                              │  append-only, commit every 5 min
                              ▼
        Glue meltsan_cdc_raw.spei_<table>         (every change event: the audit trail)
                              │  Job 1 cdc_materialize (hourly, incremental) — later phase
                              ▼
        Glue meltsan_cdc.spei_<table>             (current state per primary key)
                              │  Job 2 pld_ordenes_hourly_etl (hourly, after Job 1) — later phase
                              ▼
   CSV in s3://stp-datalake-us-east-1-s3-meltsan/…   (same bucket and prefixes Meltsan reads today)
```

## Components

Names follow `stp-datalake-us-east-1-<svc>-<name>`.

| Component | Proposal | Detail / source |
|---|---|---|
| MSK cluster | `stp-datalake-us-east-1-msk-meltsan`: 3 x `kafka.m7g.large`, one per AZ, Kafka 3.9.x, IAM + TLS only, `auto.create.topics.enable=false`, `min.insync.replicas=2`, KMS CMK | Same reasoning and sizing as v2 docs 02 and 03 (peak about 3,100 events/s at session close). The operations tables dominate the volume, so this subset doesn't change the size. No multi-VPC: Meltsan reads the CSV, not Kafka. |
| Debezium SPEI | `stp-datalake-mskc-dbz-spei-meltsan`, 1 MCU, 14 tables | [`connectors/dbz-spei-meltsan.properties`](../connectors/dbz-spei-meltsan.properties) |
| Iceberg sink | `stp-datalake-mskc-iceberg-meltsan`, 1 to 2 workers, 1 MCU | [`connectors/iceberg-sink-meltsan.properties`](../connectors/iceberg-sink-meltsan.properties) |
| Worker config | `stp-datalake-mskc-worker-meltsan`, with the Secrets Manager config provider | [`connectors/worker-config.properties`](../connectors/worker-config.properties) |
| Secrets | `stp-datalake-sm-dbz-spei-meltsan` | Resolved by the connector at start; values never appear in configs |
| Glue databases | `meltsan_cdc_raw` (change events; capture phase); `meltsan_cdc` (current state; Job 1 later); `spei_pld_db` keeps the tracking table | |
| Glue jobs | later phase: `cdc_materialize`, then `pld_ordenes_hourly_etl` (1.2) | [04](04-etl-design.md) |

The connector configs are **generated** from `TABLES` in [`glue/cdc_materialize.py`](../glue/cdc_materialize.py) by `scripts/build_connectors.py`. The tests check them, and the publications in `db/`, against `TABLES`.

## What is captured

The 14 SPEI tables and their columns are in [01](01-tables-to-replicate.md). The connector captures **only those columns** (`column.include.list`): 51 of the 110 to 117 columns of the operations tables. The WAL still carries whole rows; Debezium drops the rest before anything leaves the network. SICLI is not in scope (decision 2026-11-09).

## Source prerequisites

The DBA script is [`db/01_spei_prereqs.sql`](../db/01_spei_prereqs.sql) (four parts):

- **A, discovery (read-only):** `wal_level`, slots and sizes, including the size of the full history.
- **B, changes:** a replication role, heartbeat and signal tables, a publication with the exact table list, a slot, the `max_slot_wal_keep_size` guard, and `pg_hba`.
- **C, the initial-load signals.**
- **D, rollback.**

One new slot on Enlace Financiero. The DBA confirms headroom: that database already serves the DMS tasks' slots.

## Network

The same path v2 needs (v2 doc 04): datalake private subnets `10.151.48.0/20`, `.64.0/20`, `.80.0/20` → hub-dc TGW `tgw-02a93f2c15723f132` (networking account `102504185242`) → site-to-site VPN → on-prem.

Today the datalake VPC routes only `10.5.150.4/32` and `10.148.0.0/16`. Routes to the **production** Enlace Financiero host are needed in:

- the VPC route tables;
- the TGW route tables (owned by networking);
- the on-prem firewall rules (TCP 5432 or the actual port);
- `pg_hba`.

The host is open question Q11.

## Event shape and folding

The Debezium `ExtractNewRecordState` SMT flattens each event into a row with the captured columns plus `__op` (`c`, `u`, `d`, `r`), `__lsn`, `__source_ts_ms` and `__deleted`. Deletes are rewritten as a row carrying the key and `__deleted = true`. The sink's `KafkaMetadataTransform` adds `_kafka_metadata_topic`, `_partition`, `_offset` and `_timestamp`.

`cdc_materialize`:

- reads the raw snapshots appended since its last run;
- keeps the latest event per primary key, ordered by Kafka offset (the topic key is the primary key, so all events of a key share a partition);
- removes deleted keys;
- rewrites:
  - **day tables and catalogs:** the whole table (they are small);
  - **history:** only the touched `fecha_operacion` partitions (a delete in history carries the full key, `fecha_operacion` included).

The run is idempotent: if it fails, the next run re-reads the same events and gets the same result.

**Session close.** Rows leave `sp_ord_pago` / `sp_ord_pago_rec` (delete events) and enter `sp_ord_pago_hist` (inserts). The current-state tables follow. Job 2 reads the day tables and history and keeps one row per key.

**Verify in the PoC:**

- the exact metadata field names;
- how a TRUNCATE (if the close uses one) arrives through the SMT; `fold_changes` treats `__op = 't'` as "empty the table";
- that a history partition whose rows are all deleted is emptied, since `overwritePartitions` has no row to replace it with.

## Initial load: the full history

Decided on 2026-11-04: all of `sp_ord_pago_hist` is replicated.

- **No long transaction on the source.** The connectors start with `snapshot.mode=no_data` (streaming from the slot). The load then runs as **Debezium incremental snapshots**: chunks of 5,000 rows by primary key, interleaved with live changes, started by a row in the signal table (`db/01` Part C). The groups run in order: references and catalogs, then the day tables, then history, outside business hours.
- **Sizing.** `db/01` Part A returns the row count and bytes of `sp_ord_pago_hist` and each partition. The history passes through MSK once, with 7-day retention on the topics. Broker storage must hold what is in flight until the sink commits it, so either size the brokers' storage for the load, or pace the load with the chunk size and by snapshotting partitions in batches.
- **Duration.** It will probably take hours to days. It doesn't block the hourly file once references and day tables are loaded: R4 just finds fewer old originals until history completes.

The raw table receives the whole history once (the audit trail), and `meltsan_cdc.spei_sp_ord_pago_hist` becomes a full current copy of history.

## Recovery and latency (the email's two concerns)

- **No dependency on the router.** The Aurora replica, its DMS tasks and the JDBC extract are out of the path, along with the extraction latency seen today.
- **Outages don't lose data.** If a connector, the network or MSK stops, the slot keeps the WAL on the source, up to the `max_slot_wal_keep_size` guard, and Debezium resumes from its last committed position.
- **Recovery is owned by data engineering in DataLake.** A failed MSK Connect connector doesn't restart by itself (**verify**). The runbook is: an alarm on connector state and on slot lag (WAL retained, at 20 % and 50 % of the guard), then recreate the connector from IaC, which resumes from its stored offsets.

  This removes the hand-off that costs about an hour today. It doesn't make outages impossible.
- **Latency.** Iceberg commit (5 minutes) + Job 1 + Job 2, all hourly. The file can stay hourly as today, or move to a shorter schedule later without touching the source.

## Maintenance

The legacy `spei2-dwh.iceberg_sp_ord_pago_hist` reached about 95 % dead rows and 2,129 unexpired snapshots (`cdc-proposal` finding F3). To avoid repeating that, a weekly Glue job:

- **rewrites data files** of the current tables (`rewrite_data_files`);
- **expires snapshots** of both databases, but never past the snapshot `cdc_materialize` last processed (`meltsan_cdc._materialize_state`), or the incremental read breaks;
- **keeps the raw tables' data**, which is the audit trail; their retention is a Compliance decision (Q14).

## Reuse and IaC

The same as v2 doc 09:

- MSK through the public module `terraform-aws-modules/msk-kafka-cluster`, already used in `stp-infra-live`;
- KMS, S3 and Secrets Manager public modules;
- routes and TGW through `stp-infra-modules`;
- the Glue job pattern of the current meltsan units.

The MSK Connect resources (`aws_mskconnect_custom_plugin`, `aws_mskconnect_worker_configuration`, `aws_mskconnect_connector`) need a small new module.

All of it is new units in `stp-infra-live` by their owner. Nothing is deployed from this folder.

## Cost (order of magnitude, us-east-1 public prices)

| Item | Monthly |
|---|---|
| MSK, 3 x `kafka.m7g.large` (0.204 USD/h) + 750 GB storage | about 525 USD |
| MSK Connect, 2 connectors at 1 MCU (0.11 USD per MCU-hour) | about 160 USD |
| Glue `cdc_materialize`, hourly, about 2 G.1X workers for 5 minutes (0.44 USD per DPU-hour) | about 55 USD |
| S3 (raw + current, including the full history), KMS, CloudWatch | depends on the history size (Part A) |
| **Total, excluding storage** | **about 740 USD** |

Job 2 already exists (v1), and its cost doesn't change. Confirm all of it with the AWS Pricing Calculator after the PoC.

## To verify in the PoC

- **Versions:** Debezium 3.x on MSK Connect's Kafka Connect 3.7.x (fallback 2.7.x).
- **Sink:** the Iceberg sink property and SMT names; whether `route-regex` is a full or partial match (the routes are anchored either way).
- **Folding:** how truncates arrive through `ExtractNewRecordState`; whether a fully deleted history partition is emptied.
- **Incremental snapshots:** behavior on the partitioned `sp_ord_pago_hist` with `publish_via_partition_root`.
- **Recovery:** whether MSK Connect restarts a failed connector, or must recreate it.
- **Iceberg:** the incremental append read in Glue 4.0 (Iceberg 1.0.x); the snapshot-expiry interplay.
