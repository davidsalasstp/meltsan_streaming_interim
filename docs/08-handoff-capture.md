# 08. Handoff: CDC capture (SPEI-only)

**Note (2026-11-27):** next owner ask is hist-first Debezium → Iceberg in DataLake **`mx-central-1`**: [12](12-datalake-mx-debezium-asks.md). This doc remains the full 14-table / us-east-1-shaped checklist until [03](03-cdc-design.md) and the infra drafts are refreshed for the regional stack.

For DBA, Networking, and Infra owners. Design: [03](03-cdc-design.md). IaC drafts: [infra/](infra/). DBA email: [06](06-correo-cdc.md). Inventory: [07](07-aws-inventory.md).

## 1. DBA (Enlace Financiero / `spei`)

1. Answer Q11: production host, `wal_level`, slot headroom. (`10.5.100.4` = pre-prod only.)
2. Run Part A of [`db/01_spei_prereqs.sql`](../db/01_spei_prereqs.sql): hist size (Q16), DELETE vs TRUNCATE (Q17).
3. When approved, Part B: role `dbz_meltsan`, publication + slot `dbz_meltsan_spei`, heartbeat/signal tables, `max_slot_wal_keep_size`, `pg_hba` for `10.151.48/64/80.0/20`.
4. Put credentials only in Secrets Manager `stp-datalake-sm-dbz-spei-meltsan` (`username`, `password`).
5. After Debezium is `RUNNING` with `snapshot.mode=no_data`, run Part C signals in order:
   1. Reference + catalog tables  
   2. Day tables `sp_ord_pago`, `sp_ord_pago_rec`  
   3. Full `sp_ord_pago_hist` **outside business hours** (pace by chunk size / partitions after Q16)

## 2. Networking / Infra (routes)

Once Q11 gives the CIDR:

1. Edit DataLake private route tables → destination via `tgw-02a93f2c15723f132`.
2. Hub-dc TGW routes (account `102504185242`) + return to `10.151.0.0/16`.
3. On-prem firewall TCP 5432 (or actual port) from those private CIDRs.
4. Confirm with DBA that `pg_hba` matches.

## 3. Infra (IaC apply order)

Copy proposals from [infra/](infra/) into `stp-infra-modules` + `stp-infra-live`. Suggested order:

1. S3 plugins bucket → upload Debezium and Iceberg plugin zips  
2. Security groups `msk-meltsan`, `mskc-meltsan`  
3. IAM roles `mskc-dbz-spei-meltsan`, `mskc-iceberg-meltsan`  
4. Secret shell `stp-datalake-sm-dbz-spei-meltsan` (empty placeholders)  
5. MSK `stp-datalake-us-east-1-msk-meltsan`  
6. Custom plugins + worker config `stp-datalake-mskc-worker-meltsan`  
7. Glue database `meltsan_cdc_raw`  
8. **Wait** for network (step 2) + secret values (DBA)  
9. Connector `stp-datalake-mskc-dbz-spei-meltsan` — config from [`connectors/dbz-spei-meltsan.properties`](../connectors/dbz-spei-meltsan.properties); set `database.hostname` to prod host  
10. Connector `stp-datalake-mskc-iceberg-meltsan` — [`connectors/iceberg-sink-meltsan.properties`](../connectors/iceberg-sink-meltsan.properties)  
11. CloudWatch: alarm when connector state ≠ RUNNING; agree slot-lag alerts with DBA (20% / 50% of `max_slot_wal_keep_size`)

## 4. Connector start checklist

- [ ] MSK healthy, IAM auth, TLS  
- [ ] Secret resolvable by worker config provider  
- [ ] On-prem CA at path expected by connector (`/opt/certs/onprem-ca.pem` or IaC equivalent)  
- [ ] Debezium `RUNNING`; topics `meltsan.spei.public.*` receiving heartbeats  
- [ ] Iceberg sink `RUNNING`; tables appear under Glue `meltsan_cdc_raw`  
- [ ] Incremental snapshots Part C complete for catalogs + day tables before relying on Job 1 (later phase)  
- [ ] History snapshot scheduled; MSK EBS sized for in-flight load (Q16)

## 5. Recovery (email concern)

MSK Connect does not always self-heal a `FAILED` connector (**verify in PoC**). Runbook: alarm → recreate connector from IaC (offsets resume) → check slot lag on source. Owner: Q12.

## 6. Out of scope until next phase

Job 1 `cdc_materialize`, Job 2 CSV 1.2, Glue DB `meltsan_cdc`, Meltsan layout cutover.
