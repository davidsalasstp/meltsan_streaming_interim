# 12. DBA / Infra asks: Debezium hist → Iceberg in DataLake `mx-central-1`

**Status:** draft for owners (2026-11-27). Share this doc + [`db/01_spei_prereqs.sql`](../db/01_spei_prereqs.sql) (hist-scoped notes below).  
**Decision:** start the **long-term** capture path now — Debezium on MSK Connect → MSK → Iceberg sink — inside DataLake account `886623862477`, region **`mx-central-1`** (DataLake footprint newly available in-region).  
**Phase 1 scope:** `sp_ord_pago_hist` only (full history, Meltsan captured columns). Day tables, refs, and catalogs stay on the existing router / DMS path until a later phase.  
**Update 2026-12-01:** Meltsan **Iceberg** remains the lake landing. **DE Aurora full-column hist is reopened as a Kafka Postgres/JDBC sink consumer** in mx-prod (not DMS Option B). See [14](14-prod-architecture-necessities.md) and [diagrams/prod-mx-debezium-dual-landing.drawio](diagrams/prod-mx-debezium-dual-landing.drawio). Cross-account sink networking and DE Aurora provisioning are additional Infra/DE asks beyond the Iceberg-only list below.  
**Not** the interim DMS → DE Aurora apply path ([10](10-interim-mx-prod-dms.md), [11](11-mx-prod-deploy-checklist.md)); that DMS apply path stays superseded. Design baseline: [03](03-cdc-design.md), prior us-east-1 handoff: [08](08-handoff-capture.md).

## Locked for this draft

| Topic | Choice |
|---|---|
| Account / region | DataLake `886623862477` / **`mx-central-1`** (not us-east-1 for this stack) |
| CDC | Debezium on Amazon MSK Connect |
| Landing | Iceberg append-only raw (`meltsan_cdc_raw`), then current-state fold (Job 1) later |
| Phase 1 table | **`sp_ord_pago_hist` only** |
| Columns (Meltsan / Iceberg) | Meltsan captured set on Iceberg; bus may carry full rows so JDBC sink can load **full-column** DE Aurora ([14](14-prod-architecture-necessities.md)) |
| Source host | Enlace Financiero **production primary** (Q11) |
| Initial load | **CDC first** (`snapshot.mode=no_data`), then full hist while CDC runs (see bulk options) |
| Interim Option B (DE Aurora + DMS apply) | **Superseded** for Meltsan; DE Aurora full-column via **Kafka JDBC sink** instead ([14](14-prod-architecture-necessities.md)) |
| Naming | Prefer `stp-datalake-mx-central-1-<svc>-<name>` (hyphens; no em dashes) |

```mermaid
flowchart LR
  enlace[Enlace_sp_ord_pago_hist]
  dbz[MSK_Connect_Debezium]
  msk[MSK_mx_central_1]
  sink[MSK_Connect_Iceberg_sink]
  raw[Glue_meltsan_cdc_raw]
  bulk[Initial_load_hist]
  enlace --> dbz --> msk --> sink --> raw
  enlace --> bulk
  bulk -.->|option_A_signals_or_option_B_S3| raw
```

## Why this changes the old asks

| Before (docs 03 / 08) | Now |
|---|---|
| DataLake stack proposed in `us-east-1` | Same account, stack in **`mx-central-1`** next to Enlace / prod VPC |
| Cross-region Meltsan extract was a driver for interim mx-prod | In-region DataLake removes that driver for capture |
| Full 14-table publication on day one | **Hist-only** publication/slot for phase 1; widen later |
| Interim DE Aurora full-column hist | Meltsan uses Iceberg; DE Aurora only if other teams still require JDBC |

**Open for Infra before `pg_hba` / firewall tickets:** DataLake **`mx-central-1` VPC CIDRs and private subnet ranges** (us-east-1 used `10.151.48/64/80.0/20` — do **not** assume the same). Call this **Q15b**.

---

## 1. DBA (Enlace Financiero / `spei`)

Share this doc. Script: [`db/01_spei_prereqs.sql`](../db/01_spei_prereqs.sql) — run **Part A** as written; for **Part B / C** narrow to hist (+ Debezium support tables) until phase 2.  
**Staging dress rehearsal** (synthetic `spei_poc` only): [19](19-staging-dba-checklist.md).

### 1.1 Blocking answers

1. **Q11** — Production host (not `10.5.100.4`), `wal_level = logical`, slot and `max_wal_senders` headroom for **one** new slot (on top of existing DMS / other logical consumers).
2. **Q16** — Part A sizes: `sp_ord_pago_hist` total bytes/rows and **per partition** (plan assumes ~216 GB). Preferred off-hours window for initial load.
3. **Q17** — Day-table cleanup at session close: DELETE vs TRUNCATE (needed when day tables join CDC later; ask now while on the primary).

### 1.2 Phase 1 source changes (after Part A review)

Approve and apply (change window):

1. Role `dbz_meltsan` (`LOGIN REPLICATION`) with `CONNECT` / `USAGE` / `SELECT` on **`public.sp_ord_pago_hist`** (and later the other 13 tables when phase 2 opens).
2. Tables `debezium_heartbeat`, `debezium_signal` + grants for the role.
3. Publication **`dbz_meltsan_spei_hist`** (suggested name for phase 1) for:
   - `public.sp_ord_pago_hist`
   - `public.debezium_heartbeat`, `public.debezium_signal`  
   with `publish = 'insert, update, delete, truncate'` and **`publish_via_partition_root = true`**.
4. Slot **`dbz_meltsan_spei_hist`** (`pgoutput`), created before the connector starts so WAL is retained from that LSN.
5. `max_slot_wal_keep_size` sized from Part A / WAL-per-hour (reload, not restart).
6. **`pg_hba`** `hostssl` for DB + replication from the **DataLake `mx-central-1` private CIDRs** (values from Infra Q15b), TLS only.
7. Password only in Secrets Manager `stp-datalake-sm-dbz-spei-meltsan` (`username` / `password`) — Infra creates the shell in DataLake `mx-central-1`; DBA fills values. Never email passwords.

Phase 2 (not this ask): extend publication (or replace with full `dbz_meltsan_spei`) to the remaining 13 SPEI tables and regenerate connectors from `TABLES`.

### 1.3 Initial load — choose one (both keep CDC running)

| Option | Who runs | What | Fits ~216 GB? |
|---|---|---|---|
| **A — Debezium incremental snapshots** (doc 03 default) | DBA inserts signal row(s) after connector is `RUNNING` | Chunks by PK (~5k), interleaved with live CDC; pace outside business hours | **Yes** — no long source transaction; data passes through MSK once; size brokers / throttle chunks |
| **B — Manual bulk into Iceberg/S3 while CDC runs** | DE (+ DBA for consistent extract) | Unload Meltsan columns (or agreed subset) → S3; Glue/Iceberg merge with **CDC wins** on PK | **Yes** — same no-gap contract as interim; avoids pushing 216 GB through Kafka |

**Preferred for phase 1 if MSK storage is tight:** Option B for the bulk + Debezium for streaming only (`snapshot.mode=no_data`).  
**Preferred if we want one tooling path:** Option A, with explicit MSK EBS / throughput plan from Q16.

Either way:

1. Empty (or create) Iceberg hist raw/current targets.
2. Start Debezium **CDC-only**; verify I/U/D land in `meltsan_cdc_raw`.
3. Run A or B **without stopping CDC**.
4. Reconcile counts by `fecha_operacion`; fix delete races if bulk re-inserted a CDC-deleted PK.

### 1.4 Out of DBA scope for phase 1

- DE Aurora hist DDL / full-column grants (interim Option B) — deferred.
- Widening the publication beyond hist until phase 2 is scheduled.
- Meltsan CSV layout cutover (DE / Meltsan / PLD).

---

## 2. Networking / Infra (routes and firewall)

Once Q11 (host/CIDR) and **Q15b** (DataLake `mx-central-1` private subnets) are known:

1. DataLake **`mx-central-1`** private route tables → Enlace prod host via hub-dc TGW `tgw-02a93f2c15723f132` (networking account `102504185242`), or the TGW attachment that serves the new regional DataLake VPC.
2. Hub-dc TGW routes + **return** path to the DataLake `mx-central-1` VPC CIDR.
3. On-prem firewall: TCP 5432 (or actual port) from those private CIDRs.
4. Confirm with DBA that `pg_hba` matches.
5. Confirm MSK Connect ENIs / security groups can reach Enlace; Iceberg sink can reach S3 / Glue in-region (VPC endpoints as needed).

**Still blocking:** Q15 (connectivity). Region change does not remove the VPN/firewall work; it should **shorten** path vs us-east-1 and avoid cross-region Glue→router latency for later Meltsan jobs in DataLake.

---

## 3. Infra (IaC in DataLake `mx-central-1`)

Owners apply in `stp-infra-live` / `stp-infra-modules`. This repo only proposes. Adapt [infra/](infra/) from us-east-1 names to **`stp-datalake-mx-central-1-*`** and the live `mx-central-1` DataLake env path.

### 3.1 Suggested apply order

1. Inventory: VPC, subnets, TGW attachment, existing S3/KMS in DataLake `mx-central-1` (update [07](07-aws-inventory.md) for this region).
2. S3 plugins bucket → upload Debezium + Iceberg sink plugin zips.
3. Security groups `msk-meltsan`, `mskc-meltsan`.
4. IAM roles for Debezium and Iceberg connectors.
5. Secret shell `stp-datalake-sm-dbz-spei-meltsan` (placeholders; DBA fills).
6. MSK cluster `stp-datalake-mx-central-1-msk-meltsan` (size for hist CDC + chosen bulk option; if Option A, plan EBS for ~216 GB in flight / retention).
7. Custom plugins + worker config (Secrets Manager config provider).
8. Glue DB `meltsan_cdc_raw` + S3 prefix for Iceberg warehouse (e.g. under Meltsan bucket in **this** region).
9. **Wait** for network (§2) + secret values.
10. Connector Debezium — **hist-only** table include list / publication `dbz_meltsan_spei_hist`; `snapshot.mode=no_data`; `database.hostname` = prod host from Q11.
11. Connector Iceberg sink — route hist topic(s) only in phase 1.
12. CloudWatch: connector state ≠ `RUNNING`; slot-lag alerts with DBA (20% / 50% of `max_slot_wal_keep_size`).

### 3.2 Explicit non-goals for this ask

- Do **not** create DE Aurora hist or DMS hist CDC task for Meltsan ([11](11-mx-prod-deploy-checklist.md)) unless Product reopens Option B for other-team JDBC.
- Do **not** deploy the full 14-table connector until phase 2.
- Do **not** treat us-east-1 Meltsan bucket as the CDC warehouse for this stack.

### 3.3 Recovery ownership (email concern)

MSK Connect may not self-heal a `FAILED` connector (**verify in PoC**). Runbook: alarm → recreate connector from IaC (offsets resume) → check source slot lag. Owner: **Q12** (Data engineering / Infra).

---

## 4. Data engineering (this team)

1. Hist-only connector properties (regenerate from `TABLES` or a phase-1 overlay); keep `column.include.list` for Meltsan columns.
2. Iceberg raw table for hist; later Job 1 fold into `meltsan_cdc.spei_sp_ord_pago_hist`.
3. If bulk Option B: unload/merge job with `ON CONFLICT` / latest-wins by PK + CDC sequence; reconcile deletes.
4. Hourly Meltsan CSV still reads day/refs from router until those tables are on CDC; hist joins move to Iceberg when phase 1 is trusted.
5. Parity: counts by `fecha_operacion` / column fill rates — no row-level PII export.

---

## 5. Compatibility with ~216 GB bulk

**Yes.** Phase 1 is designed around full hist (~216 GB):

- Streaming CDC never depends on finishing the bulk.
- Option A (incremental snapshots) or Option B (manual S3/Iceberg load) both require **CDC already running**.
- Do not stop the slot/connector during the load.
- After load: reconcile partition counts and delete races.

Rough wall-clock for the load alone: **1–3 days** (network/`COPY`/Iceberg commit bound), after CDC is healthy. Calendar for DBA + network + MSK is longer (see below).

---

## 6. Effort / calendar (order of magnitude)

| Workstream | Likely duration | Owner |
|---|---|---|
| Q11 / Part A / Q16 answers | 3–10 days | DBA |
| Q15b CIDRs + Q15 routes/firewall | 2–6+ weeks | Infra / Networking |
| Part B slot/publication/`pg_hba` | 1 change window after approval | DBA |
| MSK + Connect + Iceberg PoC (hist-only) | 2–4 weeks | Infra + DE |
| Bulk ~216 GB + reconcile | 1–3 days wall clock | DE (+ DBA extract if B) |
| Hist usable for Meltsan join | ~6–10 weeks if network is clean; longer if Q11/Q15 stall | — |

Phase 2 (remaining 13 tables) reuses the same MSK/Connect/network; mainly publication widen + connector regen + sink routes.

---

## 7. Checklist to send owners

### DBA

- [ ] Q11 host, `wal_level`, slot headroom  
- [ ] Part A output (hist size per partition, existing slots)  
- [ ] Approve hist-only publication + slot + heartbeat/signal + `max_slot_wal_keep_size`  
- [ ] Approve `pg_hba` CIDRs from Q15b  
- [ ] Secret values in SM only  
- [ ] Approve bulk Option A or B + off-hours window  
- [ ] Q17  

### Networking / Infra

- [ ] Q15b: DataLake `mx-central-1` VPC + private subnet CIDRs  
- [ ] Routes TGW ↔ Enlace prod; firewall; return path  
- [ ] MSK, Connect, plugins, IAM, secret shell, Glue DB, S3 warehouse in `mx-central-1`  
- [ ] Alarms + Q12 owner  

### DE

- [ ] Hist-only connector + Iceberg sink config  
- [ ] Bulk runbook (A or B) + reconcile  
- [ ] Dual-run plan vs router/`pld_ordenes_dia` before Meltsan sees layout 1.2  

---

## 8. Doc follow-ups (this repo)

After owners confirm CIDRs and Option A vs B:

1. Refresh [03](03-cdc-design.md) / [08](08-handoff-capture.md) for `mx-central-1` names and hist-first publication.  
2. Re-run inventory [07](07-aws-inventory.md) against DataLake `mx-central-1`.  
3. Narrow or annotate `db/01` Part B with phase-1 hist-only DDL as a commented block.  
4. Keep [10](10-interim-mx-prod-dms.md) / [11](11-mx-prod-deploy-checklist.md) as deferred interim reference.
