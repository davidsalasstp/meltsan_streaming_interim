# 11. Deploy checklist: mx-prod DE Aurora hist + DMS CDC (Option B)

**Status:** ready for DBA / Infra / Identity handoff (2026-11-26).  
**Path:** interim Hist option B in production account `992886031090`, region `mx-central-1`.  
**Status (2026-11-27):** **deferred** for Meltsan — next path is Debezium → Iceberg in DataLake `mx-central-1` ([12](12-datalake-mx-debezium-asks.md)). Keep this checklist if Option B is reopened (e.g. other-team JDBC full-column hist).  
**Not** the Debezium DataLake capture path ([03](03-cdc-design.md), [08](08-handoff-capture.md), [12](12-datalake-mx-debezium-asks.md)).  
**Architecture parent:** [10](10-interim-mx-prod-dms.md).  
**Supersedes** the 2026-11-22 Hist option A (Iceberg) checklist content.

Operator SSO profile: `prod-MeltsanDeveloper-992886031090` (Identity Center region `us-east-1`, CLI default region `mx-central-1`). Alias form: `992886031090_prod-MeltsanDeveloper`.

```mermaid
flowchart TB
  enlace[Enlace_sp_ord_pago_hist]
  dmsHist[DMS_CDC_only_hist]
  auroraDE[Aurora_DE_hist_full_columns]
  bulk[Manual_full_bulk]
  router[Aurora_router_day_refs]
  glueH[Glue_hourly_mx_prod]
  csv[Meltsan_CSV_bucket]
  otherTeam[Other_team_readers]

  enlace --> dmsHist --> auroraDE
  enlace --> bulk --> auroraDE
  router --> glueH
  auroraDE --> glueH --> csv
  auroraDE --> otherTeam
```

---

## 1. Locked decisions (2026-11-26)

| Topic | Decision |
|---|---|
| Account / region | Production `992886031090` / `mx-central-1` (`aws-prod-1`). DE Aurora hist, DMS hist CDC, Glue processing, and Meltsan CSV all in this account. |
| Day + refs | Stay on **Aurora router** via existing DMS tasks. |
| Hist | **Option B**: DE-owned **provisioned** Aurora PostgreSQL; table **`sp_ord_pago_hist` only**. |
| Columns | **All columns** of source `sp_ord_pago_hist` (not Meltsan 51-column subset). Meltsan Glue projects what it needs; other teams read the full table. |
| DMS hist | **CDC-only** from Enlace **production primary**. No DMS full load. No column include-list on the hist task. |
| Bulk scope | Manual extract of the **full** hist (~216 GB), not 3 months. |
| Load order | **CDC first**, then bulk while CDC keeps running (`ON CONFLICT DO NOTHING`; CDC wins). |
| DE Aurora shape | Same pattern as **router** (provisioned `aurora-postgresql` 17.x, fixed instances, KMS, SSL). **Not** Serverless v2 (do not copy Maak). |
| Catalogs | **Codes-only** until router DMS fills empty/missing catalog tables (parallel, not blocking hist). |
| CSV | Meltsan reads in **mx-prod** only; no copy to DataLake (2026-11-11). |
| Longer term | Debezium in DataLake `886623862477` remains the later path; unchanged by this deploy. |

### No-gap / no-loss contract

- Create empty hist table on DE Aurora with Enlace PK `(fecha_operacion, id, tipo_orden)` and **full** column list (DBA DDL from production catalog).
- Start DMS CDC-only; verify I/U/D apply before any bulk.
- Bulk uses **`INSERT ... ON CONFLICT DO NOTHING`** so rows already applied by CDC are not overwritten with a stale extract.
- After bulk: reconcile deletes (CDC may have deleted a PK that bulk later re-inserts) and counts by `fecha_operacion`.
- Do **not** stop CDC during bulk.

### PII

Full-column hist **supersedes** Meltsan-only `column.include.list` minimization for this interim path. Access is via DB grants and Secrets Manager; no workstation `GetSecretValue` on Enlace/router/hist passwords. Parity still uses counts, not row-level PII export.

---

## 2. Account reuse inventory

### Live API (2026-11-22, `prod-MeltsanDeveloper-992886031090`)

Caller: `arn:aws:sts::992886031090:assumed-role/AWSReservedSSO_prod-MeltsanDeveloper_4f5230566719f964/david.salas@stpmex.com`

| Check | Result |
|---|---|
| Aurora router | **Available:** `stp-production-mx-central-1-rds-router` (provisioned, not Serverless) |
| VPCs | Main `stp-production-mx-central-1-vpc` `10.148.0.0/16`; Meltsan/AML `…-vpc-aml` `10.154.4.0/22` |
| Glue databases (mx) | Only `alb_db`, `alb_logs`, `default` — **no** Meltsan hist DB |
| Glue jobs / connections | **SCP explicit deny** (`p-pu8xc93x`) on `glue:GetJobs`, `glue:GetConnections` |
| DMS describe | **Denied** (no identity-based allow) |
| Secrets list | **Denied** |
| IAM role introspection | **SCP deny** |
| S3 (23 buckets) | **No** Meltsan hist / CSV bucket |
| Athena | `primary`, `stp-production-mx-central-1-athena-r24` |

### Reuse as-is (IaC + live)

| Resource | Name | Why |
|---|---|---|
| Naming prefix | `stp-production-mx-central-1-*` | `stp-infra-live/.../mx-central-1/aws-prod-1/env.hcl` |
| DMS repl instance | `stp-production-mx-central-1-dms-repl` | Host new CDC-only hist task (confirm capacity) |
| DMS SPEI source | `…-dms-router-postgresql-source-spei` | Enlace primary; TGW notes `10.5.100.4` is pre-prod only |
| DMS SPEI Aurora target | `…-dms-router-aurora-postgresql-target-spei` | Day / refs path (router) — **not** hist |
| DMS secrets | `secrets-manager/dms/router/postgresql-source-spei` (+ router target) | Reuse source unless DBA wants hist-only user |
| DMS IAM | `dms-sm-role` | Extend for new DE Aurora target secret / KMS |
| Aurora router | `stp-production-mx-central-1-rds-router` | JDBC for hourly Glue day/refs; **template** for DE hist cluster shape |
| Router IaC | `stp-infra-live/.../rds/router/terragrunt.hcl` | `aurora-postgresql` 17.5, `db.t4g.medium` × 4, KMS, SSL |
| Day DMS task | `spei-full-cdc-table-pld-cuentas-migration` | Day tables + `pld_ordenes_dia`; **not** hist |
| Catalogs DMS task | `spei-full-cdc-tables-migration` | Refs / catalogs; fix empty shells, do not recreate |
| Meltsan VPC | `10.154.4.0/22` | API / on-prem PLD — **not** this CSV ETL |

### Greenfield

| Gap | Notes |
|---|---|
| DE Aurora hist cluster | Provisioned like router; suggested name below |
| Hist DMS → DE Aurora | New Aurora target endpoint + CDC-only task (all columns) |
| Secrets | DMS target + Glue JDBC for hist; optional other-team |
| S3 Meltsan CSV | New bucket (suggested name below) |
| Glue hourly + connections | Router + DE Aurora; Meltsan-scoped roles |
| Operator permissions | Expand SSO set and/or SCP exemption (see §3.3 / §4) |

### Suggested resource names

| Resource | Suggested name |
|---|---|
| DE Aurora cluster | `stp-production-mx-central-1-rds-meltsan-hist` |
| DMS Aurora target endpoint | `…-dms-meltsan-hist-aurora-postgresql-target` |
| DMS task id | `spei-cdc-only-sp-ord-pago-hist-aurora` |
| DMS target secret | `secrets-manager/dms/meltsan-hist/postgresql-target` |
| Glue JDBC secret (hist) | Meltsan-scoped; confirm with Infra |
| CSV delivery | `stp-production-mx-central-1-s3-meltsan` (confirm with Infra / Meltsan) |
| Glue hourly job | Meltsan-scoped name in `modules/glue/job/pyspark` style |

---

## 3. Asks by owner

### 3.1 DBA (Enlace Financiero / `spei` + target DDL)

Share [diagrams/interim-mx-prod-dms.drawio](diagrams/interim-mx-prod-dms.drawio) (Option B path).

**Source (Enlace production primary)**

1. Confirm **production host** (not `10.5.100.4` pre-prod) and that existing DMS source `…-dms-router-postgresql-source-spei` already points at it.
2. **Slot / publication headroom** for one more DMS logical slot for hist CDC (on top of existing SPEI tasks: day/refs, Kafka orders, etc.).
3. Approve **CDC-only** on `sp_ord_pago_hist` — no full load through this task.
4. Approve **CDC start before any bulk extract** (no-gap order).
5. Credentials: reuse existing DMS source secret vs dedicated hist replication user; values only in Secrets Manager (Infra creates shell if new).
6. Approve **full-hist unload** method and off-hours window (~216 GB, **all columns**): format (CSV / `COPY` / pg_dump), consistent snapshot guidance, who runs extract (DE vs DBA).
7. Answer **Q17** (day-table cleanup DELETE vs TRUNCATE) for R4 / session-close expectations.
8. Network: confirm DMS repl instance path to **prod primary** remains valid for the new task (same TGW/VPN/`pg_hba` as current SPEI source).

**Target (DE Aurora — DBA advises schema; DE operates cluster)**

9. Agree table DDL: **full column list** matching Enlace `sp_ord_pago_hist`, PK `(fecha_operacion, id, tipo_orden)`, plus indexes Meltsan / other team need.
10. Grant model: DMS apply user (write), Glue JDBC user (read), other-team read role(s). Passwords only via Secrets Manager shells.
11. Confirm production column count / types (dictionary or `\d+`) so target DDL and bulk mapping stay in sync.
12. Optional parallel: fix empty catalog shells on the router (not required if codes-only).

### 3.2 Infra / IaC (`stp-infra-live` / `stp-infra-modules`)

Owners apply; this repo does not write those trees.

1. **RDS/Aurora:** new cluster cloned from **router pattern** (not Maak Serverless): provisioned `aurora-postgresql` 17.x, fixed instances, KMS, `rds.force_ssl`, Performance Insights, database subnet group in main VPC. Suggested name `stp-production-mx-central-1-rds-meltsan-hist`. **Sizing:** router `db.t4g.medium` × 4 may be too small for ~216 GB full-column hist + CDC + multi-reader; keep provisioned topology, confirm instance class / reader count.
2. **Secrets:** new DMS target secret shell for DE Aurora; Glue JDBC secret(s) for hist; reuse or add router JDBC secret for day; optional other-team secret. DBA fills values.
3. **DMS:** extend `stp-infra-live/.../mx-central-1/aws-prod-1/dms/terragrunt.hcl` — new Aurora PostgreSQL **target** endpoint + CDC-only task for `sp_ord_pago_hist` (**all columns**, no column include-list) on existing repl instance; source key `postgresql-source-spei`. Extend `dms-sm-role` for new secret / KMS.
4. **Security groups:** DMS SG → DE Aurora 5432; Glue ENI SG → DE Aurora + router; other-team CIDR/SG as agreed.
5. **Glue:** connections in **main** VPC to Aurora router + DE Aurora; hourly Meltsan job (no Iceberg hist merge); Meltsan-scoped job roles; S3 VPC endpoints if needed.
6. **S3:** Meltsan CSV delivery bucket (or agreed prefix). Optional landing prefix only if bulk stages in S3 before `COPY` into Aurora — not required for CDC.
7. **CloudWatch:** DMS task state, CDCLatencySource/Target, DE Aurora storage/CPU, Glue failures.
8. Confirm repl instance headroom; do **not** change DataLake Debezium stack for this interim.

### 3.3 Identity / SCP

`prod-MeltsanDeveloper` can inventory RDS/S3/Glue DBs but **cannot** operate DMS or Glue jobs today.

Minimum for DE ops (create remains IaC):

- `dms:DescribeReplicationTasks|DescribeEndpoints|DescribeReplicationInstances|DescribeTableStatistics` (Start/Stop optional / Infra)
- Glue: lift SCP deny for Meltsan-scoped jobs **or** exempt so MeltsanDeveloper can `glue:StartJobRun` / `GetJobRun` / `GetJob` on named jobs
- S3 R/W on Meltsan CSV (+ bulk landing prefix if any)
- RDS describe on DE hist Aurora + router
- CloudWatch read for those jobs / DMS / DE Aurora
- Prefer no workstation `secretsmanager:GetSecretValue` on DB passwords; Glue/DMS resolve secrets in-account

**Note:** `glue:GetJobs` / `GetConnections` hit org SCP `p-pu8xc93x` — expanding the permission set alone may not be enough.

### 3.4 Networking

- Glue jobs in **main** prod VPC reach Aurora router **and** DE hist Aurora.
- DMS repl instance already reaches Enlace (existing path); confirm for hist CDC task.
- Other-team path to DE Aurora as agreed.
- Meltsan/AML VPC is unrelated to this CSV ETL.

### 3.5 Meltsan / PLD / other consumers

- Accept CSV delivery in mx-prod.
- Dual-run parity vs `pld_ordenes_dia` before layout 1.2.
- Codes-only catalogs OK for phase 1.
- Other teams: read-only on DE Aurora hist; no Meltsan CSV requirement unless agreed separately.

---

## 4. IAM permissions matrix (account `992886031090`)

### A. DMS (`dms-sm-role` + extend)

- Secrets: `secretsmanager:GetSecretValue` on SPEI source secret and **new** DE Aurora target secret
- KMS on those secret CMKs + DE Aurora storage key as needed
- CloudWatch Logs for DMS
- Network: existing DMS SG / repl instance → Enlace + DE Aurora

### B. Glue hourly (`role-meltsan-production-glue-pld-hourly` — suggested)

- CSV + tracking prefixes: read/write
- Glue Catalog: read/write tracking (if used)
- `secretsmanager:GetSecretValue` on Aurora router JDBC secret and DE hist JDBC secret
- VPC ENI to `rds-router` and `rds-meltsan-hist` in main VPC
- KMS as needed
- CloudWatch Logs

### C. SSO `prod-MeltsanDeveloper` (operator)

| Area | Actions | Resource scope |
|---|---|---|
| DMS | `DescribeReplicationTasks`, `DescribeEndpoints`, `DescribeReplicationInstances`, `DescribeTableStatistics`; optional `StartReplicationTask` / `StopReplicationTask` | Hist task + SPEI endpoints only |
| Glue | `StartJobRun`, `GetJobRun`, `BatchStopJobRun`, `GetJob` (and connections if SCP lifted) | Named Meltsan hourly job(s) only |
| Glue Catalog | `GetDatabase`, `GetTable`, `GetPartitions` | Tracking DB if used |
| RDS | `DescribeDBClusters`, `DescribeDBInstances` | DE hist Aurora + router |
| S3 | `ListBucket`, `GetObject`, `PutObject` | Meltsan CSV (+ bulk landing if any) |
| CloudWatch | `GetMetricData`, `FilterLogEvents`, `DescribeAlarms` | Meltsan Glue log groups, DMS task, DE Aurora |
| Secrets | **No** workstation `GetSecretValue` on Enlace / router / hist DB passwords | — |

### D. Infra / admin

Create DE Aurora, DMS endpoint + task, buckets, roles, Glue jobs, secret shells. DBA fills secret values and source slot/publication.

### E. Meltsan consumer

CSV bucket `GetObject|ListBucket` on delivery prefix only.

### F. Other-team consumer

DB read role on DE Aurora hist only (via their own secret / IAM path). No Meltsan CSV or DMS access by default.

### G. DataLake `886623862477`

No new Debezium/MSK roles for this interim. Keep existing Meltsan Glue for dual-run until cutover.

---

## 5. Phased runbook

### Phase 0 — Confirm with owners

- [ ] DBA: slot headroom, CDC-before-bulk, secret, full-hist unload (all columns), Q17, target DDL
- [ ] Infra: IaC units in §3.2; repl capacity; DE Aurora sizing vs router
- [ ] Identity: MeltsanDeveloper / SCP for Glue + DMS describe
- [ ] Meltsan / PLD: CSV location, dual-run, codes-only
- [ ] Other team: read grants / network to DE Aurora
- [ ] DE: SSO profile ready (`prod-MeltsanDeveloper-992886031090`)

### Phase 1 — Infra empty shells

1. DE Aurora cluster (provisioned, router pattern) + SG + KMS
2. Secrets: reuse SPEI source; new hist target (+ Glue JDBC shells)
3. IAM: Meltsan Glue role(s); extend `dms-sm-role` for target secret
4. Glue connections (router + hist) + hourly job registered
5. DMS: Aurora target endpoint + CDC-only hist task (all columns, no full load)
6. CSV bucket if new
7. Alarms: DMS state, CDCLatency, Aurora storage/CPU, Glue failures

### Phase 2 — DBA

1. Confirm slot / publication for hist task
2. Fill secret values if new
3. Apply hist table DDL (full columns + PK) on DE Aurora; grants for DMS / Glue / other team
4. Explicit go-ahead: **start CDC before bulk**
5. Approve extract window / method for full hist

### Phase 3 — Start CDC (before bulk)

1. Start hist DMS CDC-only task
2. Verify I/U/D apply on DE Aurora
3. Record CDC start time / lag baseline

### Phase 4 — Full bulk (while CDC runs)

1. Extract full `sp_ord_pago_hist` from Enlace (all columns)
2. Load DE Aurora with `ON CONFLICT DO NOTHING`
3. **Do not** stop CDC
4. Reconcile deletes and counts by `fecha_operacion`

### Phase 5 — Hourly processing + cutover

1. Glue hourly in mx-prod: JDBC router (day + refs) + JDBC DE Aurora (hist); R1–R4; tracking; CSV to mx-prod Meltsan bucket
2. Dual-run vs `pld_ordenes_dia` (counts / column parity; no row-level PII export)
3. Cutover Meltsan when signed off (layout 1.1 first if needed, then 1.2)
4. Enable other-team read when ready

---

## 6. Related docs

| Doc | Role |
|---|---|
| [10](10-interim-mx-prod-dms.md) | Interim architecture and decisions |
| [09](09-aurora-router-probe.md) | What is already on the router |
| [05](05-open-questions.md) | Open / closed questions (Debezium path still separate) |
| [08](08-handoff-capture.md) | Debezium DataLake handoff (longer term) |
| [`poc-dms-iceberg/`](../poc-dms-iceberg/) | Offline proof of deferred Hist A path |
| [diagrams/interim-mx-prod-dms.drawio](diagrams/interim-mx-prod-dms.drawio) | Share with DBA / Infra |
