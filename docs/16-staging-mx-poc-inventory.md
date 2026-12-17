# 16. Staging PoC inventory: `599790101024` / `mx-central-1`

**Date:** 2026-12-02  
**Profile used (read + permission smoke):** `599790101024_staging-MeltsanDeveloper`  
**Caller:** `AWSReservedSSO_staging-MeltsanDeveloper_145edf8eda39de32` / `david.salas@stpmex.com`  
**PoC intent:** Debezium → MSK → (Iceberg and/or JDBC) with **synthetic** data; hist **Aurora target** provisioned by another team; DE/Infra provision “everything else.”  
**Related:** [15](15-datalake-staging-account-request.md) (dedicated account ask — this PoC uses existing **org staging** instead). Identity ask E2E verify: [17](17-staging-meltsan-developer-iam-ask.md) (2026-12-11). Config lock for Infra: [18](18-staging-poc-config-lock.md) + [`connectors/staging-poc/`](../connectors/staging-poc/).

---

## 1. Verdict (short)

| Question | Answer |
|---|---|
| Can **you** (`staging-MeltsanDeveloper`) provision the PoC stack? | **No.** Role is Meltsan/Glue-oriented; MSK/MSK Connect/SG/IAM/Secrets/KMS/CreateBucket are missing or **explicitly denied**. |
| Is the account usable for the PoC? | **Yes**, if **Infra / a broader SSO set** creates resources in VPC `stp-stg` (`10.156.0.0/16`). |
| Must services be “enabled”? | **MSK and MSK Connect are available in `mx-central-1`** (MSK since 2025-05; MSK Connect since 2025-09). No region opt-in found; still confirm first create with Infra (quotas / SCPs). |
| Aurora hist | Present: `stp-staging-mx-central-1-spei-historica` (JDBC sink target in live PR). Other RDS (`maak`, `conciliacion`) unrelated. |

---

## 2. What is already provisioned (`mx-central-1`)

### 2.1 Network

| Resource | Detail |
|---|---|
| VPC | `vpc-0ef4ee16b2800b5c2` **`stp-stg`** — CIDR **`10.156.0.0/16`** |
| Private subnets | `10.156.0.0/20` (1a), `10.156.16.0/20` (1b), `10.156.32.0/20` (1c) |
| Public subnets | `10.156.48/52/56.0/22` (1a/1b/1c) |
| Default VPC | `172.31.0.0/16` (ignore for PoC) |
| TGW | Attachment present (`tgw-0ede834a21bf4299a`). **Private default route `0.0.0.0/0` → TGW** (not a NAT in-account). |
| SGs | EKS, SFTP Transfer, Istio, existing RDS SGs — **no** Meltsan CDC / MSK SGs yet |

IaC: `stp-infra-live/stp/staging-ou/staging/mx-central-1/aws-staging-1/` (TGW, SFTP, distribución S3, etc.). Meltsan CDC PoC units are in PR [stp-infra-live#1347](https://github.com/stpmex/stp-infra-live/pull/1347) (depends on modules [stp-infra-modules#104](https://github.com/stpmex/stp-infra-modules/pull/104)); see §8.

### 2.2 Data stores

| Resource | Detail |
|---|---|
| Aurora clusters | Hist: `stp-staging-mx-central-1-spei-historica` (other team). Synthetic source added in live PoC PR. |
| RDS instances | Also `rds-maak-stg-…`, `rds-conciliacion-stg-…` (unrelated) |
| Glue databases | Empty catalog before probe; see §6 accidental DB |

### 2.3 Streaming / lake (Meltsan CDC)

| Resource | Detail |
|---|---|
| MSK | Unknown (no `kafka:List*` permission). Treat as **not deployed** for Meltsan until Infra confirms. |
| MSK Connect | Unknown (no `kafkaconnect:List*`). Treat as **absent**. |
| Meltsan S3 in **`mx-central-1`** | **No** `*meltsan*` bucket in this region |
| Meltsan S3 in **`us-east-1`** (same account) | Exists: `stp-staging-us-east-1-s3-meltsan`, `-archivos`, `-backups`, `-entrega` — **do not reuse for mx PoC warehouse** without an explicit decision |

### 2.4 Important: not an empty sandbox

This is the **shared staging account** (EKS, SFTP, Maak, etc.). PoC must use **dedicated names/SGs/prefixes** (`…-meltsan-cdc-poc-…`) and must not alter shared TGW/EKS SGs without Infra.

---

## 3. What `staging-MeltsanDeveloper` can and cannot do

Policy: single inline `AwsSSOInlinePolicy` (no managed Admin).

### 3.1 Allowed (relevant)

| Area | Capability |
|---|---|
| Glue | Create/Update jobs, crawlers, **databases/tables**, connections, start job runs (no DeleteDatabase) |
| S3 | List buckets; **Get/PutObject** (no CreateBucket; DeleteObject **denied**) |
| Athena | Query |
| EC2/VPC | **Describe*** only (VPC, subnets, SG, TGW, …) |
| RDS | **Describe*** only |
| IAM | Read role/policy metadata only |
| Logs / CW | Read metrics/logs |
| SSM | Session Manager style APIs |

### 3.2 Denied or absent (blockers for “provision everything else”)

| Need for PoC | Status on this role |
|---|---|
| `kafka:*` / `kafkaconnect:*` | **Absent** |
| `ec2:CreateSecurityGroup` / authorize ingress | **Absent** |
| `iam:CreateRole`, `iam:PassRole`, attach policies | **Explicit Deny** (`ExplicitDenyDestructiveActions`) |
| `s3:CreateBucket` | **Absent** |
| `secretsmanager:*` | **Absent** |
| `kms:*` | **Absent** |
| `rds:CreateDBCluster` / modify SG on Aurora | **Absent** (Describe only) |
| `logs:CreateLogGroup` | Not in allow list (Connect often needs log delivery setup via Infra) |
| Glue `DeleteDatabase` | **Explicit deny** / not allowed |

**Conclusion:** MeltsanDeveloper can run Glue jobs and write objects to **existing** buckets once Infra creates them and roles. It **cannot** stand up MSK, Connect, SGs, IAM roles, secret shells, or new buckets.

---

## 4. Service enablement / regional readiness

| Service | `mx-central-1` | Action |
|---|---|---|
| Amazon MSK | Available (announced 2025-05) | Infra: first cluster create; check quotas/SCPs |
| Amazon MSK Connect | Available (announced 2025-09) | Infra: custom plugins + connectors |
| Aurora PostgreSQL | Available (other team) | Hist target |
| Glue / S3 / Secrets / KMS | Standard | Create in-region resources for PoC |

Optional Foundations check: account-level **service quota** for MSK brokers / MSK Connect MCUs in `mx-central-1` (this role cannot call `service-quotas`).

---

## 5. IAM / Infra requests (paste-friendly)

### 5.1 Who should provision

Prefer **Infra via `stp-infra-live`** (or SSO `sysAdmins` / staging admin set) — **not** expanding MeltsanDeveloper to full admin unless Identity agrees.

### 5.2 Permission set options

**Option A (recommended):** Infra applies Terragrunt; leave MeltsanDeveloper as-is; add only:

- `kafka:Describe*`, `kafka:Get*`, `kafka:List*`
- `kafkaconnect:Describe*`, `List*`, `Get*`
- `secretsmanager:GetSecretValue` on PoC secret ARNs only (if jobs need it; prefer Glue connection / no workstation GetSecretValue)
- `rds:Describe*` already present; add connect via SG + secret for Glue JDBC if needed
- S3 R/W on **new** `stp-staging-mx-central-1-s3-meltsan-cdc-poc` prefix/bucket
- `ec2:CreateNetworkInterface` is **not** needed on human role if Connect service role owns ENIs

**Option B:** New SSO set `staging-MeltsanCdcAdmin` (or extend MeltsanDeveloper) with create rights for PoC resources **and** remove/narrow the Deny on `PassRole` for MSK Connect service principals only — Identity must review; current Deny blocks Connect setup by this role.

### 5.3 Resources to request Infra to create (everything except Aurora hist)

| # | Resource | Suggested name / note |
|---|---|---|
| 1 | S3 bucket (mx-central-1) | `stp-staging-mx-central-1-s3-meltsan-cdc-poc` (plugins + Iceberg/raw + scripts) |
| 2 | KMS key (or reuse staging pattern) | Encrypt bucket + secrets + MSK |
| 3 | Secrets Manager shells | Debezium source user; JDBC sink → hist Aurora (values out of band) |
| 4 | Security groups | `…-sg-msk-meltsan-cdc-poc`, `…-sg-mskc-meltsan-cdc-poc`; rules: Connect→MSK 9098; Connect→synthetic PG + hist Aurora 5432; optional Glue ENI later |
| 5 | IAM roles | MSK Connect Debezium + Iceberg/JDBC sink (+ `PassRole` for whoever creates connectors) |
| 6 | MSK cluster | Small 3-AZ in private `stp-stg` subnets; IAM auth + TLS |
| 7 | MSK Connect | Custom plugins (Debezium PG, Iceberg and/or JDBC sink), worker config, connectors |
| 8 | Glue database | e.g. `meltsan_cdc_raw_poc` (or MeltsanDeveloper creates after bucket exists) |
| 9 | Synthetic **source** Postgres | Separate from hist Aurora (RDS/Aurora small) with synthetic `sp_ord_pago_hist`-shaped table — **or** agree source = local Docker only and only sink to staging Aurora |
| 10 | CloudWatch log groups / alarms | Connector state |

**Coordinate with Aurora team:** hist cluster in `stp-stg` private subnets; SG allow from MSK Connect SG (+ Glue if JDBC from Glue); endpoint + secret ARN shared to DE.

### 5.4 Networking asks (if Debezium source is in-account only)

Phase 1 PoC with **in-VPC synthetic Postgres** needs **no** Enlace/`pg_hba`. Private egress via TGW must allow AWS API access for Connect (or add VPC endpoints: S3, STS, Secrets, Glue, logs). Confirm with Networking that TGW egress path is enough for MSK Connect control plane + plugin S3.

---

## 6. Housekeeping

During permission smoke tests this session created Glue database:

- **`meltsan_cdc_poc_probe_do_not_use`** in `mx-central-1`

`staging-MeltsanDeveloper` **cannot** `glue:DeleteDatabase`. Please ask Infra/admin to **delete** it.

---

## 7. Suggested next steps

1. Review / merge modules PR [#104](https://github.com/stpmex/stp-infra-modules/pull/104), then live PR [#1347](https://github.com/stpmex/stp-infra-live/pull/1347) (or pin live to the modules branch during review).  
2. Infra confirms MSK/MSK Connect first create in this account/region (quota/SCP) and applies units per `msk-connect/README.md`.  
3. Fill secret shells out of band; DBA/DE run synthetic DDL + publication/slot on source.  
4. Upload plugin ZIPs before MSK Connect plugin units.  
5. After stack is up: MeltsanDeveloper runs Glue validation against the PoC warehouse.

---

## 8. IaC PRs and unit tree (2026-12-08)

| Repo | PR | Branch |
|---|---|---|
| `stp-infra-modules` | [#104](https://github.com/stpmex/stp-infra-modules/pull/104) | `feat/msk-connect-modules` |
| `stp-infra-live` | [#1347](https://github.com/stpmex/stp-infra-live/pull/1347) | `feat/staging-mx-meltsan-cdc-poc` |

Unit tree under `stp/staging-ou/staging/`:

```
global/iam/policy/mskc-{dbz-spei-cdc-poc,jdbc-spei-historica,iceberg-meltsan-cdc-poc}/
global/iam/role/mskc-{dbz-spei-cdc-poc,jdbc-spei-historica,iceberg-meltsan-cdc-poc}/
mx-central-1/aws-staging-1/
  meltsan-cdc-poc.hcl
  kms/meltsan-cdc-poc/
  s3/meltsan-cdc-poc/
  security-group/{spei-cdc-source,mskc-meltsan-cdc-poc,msk-meltsan-cdc-poc}/
  cloudwatch/log-group/mskc-meltsan-cdc-poc/
  secrets-manager/applications/{dbz-spei-cdc-poc,jdbc-spei-historica}/
  rds/spei-cdc-source/
  msk/meltsan-cdc-poc/
  glue/database/meltsan-cdc-raw-poc/
  msk-connect/
    README.md
    plugin/{debezium-postgres,jdbc-sink,iceberg-sink}/
    worker-config/meltsan-cdc-poc/
    connector/{dbz-spei-cdc-poc,jdbc-spei-historica,iceberg-meltsan-cdc-poc}/
```

Landing: JDBC → existing `stp-staging-mx-central-1-spei-historica`; Iceberg → new S3/Glue warehouse. Source is synthetic Aurora in the same IaC (no Enlace).

---

## 9. Verification log (2026-12-16 / 2026-12-17)

Synthetic source `spei_poc` on `stp-staging-mx-central-1-spei-cdc-source`. Bastion `i-012e7d54609b3eb37` (SSM). Bootstrap: [`db/02_spei_poc_staging_bootstrap.sql`](../db/02_spei_poc_staging_bootstrap.sql).

| Step | Result |
|---|---|
| Bootstrap DDL + publication `dbz_meltsan_poc_hist` + slot | OK (slot must run **outside** a write transaction; fixed in `02`) |
| Debezium `…-mskc-dbz-spei-cdc-poc` | RUNNING; `snapshot.mode=no_data`; `publication.autocreate.mode=disabled` |
| Topic `meltsan.poc.spei.public.sp_ord_pago_hist` | Created after live INSERT `id=3` (seed `id` 1–2 missed by design) |
| JDBC secret `…-sm-jdbc-spei-historica` | Was `FILL_IN_*` password; reset `meltsan_cdc_sink` + secret on hist (2026-12-17) |
| JDBC sink | **Verified** `POCTRACK0006/7/8` then monto cutover `POCTRACK0009` (`monto=999.99`). Config: secret fill; JSON `schemas.enable=true`; `pk.mode=record_value`; `fields.whitelist` includes `monto` on topic `meltsan.poc.spei.v2.public.sp_ord_pago_hist` |
| Iceberg sink | Plugin **v4** OK for GlueCatalog. Needed `kafka-cluster:DescribeTransactionalId` + `AlterTransactionalId` on sink role. **Verified** Glue `meltsan_cdc_raw_poc.sp_ord_pago_hist` + parquet for CDC `id=3` (`POCTRACK0003`); topics bumped to `…v2…` with Debezium |
| Monto cutover | 2026-12-17: `topic.prefix=meltsan.poc.spei.v2` + whitelist `monto`; see [18](18-staging-poc-config-lock.md) §4 and [`db/04`](../db/04_spei_poc_monto_cutover_insert.sql) |
| Bastion S3 bootstrap pull | Failed until KMS key policy allowed bastion role Decrypt on PoC CMK |
| Day-2 IAM | Ticket text ready in [17](17-staging-meltsan-developer-iam-ask.md); P1 applied, P2 Glue UDF carve-out still with Identity |
| Config lock | [18](18-staging-poc-config-lock.md) — TG deltas + `monto` cutover; do not re-apply pre-PoC HCL without those changes |

**Incremental snapshot (seed backfill):** after Debezium is RUNNING, insert into `public.debezium_signal` (see [`db/03_spei_poc_incremental_snapshot.sql`](../db/03_spei_poc_incremental_snapshot.sql)).

**MSK Connect note:** updating `plugins/*.zip` in S3 does **not** refresh an existing custom plugin; create a new plugin name/revision and point the connector at it.

---

## Revision

| Date | Change |
|---|---|
| 2026-12-02 | Initial inventory and IAM gap analysis for staging Meltsan CDC PoC |
| 2026-12-08 | Linked modules #104 + live #1347; documented PoC unit tree |
| 2026-12-17 | §9 verification log: bootstrap, Debezium, JDBC secret, Iceberg plugin v4 |
| 2026-12-17 | Linked [18](18-staging-poc-config-lock.md); dual landing verified |
