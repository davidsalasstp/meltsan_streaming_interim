# 15. Request: DataLake staging account (Meltsan CDC PoC)

**Audience:** Identity / Cloud Foundations / Infra (account vending), Networking (optional later)  
**Requester:** Data Engineering (Meltsan ETL 1.2 / CDC)  
**Date:** 2026-12-01  
**Related:** [13](13-justificacion-debezium-msk.md) (justificación), [12](12-datalake-mx-debezium-asks.md) (prod path), [03](03-cdc-design.md) (diseño)

## 1. Why a separate account

We need an **isolated** environment to prove Debezium on Amazon MSK Connect → MSK → Iceberg (and related Glue) with **synthetic data only**, without touching:

- Production DataLake `886623862477` (Meltsan jobs, buckets, VPC `10.151.0.0/16`)
- Production `992886031090` / `mx-central-1`
- Enlace Financiero (no prod/pre-prod DB connectivity in phase 1 of this staging account)
- Existing security groups, route tables, or Meltsan S3 prefixes

A sibling **DataLake staging** account keeps org SSO/billing/IaC patterns while guaranteeing blast-radius isolation. Personal AWS is a fallback only if this request is declined or delayed.

## 2. Account identity (proposed)

| Item | Proposal | Notes |
|---|---|---|
| Purpose | Meltsan CDC / lake staging and PoC | Not a copy of prod Meltsan delivery |
| Suggested name / alias | `stp-datalake-staging` / `aws-datalake-staging-1` | Align with Control Tower naming |
| OU | Prefer **datalake-ou** (sibling of prod DataLake) | Alternative: staging-ou if Foundations prefers; say which |
| Env key in `stp-infra-live` | `stp/datalake-ou/datalake-staging/...` or equivalent | Owners choose path |
| Primary region (PoC) | **`us-east-1`** | Matches existing DataLake skillset and MSK availability |
| Secondary region (later) | `mx-central-1` optional | Only after prod path is ready; not required to open the account |
| Email / root | Per Foundations standard | — |
| Cost center / tags | `Project=meltsan-cdc`, `Environment=staging`, `Owner=data-engineering` | Apply org tag policy |

**Do not** reuse account ID `886623862477`.

## 3. What Foundations should provision (day 0)

Minimum viable **landing zone** so DE/Infra can deploy PoC units via Terragrunt afterward.

### 3.1 Org / IAM / access

| Capability | Requirement |
|---|---|
| AWS Organizations member | Yes, under chosen OU |
| Control Tower / baseline | Same baseline as other workload accounts (CloudTrail, Config, guardrails) |
| SSO permission sets | At least: **`sysAdmins`** (or DataLake-equivalent admin for this account only) + a **read-only** set for auditors |
| Break-glass / root | Foundations standard |
| SCPs | Allow MSK, MSK Connect, EC2/VPC, IAM roles (PassRole for Connect), S3, Secrets Manager, Glue, KMS, CloudWatch Logs, CloudWatch Alarms. Deny production cross-account write by default |
| Terraform state | New state prefix/bucket access for this account (same pattern as `stp-datalake-terraform-state` but scoped) |

### 3.2 Network (isolated by default)

| Capability | Requirement |
|---|---|
| VPC | **New** VPC in `us-east-1`, **not** CIDR `10.151.0.0/16` (prod DataLake). Suggest a free RFC1918 block assigned by Networking (e.g. dedicated `/16` or `/20` from the staging pool) |
| Subnets | 3 AZs: public (optional) + **private** for MSK / MSK Connect ENIs |
| NAT | NAT (or org standard egress) so Connect can pull plugins / reach AWS APIs; or VPC endpoints below |
| VPC endpoints (preferred) | S3, Secrets Manager, Glue, STS, CloudWatch Logs, (optional) kafka / kafkaconnect as available |
| Internet / TGW | **No** TGW attachment to hub-dc / Enlace / prod VPCs on day 0 |
| Connectivity to Enlace | **Out of scope** for staging PoC phase 1 (synthetic Postgres in-account) |
| Optional later | Attachment only to a **lab/pre-prod** SPEI host if DBA approves — separate ticket |

### 3.3 Security baseline

| Capability | Requirement |
|---|---|
| Default SG | Deny-all except what IaC opens |
| KMS | Account CMK for S3/Secrets/MSK (or org shared key pattern for staging) |
| Secrets | Secrets Manager enabled; **no** prod secret replication |
| GuardDuty / Security Hub | Org standard enrollment |

### 3.4 Quotas (request raise if defaults are low)

| Service | Suggested floor for PoC |
|---|---|
| MSK | 1 cluster (3 brokers) |
| MSK Connect | ≥ 2 connectors, custom plugins enabled |
| VPC ENIs / EIPs | Headroom for Connect workers + NAT |
| Glue | Concurrent jobs small (G.1X) |

## 4. What DE / Infra will deploy *after* the account exists (not day-0 Foundations)

These are **not** required in the account-vending ticket itself; list them so Foundations sizes SCPs/quotas correctly.

| Stack piece | Purpose |
|---|---|
| Amazon MSK (IAM + TLS) | Kafka bus for PoC |
| MSK Connect + Debezium PostgreSQL plugin | CDC from **in-account synthetic** Aurora/RDS Postgres or EC2 Postgres |
| MSK Connect Iceberg sink (optional in PoC) | Land change events in S3/Iceberg |
| S3 buckets | Plugins, Iceberg warehouse, logs (names `stp-datalake-staging-us-east-1-s3-*`) |
| Glue database | e.g. `meltsan_cdc_raw_staging` |
| IAM roles | `stp-datalake-staging-role-mskc-*` |
| Synthetic source DB | Small Postgres with `sp_ord_pago_hist`-shaped table; **synthetic PII only** |
| CloudWatch alarms | Connector state |

Naming: `stp-datalake-staging-us-east-1-<svc>-<name>` (hyphens; no em dashes).

## 5. Explicit non-goals (phase 1)

- No read/write to prod Meltsan buckets or Glue DBs in `886623862477`
- No DMS tasks, no DE Aurora prod hist
- No production Enlace slot / publication
- No Meltsan consumer CSV cutover
- No Databricks / v2 streaming stack

## 6. Data classification

| Data | Rule |
|---|---|
| Content | **Synthetic only** (generated names, RFC/CURP-like fakes, fake accounts) |
| Prod-like volume | Optional small hist sample (MBs–low GBs), not ~216 GB |
| Retention | Short; account may be wiped after PoC sign-off |

## 7. Success criteria for this account request

1. New account ID issued; SSO `sysAdmins` (or agreed set) can assume into it in `us-east-1`.  
2. Empty VPC with private subnets + egress/endpoints; **no** routes to Enlace/prod.  
3. SCPs allow create of MSK, MSK Connect custom plugin, Glue DB, S3, Secrets, IAM roles used by Connect.  
4. IaC path agreed under `stp-infra-live` for this account.  
5. Confirmed: **zero** dependency on resources in `886623862477` for the PoC path.

## 8. Rough cost (order of magnitude, PoC)

While PoC runs (assume 2–4 weeks, then tear down or idle):

| Item | Ballpark |
|---|---|
| MSK 3× small brokers | Dominant cost (often hundreds USD/month if left on) |
| MSK Connect 1–2 MCU | Lower tens–low hundreds USD/month |
| NAT / endpoints / S3 / small RDS | Tens USD/month |

Ask Foundations for a **budget tag** and approval to stop/destroy MSK when idle.

## 9. Owners and next tickets (after account lands)

| Owner | Next |
|---|---|
| Foundations | Account + SSO + baseline + VPC CIDR assignment |
| Infra / DE | Terragrunt units for MSK Connect PoC in this account |
| Networking | Only if later attaching lab SPEI (separate RFC) |
| DBA | No action for phase 1 synthetic; lab SPEI only if phase 2 |

## 10. One-paragraph ask (paste into ticket / email)

> Solicitamos la creación de una cuenta **DataLake staging** (propuesta: `stp-datalake-staging` / `aws-datalake-staging-1`) en el OU de DataLake (o el OU que Foundations indique), región primaria **us-east-1**, para un PoC aislado de **Debezium en MSK Connect → MSK → Iceberg/Glue** con **datos sintéticos**. La cuenta no debe compartir VPC, security groups ni buckets con DataLake productivo `886623862477`, ni conectividad a Enlace/producción en la fase 1. Requerimos baseline Control Tower, SSO equivalente a sysAdmins (solo esta cuenta), VPC nueva con CIDR distinto de `10.151.0.0/16`, subnets privadas, egress o VPC endpoints, SCPs que permitan MSK/MSK Connect/Glue/S3/Secrets/IAM PassRole, y cupos mínimos de MSK Connect. El despliegue de MSK/conectores lo hará Data Engineering/Infra vía `stp-infra-live` después de entregada la cuenta.

---

## Revision

| Date | Change |
|---|---|
| 2026-12-01 | Initial request spec (isolated staging account for Meltsan CDC PoC) |
