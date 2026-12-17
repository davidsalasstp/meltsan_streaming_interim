# 07. AWS inventory (DataLake, read-only)

Checked 2026-11-09 with profile `886623862477_sysAdmins`, region `us-east-1`. No creates or updates.

Caller: `assumed-role/AWSReservedSSO_sysAdmins_.../david.salas@stpmex.com` on account `886623862477`.

## Findings

| Item | Result | Gap for capture |
|---|---|---|
| MSK clusters (`kafka list-clusters-v2`) | **None** | Create `stp-datalake-us-east-1-msk-meltsan` |
| MSK Connect connectors | **None** | Create Debezium SPEI + Iceberg sink |
| S3 `stp-datalake-us-east-1-s3-meltsan` | **Exists** (`us-east-1`) | Reuse; prefix `cdc-raw/` currently empty (`KeyCount=0`) |
| Glue DBs containing meltsan/spei | `meltsan-hist`, `spei2-dwh`, `spei_pld_db` | **No** `meltsan_cdc_raw` yet |
| Private route tables (a/b/c) | TGW routes: `10.5.150.4/32`, `10.148.0.0/16` via `tgw-02a93f2c15723f132`; local `10.151.0.0/16` | **No** route to production SPEI host (Q11/Q15) |
| Secret `stp-datalake-sm-dbz-spei-meltsan` | Not confirmed in this pass (Secrets Manager list timed out / incomplete) | Create shell secret; fill out of band |
| Plugin bucket / custom plugins | Not present as named meltsan CDC stack | Create with IaC |

## Confirmed reuse

- VPC private subnets and hub-dc TGW attachment already used by existing routes.
- Meltsan delivery bucket is the right warehouse target for `cdc-raw/`.
- `spei_pld_db` remains for v1 tracking; do not confuse with `meltsan_cdc_raw`.

## Implication

Capture stack is greenfield in this account: every row in [infra/resources.md](infra/resources.md) except the VPC, TGW attachment, and meltsan S3 bucket must still be deployed. Network to prod SPEI is blocked on Q11.
