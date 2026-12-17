# Infra proposals for Meltsan CDC capture (SPEI-only)

**Proposal only.** Nothing here is applied from this repository. Owners copy units into:

- `stp-infra-modules` (new `modules/msk-connect/*`)
- `stp-datalake-ou/.../aws-datalake-1/` under `stp-infra-live`

Account `886623862477`, region `us-east-1`. Naming: `stp-datalake-us-east-1-<svc>-<name>`, roles `stp-datalake-role-<name>`, secrets `stp-datalake-sm-<name>`. No em dashes in AWS names or descriptions.

## Scope (capture phase)

MSK + Debezium SPEI + Iceberg sink → Glue `meltsan_cdc_raw`. No SICLI. No Job 1 / Job 2 units yet.

## Proposed `stp-infra-live` paths

```
stp/datalake-ou/datalake/
  global/iam/role/mskc-dbz-spei-meltsan/
  global/iam/role/mskc-iceberg-meltsan/
  us-east-1/aws-datalake-1/
    kms/msk-meltsan/                         # optional dedicated CMK; else reuse datalake pattern
    s3/mskc-plugins/                         # plugin zips for custom plugins
    security-group/msk-meltsan/
    security-group/mskc-meltsan/
    secrets-manager/applications/dbz-spei-meltsan/
    msk/meltsan/
    msk-connect/plugin/debezium-postgres/
    msk-connect/plugin/iceberg-sink/
    msk-connect/worker-config/meltsan/
    msk-connect/connector/dbz-spei-meltsan/
    msk-connect/connector/iceberg-meltsan/
    glue/catalog/database/meltsan-cdc-raw/
    vpc/route_tables/private_subnets/        # EDIT existing unit: add prod SPEI CIDR
```

Networking TGW routes (account `102504185242`) stay owned by networking; request separately once Q11 answers the host/CIDR.

## Apply order

1. KMS (if new) → S3 plugins bucket → security groups → IAM roles → secret shell  
2. MSK cluster  
3. Custom plugins (upload zips to S3 first) → worker configuration  
4. Glue database `meltsan_cdc_raw`  
5. Network routes (after Q11) + secret values out of band  
6. Debezium connector → Iceberg sink connector  
7. Alarms (connector state, optional CloudWatch on Connect)

Detail: [../08-handoff-capture.md](../08-handoff-capture.md).

## Files in this folder

| File | Purpose |
|---|---|
| [msk-connect-module.md](msk-connect-module.md) | New `stp-infra-modules` module sketch |
| [units.md](units.md) | Terragrunt unit sketches (inputs, dependencies, connector property sources) |
| [resources.md](resources.md) | Flat resource checklist for owners |
