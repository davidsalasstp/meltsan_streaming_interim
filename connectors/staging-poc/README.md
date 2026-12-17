# Staging PoC connector configs (`599790101024` / `mx-central-1`)

Proven settings from the Meltsan CDC staging PoC (2026-12-17).  
Canonical for recreate; Infra should mirror these in `stp-infra-live` (see [docs/18](../../docs/18-staging-poc-config-lock.md)).

Topic prefix is `meltsan.poc.spei.v2` after the monto cutover (`decimal.handling.mode=double` + JDBC whitelist includes `monto`).

| File | Connector |
|------|-----------|
| `dbz-spei-cdc-poc.properties` | `…-mskc-dbz-spei-cdc-poc` |
| `jdbc-spei-historica.properties` | `…-mskc-jdbc-spei-historica` |
| `iceberg-meltsan-cdc-poc.properties` | `…-mskc-iceberg-meltsan-cdc-poc` |
| `worker-meltsan-cdc-poc.properties` | Shared worker (secrets provider) |

Parent `connectors/*.properties` remain the **DataLake / prod-shaped** templates (14 tables, Meltsan column set). Do not overwrite them with PoC hist-only settings.
