# Capture-phase resource checklist

Owners tick as units land. Profile for read-only checks: `886623862477_sysAdmins`.

## AWS resources to create

| # | Service | Name | Notes |
|---|---|---|---|
| 1 | S3 | `stp-datalake-us-east-1-s3-mskc-plugins` | Plugin zips; CMK optional |
| 2 | SG | `stp-datalake-sg-msk-meltsan` | Brokers |
| 3 | SG | `stp-datalake-sg-mskc-meltsan` | Connect ENIs |
| 4 | IAM role | `stp-datalake-role-mskc-dbz-spei-meltsan` | Debezium execution |
| 5 | IAM role | `stp-datalake-role-mskc-iceberg-meltsan` | Sink execution |
| 6 | Secrets Manager | `stp-datalake-sm-dbz-spei-meltsan` | `username` / `password` out of band |
| 7 | MSK | `stp-datalake-us-east-1-msk-meltsan` | 3× `kafka.m7g.large`, IAM+TLS |
| 8 | MSK Connect plugin | Debezium PostgreSQL + config providers | |
| 9 | MSK Connect plugin | Iceberg sink + AWS bundle | |
| 10 | MSK Connect worker config | `stp-datalake-mskc-worker-meltsan` | |
| 11 | Glue database | `meltsan_cdc_raw` | Warehouse under meltsan S3 `cdc-raw/` |
| 12 | MSK Connect connector | `stp-datalake-mskc-dbz-spei-meltsan` | After network + secret |
| 13 | MSK Connect connector | `stp-datalake-mskc-iceberg-meltsan` | After Debezium topics exist or concurrently |
| 14 | CloudWatch alarms | Connector `FAILED`; optional slot-lag metric from DBA side | |
| 15 | VPC routes | Prod SPEI via TGW | Edit existing private route tables |
| 16 | TGW / firewall / `pg_hba` | Networking + DBA | Outside DataLake account |

## Reuse (do not recreate)

| Resource | Status |
|---|---|
| VPC `stp-datalake-us-east-1-vpc` | Exists |
| TGW attachment hub-dc | Exists |
| S3 `stp-datalake-us-east-1-s3-meltsan` | Exists (v1 delivery); use prefix `cdc-raw/` |
| Meltsan Glue jobs v1 | Unchanged until Job 1/2 phase |

## Not in this phase

- SICLI connector / secret / routes  
- Glue database `meltsan_cdc`  
- Glue jobs `cdc_materialize`, `pld_ordenes_hourly_etl` 1.2  
- Multi-VPC / Meltsan Kafka consumer  
