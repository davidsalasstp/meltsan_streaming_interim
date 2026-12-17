# Terragrunt unit sketches (stp-infra-live)

Base path: `stp/datalake-ou/datalake/us-east-1/aws-datalake-1/` unless noted. Patterns copy existing meltsan Glue/S3 units and staging `msk/router` shape, with **IAM + TLS** (do not copy staging PLAINTEXT / unauthenticated).

Connector property maps are generated in this repo: run `python3 scripts/build_connectors.py` and paste the non-comment keys into `connector_configuration` (or load from a committed properties file in the unit). Placeholders `<PROD_SPEI_HOST>` become Terraform variables once Q11 answers.

## `msk/meltsan/terragrunt.hcl`

```hcl
terraform {
  source = "tfr:///terraform-aws-modules/msk-kafka-cluster/aws?version=2.13.0"
}

# deps: vpc, security-group/msk-meltsan, optional kms/msk-meltsan

inputs = {
  name                       = "stp-datalake-us-east-1-msk-meltsan"
  kafka_version              = "3.9.x"
  number_of_broker_nodes     = 3
  broker_node_client_subnets = dependency.vpc.outputs.private_subnets
  broker_node_instance_type  = "kafka.m7g.large"
  broker_node_security_groups = [dependency.sg.outputs.security_group_id]
  broker_node_storage_info = { ebs_storage_info = { volume_size = 250 } } # raise after Q16

  configuration_server_properties = {
    "auto.create.topics.enable" = "false"
    "min.insync.replicas"       = "2"
    "default.replication.factor" = "3"
    "num.partitions"            = "12"
  }

  client_authentication = {
    unauthenticated = false
    sasl = { iam = true, scram = false }
  }
  encryption_in_transit_client_broker = "TLS"
  encryption_in_transit_in_cluster    = true
}
```

## `security-group/msk-meltsan` and `mskc-meltsan`

Public module `terraform-aws-modules/security-group/aws` 5.1.x.

- MSK: ingress 9098 (IAM) from `mskc-meltsan` SG; egress as needed.
- MSKC: egress 5432 to on-prem (or SG rule once host known), egress to MSK 9098, HTTPS to AWS APIs / Secrets Manager / Glue / S3 (prefer VPC endpoints where they exist).

## `secrets-manager/applications/dbz-spei-meltsan`

Mirror [`glue-meltsan-pld-ordenes`](file:///home/davidsalas/Proyectos/stp-infra-live/stp/datalake-ou/datalake/us-east-1/aws-datalake-1/secrets-manager/applications/glue-meltsan-pld-ordenes/terragrunt.hcl):

```hcl
name = "stp-datalake-sm-dbz-spei-meltsan"
ignore_secret_changes = true
secret_string = jsonencode({
  username = "FILL_IN_OUT_OF_BAND"
  password = "FILL_IN_OUT_OF_BAND"
})
```

## `glue/catalog/database/meltsan-cdc-raw`

Module: `stp-infra-modules//modules/glue/catalog/database`.

```hcl
inputs = {
  name         = "meltsan_cdc_raw"
  description  = "Meltsan CDC raw change events from Iceberg sink"
  location_uri = "s3://stp-datalake-us-east-1-s3-meltsan/cdc-raw/"
}
```

Tables are created by the Iceberg sink (`auto-create-enabled=true`).

## `msk-connect/worker-config/meltsan`

Module: `modules/msk-connect/worker-configuration`.  
`properties_file_content` = contents of [`connectors/worker-config.properties`](../../connectors/worker-config.properties).

Name: `stp-datalake-mskc-worker-meltsan`.

## `msk-connect/plugin/*`

| Unit | Name | S3 key (example) |
|---|---|---|
| `debezium-postgres` | `stp-datalake-mskc-plugin-debezium-postgres` | `plugins/debezium-postgres-3.x.zip` |
| `iceberg-sink` | `stp-datalake-mskc-plugin-iceberg-sink` | `plugins/iceberg-kafka-connect-aws.zip` |

## `msk-connect/connector/dbz-spei-meltsan`

- Name: `stp-datalake-mskc-dbz-spei-meltsan`
- Capacity: provisioned, 1 MCU, 1 worker
- Role: `stp-datalake-role-mskc-dbz-spei-meltsan`
- Config: keys from [`connectors/dbz-spei-meltsan.properties`](../../connectors/dbz-spei-meltsan.properties)
- Subnets: VPC private; SG: `mskc-meltsan`
- Bootstrap: MSK IAM bootstrap string from `msk/meltsan` output

## `msk-connect/connector/iceberg-meltsan`

- Name: `stp-datalake-mskc-iceberg-meltsan`
- Capacity: autoscaling 1–2 workers, 1 MCU
- Role: `stp-datalake-role-mskc-iceberg-meltsan` (MSK read, S3 `cdc-raw/*`, Glue `meltsan_cdc_raw`)
- Config: [`connectors/iceberg-sink-meltsan.properties`](../../connectors/iceberg-sink-meltsan.properties)

## `global/iam/role/mskc-dbz-spei-meltsan` and `mskc-iceberg-meltsan`

Trust: `kafkaconnect.amazonaws.com`.  
Debezium: MSK connect/write (topics `meltsan.spei.*`, `__amazon_msk_connect_*`), Secrets Manager get on `stp-datalake-sm-dbz-spei-meltsan`, CloudWatch logs, optional S3 for plugin if needed.  
Iceberg: MSK read (`meltsan.spei.*`, control topic), Glue catalog CRUD on `meltsan_cdc_raw`, S3 read/write on meltsan bucket `cdc-raw/` prefix, CloudWatch logs.

## Edit: `vpc/route_tables/private_subnets`

Add one route once Q11 provides the CIDR (host `/32` or subnet):

```hcl
{
  destination = "<PROD_SPEI_CIDR>"   # from DBA / networking
  target      = local.env_variables.locals.network_tgw_id  # tgw-02a93f2c15723f132
}
```

Today the unit only has `10.5.150.4/32` and `10.148.0.0/16`. Networking must also add the reverse path on the hub-dc TGW.
