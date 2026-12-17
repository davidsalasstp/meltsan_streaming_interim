# Proposed module: `modules/msk-connect` (stp-infra-modules)

No MSK Connect module exists today in `stp-infra-modules`. Add three thin wrappers so live units stay one resource each (same style as `glue/job/pyspark`).

Pin live units to a **tag** on `stp-infra-modules`, not floating `main` (v2 doc 09 guidance).

## Layout

```
modules/msk-connect/
  plugin/
    main.tf variables.tf outputs.tf
  worker-configuration/
    main.tf variables.tf outputs.tf
  connector/
    main.tf variables.tf outputs.tf
```

## `plugin`

```hcl
resource "aws_mskconnect_custom_plugin" "this" {
  name         = var.name
  content_type = "ZIP"
  description  = var.description

  location {
    s3 {
      bucket_arn = var.s3_bucket_arn
      file_key   = var.s3_file_key
    }
  }

  tags = var.tags
}
```

Outputs: `arn`, `latest_revision`, `name`.

Variables: `name`, `description`, `s3_bucket_arn`, `s3_file_key`, `tags`.

## `worker-configuration`

```hcl
resource "aws_mskconnect_worker_configuration" "this" {
  name                    = var.name
  description             = var.description
  properties_file_content = var.properties_file_content
}
```

Outputs: `arn`, `latest_revision`, `name`.

Source content for Meltsan: [`connectors/worker-config.properties`](../../connectors/worker-config.properties) (Secrets Manager config provider).

## `connector`

```hcl
resource "aws_mskconnect_connector" "this" {
  name                 = var.name
  description          = var.description
  kafkaconnect_version = var.kafkaconnect_version # e.g. "3.7.x"

  capacity {
    # provisioned OR autoscaling — choose via variables
    dynamic "provisioned_capacity" { ... }
    dynamic "autoscaling" { ... }
  }

  connector_configuration = var.connector_configuration # map(string)

  kafka_cluster {
    apache_kafka_cluster {
      bootstrap_servers = var.bootstrap_servers
      vpc {
        security_groups = var.security_group_ids
        subnets         = var.subnet_ids
      }
    }
  }

  kafka_cluster_client_authentication { authentication_type = "IAM" }
  kafka_cluster_encryption_in_transit { encryption_type = "TLS" }

  plugin {
    custom_plugin {
      arn      = var.plugin_arn
      revision = var.plugin_revision
    }
  }

  service_execution_role_arn = var.service_execution_role_arn

  worker_configuration {
    arn      = var.worker_configuration_arn
    revision = var.worker_configuration_revision
  }

  log_delivery {
    worker_log_delivery {
      cloudwatch_logs {
        enabled   = true
        log_group = var.log_group_name
      }
    }
  }

  tags = var.tags
}
```

## Plugins to package (out of band before apply)

| Plugin unit | Contents (verify versions in PoC) |
|---|---|
| `debezium-postgres` | Debezium PostgreSQL 3.x connector zip + [msk-config-providers](https://github.com/aws-samples/msk-config-providers) jar |
| `iceberg-sink` | Apache Iceberg Kafka Connect runtime + AWS bundle |

Upload zips to `s3://stp-datalake-us-east-1-s3-mskc-plugins/` (proposed bucket unit).
