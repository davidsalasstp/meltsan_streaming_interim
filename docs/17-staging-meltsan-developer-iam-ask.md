# 17. Identity ask: `staging-MeltsanDeveloper` — Meltsan CDC PoC (verify E2E)

**Audience:** Identity / SSO  
**Requester:** David Salas (`david.salas@stpmex.com`)  
**Date:** 2026-12-11 (redacción ticket)  
**Account:** `599790101024` (staging) · **Region:** `mx-central-1`  
**Permission set / rol:** `staging-MeltsanDeveloper` → `AWSReservedSSO_staging-MeltsanDeveloper_145edf8eda39de32`  
**Related:** [16](16-staging-mx-poc-inventory.md), `stp-infra-live` Meltsan CDC PoC (#1347, #1355, #1368, #1370)

Infra aplica Terragrunt. Esta solicitud es para que DE pueda **verificar y operar día 2** del PoC en un solo ciclo de IAM.

**Importante:** en la policy inline actual existe `Sid: ExplicitDenyDestructiveActions` con `Resource: "*"`. Un `Allow` **no anula** un `Deny`. Hay que **modificar el Deny** (carve-out) además de agregar Allows. Secrets Manager hoy no está en Deny; solo falta Allow.

Ya aplicados (Solicitud A): `MeltsanCdcPocPluginsS3List`, `MeltsanCdcPocPluginsS3ReadWrite`, `MeltsanCdcPocKmsForS3Upload`.

---

## Texto para ticket (copiar / pegar)

### Título
`[staging 599790101024] Ampliar staging-MeltsanDeveloper — verify E2E Meltsan CDC PoC + carve-out ExplicitDeny`

### Descripción

**Solicitante:** David Salas (`david.salas@stpmex.com`)  
**Cuenta:** `599790101024` (staging org)  
**Región principal:** `mx-central-1`  
**Permission set:** `staging-MeltsanDeveloper`  
**Rol ejemplo:** `arn:aws:sts::599790101024:assumed-role/AWSReservedSSO_staging-MeltsanDeveloper_145edf8eda39de32/david.salas@stpmex.com`  
**Proyecto:** PoC Meltsan CDC (Aurora sintético → Debezium → MSK → JDBC `spei-historica` + Iceberg). IaC en `stp-infra-live`.

#### Motivo
Tras el apply de Infra (#1347, #1355, #1368; Connect en #1370), DE necesita **verificar de punta a punta** sin un segundo ticket de IAM (el lead time es alto):

1. Secrets del PoC llenos (no placeholders `FILL_IN_*`) — Describe/Get/Put.
2. Estado de MSK y MSK Connect (plugins, worker, connectors).
3. Objetos S3 del bucket PoC (`plugins/`, `cdc-raw/`, etc.), incluyendo borrar ZIPs/objetos de prueba.
4. Logs/métricas de MSK Connect.
5. Parámetros RDS de logical replication en el source sintético.
6. Cleanup Glue de bases/jobs `meltsan*` (p. ej. `meltsan_cdc_poc_probe_do_not_use`).

#### Bloqueo actual (evidencia)
En `AwsSSOInlinePolicy`, el statement **`ExplicitDenyDestructiveActions`** niega entre otros:

- `s3:DeleteObject`, `s3:DeleteObjectVersion`
- `glue:DeleteDatabase`, `glue:DeleteTable`, `glue:DeleteJob`, `glue:DeleteCrawler`, …

con `"Resource": "*"`.  
**Regla IAM:** `Deny` gana a `Allow`. Si solo se agregan Allows, Delete S3/Glue del PoC **seguirá fallando**.

Secrets Manager **no** está en el Deny; falta Allow acotado a los dos secretos del PoC.  
MSK / MSK Connect: acciones ausentes (no Deny).

#### Pedido (dos partes obligatorias)

**Parte 1 — Agregar** los statements `Allow` del JSON (abajo).  
**Parte 2 — Modificar** `ExplicitDenyDestructiveActions`: sacar de ese Deny las acciones S3/Glue de borrado listadas y ponerlas en un Deny **nuevo** con `NotResource` hacia el bucket/Glue del PoC (JSON de carve-out abajo). Sin la Parte 2, la Parte 1 no habilita delete.

No solicitar: admin completo, `PassRole`/`CreateRole`, secretos master `rds!cluster-*`, otras cuentas (DataLake/prod).

Publication/slot Postgres (`dbz_meltsan_poc_hist`) se valida por SQL (red); no requiere IAM extra más allá de secrets/RDS describe.

---

## Parte 1 — JSON Allow (agregar al permission set)

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "MeltsanCdcPocS3BucketAll",
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket",
        "s3:GetBucketLocation",
        "s3:GetBucketVersioning",
        "s3:ListBucketMultipartUploads",
        "s3:ListBucketVersions"
      ],
      "Resource": "arn:aws:s3:::stp-staging-mx-central-1-s3-meltsan-cdc-poc"
    },
    {
      "Sid": "MeltsanCdcPocS3ObjectAll",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:GetObjectVersion",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:DeleteObjectVersion",
        "s3:AbortMultipartUpload",
        "s3:ListMultipartUploadParts"
      ],
      "Resource": "arn:aws:s3:::stp-staging-mx-central-1-s3-meltsan-cdc-poc/*"
    },
    {
      "Sid": "MeltsanCdcPocKmsKey",
      "Effect": "Allow",
      "Action": [
        "kms:Encrypt",
        "kms:Decrypt",
        "kms:ReEncrypt*",
        "kms:GenerateDataKey",
        "kms:GenerateDataKey*",
        "kms:DescribeKey"
      ],
      "Resource": "arn:aws:kms:mx-central-1:599790101024:key/13feb8c8-28a3-4956-8743-c3cc7dd7380a"
    },
    {
      "Sid": "MeltsanCdcPocKmsList",
      "Effect": "Allow",
      "Action": [
        "kms:ListAliases",
        "kms:ListKeys"
      ],
      "Resource": "*"
    },
    {
      "Sid": "MeltsanCdcPocSecrets",
      "Effect": "Allow",
      "Action": [
        "secretsmanager:DescribeSecret",
        "secretsmanager:GetSecretValue",
        "secretsmanager:PutSecretValue",
        "secretsmanager:UpdateSecret",
        "secretsmanager:GetResourcePolicy",
        "secretsmanager:ListSecretVersionIds"
      ],
      "Resource": [
        "arn:aws:secretsmanager:mx-central-1:599790101024:secret:stp-staging-mx-central-1-sm-dbz-spei-cdc-poc*",
        "arn:aws:secretsmanager:mx-central-1:599790101024:secret:stp-staging-mx-central-1-sm-jdbc-spei-historica*"
      ]
    },
    {
      "Sid": "MeltsanCdcPocSecretsList",
      "Effect": "Allow",
      "Action": [
        "secretsmanager:ListSecrets"
      ],
      "Resource": "*"
    },
    {
      "Sid": "MeltsanCdcPocMskRead",
      "Effect": "Allow",
      "Action": [
        "kafka:ListClusters",
        "kafka:ListClustersV2",
        "kafka:DescribeCluster",
        "kafka:DescribeClusterV2",
        "kafka:GetBootstrapBrokers",
        "kafka:ListNodes",
        "kafka:DescribeClusterOperation",
        "kafka:DescribeClusterOperationV2",
        "kafka:ListClusterOperations",
        "kafka:ListClusterOperationsV2",
        "kafka:ListTagsForResource",
        "kafka:ListConfigurations",
        "kafka:DescribeConfiguration",
        "kafka:DescribeConfigurationRevision",
        "kafka:GetCompatibleKafkaVersions",
        "kafka:ListKafkaVersions"
      ],
      "Resource": "*"
    },
    {
      "Sid": "MeltsanCdcPocMskConnectReadAndOperate",
      "Effect": "Allow",
      "Action": [
        "kafkaconnect:ListConnectors",
        "kafkaconnect:DescribeConnector",
        "kafkaconnect:ListCustomPlugins",
        "kafkaconnect:DescribeCustomPlugin",
        "kafkaconnect:ListWorkerConfigurations",
        "kafkaconnect:DescribeWorkerConfiguration",
        "kafkaconnect:ListTagsForResource",
        "kafkaconnect:UpdateConnector",
        "kafkaconnect:StopConnector",
        "kafkaconnect:StartConnector"
      ],
      "Resource": "*"
    },
    {
      "Sid": "MeltsanCdcPocLogsRead",
      "Effect": "Allow",
      "Action": [
        "logs:DescribeLogStreams",
        "logs:GetLogEvents",
        "logs:FilterLogEvents",
        "logs:StartQuery",
        "logs:GetQueryResults",
        "logs:StopQuery",
        "logs:GetLogGroupFields",
        "logs:GetLogRecord"
      ],
      "Resource": [
        "arn:aws:logs:mx-central-1:599790101024:log-group:/aws/msk/stp-staging-mx-central-1-msk-meltsan-cdc-poc:*",
        "arn:aws:logs:mx-central-1:599790101024:log-group:/aws/msk/stp-staging-mx-central-1-msk-meltsan-cdc-poc*",
        "arn:aws:logs:mx-central-1:599790101024:log-group:/aws/mskconnect/stp-staging-mx-central-1-mskc-meltsan-cdc-poc:*",
        "arn:aws:logs:mx-central-1:599790101024:log-group:/aws/mskconnect/stp-staging-mx-central-1-mskc-meltsan-cdc-poc*",
        "arn:aws:logs:mx-central-1:599790101024:log-group:/aws/mskconnect/*meltsan*:*",
        "arn:aws:logs:mx-central-1:599790101024:log-group:/aws/mskconnect/*spei*:*"
      ]
    },
    {
      "Sid": "MeltsanCdcPocLogsDescribeGroups",
      "Effect": "Allow",
      "Action": [
        "logs:DescribeLogGroups"
      ],
      "Resource": "*"
    },
    {
      "Sid": "MeltsanCdcPocCloudWatchMetrics",
      "Effect": "Allow",
      "Action": [
        "cloudwatch:GetMetricData",
        "cloudwatch:GetMetricStatistics",
        "cloudwatch:ListMetrics",
        "cloudwatch:DescribeAlarms"
      ],
      "Resource": "*"
    },
    {
      "Sid": "MeltsanCdcPocRdsParamsAndDescribe",
      "Effect": "Allow",
      "Action": [
        "rds:DescribeDBClusters",
        "rds:DescribeDBInstances",
        "rds:DescribeDBClusterParameters",
        "rds:DescribeDBParameters",
        "rds:DescribeDBClusterParameterGroups",
        "rds:DescribeDBParameterGroups",
        "rds:DescribeDBClusterEndpoints",
        "rds:DescribeDBSubnetGroups",
        "rds:ListTagsForResource",
        "rds:DescribeEvents",
        "rds:DescribeEventSubscriptions"
      ],
      "Resource": "*"
    },
    {
      "Sid": "MeltsanCdcPocGlueReadAndDelete",
      "Effect": "Allow",
      "Action": [
        "glue:GetDatabase",
        "glue:GetDatabases",
        "glue:GetTable",
        "glue:GetTables",
        "glue:GetPartitions",
        "glue:GetJob",
        "glue:GetJobs",
        "glue:GetJobRun",
        "glue:GetJobRuns",
        "glue:GetCrawler",
        "glue:GetCrawlers",
        "glue:GetConnection",
        "glue:GetConnections",
        "glue:DeleteDatabase",
        "glue:DeleteTable",
        "glue:BatchDeleteTable",
        "glue:DeleteJob",
        "glue:DeleteCrawler"
      ],
      "Resource": "*"
    },
    {
      "Sid": "MeltsanCdcPocIamReadConnectRoles",
      "Effect": "Allow",
      "Action": [
        "iam:GetRole",
        "iam:GetRolePolicy",
        "iam:ListRolePolicies",
        "iam:ListAttachedRolePolicies",
        "iam:GetPolicy",
        "iam:GetPolicyVersion",
        "iam:ListInstanceProfilesForRole"
      ],
      "Resource": [
        "arn:aws:iam::599790101024:role/*meltsan*",
        "arn:aws:iam::599790101024:role/*mskc*",
        "arn:aws:iam::599790101024:role/*spei-cdc*",
        "arn:aws:iam::599790101024:role/*spei-historica*",
        "arn:aws:iam::599790101024:policy/*meltsan*",
        "arn:aws:iam::599790101024:policy/*mskc*"
      ]
    },
    {
      "Sid": "MeltsanCdcPocEc2Describe",
      "Effect": "Allow",
      "Action": [
        "ec2:DescribeSecurityGroups",
        "ec2:DescribeSecurityGroupRules",
        "ec2:DescribeVpcs",
        "ec2:DescribeSubnets",
        "ec2:DescribeNetworkInterfaces",
        "ec2:DescribeRouteTables",
        "ec2:DescribeVpcEndpoints"
      ],
      "Resource": "*"
    },
    {
      "Sid": "MeltsanCdcPocAppAutoScalingDescribe",
      "Effect": "Allow",
      "Action": [
        "application-autoscaling:DescribeScalableTargets",
        "application-autoscaling:DescribeScalingPolicies",
        "application-autoscaling:DescribeScalingActivities"
      ],
      "Resource": "*"
    }
  ]
}
```

---

## Parte 2 — Carve-out obligatorio del Deny (sin esto Delete sigue bloqueado)

### 2.a Quitar del statement existente `ExplicitDenyDestructiveActions` estas acciones

Dejar el resto del Deny igual (`Resource: "*"`):

- `s3:DeleteObject`
- `s3:DeleteObjectVersion`
- `glue:DeleteJob`
- `glue:DeleteCrawler`
- `glue:DeleteDatabase`
- `glue:DeleteTable`
- `glue:DeleteConnection` (opcional, recomendado para cleanup PoC)

### 2.b Agregar este Deny con `NotResource` (protege todo lo demás; permite PoC)

```json
{
  "Sid": "ExplicitDenyDestructiveExceptMeltsanCdcPoc",
  "Effect": "Deny",
  "Action": [
    "s3:DeleteObject",
    "s3:DeleteObjectVersion",
    "glue:DeleteJob",
    "glue:DeleteCrawler",
    "glue:DeleteDatabase",
    "glue:DeleteTable",
    "glue:DeleteConnection"
  ],
  "NotResource": [
    "arn:aws:s3:::stp-staging-mx-central-1-s3-meltsan-cdc-poc",
    "arn:aws:s3:::stp-staging-mx-central-1-s3-meltsan-cdc-poc/*",
    "arn:aws:glue:mx-central-1:599790101024:catalog",
    "arn:aws:glue:mx-central-1:599790101024:database/meltsan*",
    "arn:aws:glue:mx-central-1:599790101024:table/meltsan*/*",
    "arn:aws:glue:mx-central-1:599790101024:job/*meltsan*",
    "arn:aws:glue:mx-central-1:599790101024:crawler/*meltsan*",
    "arn:aws:glue:mx-central-1:599790101024:connection/*meltsan*"
  ]
}
```

**Efecto:** el Deny **no aplica** a recursos PoC Meltsan CDC → los `Allow` de la Parte 1 pueden borrar ahí. Fuera del PoC, Delete sigue denegado.

Si el motor SSO no admite wildcards en `NotResource` de Glue, alternativa aceptable: quitar solo las acciones Glue Delete del Deny global y documentar que DE solo borrará nombres `meltsan*` (compromiso operativo), manteniendo el carve-out S3 con `NotResource` exacto del bucket PoC.

---

## Parte 3 — Follow-up 2026-12-15 (resto tras apply Identity)

**Estado validado con MeltsanDeveloper:** MSK/Connect/secrets/KMS/S3 delete/RDS params/logs OK.  
**Único hueco restante:** `glue:DeleteDatabase` sigue con **explicit deny**.

### Evidencia

```text
AccessDeniedException: ... glue:DeleteDatabase on resource:
arn:aws:glue:mx-central-1:599790101024:userDefinedFunction/meltsan_cdc_poc_probe_do_not_use/*
with an explicit deny in an identity-based policy
```

Glue autoriza `DeleteDatabase` también contra ARN `userDefinedFunction/<db>/*`. Ese ARN **no** está en `AllowPocGlue.Resource` ni en `DenyOutsidePocGlue.NotResource`, así que el Deny aplica.

### Pedido Identity — parche mínimo al permission set `staging-MeltsanDeveloper`

Agregar en **ambos** statements (`AllowPocGlue` y `DenyOutsidePocGlue`) este ARN:

`arn:aws:glue:mx-central-1:599790101024:userDefinedFunction/meltsan*/*`

#### `AllowPocGlue` (Resource completo tras el parche)

```json
{
  "Sid": "AllowPocGlue",
  "Effect": "Allow",
  "Action": [
    "glue:DeleteDatabase",
    "glue:DeleteTable",
    "glue:DeleteJob",
    "glue:DeleteCrawler",
    "glue:BatchDeleteTable",
    "glue:DeleteConnection"
  ],
  "Resource": [
    "arn:aws:glue:mx-central-1:599790101024:catalog",
    "arn:aws:glue:mx-central-1:599790101024:database/meltsan*",
    "arn:aws:glue:mx-central-1:599790101024:table/meltsan*/*",
    "arn:aws:glue:mx-central-1:599790101024:job/*meltsan*",
    "arn:aws:glue:mx-central-1:599790101024:crawler/*meltsan*",
    "arn:aws:glue:mx-central-1:599790101024:connection/*meltsan*",
    "arn:aws:glue:mx-central-1:599790101024:userDefinedFunction/meltsan*/*"
  ]
}
```

#### `DenyOutsidePocGlue` (NotResource completo tras el parche)

```json
{
  "Sid": "DenyOutsidePocGlue",
  "Effect": "Deny",
  "Action": [
    "glue:DeleteDatabase",
    "glue:DeleteTable",
    "glue:DeleteJob",
    "glue:DeleteCrawler",
    "glue:BatchDeleteTable",
    "glue:DeleteConnection"
  ],
  "NotResource": [
    "arn:aws:glue:mx-central-1:599790101024:catalog",
    "arn:aws:glue:mx-central-1:599790101024:database/meltsan*",
    "arn:aws:glue:mx-central-1:599790101024:table/meltsan*/*",
    "arn:aws:glue:mx-central-1:599790101024:job/*meltsan*",
    "arn:aws:glue:mx-central-1:599790101024:crawler/*meltsan*",
    "arn:aws:glue:mx-central-1:599790101024:connection/*meltsan*",
    "arn:aws:glue:mx-central-1:599790101024:userDefinedFunction/meltsan*/*"
  ]
}
```

### Texto corto para ticket (copiar / pegar)

**Título:** `[staging 599790101024] MeltsanDeveloper — carve-out Glue UDF para DeleteDatabase PoC`

**Descripción:**  
Tras el grant E2E Meltsan CDC, falta un ARN en `AllowPocGlue` / `DenyOutsidePocGlue`. `glue:DeleteDatabase` sobre DBs `meltsan*` falla porque IAM evalúa también `arn:aws:glue:mx-central-1:599790101024:userDefinedFunction/<db>/*`, y ese recurso no está en el carve-out (Deny gana).

Favor de agregar a Resource (Allow) y NotResource (Deny):

`arn:aws:glue:mx-central-1:599790101024:userDefinedFunction/meltsan*/*`

Validación: `aws glue delete-database --name meltsan_cdc_poc_probe_do_not_use` con perfil `599790101024_staging-MeltsanDeveloper` / `mx-central-1`.

---

## Fuera de alcance (no otorgar)

- Admin / `stg-AdministratorAccess`
- `secretsmanager:*` sobre `rds!cluster-*`
- `iam:PassRole`, `iam:CreateRole`, create MSK/SG (sigue Infra)
- Cuentas `886623862477` / `992886031090`
- `kms:*` / `s3:*` fuera del bucket y CMK del PoC

---

## Validación post-grant

```bash
export AWS_PROFILE=599790101024_staging-MeltsanDeveloper AWS_DEFAULT_REGION=mx-central-1

aws secretsmanager describe-secret --secret-id stp-staging-mx-central-1-sm-dbz-spei-cdc-poc
aws kafka list-clusters-v2 --query 'ClusterInfoList[?contains(ClusterName, `meltsan`)]'
aws kafkaconnect list-custom-plugins
aws kafkaconnect list-connectors
aws s3 rm s3://stp-staging-mx-central-1-s3-meltsan-cdc-poc/plugins/_iam_probe_delete_me --dryrun
aws glue delete-database --name meltsan_cdc_poc_probe_do_not_use
aws rds describe-db-cluster-parameters --db-cluster-parameter-group-name <pg-del-source> \
  --query 'Parameters[?ParameterName==`rds.logical_replication`]'
```

---

## Prioridad
**P1 (hecho):** Parte 1 + Parte 2 (verify E2E).  
**P2 (pendiente Identity):** Parte 3 — UDF carve-out Glue.

---

## Estado operativo (2026-12-17)

**Dual landing verified** (admin SSO for connector/IAM patches):

| Path | Evidence |
|------|----------|
| Debezium | RUNNING; topic `meltsan.poc.spei.public.sp_ord_pago_hist` |
| JDBC → `spei_historica` | Rows `POCTRACK0006/7/8` (secret filled; schemas + `pk.mode=record_value`) |
| Iceberg → Glue/S3 | `meltsan_cdc_raw_poc.sp_ord_pago_hist` parquet for CDC `id=3` (`POCTRACK0003`); plugin v4 + transactional-id IAM |

Proven connector settings locked in [`connectors/staging-poc/`](../connectors/staging-poc/) + Infra apply deltas in [18](18-staging-poc-config-lock.md).

**Still open for Identity (P2):** Parte 3 — Glue UDF carve-out. Until then, `glue:DeleteDatabase` on `meltsan*` needs admin SSO. Copy the Parte 3 ticket block above if not yet filed.

**Still open for DE (optional):** re-include `monto` in JDBC whitelist after topic cutover — see [18](18-staging-poc-config-lock.md) §4.
