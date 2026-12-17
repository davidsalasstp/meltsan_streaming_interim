# 06. Correo: replicación por CDC para el CSV de Meltsan

Versión actualizada 2026-11-09: Debezium sobre Amazon MSK Connect, histórico completo, procedimientos 02/03 como lógica a replicar, **solo Enlace Financiero (spei)**. `idCliente` toma el valor de `empresa` de la operación; SICLI queda fuera del alcance.

---

**Asunto:** Replicación por CDC de Enlace Financiero hacia DataLake para el archivo de Meltsan

Buenas tardes,

En seguimiento al requerimiento de incluir la totalidad de los campos que solicita el equipo de PLD e integrarlos dentro de la solución actual que genera un archivo CSV, se considera factible realizarlo obteniendo los orígenes de datos a través de Change Data Capture (CDC) para su procesamiento dentro de la cuenta de AWS DataLake (ID: 886623862477).

Actualmente, la solución desplegada de manera productiva dentro de la cuenta de DataLake utiliza como origen la conexión stp-datalake-glue-conn-aurora-router-prod, que consume mediante JDBC una base de datos Aurora PostgreSQL replicada mediante DMS dentro de la región de México. En este consumo se ha presentado cierta latencia al extraer la información, cuyo origen aún no se ha identificado, y existe la posibilidad de que afecte a esta solución al agregar los nuevos orígenes de datos de la base de datos de Enlace Financiero.

Además, cuando se presenta cualquier evento en el que el DMS deja de recibir información, al equipo de infraestructura le toma aproximadamente una hora restablecerlo.

De igual manera, el proceso actual depende del trigger que se ejecuta on-premise en Enlace Financiero y que llena la tabla pld_ordenes_dia. Para incluir la totalidad de los campos no se considera factible modificarlo on-premise, ya que este trigger se ejecuta antes de insertar las transacciones y cualquier cambio podría generar carga adicional sobre la base de datos.

Por lo tanto, se pretende realizar la unión de las distintas tablas en AWS a través de PySpark, con el fin de obtener escalabilidad y reemplazar así la funcionalidad que hoy realizan el trigger y los procedimientos de generación del archivo.

Actualmente dentro de DataLake existen tablas replicadas a través de Talend; sin embargo, debido a limitaciones de la herramienta, la información tiene un bajo grado de confianza en cuanto a su integridad, por lo que no se utilizará como origen.

Por ello, se requiere la replicación a través de CDC de las siguientes tablas de **Enlace Financiero (base `spei`)**. La replicación se realizará con Debezium sobre Amazon MSK Connect dentro de la cuenta de DataLake, leyendo el log de transacciones de PostgreSQL (replicación lógica), sin consultas periódicas ni triggers adicionales sobre la base de datos:

- sp_ord_pago: órdenes enviadas del día (tipo E).
- sp_ord_pago_rec: órdenes recibidas del día (tipo R).
- sp_ord_pago_hist: histórico completo de órdenes. Se requiere para las operaciones posteriores al cierre de sesión, los cambios de estado tardíos y las devoluciones de cualquier fecha anterior.
- sp_instituciones: nombre de los bancos ordenante y beneficiario.
- sp_config_empresas: prefijo, subprefijo e indicador de participante indirecto.
- sp_datos_grales_empresa: RFC de la empresa, para el idPersona de las órdenes recibidas.
- pld_cuentas: RFC de las cuentas de participantes indirectos, para el idPersona de las órdenes recibidas.
- Catálogos para validar las claves que se envían: sp_tipo_pago, sp_tipo_cuenta, sp_medio_entrega, sp_tipo_operacion, sp_causas_devolucion, sp_estado y sp_errores.

No se requiere replicación desde SICLI. El campo idCliente del layout tomará el valor de `empresa` de la operación.

De las tablas de órdenes se replicarán únicamente las 51 columnas que requiere el layout, con el fin de minimizar los datos personales que se copian a la nube. Al replicar también las tablas de referencia, se elimina por completo la dependencia de la réplica en Aurora y de su conexión JDBC.

La carga inicial, incluido el histórico completo, se realizará por bloques de la llave primaria (snapshots incrementales), sin transacciones largas sobre la base de datos, y la carga del histórico se programará fuera del horario operativo.

Para habilitar la replicación se requiere, por parte de los equipos de DBA e Infraestructura:

1. Confirmar el **host productivo** de Enlace Financiero y que tenga `wal_level = logical`, con capacidad para un slot adicional (`dbz_meltsan_spei`). El host `10.5.100.4` es pre-prod y solo sirve para PoC.
2. Ejecutar la Parte A del script adjunto (solo lectura): tamaño de `sp_ord_pago_hist` por partición, slots existentes, y si el cierre de sesión limpia las tablas del día con DELETE o TRUNCATE.
3. Un usuario de replicación con permisos de lectura sobre estas 14 tablas, una publicación con esa lista exacta, un slot de replicación lógica, tablas de heartbeat/señal Debezium, y el límite `max_slot_wal_keep_size` (Parte B del script, cuando se autorice).
4. Rutas de red y reglas de firewall desde la VPC de DataLake (subredes privadas `10.151.48.0/20`, `10.151.64.0/20`, `10.151.80.0/20`) hacia ese host, a través del Transit Gateway hub-dc (`tgw-02a93f2c15723f132`, cuenta de networking `102504185242`) y la VPN sitio a sitio, más `pg_hba` para esas CIDR.
5. Entregar la contraseña del usuario de replicación únicamente al secreto de Secrets Manager `stp-datalake-sm-dbz-spei-meltsan` (claves `username` / `password`), sin compartirla por correo.

Se adjunta el script de revisión y configuración para el equipo de DBA: [`db/01_spei_prereqs.sql`](../db/01_spei_prereqs.sql).

El CSV se seguirá generando con el mismo formato y sobre la misma infraestructura desde la que Meltsan consume el archivo actualmente, de modo que el cambio sea transparente para Meltsan hasta que se habilite el nuevo layout con la totalidad de los campos.

Saludos.

---

**Recursos AWS previstos en DataLake (referencia para Infra; no aplica DBA):**

| Recurso | Nombre propuesto |
|---|---|
| MSK | `stp-datalake-us-east-1-msk-meltsan` |
| Conector Debezium | `stp-datalake-mskc-dbz-spei-meltsan` |
| Conector Iceberg sink | `stp-datalake-mskc-iceberg-meltsan` |
| Secreto | `stp-datalake-sm-dbz-spei-meltsan` |
| Glue DB (eventos) | `meltsan_cdc_raw` |
| Prefijo S3 | `s3://stp-datalake-us-east-1-s3-meltsan/cdc-raw/` |

Detalle de unidades Terragrunt: [docs/infra/](infra/).
