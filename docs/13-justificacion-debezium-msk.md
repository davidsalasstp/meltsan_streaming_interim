# 13. Justificación: Debezium + MSK Connect frente a un stack solo AWS

**Fecha:** 2026-11-30  
**Audiencia:** Infraestructura, DBA, arquitectura / gobierno de datos  
**Contexto:** captura CDC de Enlace Financiero (`spei`) hacia DataLake (`886623862477` / `mx-central-1`) para el layout Meltsan 1.2.  
**Decisión relacionada:** [12](12-datalake-mx-debezium-asks.md) (fase 1: `sp_ord_pago_hist` → Iceberg). Diseño: [03](03-cdc-design.md). Motivo original en correo: [06](06-correo-cdc.md).

---

## 1. Resumen ejecutivo

Para este caso de uso, **Debezium sobre Amazon MSK Connect → MSK → Iceberg** es la opción óptima.

Una solución construida **solo con productos CDC de primer nivel de AWS** (en la práctica, **AWS DMS**) es **técnicamente posible**, pero **no cumple** los requisitos que ya justificaron salir del camino router + DMS: tiempo de recuperación (~1 h), latencia de extracción y control del CDC por Data Engineering.

La preocupación de “vendor lock” por usar Kafka/Debezium está **mal enfocada**: Debezium, el protocolo Kafka e Iceberg son abiertos. MSK es hospedaje administrado. El camino más propietario en semántica de CDC sería quedarse solo en DMS.

---

## 2. Qué se necesita capturar

| Requisito | Implicación |
|---|---|
| Origen **on-prem** PostgreSQL (Enlace, primario productivo) | No aplica Zero-ETL de Aurora ni réplicas solo en AWS |
| CDC por **replicación lógica** (WAL), sin triggers adicionales ni consultas periódicas pesadas | Hace falta un cliente de logical decoding |
| Histórico completo de `sp_ord_pago_hist` (~216 GB, particionado) | Carga inicial sin transacciones largas en origen |
| Minimizar PII (`column.include.list`) | Filtrar columnas en la captura, antes de salir de la red |
| Recuperación sin hand-off largo a Infra | Reanudar desde offsets / slot, operado por Data Engineering |
| Destino lago (Iceberg) + CSV horario a Meltsan | El consumidor Meltsan **no** depende de Kafka |
| Alineación con el diseño de largo plazo (v2 / doc 03) | Misma capa de captura, sin Databricks en 1.2 |

---

## 3. Vendor lock: qué es y qué no es

| Componente | Naturaleza | Riesgo real de “amarre” |
|---|---|---|
| **Debezium** | Código abierto (cliente de logical decoding de PostgreSQL) | Bajo: el mismo conector puede moverse a Connect autogestionado, Confluent u otra nube |
| **Protocolo Kafka / tópicos** | Estándar abierto | Bajo: portable |
| **MSK / MSK Connect** | Kafka y Connect **administrados por AWS** | Medio solo en *operación* (cuenta AWS); el formato y los conectores no son API propietaria de CDC |
| **Iceberg + S3** | Formato de tabla abierto sobre object storage | Bajo: el lago es portable |
| **Glue** | Cómputo AWS sobre ese lago | Sustituible después si el formato sigue siendo Iceberg |

Lo que a menudo se llama “lock-in de Kafka” es sobre todo **capacidad operativa y runbooks**, no un contrato de proveedor que impida salir.

Por contraste, **AWS DMS** amarra más la semántica del CDC (estado de tareas, metadatos propios como `Op` / `AR_H_CHANGE_SEQ`, modelo de recuperación de Infra). Ese es el camino que el correo de 2026-11 ya cuestiona.

**Conclusión de gobierno:** elegir Debezium + MSK **no** es encadenarse a un CDC propietario; es usar CDC abierto y lago abierto sobre Kafka administrado en AWS.

---

## 4. Por qué “solo herramientas AWS” no encaja bien

No existe hoy un producto AWS de primer nivel que, de punta a punta:

1. lea el **WAL** de PostgreSQL on-prem,  
2. ofrezca **snapshots incrementales** al estilo Debezium sobre un histórico particionado grande, y  
3. deje un **flujo append-only de cambios en Iceberg** con reanudación clara desde offsets, operada por el equipo de datos.

### 4.1 AWS DMS (la alternativa real)

Es la única opción “puro AWS” completa para este origen. Ya opera hoy hacia el Aurora router. **Es viable**, y de hecho se documentó como camino interino (opción B, hoy diferida).

No cumple los drivers del correo:

| Problema observado / requerido | DMS |
|---|---|
| ~**1 hora** para que Infra restablezca cuando deja de recibir | Sigue el mismo modelo de recuperación |
| Latencia de extracción vía réplica Aurora + JDBC | Mantener hist en DMS/Aurora reproduce el patrón |
| Carga inicial de ~216 GB + CDC sin huecos | Obligó a “CDC only + bulk manual” incluso en el diseño interino |
| Snapshots incrementales por señal, sin TX larga | Más débil / distinto frente a Debezium |
| Minimización de columnas en captura hacia el lago | Posible de forma distinta; el modelo de eventos y el ownership no son los del diseño 1.2 |

### 4.2 AWS Glue solo

Glue **no** consume replicación lógica de PostgreSQL. Es consumidor (S3, JDBC, Kafka, etc.), no motor de CDC sobre WAL.

### 4.3 Kinesis, Data Firehose, EventBridge

No sustituyen un agente de CDC sobre PostgreSQL on-prem. Haría falta inventar la captura (en la práctica Debezium o DMS con otro nombre).

### 4.4 Zero-ETL / solo Aurora

No aplica de forma limpia a **Enlace on-prem**. Volver a un segundo Aurora + JDBC reintroduce latencia y dependencia del router.

**Fórmula precisa para stakeholders:**  
“Solo AWS” **no es imposible**; **es DMS** (o un diseño equivalente). Y DMS es exactamente el camino cuyos tiempos de recuperación y latencia motivaron salir del router.

---

## 5. Por qué Debezium + MSK es óptimo para Meltsan 1.2

1. **Misma captura** acordada a largo plazo, ahora en DataLake **`mx-central-1`**.  
2. **Slot + offsets del conector** → Data Engineering puede reanudar sin el hand-off de ~1 h de DMS.  
3. **`snapshot.mode=no_data`** y, si se elige, snapshots incrementales → sin bloqueo largo sobre `sp_ord_pago_hist`.  
4. **`column.include.list`** → solo las columnas del layout salen hacia el lago (PII).  
5. **Iceberg** como bitácora de cambios + Glue → CSV horario; Meltsan **no** consume Kafka.  
6. **Fase 1 solo hist** escala después a las otras 13 tablas sobre el mismo bus.  
7. Carga de ~**216 GB** compatible: CDC primero y luego snapshots incrementales **o** bulk a S3/Iceberg con CDC en marcha ([12](12-datalake-mx-debezium-asks.md)).

```
Enlace (PostgreSQL on-prem)
        │  slot lógico / pgoutput
        ▼
  MSK Connect: Debezium
        ▼
     Amazon MSK
        ▼
  MSK Connect: sink Iceberg
        ▼
  Glue meltsan_cdc_raw  →  (luego) estado actual  →  CSV Meltsan
```

---

## 6. Comparación rápida

| Criterio | Debezium + MSK + Iceberg | Solo AWS (DMS) |
|---|---|---|
| Cumple drivers del correo (recuperación / latencia) | Sí (diseño orientado a ello) | No de forma satisfactoria |
| Origen on-prem PostgreSQL | Sí | Sí |
| Lago Iceberg / auditoría de cambios | Sí (nativo del diseño) | Posible vía S3; más fricción |
| Portabilidad del CDC / formato | Alta (abierto) | Baja–media (semántica DMS) |
| Complejidad operativa nueva | MSK Connect + runbook de conectores | Reutiliza DMS; mismo modelo problemático |
| Alineación con doc 03 / fase DataLake `mx-central-1` | Directa | Camino interino diferido |

---

## 7. Mensaje para gobierno / arquitectura

- **No** se elige Kafka para “amarar” al negocio a un vendor.  
- Se elige **CDC abierto + lago abierto**, hospedado en AWS (MSK), porque el sustituto completo de primer nivel en AWS (**DMS**) ya falló el umbral de **recuperación y latencia** que justifica dejar el router.  
- Meltsan sigue recibiendo **el mismo CSV en S3**; Kafka es transporte interno de captura, no el contrato con el consumidor PLD.

---

## 8. Referencias

| Doc | Contenido |
|---|---|
| [06](06-correo-cdc.md) | Correo a DBA/Infra (español): latencia JDBC, ~1 h DMS, Debezium |
| [03](03-cdc-design.md) | Diseño CDC Debezium / MSK / Iceberg |
| [12](12-datalake-mx-debezium-asks.md) | Peticiones DBA/Infra fase 1 hist en DataLake `mx-central-1` |
| [10](10-interim-mx-prod-dms.md) / [11](11-mx-prod-deploy-checklist.md) | Camino interino DMS → Aurora (diferido para Meltsan) |
