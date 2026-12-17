# 14. Production architecture: goals and necessities

**Date:** 2026-12-01  
**Audience:** Data Engineering, Infra, DBA, architecture; owners of Meltsan and adjacent SPEI consumers (e.g. SFTP)  
**Diagrams:** [diagrams/prod-mx-debezium-dual-landing.drawio](diagrams/prod-mx-debezium-dual-landing.drawio) (Meltsan prod dual landing); [diagrams/sftp-meltsan-cdc-shared.drawio](diagrams/sftp-meltsan-cdc-shared.drawio) (SFTP Lucidchart + Meltsan CDC combined)  
**Lucidchart export:** [other/Copy of SFTP _ Propuesta de Arquitectura.json](../other/Copy%20of%20SFTP%20_%20Propuesta%20de%20Arquitectura.json) — page *Arquitectura | Meltsan CDC Debezium Dual Landing*; DMS-vs-native notes updated 2026-12-01  
**Related:** [03](03-cdc-design.md), [12](12-datalake-mx-debezium-asks.md), [13](13-justificacion-debezium-msk.md), [10](10-interim-mx-prod-dms.md) (DMS hist Option B superseded for Meltsan apply)

---

## 1. What we are trying to accomplish

| Goal | Why |
|---|---|
| Meltsan layout **1.2** hourly CSV without depending on trigger-filled `pld_ordenes_dia` alone | Rebuild from day + hist with RN R1–R4 ([04](04-etl-design.md)) |
| Full history of **`sp_ord_pago_hist`** (~216 GB) with no gap | R4 originals, late updates, session-close rows |
| CDC operated by Data Engineering | Resume from offsets / slot without ~1 h DMS Infra hand-off ([06](06-correo-cdc.md), [13](13-justificacion-debezium-msk.md)) |
| **Dual consumers** for hist | Lake / analytics (Iceberg) **and** JDBC (DE Aurora) for Meltsan Glue and other teams |
| Keep day/refs stable for first cutover | Existing **DMS → Aurora router** path in mx-prod |
| Shared capture platform | Same DataLake Debezium + MSK bus can later serve Meltsan day tables and other projects (SFTP-style) |

This is not a replace-everything cutover on day one. Phase 1 is **hist-only Debezium** with dual landing; day stays on DMS until a later widen of the publication (shown dashed on the diagram).

---

## 2. Production topology

| Piece | Account / region | Role |
|---|---|---|
| Capture bus (Debezium, MSK, Iceberg sink, Glue Catalog Iceberg) | DataLake **`886623862477`** / **`mx-central-1`** | Single CDC platform |
| Day path (DMS → Aurora router), DE Aurora hist, Meltsan CSV, hourly Glue | Production **`992886031090`** / **`mx-central-1`** | Existing day ops + JDBC hist + delivery |
| Source | Enlace Financiero on-prem (production primary) | Logical replication (WAL) |

**Capture placement (confirmed 2026-12-01).** Putting MSK/Debezium in mx-prod would be more efficient on the wire (local full-column Aurora apply, existing Enlace path). We **kept capture in DataLake** so the bus stays a shared lake platform. Tradeoff: **Q15b** (DataLake `mx-central-1` CIDRs to Enlace) and **cross-account** full-row apply into DE Aurora remain required.

**Hist dual landing**

| Landing | Columns | Consumer |
|---|---|---|
| Iceberg in DataLake | Meltsan captured set (filter at sink / bulk); lake trail | Glue fold / analytics; optional Meltsan hist read |
| DE Aurora in mx-prod | **All** source columns of `sp_ord_pago_hist` | Meltsan Glue JDBC; other teams (grants + Secrets Manager only) |

Practical implication: the Kafka bus carries **full rows** for Aurora; the Iceberg path keeps only Meltsan columns. Prefer **one** hist slot (not two Debezium connectors).

**Day path (phase 1, solid on diagram)**  
DMS full-load + CDC → Aurora router for `sp_ord_pago` / `sp_ord_pago_rec`, refs, catalogs. Same split as the SFTP Lucidchart’s Production “Full Load + CDC → router” side.

**Day on Debezium (phase 2, dashed on diagram)**  
Widen publication to day tables (+ refs). Same MSK → Iceberg (and optional Aurora). Not locked for first cutover; shown so owners see the end state.

**Initial load (both landings)**  
CDC first (`snapshot.mode=no_data`), then bulk **while CDC runs**. Meltsan columns → Iceberg (Glue merge, CDC wins). Full columns → DE Aurora (`ON CONFLICT DO NOTHING`, CDC wins). Prefer **not** pushing ~216 GB through Kafka.

**CSV delivery**  
Meltsan reads from **mx-prod** only (decision 2026-11-11).

---

## 3. Necessities to satisfy

### 3.1 DBA (Enlace / `spei`)

| ID | Necessity | Notes |
|---|---|---|
| D1 | Answer **Q11** (prod host, `wal_level=logical`, slot / `max_wal_senders` headroom) | On top of existing DMS slots |
| D2 | Answer **Q16** (hist size / partitions / bulk window) | Plan assumes ~216 GB |
| D3 | Answer **Q17** (day cleanup DELETE vs TRUNCATE) | Needed before phase 2 day CDC |
| D4 | Role, heartbeat/signal tables, hist-only **publication + slot**, `pg_hba` for DataLake CIDRs | [12](12-datalake-mx-debezium-asks.md), [`db/01_spei_prereqs.sql`](../db/01_spei_prereqs.sql) |
| D5 | Approve bulk extract while CDC runs (full cols for Aurora; Meltsan cols for Iceberg) | No stop-CDC during bulk |

### 3.2 Networking / Infra

| ID | Necessity | Notes |
|---|---|---|
| N1 | **Q15b**: DataLake `mx-central-1` VPC/private CIDRs | Do not assume us-east-1 `10.151.*` |
| N2 | Routes + firewall: DataLake private → Enlace (TCP 5432 or actual port) via hub-dc TGW / VPN | Long pole for capture |
| N3 | Cross-account path: DataLake MSK Connect (or sink workers) → DE Aurora in `992886031090` | Full-row hist apply |
| N4 | MSK + MSK Connect worker config, IAM, KMS, naming `stp-datalake-mx-central-1-*` | [03](03-cdc-design.md), [docs/infra/](infra/) |
| N5 | Secrets Manager **shells** for Debezium and Postgres/JDBC sink (no values in tickets/docs) | DBA/DE fill via process |

### 3.3 Capture and sinks (Infra + DE)

| ID | Necessity | Notes |
|---|---|---|
| C1 | Debezium connector hist-only (`snapshot.mode=no_data`) | Phase 1 |
| C2 | Iceberg sink → `meltsan_cdc_raw` (Meltsan column set) | Lake landing |
| C3 | **Postgres / JDBC sink** (MSK Connect or equivalent) → DE Aurora full-column hist | Replaces DMS Option B apply |
| C4 | DE Aurora provisioned cluster (router-like, not Serverless), empty hist table + PK | Same shape intent as interim Option B target |
| C5 | Glue Catalog / Iceberg tables; later `cdc_materialize` | Job 1 when ready |
| C6 | Alarms: connector failed, lag, sink errors, slot growth | Ops |

### 3.4 Data Engineering / Meltsan

| ID | Necessity | Notes |
|---|---|---|
| E1 | Hourly Glue in mx-prod: day from router + hist from Aurora and/or Iceberg | RN R1–R4 |
| E2 | CSV layout 1.1 / 1.2 on mx-prod bucket; Meltsan read path confirmed | No required copy to DataLake |
| E3 | Bulk runbooks for both landings; reconcile by `fecha_operacion` | CDC wins |
| E4 | Parity / counts; no row-level PII out of S3 in tests | Project PII rules |
| E5 | Grants on DE Aurora for Meltsan job role + other approved teams | Secrets Manager only for passwords |

### 3.5 Meltsan / PLD / product

| ID | Necessity | Notes |
|---|---|---|
| M1 | Accept CSV from mx-prod prefixes for layout cutover | Coordinate window |
| M2 | Confirm consumers of hist JDBC (if any beyond Meltsan Glue) | Drives Aurora sizing / grants |

---

## 4. Reuse for other projects (incl. SFTP)

The Lucidchart [other/Copy of SFTP _ Propuesta de Arquitectura.json](../other/Copy%20of%20SFTP%20_%20Propuesta%20de%20Arquitectura.json) already shows:

- On-prem SPEI as replication origin  
- **Production** account / `mx-central-1`: DMS Full Load + CDC → Aurora router  
- Separate **DataLake** account `886623862477`  
- An open note: DMS vs native PostgreSQL replication  

**How this Meltsan design maps**

| SFTP / shared concern | This architecture |
|---|---|
| Day / ops tables near router | Unchanged: DMS → Aurora router (phase 1) |
| Need for hist (or other large tables) without another DMS recovery model | Debezium + MSK in DataLake |
| Lake analytics | Iceberg landing (column-minimized where Meltsan-like) |
| App JDBC (SFTP Aurora `sftp`, generator layouts, etc.) | Pattern: Kafka → Postgres/JDBC sink into the app’s Aurora, or shared DE hist Aurora with grants |
| “DMS vs native replication” for hist | Answered by **Debezium + Kafka** (open CDC), not by replacing day DMS on day one |

**Reuse principle:** one DataLake capture bus; multiple sinks (Iceberg, one or more Aurora targets). New projects should ask for a **sink + grants**, not a second hist DMS task, when the table is already (or will be) on the publication.

Phase 2 day-on-Debezium is the path to reduce DMS scope later; it is optional for SFTP until product owners want lake or lower-latency day replicas.

---

## 5. Out of scope / deferred

- Databricks / Meltsan Kafka topics from v2; no edits to `../meltsan-streaming`  
- SICLI connector / `idCliente` from SICLI  
- Replacing day DMS in phase 1  
- Creating AWS resources from this workstation without explicit approval  
- Reading secret values  
- Regenerating connector property files for the Postgres sink in this doc pass (listed as necessity C3)

---

## 6. Pointers

| Artifact | Path |
|---|---|
| Architecture diagram (draw.io, AWS icons) | [diagrams/prod-mx-debezium-dual-landing.drawio](diagrams/prod-mx-debezium-dual-landing.drawio) |
| SFTP + Meltsan shared diagram (draw.io) | [diagrams/sftp-meltsan-cdc-shared.drawio](diagrams/sftp-meltsan-cdc-shared.drawio) |
| SFTP Lucidchart JSON (extended page + notes) | [other/Copy of SFTP _ Propuesta de Arquitectura.json](../other/Copy%20of%20SFTP%20_%20Propuesta%20de%20Arquitectura.json) |
| Historical interim DMS Option A/B diagram | [diagrams/interim-mx-prod-dms.drawio](diagrams/interim-mx-prod-dms.drawio) |
| DBA / Infra asks (hist → Iceberg) | [12](12-datalake-mx-debezium-asks.md) |
| Justification Debezium vs DMS-only | [13](13-justificacion-debezium-msk.md) |
| CDC design baseline | [03](03-cdc-design.md) |
| Interim DMS hist (superseded apply path) | [10](10-interim-mx-prod-dms.md) |
