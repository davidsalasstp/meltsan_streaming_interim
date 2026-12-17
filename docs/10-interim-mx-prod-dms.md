# 10. Interim proposal: process in mx-prod on DMS tables

**Status:** decisions locked for Hist option B (2026-11-26). Deploy checklist: [11](11-mx-prod-deploy-checklist.md). Not the Debezium DataLake capture path.

**Why.** Meltsan Glue today runs in DataLake `us-east-1` and reads Aurora router in `mx-central-1` over TGW/JDBC. Moving the hourly processing into the **same production account/region as DMS** aims to cut that cross-region extract latency. CDC Debezium in DataLake remains the longer-term path.

**Account / region.** Production `992886031090` / `mx-central-1` (`aws-prod-1`). Operator profile: `prod-MeltsanDeveloper-992886031090`.

**Assumed baseline.** DMS replicates into Aurora (existing router path) **all Meltsan 1.2 tables except `sp_ord_pago_hist`**. Probe 2026-11-11 already shows day tables and several refs on the router; hist and some catalogs still missing.

## Processing

Stop treating `pld_ordenes_dia` as the only operations source for layout 1.2.

```
DMS (existing day/refs)              DMS CDC-only hist (new)
        │                                      │
        ▼                                      ▼
Aurora router (mx-prod)          DE-owned Aurora (hist only)
  sp_ord_pago / _rec               sp_ord_pago_hist (all columns)
  refs + catalogs                           │
        │                                   │
        └──────────┬────────────────────────┘
                   ▼
     Glue (mx-prod): rebuild ordenes (RN R1–R4)
     from day tables + hist  (= today's build_ordenes_base)
                   │
                   ▼
     Iceberg tracking (estado / reenvío)  +  hourly CSV
                   │
                   ▼
     Meltsan delivery bucket **in mx-prod** (no copy to DataLake)
```

| Piece | Role |
|---|---|
| Day tables | Current session E/R rows; all layout columns already on router |
| Hist | Full-column `sp_ord_pago_hist` on DE Aurora: rows after session close, late updates, R4 originals; also consumed by other teams |
| Catalogs / refs | Prefijo, bancos, idPersona rules; catalogs optional if codes-only |
| Hourly Glue | Same logic as ETL 1.2 Job 2; schedule unchanged; **runs in mx-prod** |
| CSV delivery | **mx-prod only** — Meltsan reads there; no DataLake copy (decision 2026-11-11) |
| `pld_ordenes_dia` | Can stay for v1 parity / fallback; not required once rebuild is trusted |

Keeping the file correct with new columns means **persisting the base tables** (via DMS), not widening the trigger table. The job joins/selects `ORDENES_COLS` (+ `tipo_orden` from hist) each hour; the DE Aurora table itself holds **all** source columns.

## Hist option A — Iceberg / Parquet + DMS CDC + manual bulk (superseded)

Deferred. Documented here for history; **not** the locked interim path after 2026-11-26.

| Step | Who | What |
|---|---|---|
| 1 | Infra / DBA | Dedicated DMS task **`cdc` only** on hist → **S3 staging** (start **before** bulk) |
| 2 | DE | One-time **bulk unload** of **~3 months** of `sp_ord_pago_hist` → S3 **Iceberg** (by `fecha_operacion`) in mx-prod **while CDC runs** |
| 3 | DE | Glue **merge** from staging → Iceberg (latest-wins by PK / `AR_H_CHANGE_SEQ`) |
| 4 | DE | Hourly job reads Iceberg hist + Aurora day tables in-region |

**Decision 2026-11-11:** option A **includes** the small staging store.  
**Decision 2026-11-22:** staging = S3 raw CDC; bulk = 3 months; CDC-first; Hist B deferred.  
**Decision 2026-11-26:** Hist B chosen instead.

Pros: no full hist on the router; bulk offline.  
Cons: own staging + merge-to-Iceberg; two layers for hist; does not give other teams a JDBC hist database.

## Hist option B — DE-managed Aurora (hist only) (chosen)

| Step | Who | What |
|---|---|---|
| 1 | Infra / DE | New **provisioned** Aurora PostgreSQL in mx-prod (same shape as router, not Serverless), **owned by Data Engineering**, only `sp_ord_pago_hist` with **all source columns** |
| 2 | Infra / DBA (source) + DE (target) | Separate DMS task **CDC-only** Enlace primary → **this** Aurora (no DMS full load); DE operates the target |
| 3 | DE / DBA | **Full** manual bulk of `sp_ord_pago_hist` (~216 GB) **while CDC runs** (`ON CONFLICT DO NOTHING`; CDC wins) |
| 4 | DE | Glue reads router (day/refs) + DE Aurora (hist) in-region; other teams read DE Aurora |

Pros: simple JDBC mental model; isolated from router size/ops; DE controls vacuum/storage; shared hist for other teams.  
Cons: second database to run; still DMS recovery characteristics; DBA still owns source slot/publication; full-column hist increases PII on the target.

### No-gap contract (Aurora target)

1. Create empty `sp_ord_pago_hist` on DE Aurora with the same PK and **all** source columns as Enlace (`(fecha_operacion, id, tipo_orden)`).
2. Start DMS **CDC-only**; confirm I/U/D apply.
3. While CDC runs, extract full-column hist from Enlace and load with **`INSERT ... ON CONFLICT DO NOTHING`**.
4. Reconcile deletes and counts by `fecha_operacion`. Do **not** stop CDC during bulk.

### DE Aurora shape

Match existing **router** cluster (provisioned, not Serverless v2). Router IaC: `stp-infra-live/.../mx-central-1/aws-prod-1/rds/router/terragrunt.hcl` — `aurora-postgresql` 17.5, `db.t4g.medium` × 4, KMS, SSL. Maak in the same account is Serverless v2; do **not** copy that. Confirm instance class / reader count for ~216 GB + CDC + multi-reader load.

## Decisions locked (2026-11-11)

| Topic | Decision |
|---|---|
| CSV delivery | Meltsan reads from **mx-prod**; **no** copy into DataLake |
| Hist A + S3 | (superseded 2026-11-26) |

## Decisions locked (2026-11-22)

| Topic | Decision |
|---|---|
| Account | `992886031090` / `mx-central-1` for interim hist + Glue + CSV |
| Catalogs | **Codes-only** until router DMS fills empty shells |
| Load order | **CDC first**, then bulk while CDC runs (no-gap) — kept for B |

Hist path A / 3-month Iceberg bulk from that date are **superseded** by 2026-11-26.

## Decisions locked (2026-11-26)

| Topic | Decision |
|---|---|
| Hist path | **Option B** (DE-owned Aurora); option A deferred |
| Source host | Enlace **production primary** (not a read replica) for DMS CDC |
| Columns | **All columns** of `sp_ord_pago_hist` (shared with other teams) |
| DMS hist | **CDC-only**; no DMS full load |
| Bulk | **Full** hist (~216 GB), manual, while CDC runs |
| DE Aurora | **Provisioned** like router (not Serverless); hist table only |
| Day + refs | Stay on **Aurora router** |

Full checklist (IAM, DBA/Infra asks, phased runbook, live inventory): [11](11-mx-prod-deploy-checklist.md).

## Still open for evaluation

1. Slot headroom on Enlace for one more DMS task (hist) — DBA.
2. Cutover: dual-run rebuild vs `pld_ordenes_dia` for parity before Meltsan sees layout 1.2.
3. Identity / SCP: expand `prod-MeltsanDeveloper` (Glue job APIs blocked by SCP `p-pu8xc93x`).
4. Exact Meltsan CSV bucket name in mx-prod (greenfield; confirm with Infra).
5. DE Aurora instance class / reader count for full-column hist footprint — Infra + DE.
6. Other-team network path and read grants on DE Aurora.

## Local PoC

Offline proof of the deferred Hist option A path: [`poc-dms-iceberg/`](../poc-dms-iceberg/). Option B has no separate Iceberg merge PoC; validation is CDC apply + bulk upsert on Aurora.

## Diagram

**draw.io (share with DBA/Infra):** [diagrams/interim-mx-prod-dms.drawio](diagrams/interim-mx-prod-dms.drawio)

Also: Mermaid below (Option B solid; Option A dashed / historical).

```mermaid
flowchart TB
  subgraph src [Enlace_Financiero_onprem]
    dayE[sp_ord_pago]
    dayR[sp_ord_pago_rec]
    hist[sp_ord_pago_hist]
    refs[refs_and_catalogs]
  end

  subgraph dms [Existing_DMS_mx_prod]
    dmsDay["DMS_full_load_and_cdc\nall_except_hist"]
  end

  subgraph router [Aurora_router_mx_prod]
    rDay[day_tables]
    rRefs[refs_catalogs]
  end

  subgraph histB [Hist_option_B_chosen]
    bulkB[Manual_full_bulk]
    cdcB[DMS_CDC_hist]
    aurDE[Aurora_hist_DE_owned]
  end

  subgraph glue [Glue_hourly_mx_prod]
    rebuild[build_ordenes_base_R1_R4]
    track[Iceberg_tracking]
    csv[hourly_CSV_mx_prod]
  end

  dayE --> dmsDay
  dayR --> dmsDay
  refs --> dmsDay
  dmsDay --> rDay
  dmsDay --> rRefs

  hist --> bulkB --> aurDE
  hist --> cdcB --> aurDE

  rDay --> rebuild
  rRefs --> rebuild
  aurDE --> rebuild
  aurDE --> otherTeam[Other_team_readers]
  rebuild --> track
  rebuild --> csv
```
