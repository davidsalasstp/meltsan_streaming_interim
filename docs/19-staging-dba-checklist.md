# 19. Staging DBA checklist — rehearse Enlace hist asks on `spei_poc`

**Audience:** DBA (staging dress rehearsal) + DE  
**Date:** 2026-12-18  
**Account / region:** staging `599790101024` / **`mx-central-1`**  
**Origin DB (only):** Aurora `stp-staging-mx-central-1-spei-cdc-source`, database **`spei_poc`**  
**Prod ask (do not confuse):** [12](12-datalake-mx-debezium-asks.md) + [`db/01_spei_prereqs.sql`](../db/01_spei_prereqs.sql) on Enlace production primary  
**PoC bootstrap (already applied by DE):** [`db/02_spei_poc_staging_bootstrap.sql`](../db/02_spei_poc_staging_bootstrap.sql)  
**Related:** [16](16-staging-mx-poc-inventory.md), [18](18-staging-poc-config-lock.md)

---

## 0. Scope rules

| Do | Do not |
|---|---|
| Use **`spei_poc`** on `…-spei-cdc-source` as the stand-in for Enlace hist | Use `…-spei-historica` as origin (that is the **JDBC sink**) |
| Keep MSK Connect + source in **`mx-central-1`** / VPC `stp-stg` (`10.156.0.0/16`) | Point Debezium at us-east-1 RDS (router, maak, aml-qa, Meltsan SQL Server) for this rehearsal |
| Run Part A–style discovery and return **counts/sizes only** (no row dumps) | Copy real PII from Enlace into staging |
| Treat slot/pub names as **PoC:** `dbz_meltsan_poc_hist` | Assume PoC names are the prod names (`dbz_meltsan_spei_hist` in doc 12) |

**Why not us-east-1?** Prod capture is DataLake **`mx-central-1`**. Cross-region source → mx MSK needs extra TGW/SG/`pg_hba` work and is not the pattern DBA will apply on Enlace. Staging Meltsan MSK PoC lives only in mx-central-1.

---

## 1. Map: prod ask → staging status

| Prod item ([12](12-datalake-mx-debezium-asks.md)) | Staging on `spei_poc` | Status |
|---|---|---|
| **Q11** host + `wal_level=logical` + slot/sender headroom | Cluster endpoint known; `rds.logical_replication=1` on cluster param group | **Done** (Aurora maps logical replication via that param; reboot already applied for PoC) |
| **Q16** hist size / partitions / load window | Synthetic hist (small); Part A SQL still useful as a **script dry-run** | **Rehearse SQL only** — sizes are not prod-like |
| **Q17** day DELETE vs TRUNCATE | Day tables not in PoC phase 1 | **N/A** until phase 2 staging |
| Role `dbz_meltsan` + SELECT on hist | Commented in `db/02`; connector uses RDS **master** secret today | **Gap (optional)** — create least-privilege role + fill `…-sm-dbz-spei-cdc-poc` |
| `debezium_heartbeat` / `debezium_signal` | Created by `db/02` | **Done** |
| Publication hist-only + signal/heartbeat | `dbz_meltsan_poc_hist` | **Done** |
| Slot `pgoutput` | `dbz_meltsan_poc_hist` (created **outside** write txn) | **Done** |
| `max_slot_wal_keep_size` | Not set on PoC (tiny WAL) | **Skip** or set a small guard for practice |
| `pg_hba` / SG from Connect CIDRs | SG path working for current connector | **Done** for PoC; prod still needs **Q15b** DataLake CIDRs |
| Secret for Debezium user | Prefer least-privilege in SM; master works for PoC | **Optional harden** |
| Part C incremental snapshot | [`db/03`](../db/03_spei_poc_incremental_snapshot.sql), [`db/04`](../db/04_spei_poc_monto_cutover_insert.sql) | **Done** (rehearsed) |
| Dual landing verify | Iceberg + JDBC on topic `meltsan.poc.spei.v2…` | **Done** (DE; not DBA) |

---

## 2. Checklist for DBA (staging session)

Run on **`spei_poc`** only (SSM bastion `i-012e7d54609b3eb37` or Teleport if granted). Do **not** run from a laptop against production. Synthetic data only.

### 2.1 Part A — discovery (read-only; send output to DE)

Adapt [`db/01`](../db/01_spei_prereqs.sql) Part A to **hist-only**:

```sql
SELECT version();
SHOW wal_level;
SHOW max_replication_slots;
SHOW max_wal_senders;
SHOW max_slot_wal_keep_size;

SELECT slot_name, plugin, slot_type, active,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained_wal
FROM pg_replication_slots;

SELECT c.relname, c.relkind, c.relreplident,
       EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary) AS has_pk,
       c.reltuples::bigint AS approx_rows,
       pg_size_pretty(pg_total_relation_size(c.oid)) AS total_size
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'public'
  AND c.relname IN ('sp_ord_pago_hist', 'debezium_signal', 'debezium_heartbeat')
ORDER BY pg_total_relation_size(c.oid) DESC;

-- Partitions (empty on PoC if hist is not partitioned — still run; expect 0 rows)
SELECT inhrelid::regclass AS partition,
       (SELECT reltuples::bigint FROM pg_class WHERE oid = inhrelid) AS approx_rows,
       pg_size_pretty(pg_total_relation_size(inhrelid)) AS total_size
FROM pg_inherits
WHERE inhparent = 'public.sp_ord_pago_hist'::regclass
ORDER BY 1;

SELECT now(), pg_current_wal_lsn();
```

**Pass criteria:** `wal_level` / logical replication usable; slot `dbz_meltsan_poc_hist` listed; hist has PK; no need to share row contents.

### 2.2 Part B — confirm objects (no recreate if present)

| Check | Expected on PoC |
|---|---|
| Publication | `dbz_meltsan_poc_hist` includes `sp_ord_pago_hist`, `debezium_signal`, `debezium_heartbeat` |
| Slot | `dbz_meltsan_poc_hist` / `pgoutput` |
| Support tables | `debezium_signal`, `debezium_heartbeat` exist |
| Least-privilege role | **Optional:** create `dbz_meltsan` as in `db/02` comments; store password only in `stp-staging-mx-central-1-sm-dbz-spei-cdc-poc`; point Debezium at that secret (Infra/DE connector update) |

Do **not** create publication/slot names from prod (`dbz_meltsan_spei` / `dbz_meltsan_spei_hist`) on this cluster unless DE agrees to retarget the connector.

### 2.3 Part C — initial-load rehearsal (already proven)

After Debezium is `RUNNING` (`snapshot.mode=no_data`):

1. Insert signal ([`db/03`](../db/03_spei_poc_incremental_snapshot.sql)) or a new id if the previous signal was consumed.
2. Or insert a synthetic hist row ([`db/04`](../db/04_spei_poc_monto_cutover_insert.sql) pattern).
3. DE confirms landings (topic `meltsan.poc.spei.v2.public.sp_ord_pago_hist` → Iceberg + `spei_historica`).

**Pass criteria:** signal accepted; row appears on both sinks; connectors stay `RUNNING`.

### 2.4 Optional harden (recommended before declaring “DBA path ready”)

- [ ] Create `dbz_meltsan` (LOGIN REPLICATION) + grants from `db/02` comments  
- [ ] Put username/password in `…-sm-dbz-spei-cdc-poc` (no email)  
- [ ] Update Debezium connector to use that secret (not RDS master)  
- [ ] Confirm Connect still streams after role switch  
- [ ] Document `max_slot_wal_keep_size` choice for prod (PoC may skip)

---

## 3. What staging does **not** answer for prod

| Still needed from Enlace / Infra (prod) | Why staging cannot close it |
|---|---|
| **Q11** real host + DMS/other slot headroom on production primary | Different host and slot consumers |
| **Q16** ~216 GB hist + partition sizes + load window | Synthetic table is tiny |
| **Q17** session-close DELETE vs TRUNCATE | No day-table close procedure on PoC |
| **Q15b** DataLake `mx-central-1` private CIDRs + firewall | PoC uses staging VPC `10.156.0.0/16`, not DataLake |
| Dual-landing JDBC into **mx-prod** DE Aurora | Staging uses `…-spei-historica` in the same account |

Use [12](12-datalake-mx-debezium-asks.md) for those tickets; this checklist only proves the **procedure** and hist-only publication shape.

---

## 4. Suggested ticket text (DBA staging)

**Título:** `[staging 599790101024] Meltsan CDC — dress rehearsal Part A/B on spei_poc (hist-only)`

**Descripción:**  
Rehearse the Enlace Debezium hist prerequisites on Aurora `stp-staging-mx-central-1-spei-cdc-source` / DB `spei_poc` (synthetic). PoC already has publication/slot `dbz_meltsan_poc_hist` and dual landing verified.

Pedir:

1. Run §2.1 discovery; return output to DE (sizes/slots only).  
2. Confirm publication/slot/support tables (§2.2).  
3. Optional: create role `dbz_meltsan` and fill Secrets Manager (no password in ticket).  
4. Do **not** use `spei-historica`, us-east-1 router/maak/aml, or SQL Server Meltsan as CDC origin.

Prod apply remains [12](12-datalake-mx-debezium-asks.md) + [`db/01`](../db/01_spei_prereqs.sql) on Enlace primary (hist-narrowed for phase 1).

---

## Revision

| Date | Change |
|---|---|
| 2026-12-18 | Initial staging DBA checklist from RDS inventory + PoC status |
