# PoC: DMS CDC → staging → Iceberg (Hist option A)

Offline proof of concept for the interim path in [docs/10-interim-mx-prod-dms.md](../docs/10-interim-mx-prod-dms.md): DMS does **not** write Iceberg; a small staging store buffers CDC; a merge job lands current state in Iceberg.

```
Postgres (source stand-in)
        │  triggers → dms_cdc_outbox
        ▼
dms_sim  →  S3 staging (DMS-shaped CSV: Op, AR_H_CHANGE_SEQ, …)
        │
        ▼
Lambda merge (SAM)  →  warehouse/ Iceberg spei.sp_ord_pago_hist
```

## What this proves

- Bulk unload once into Iceberg (hist baseline).
- CDC-only changes as DMS S3 CSV (`I` / `U` / `D` + `AR_H_CHANGE_SEQ`).
- Latest-wins merge by PK `(fecha_operacion, id, tipo_orden)`.
- Partition-aware rewrite by `fecha_operacion`.
- Parity: Iceberg matches Postgres after merge.

Narrow column set only (synthetic data). No real DMS, Glue, or Meltsan CSV.

## Layout

| Path | Role |
|---|---|
| `db/` | Source schema, outbox trigger, seed |
| `dms_sim/` | Drain outbox → LocalStack S3 + local `staging/` mirror |
| `merge/` | Pure merge logic + pyiceberg I/O |
| `sam/` | Lambda that runs the merge (S3 event shape) |
| `warehouse/` | Local Iceberg root (gitignored data) |
| `scripts/` | bulk, mutate, merge, parity, wait |

## Quick start

```bash
cd poc-dms-iceberg
make demo
```

That installs Python deps, starts Postgres + LocalStack, runs unit tests, bulk-loads Iceberg, applies mutations, flushes CDC, merges, and asserts parity.

Individual steps:

```bash
make up          # docker compose (Postgres :5433, LocalStack :4566)
make deps test
make bulk        # Postgres → Iceberg
make mutate      # I/U/D on source
make flush       # outbox → staging CSV
make merge       # staging → Iceberg
make parity      # Postgres ↔ Iceberg
make down        # stop and remove volumes
```

Requires: Docker (engine on `/var/run/docker.sock`), Python 3.10+, `make`.
`make deps` creates `.venv/` inside this folder. If Docker Desktop is selected
but not running, the Makefile sets `DOCKER_HOST=unix:///var/run/docker.sock`.

## Production mapping

| PoC | Prod (doc 10 Hist A) |
|---|---|
| Postgres `sp_ord_pago_hist` | Enlace Financiero hist |
| outbox + `dms_sim` | DMS task **cdc only** → S3 staging |
| SAM Lambda `merge` | Glue merge job (PySpark / Iceberg) |
| `warehouse/` | mx-prod S3 Iceberg warehouse |
| LocalStack buckets | mx-prod staging + warehouse |

The SAM `template.yaml` documents the deploy shape (S3 → Lambda). Local runs call the same `run_merge` via `make merge` against LocalStack; they do not require `sam local invoke`.

## DMS CSV contract

```text
Op,AR_H_CHANGE_SEQ,fecha_operacion,id,tipo_orden,estado,clave_rastreo,monto,empresa
U,42,2026-11-10,1001,E,CN,SYN-RAST-1001,101.00,101
```

Deletes carry the PK (and payload for convenience). Ordering is strictly `AR_H_CHANGE_SEQ`.
