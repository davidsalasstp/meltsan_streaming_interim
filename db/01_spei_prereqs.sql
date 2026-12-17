-- meltsan_etl_1.2: Enlace Financiero (spei) source prerequisites for Debezium (docs/03).
-- FOR THE DBA TO REVIEW AND RUN through the normal change process. Never run from a developer workstation.
-- Host: the PRODUCTION Enlace Financiero / SPEI primary (Q11). 10.5.100.4 is pre-prod: PoC only.
-- Adapted from meltsan-streaming/design/source/01_spei_prereqs.sql, narrowed to the 14 tables ETL 1.2 needs.
-- The table list must match glue/cdc_materialize.py TABLES (spei_*); tests/test_cdc.py checks it.
-- <DBZ_PASSWORD> is set by the DBA and stored only in Secrets Manager (stp-datalake-sm-dbz-spei-meltsan).

-------------------------------------------------------------------------------
-- PART A. Discovery (read-only). Send the output back to data engineering.
-------------------------------------------------------------------------------
SELECT version();
SHOW wal_level;                       -- must be 'logical' (a change requires a restart)
SHOW max_replication_slots;           -- this project adds one slot
SHOW max_wal_senders;
SHOW max_slot_wal_keep_size;          -- PG 13+
SELECT slot_name, plugin, slot_type, active,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS retained_wal
FROM pg_replication_slots;            -- existing slots (DMS tasks, others)

-- Primary key, replica identity and size of every table to publish.
-- Sizing input for the full initial load (all of sp_ord_pago_hist): rows and bytes.
SELECT c.relname, c.relkind, c.relreplident,
       EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary) AS has_pk,
       c.reltuples::bigint AS approx_rows,
       pg_size_pretty(pg_total_relation_size(c.oid)) AS total_size
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'public' AND c.relname IN (
  'sp_ord_pago', 'sp_ord_pago_rec', 'sp_ord_pago_hist',
  'sp_instituciones', 'sp_config_empresas', 'sp_datos_grales_empresa', 'pld_cuentas',
  'sp_tipo_pago', 'sp_tipo_cuenta', 'sp_medio_entrega', 'sp_tipo_operacion',
  'sp_causas_devolucion', 'sp_estado', 'sp_errores')
ORDER BY pg_total_relation_size(c.oid) DESC;

-- History partitions: rows and size of each (publish_via_partition_root covers new partitions).
SELECT inhrelid::regclass AS partition,
       (SELECT reltuples::bigint FROM pg_class WHERE oid = inhrelid) AS approx_rows,
       pg_size_pretty(pg_total_relation_size(inhrelid)) AS total_size
FROM pg_inherits WHERE inhparent = 'public.sp_ord_pago_hist'::regclass ORDER BY 1;

-- WAL generated per hour (sizing). Run twice, one hour apart, at a busy hour and around session close.
SELECT now(), pg_current_wal_lsn();
-- then: SELECT pg_size_pretty(pg_wal_lsn_diff('<lsn2>', '<lsn1>'));

-- Session close: are the day tables emptied with DELETE or TRUNCATE? (Check the close procedure.)

-------------------------------------------------------------------------------
-- PART B. Changes (DBA, change window). Only after Part A is reviewed.
-------------------------------------------------------------------------------
-- B1. Replication role, least privilege.
CREATE ROLE dbz_meltsan WITH LOGIN REPLICATION PASSWORD '<DBZ_PASSWORD>';
GRANT CONNECT ON DATABASE spei TO dbz_meltsan;
GRANT USAGE ON SCHEMA public TO dbz_meltsan;
GRANT SELECT ON
  public.sp_ord_pago, public.sp_ord_pago_rec, public.sp_ord_pago_hist,
  public.sp_instituciones, public.sp_config_empresas, public.sp_datos_grales_empresa, public.pld_cuentas,
  public.sp_tipo_pago, public.sp_tipo_cuenta, public.sp_medio_entrega, public.sp_tipo_operacion,
  public.sp_causas_devolucion, public.sp_estado, public.sp_errores
TO dbz_meltsan;   -- SELECT is needed for the incremental snapshots (initial load)

-- B2. Heartbeat and signal tables (Debezium writes to them).
CREATE TABLE IF NOT EXISTS public.debezium_heartbeat (
  id int PRIMARY KEY, ts timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS public.debezium_signal (
  id varchar(64) PRIMARY KEY, type varchar(32) NOT NULL, data varchar(2048));
GRANT SELECT, INSERT, UPDATE ON public.debezium_heartbeat TO dbz_meltsan;
GRANT SELECT, INSERT, DELETE ON public.debezium_signal TO dbz_meltsan;

-- B3. Publication with the exact table list (Debezium runs with publication.autocreate.mode=disabled).
CREATE PUBLICATION dbz_meltsan_spei FOR TABLE
  public.sp_ord_pago, public.sp_ord_pago_rec, public.sp_ord_pago_hist,
  public.sp_instituciones, public.sp_config_empresas, public.sp_datos_grales_empresa, public.pld_cuentas,
  public.sp_tipo_pago, public.sp_tipo_cuenta, public.sp_medio_entrega, public.sp_tipo_operacion,
  public.sp_causas_devolucion, public.sp_estado, public.sp_errores,
  public.debezium_heartbeat, public.debezium_signal
WITH (publish = 'insert, update, delete, truncate', publish_via_partition_root = true);   -- PG 13+

-- B4. Slot, created explicitly so WAL is retained from this point.
SELECT * FROM pg_create_logical_replication_slot('dbz_meltsan_spei', 'pgoutput');

-- B5. Guard rail: a stalled slot must not fill the disk (reload, not restart). Size from Part A.
ALTER SYSTEM SET max_slot_wal_keep_size = '<from sizing, e.g. 31GB>';
SELECT pg_reload_conf();

-- B6. Replica identity stays DEFAULT (primary key): every published table has one (dictionary).

-- B7. pg_hba.conf (file change + reload), TLS only, from the datalake private subnets (MSK Connect):
-- hostssl  spei         dbz_meltsan  10.151.48.0/20  scram-sha-256
-- hostssl  spei         dbz_meltsan  10.151.64.0/20  scram-sha-256
-- hostssl  spei         dbz_meltsan  10.151.80.0/20  scram-sha-256
-- hostssl  replication  dbz_meltsan  10.151.48.0/20  scram-sha-256   (and the other two subnets)

-------------------------------------------------------------------------------
-- PART C. Initial load (after the connector is RUNNING and streaming), docs/03.
-- One signal per group, in this order; wait for each to finish (connector metrics) before the next.
-- Incremental snapshots read in chunks of 5,000 rows by primary key: no long transaction on spei.
-------------------------------------------------------------------------------
-- C1. References and catalogs (small)
-- INSERT INTO public.debezium_signal (id, type, data) VALUES ('meltsan-load-1', 'execute-snapshot',
--   '{"data-collections": ["public.sp_instituciones","public.sp_config_empresas","public.sp_datos_grales_empresa",
--     "public.pld_cuentas","public.sp_tipo_pago","public.sp_tipo_cuenta","public.sp_medio_entrega",
--     "public.sp_tipo_operacion","public.sp_causas_devolucion","public.sp_estado","public.sp_errores"],
--     "type": "incremental"}');
-- C2. Day tables
-- INSERT INTO public.debezium_signal (id, type, data) VALUES ('meltsan-load-2', 'execute-snapshot',
--   '{"data-collections": ["public.sp_ord_pago","public.sp_ord_pago_rec"], "type": "incremental"}');
-- C3. Full history, outside business hours (Part A gives its size; it can take days at a throttled pace)
-- INSERT INTO public.debezium_signal (id, type, data) VALUES ('meltsan-load-3', 'execute-snapshot',
--   '{"data-collections": ["public.sp_ord_pago_hist"], "type": "incremental"}');

-------------------------------------------------------------------------------
-- PART D. Rollback (if the project is cancelled). Dropping the slot releases retained WAL.
-------------------------------------------------------------------------------
-- SELECT pg_drop_replication_slot('dbz_meltsan_spei');
-- DROP PUBLICATION dbz_meltsan_spei;
-- DROP TABLE public.debezium_signal, public.debezium_heartbeat;
-- DROP ROLE dbz_meltsan;
