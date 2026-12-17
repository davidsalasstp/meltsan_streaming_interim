-- Meltsan CDC staging PoC bootstrap for synthetic Aurora
-- Cluster: stp-staging-mx-central-1-spei-cdc-source
-- Database: spei_poc
--
-- DE-owned (not DBA / not Enlace). Synthetic PII only.
-- Aligns with MSK Connect Debezium config:
--   publication.name / slot.name = dbz_meltsan_poc_hist
--   table.include.list = public.sp_ord_pago_hist
--   signal.data.collection = public.debezium_signal
--
-- Keep db/01_spei_prereqs.sql for production Enlace (DBA change process).
-- This file is the hist-only adaptation for spei-cdc-source.
--
-- Note: pg_create_logical_replication_slot cannot run in a transaction that
-- has already written. DDL/seed commit first; slot is created afterward.

-- ---------------------------------------------------------------------------
-- Hist table (Meltsan-captured columns + tipo_orden). Types are PoC-shaped,
-- not a byte-for-byte copy of Diccionario_SPEI.
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS public.sp_ord_pago_hist (
  fecha_operacion           integer        NOT NULL,
  id                        bigint         NOT NULL,
  tipo_orden                varchar(1)     NOT NULL,  -- E / R
  clave_rastreo             varchar(30),
  empresa                   integer,
  nombre_ordenante          varchar(120),
  cuenta_ordenante          varchar(20),
  rfc_curp_ordenante        varchar(18),
  tipo_pago                 integer,
  concepto_pago             varchar(210),
  ts_liquidacion            timestamptz,
  monto                     numeric(18, 2),
  ins_operante              integer,
  ins_contraparte           integer,
  nombre_beneficiario       varchar(120),
  cuenta_beneficiario       varchar(20),
  rfc_curp_beneficiario     varchar(18),
  estado                    varchar(10),
  latitud                   numeric(12, 8),
  longitud                  numeric(12, 8),
  rfc_cep                   varchar(18),
  nombre_cliente_cep        varchar(120),
  ts_captura                timestamptz,
  tipo_cuenta_beneficiario  integer,
  tipo_cuenta_ordenante     integer,
  nombre_participante_ind   varchar(120),
  cuenta_participante_ind   varchar(20),
  rfc_participante_ind      varchar(18),
  nom_receptor_indirecto    varchar(120),
  referencia_numerica       varchar(20),
  referencia_cobranza       varchar(40),
  clave_rastreo_dev         varchar(30),
  fecha_op_original         integer,
  nom_beneficiario_remesa   varchar(120),
  tipo_cta_emisor_remesa    integer,
  cuenta_emisor_remesa      varchar(20),
  rfc_curp_emisor_remesa    varchar(18),
  identificador_remesa      varchar(40),
  nom_proveedor_extranjero  varchar(120),
  nom_proveedor_nacional    varchar(120),
  nombre_beneficiario2      varchar(120),
  rfc_curp_beneficiario2    varchar(18),
  cuenta_liquidadora        varchar(20),
  razon_rechazo             varchar(120),
  causa_devolucion          integer,
  error                     integer,
  medio_entrega             integer,
  tipo_operacion            integer,
  email_beneficiario        varchar(120),
  ts_devolucion             timestamptz,
  ts_entrega                timestamptz,
  ts_confirmacion           timestamptz,
  PRIMARY KEY (fecha_operacion, id, tipo_orden)
);

-- ---------------------------------------------------------------------------
-- Debezium support tables
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS public.debezium_heartbeat (
  id integer PRIMARY KEY,
  ts timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS public.debezium_signal (
  id   varchar(64) PRIMARY KEY,
  type varchar(32) NOT NULL,
  data varchar(2048)
);

-- ---------------------------------------------------------------------------
-- Optional PoC role (connector currently uses Aurora master via RDS secret).
-- Create when you fill stp-staging-…-sm-dbz-spei-cdc-poc with dbz_meltsan.
-- ---------------------------------------------------------------------------
-- CREATE ROLE dbz_meltsan WITH LOGIN REPLICATION PASSWORD '<FILL_OUT_OF_BAND>';
-- GRANT CONNECT ON DATABASE spei_poc TO dbz_meltsan;
-- GRANT USAGE ON SCHEMA public TO dbz_meltsan;
-- GRANT SELECT ON public.sp_ord_pago_hist TO dbz_meltsan;
-- GRANT SELECT, INSERT, UPDATE ON public.debezium_heartbeat TO dbz_meltsan;
-- GRANT SELECT, INSERT, DELETE ON public.debezium_signal TO dbz_meltsan;

-- ---------------------------------------------------------------------------
-- Publication (names must match the Debezium connector)
-- ---------------------------------------------------------------------------
DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'dbz_meltsan_poc_hist') THEN
    CREATE PUBLICATION dbz_meltsan_poc_hist FOR TABLE
      public.sp_ord_pago_hist,
      public.debezium_signal,
      public.debezium_heartbeat
    WITH (publish = 'insert, update, delete, truncate');
  END IF;
END $$;

-- ---------------------------------------------------------------------------
-- Synthetic seed rows (fake PII only)
-- ---------------------------------------------------------------------------
INSERT INTO public.sp_ord_pago_hist (
  fecha_operacion, id, tipo_orden, clave_rastreo, empresa,
  nombre_ordenante, cuenta_ordenante, rfc_curp_ordenante,
  tipo_pago, concepto_pago, ts_liquidacion, monto,
  ins_operante, ins_contraparte,
  nombre_beneficiario, cuenta_beneficiario, rfc_curp_beneficiario,
  estado, rfc_cep, nombre_cliente_cep
) VALUES
  (20261216, 1, 'E', 'POCTRACK0001', 1001,
   'Ordenante PoC Uno', '646180110400000001', 'XAXX010101000',
   1, 'pago sintetic poc', now(), 100.50,
   90646, 40012,
   'Beneficiario PoC Uno', '012180001234567890', 'XAXX010101001',
   'LQ', NULL, NULL),
  (20261216, 2, 'R', 'POCTRACK0002', 1002,
   'Ordenante PoC Dos', '646180110400000002', 'XAXX010101002',
   1, 'pago sintetic poc 2', now(), 250.00,
   40012, 90646,
   'Beneficiario PoC Dos', '012180001234567891', 'XAXX010101003',
   'LQ', 'XAXX010101CEP', 'Cliente CEP PoC')
ON CONFLICT (fecha_operacion, id, tipo_orden) DO NOTHING;

-- ---------------------------------------------------------------------------
-- Replication slot (must NOT share a transaction with the writes above)
-- ---------------------------------------------------------------------------
SELECT pg_create_logical_replication_slot('dbz_meltsan_poc_hist', 'pgoutput')
WHERE NOT EXISTS (
  SELECT 1 FROM pg_replication_slots WHERE slot_name = 'dbz_meltsan_poc_hist'
);

-- After apply: restart or recreate
--   stp-staging-mx-central-1-mskc-dbz-spei-cdc-poc
-- Prefer publication.autocreate.mode=disabled once this script has run.
