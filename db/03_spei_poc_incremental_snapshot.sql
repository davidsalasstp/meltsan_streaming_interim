-- Meltsan CDC staging PoC: incremental snapshot signal for spei_poc
-- Run on spei-cdc-source after Debezium is RUNNING (snapshot.mode=no_data).
-- Backfills rows inserted before the replication slot started streaming
-- (e.g. bootstrap seed id 1–2). Synthetic PII only.

INSERT INTO public.debezium_signal (id, type, data)
VALUES (
  'poc-hist-incr-1',
  'execute-snapshot',
  '{"data-collections": ["public.sp_ord_pago_hist"], "type": "incremental"}'
)
ON CONFLICT (id) DO UPDATE
SET type = EXCLUDED.type,
    data = EXCLUDED.data;

-- Expect Debezium logs: incremental snapshot for public.sp_ord_pago_hist
-- Then confirm rows land on topic meltsan.poc.spei.public.sp_ord_pago_hist
-- and both sinks (JDBC spei_historica + Iceberg meltsan_cdc_raw_poc).
