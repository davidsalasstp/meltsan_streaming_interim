-- Meltsan CDC staging PoC: monto cutover verify (topic.prefix meltsan.poc.spei.v2)
-- Run on spei-cdc-source after Debezium/JDBC/Iceberg are RUNNING on the v2 topic.
-- Synthetic PII only. Distinctive clave_rastreo + monto for JDBC check.

INSERT INTO public.sp_ord_pago_hist (
  fecha_operacion, id, tipo_orden, clave_rastreo, empresa,
  nombre_ordenante, cuenta_ordenante, rfc_curp_ordenante,
  tipo_pago, concepto_pago, ts_liquidacion, monto,
  ins_operante, ins_contraparte,
  nombre_beneficiario, cuenta_beneficiario, rfc_curp_beneficiario,
  estado, rfc_cep, nombre_cliente_cep
) VALUES
  (20261217, 9, 'E', 'POCTRACK0009', 1009,
   'Ordenante PoC Nueve', '646180110400000009', 'XAXX010101009',
   1, 'pago sintetic poc monto cutover', now(), 999.99,
   90646, 40012,
   'Beneficiario PoC Nueve', '012180001234567899', 'XAXX010101099',
   'LQ', NULL, NULL)
ON CONFLICT (fecha_operacion, id, tipo_orden) DO UPDATE
SET monto = EXCLUDED.monto,
    clave_rastreo = EXCLUDED.clave_rastreo,
    concepto_pago = EXCLUDED.concepto_pago;

-- Optional backfill of seed rows onto the v2 topic (new signal id).
INSERT INTO public.debezium_signal (id, type, data)
VALUES (
  'poc-hist-incr-v2-1',
  'execute-snapshot',
  '{"data-collections": ["public.sp_ord_pago_hist"], "type": "incremental"}'
)
ON CONFLICT (id) DO UPDATE
SET type = EXCLUDED.type,
    data = EXCLUDED.data;

-- Expect: JDBC spei_historica row POCTRACK0009 with monto=999.99
-- Topic: meltsan.poc.spei.v2.public.sp_ord_pago_hist
