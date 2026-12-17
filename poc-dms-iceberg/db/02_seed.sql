-- Synthetic seed only. No real account/RFC/name data.

INSERT INTO public.sp_ord_pago_hist (
    fecha_operacion, id, tipo_orden, estado, clave_rastreo, monto, empresa
) VALUES
    ('2026-11-10', 1001, 'E', 'LQ',  'SYN-RAST-1001', 100.00, 101),
    ('2026-11-10', 1002, 'E', 'LQ',  'SYN-RAST-1002', 250.50, 101),
    ('2026-11-10', 1003, 'R', 'TLQ', 'SYN-RAST-1003',  75.00, 202),
    ('2026-11-11', 2001, 'E', 'LQ',  'SYN-RAST-2001', 500.00, 101),
    ('2026-11-11', 2002, 'R', 'CN',  'SYN-RAST-2002',  33.33, 303),
    ('2026-11-12', 3001, 'E', 'LQ',  'SYN-RAST-3001', 999.99, 101)
ON CONFLICT DO NOTHING;

-- Seed rows also fire the outbox. Mark them published so bulk load
-- does not re-apply them as CDC (bulk is the initial Iceberg load).
UPDATE public.dms_cdc_outbox
SET published_at = now()
WHERE published_at IS NULL;
