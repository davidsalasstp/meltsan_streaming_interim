#!/usr/bin/env python3
"""Apply a fixed set of synthetic mutations (session-close style CDC).

Idempotent: safe to re-run after `make down` (fresh volume) or on a DB that
already has these changes (outbox only gets new rows when values change).
"""

from __future__ import annotations

import os

import psycopg2

DSN = os.environ.get(
    "POC_PG_DSN", "host=127.0.0.1 port=5433 dbname=spei user=spei password=spei"
)

SQL = """
-- Update estado on an existing hist row (no-op if already applied)
UPDATE public.sp_ord_pago_hist
SET estado = 'CN', monto = 101.00
WHERE fecha_operacion = '2026-11-10' AND id = 1001 AND tipo_orden = 'E'
  AND (estado IS DISTINCT FROM 'CN' OR monto IS DISTINCT FROM 101.00);

-- Delete a row (no-op if already gone)
DELETE FROM public.sp_ord_pago_hist
WHERE fecha_operacion = '2026-11-11' AND id = 2002 AND tipo_orden = 'R';

-- Insert a new hist row (session close / late arrival)
INSERT INTO public.sp_ord_pago_hist (
    fecha_operacion, id, tipo_orden, estado, clave_rastreo, monto, empresa
) VALUES (
    '2026-11-12', 3002, 'R', 'LQ', 'SYN-RAST-3002', 42.00, 202
)
ON CONFLICT (fecha_operacion, id, tipo_orden) DO NOTHING;
"""


def main():
    conn = psycopg2.connect(DSN)
    try:
        with conn.cursor() as cur:
            cur.execute(SQL)
        conn.commit()
        print("Mutations applied: update 1001→CN, delete 2002, insert 3002 (idempotent).")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
