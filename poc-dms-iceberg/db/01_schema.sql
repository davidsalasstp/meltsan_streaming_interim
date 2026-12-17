-- Source stand-in for Enlace sp_ord_pago_hist (narrow PoC column set).
-- PK matches meltsan_etl_1.2 TABLES: (fecha_operacion, id, tipo_orden).

CREATE TABLE IF NOT EXISTS public.sp_ord_pago_hist (
    fecha_operacion  date           NOT NULL,
    id               bigint         NOT NULL,
    tipo_orden       varchar(1)     NOT NULL,
    estado           varchar(10)    NOT NULL,
    clave_rastreo    varchar(40)    NOT NULL,
    monto            numeric(18, 2) NOT NULL,
    empresa          integer        NOT NULL,
    PRIMARY KEY (fecha_operacion, id, tipo_orden)
);

-- Trigger-fed outbox: stands in for DMS CDC before files hit staging.
CREATE TABLE IF NOT EXISTS public.dms_cdc_outbox (
    change_seq       bigserial      PRIMARY KEY,
    op               char(1)        NOT NULL CHECK (op IN ('I', 'U', 'D')),
    fecha_operacion  date           NOT NULL,
    id               bigint         NOT NULL,
    tipo_orden       varchar(1)     NOT NULL,
    estado           varchar(10),
    clave_rastreo    varchar(40),
    monto            numeric(18, 2),
    empresa          integer,
    published_at     timestamptz
);

CREATE OR REPLACE FUNCTION public.sp_ord_pago_hist_outbox()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO public.dms_cdc_outbox (
            op, fecha_operacion, id, tipo_orden,
            estado, clave_rastreo, monto, empresa
        ) VALUES (
            'I', NEW.fecha_operacion, NEW.id, NEW.tipo_orden,
            NEW.estado, NEW.clave_rastreo, NEW.monto, NEW.empresa
        );
        RETURN NEW;
    ELSIF TG_OP = 'UPDATE' THEN
        INSERT INTO public.dms_cdc_outbox (
            op, fecha_operacion, id, tipo_orden,
            estado, clave_rastreo, monto, empresa
        ) VALUES (
            'U', NEW.fecha_operacion, NEW.id, NEW.tipo_orden,
            NEW.estado, NEW.clave_rastreo, NEW.monto, NEW.empresa
        );
        RETURN NEW;
    ELSIF TG_OP = 'DELETE' THEN
        INSERT INTO public.dms_cdc_outbox (
            op, fecha_operacion, id, tipo_orden,
            estado, clave_rastreo, monto, empresa
        ) VALUES (
            'D', OLD.fecha_operacion, OLD.id, OLD.tipo_orden,
            OLD.estado, OLD.clave_rastreo, OLD.monto, OLD.empresa
        );
        RETURN OLD;
    END IF;
    RETURN NULL;
END;
$$;

DROP TRIGGER IF EXISTS trg_sp_ord_pago_hist_outbox ON public.sp_ord_pago_hist;
CREATE TRIGGER trg_sp_ord_pago_hist_outbox
    AFTER INSERT OR UPDATE OR DELETE ON public.sp_ord_pago_hist
    FOR EACH ROW
    EXECUTE FUNCTION public.sp_ord_pago_hist_outbox();
