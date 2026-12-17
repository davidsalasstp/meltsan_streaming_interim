# 02. Layout mapping: the 63 workbook rows

Source: `Información Layout Meltsan.xlsx` (sheet "Hoja 1", 63 rows: 31 "Existente", 32 "Nuevo").

Formats are taken from sheet "Definición de valores en layout" of `reference/Operaciones Meltsan (1).xlsx`. That sheet's example values are left out on purpose.

Conventions:

- `o.` is the operation row: `sp_ord_pago` for tipo E, `sp_ord_pago_rec` for tipo R, or `sp_ord_pago_hist` after session close. The column names are the same in the three tables.
- **1.1 col** is the column number in v1's 31-column file, kept unchanged by `--LAYOUT_VERSION 1.1`.
- **1.2 col** is the column number in the 65-column file. Columns 1 to 31 are identical to 1.1; 32 to 65 are appended in workbook order.
- The code is `extra_cols()` and the `transform_tipo_e` / `transform_tipo_r` functions in [`glue/pld_ordenes_hourly_etl.py`](../glue/pld_ordenes_hourly_etl.py).

## Existing fields (rows 1 to 31)

| # | Workbook field | CSV column (1.1 col) | Source | Rule |
|---|---|---|---|---|
| 1 | codOper | codOper (1) | `o.id` | |
| 2 | cveTipoOrden, tipooperacionId | cveTipoOrden (2), tipooperacionId (6) | the table (E / R) | tipooperacionId: E → `02`, R → `01` |
| 3 | instrmonetarioId | instrmonetarioId (7) | constant | `3` |
| 4 | sucursalId | sucursalId (3) | constant | `1` |
| 5 | monedaId | monedaId (13) | constant | `MXN` |
| 6 | fechaOperacion | fechaOperacion (23) | `o.fecha_operacion` | YYYYMMDD → DD/MM/YYYY |
| 7 | cveTipoPago | cveTipoPago (5) | `o.tipo_pago` | |
| 8 | claveRastreo | claveRastreo (22) | `o.clave_rastreo` | |
| 9 | montoMnCntr, montoCntr | (11), (12) | `o.monto` | numeric(19,2) |
| 10 | fechaOperacionCntr, horaOperacion | (9), (10) | `o.ts_liquidacion` | epoch ms → DD/MM/YYYY and HH:mm:ss |
| 11 | subprefijo | subPrefijo (25) | `sp_config_empresas.subprefijo` by `o.empresa` | default `0` |
| 12 | prefijo | prefijo (24) | `sp_config_empresas.prefijo` by `o.empresa` | default `0` |
| 13 | considerada | considerada (26) | rule R1 on `o.tipo_pago` | `1` = estudiar, `2` = no, as v1 sends it (the definition sheet says 1 / 0: doc 05, Q8) |
| 14 | cveBancoOrigen | cveBancoOrigen (14) | E: `o.ins_operante`; R: `o.ins_contraparte` | |
| 15 | dsBancoOrigen | dsBancoOrigen (15) | `sp_instituciones.nombre` of the above | |
| 16 | cveBancoDestino | cveBancoDestino (16) | E: `o.ins_contraparte`; R: `o.ins_operante` | |
| 17 | dsBancoDestino | dsBancoDestino (17) | `sp_instituciones.nombre` of the above | |
| 18 | estado | estado (29) | `o.estado` | Rule R4 overwrites it with D or RE on an original that was returned |
| 19 | dsOperacion | dsOperacion (8) | `o.concepto_pago` | |
| 20 | dsNombreBeneficiario | dsNombreBeneficiario (19) | `o.nombre_beneficiario` | |
| 21 | cuentaBeneficiario | cuentaBeneficiario (20) | `o.cuenta_beneficiario` | |
| 22 | idPersona (Ordenes Recibidas) | idPersona (4), R rows | `sp_datos_grales_empresa.rfc_ord` when `participante_indirecto = 0`; `pld_cuentas.rfc` by `cuenta_beneficiario` when `= 1` | v1 rule, unchanged |
| 23 | rfcCurpBeneficiario | **1.2 only**, rfcCurpBeneficiario (32) | `o.rfc_curp_beneficiario` | not sent by v1 |
| 24 | dsNombreDepositante | dsNombreDepositante (18) | `o.nombre_ordenante` | |
| 25 | cuentaOrdenante | cuentaOrdenante (21) | `o.cuenta_ordenante` | |
| 26 | idPersona (Ordenes Enviadas) | idPersona (4), E rows | `o.rfc_curp_ordenante` | |
| 27 | rfcCurpOrdenante | **1.2 only**, rfcCurpOrdenante (33) | `o.rfc_curp_ordenante` | not sent by v1 |
| 28 | rfcBeneficiario (CEP) | rfcCurpCep (31) | `o.rfc_cep` | v1 took `pld_ordenes_dia.rfc_curp_cep` (doc 01, "The logic that replaces the trigger") |
| 29 | dsNombreBeneficiario (CEP) | nombreCep (30) | `o.nombre_cliente_cep` | likewise `nombre_cep` |
| 30 | latitud | latitud (27) | `o.latitud` | quotes stripped, default 19.3701116 |
| 31 | longitud | longitud (28) | `o.longitud` | quotes stripped, default -99.1826995 |

v1 names kept for rows 28 and 29 (`rfcCurpCep`, `nombreCep`): the workbook repeats `dsNombreBeneficiario` for two different fields, so its names can't be used as headers there.

## New fields (rows 32 to 63)

All are read straight from the operation row. The CSV header is the workbook's "Meltsan request" name, first word only.

| # | Workbook field | 1.2 col | Source | Rule | Workbook note |
|---|---|---|---|---|---|
| 32 | tsCaptura | 34 | `o.ts_captura` | epoch ms → DD/MM/YYYY HH:mm:ss, one column (Q5) | |
| 33 | empresa | 35 | `o.empresa` | | |
| 34 | idCliente | 36 | `o.empresa` | same value as `empresa` (decision 2026-11-09; was SICLI) | |
| 35 | tipoCuentaBeneficiario | 37 | `o.tipo_cuenta_beneficiario` | code; catalog `sp_tipo_cuenta` | Solicitar definición |
| 36 | tipoCuentaOrdenante | 38 | `o.tipo_cuenta_ordenante` | code; catalog `sp_tipo_cuenta` | Solicitar definición |
| 37 | nombreParticipanteInd | 39 | `o.nombre_participante_ind` | | |
| 38 | cuentaParticipanteInd | 40 | `o.cuenta_participante_ind` | | |
| 39 | rfcParticipanteInd | 41 | `o.rfc_participante_ind` | | |
| 40 | nomReceptorIndirecto | 42 | `o.nom_receptor_indirecto` | | |
| 41 | referenciaNumerica | 43 | `o.referencia_numerica` | | |
| 42 | referenciaCobranza | 44 | `o.referencia_cobranza` | | |
| 43 | claveRastreoDev | 45 | `o.clave_rastreo_dev` | | |
| 44 | fechaOpOriginal | 46 | `o.fecha_op_original` | YYYYMMDD → DD/MM/YYYY | |
| 45 | nomBeneficiarioRemesa | 47 | `o.nom_beneficiario_remesa` | remesas (tipos 35, 36) | |
| 46 | tipoCtaEmisorRemesa | 48 | `o.tipo_cta_emisor_remesa` | | |
| 47 | cuentaEmisorRemesa | 49 | `o.cuenta_emisor_remesa` | | |
| 48 | rfcCurpEmisorRemesa | 50 | `o.rfc_curp_emisor_remesa` | | |
| 49 | identificadorRemesa | 51 | `o.identificador_remesa` | | |
| 50 | nomProveedorExtranjero | 52 | `o.nom_proveedor_extranjero` | | |
| 51 | nomProveedorNacional | 53 | `o.nom_proveedor_nacional` | | |
| 52 | nombreBeneficiario2 | 54 | `o.nombre_beneficiario2` | | Solicitar definición |
| 53 | rfcCurpBeneficiario2 | 55 | `o.rfc_curp_beneficiario2` | | Solicitar definición |
| 54 | CuentaLiquidadora | 56 | `o.cuenta_liquidadora` | | |
| 55 | razon_rechazo | 57 | `o.razon_rechazo` | free text (varchar 128) | |
| 56 | causa_devolucion | 58 | `o.causa_devolucion` | code; catalog `sp_causas_devolucion` | |
| 57 | error | 59 | `o.error` | code; catalog `sp_errores` | |
| 58 | medio_entrega | 60 | `o.medio_entrega` | code; catalog `sp_medio_entrega` | Solicitar definición |
| 59 | tipo_operacion | 61 | `o.tipo_operacion` | code; catalog `sp_tipo_operacion` | Solicitar definición |
| 60 | email_beneficiario | 62 | `o.email_beneficiario` | | |
| 61 | ts_devolucion | 63 | `o.ts_devolucion` | epoch ms → DD/MM/YYYY HH:mm:ss (Q5) | |
| 62 | ts_entrega | 64 | `o.ts_entrega` | same | |
| 63 | ts_confirmacion | 65 | `o.ts_confirmacion` | same | |

## The six "Solicitar definición" fields

The workbook asks where these come from. They are columns of the operations tables, and each one is a code with a catalog the dictionary documents:

| Field | Column | Catalog (`clave` → `descripcion`) |
|---|---|---|
| tipoCuentaBeneficiario, tipoCuentaOrdenante | `tipo_cuenta_beneficiario`, `tipo_cuenta_ordenante` (integer) | `sp_tipo_cuenta` |
| nombreBeneficiario2, rfcCurpBeneficiario2 | `nombre_beneficiario2` (varchar 40), `rfc_curp_beneficiario2` (varchar 20) | none; the second beneficiary of the operation, as captured |
| medio_entrega | `medio_entrega` (integer) | `sp_medio_entrega` (also carries `clave_institucion`) |
| tipo_operacion | `tipo_operacion` (integer) | `sp_tipo_operacion` |

The file sends the codes. If Meltsan wants descriptions instead, or both, the catalogs, already replicated with `clave` and `descripcion` (doc 01), need a join; that is Q6.
