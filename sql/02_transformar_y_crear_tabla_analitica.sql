/*
Transforma la tabla cruda en una tabla analítica lista para análisis y para el
entrenamiento del modelo. Calcula columnas derivadas como la marca de
cancelación, el monto total, la hora del día y el día de la semana.
*/


CREATE OR REPLACE TABLE `bsg-proyecto-final-jrg-2026.bsg_ecommerce.ventas_analitica`
PARTITION BY DATE(fecha_compra)
CLUSTER BY pais, es_cancelacion AS
WITH base AS (
    SELECT
        invoice_no,
        stock_code,
        descripcion,
        cantidad,
        precio_unitario,
        cliente_id,
        pais,
        SAFE.PARSE_DATETIME("%m/%d/%Y %H:%M", fecha_factura) AS fecha_compra
    FROM `bsg-proyecto-final-jrg-2026.bsg_ecommerce.ventas_crudas`
    WHERE
        cantidad IS NOT NULL
        AND precio_unitario IS NOT NULL
)
SELECT
    invoice_no,
    stock_code,
    descripcion,
    cantidad,
    precio_unitario,
    cliente_id,
    pais,
    fecha_compra,
    cantidad * precio_unitario AS monto_total,
    EXTRACT(HOUR FROM fecha_compra) AS hora_compra,
    EXTRACT(DAYOFWEEK FROM fecha_compra) AS dia_semana,
    EXTRACT(DATE FROM fecha_compra) AS fecha_dia,
    CASE
        WHEN STARTS_WITH(invoice_no, "C") THEN 1
        ELSE 0
    END AS es_cancelacion
FROM base
WHERE fecha_compra IS NOT NULL;
