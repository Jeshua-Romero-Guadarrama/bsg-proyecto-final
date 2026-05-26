/*
Vista consolidada para el panel batch de Looker Studio.

Expone un conjunto compacto de columnas pensadas para los gráficos del
dashboard histórico: ventas totales por país, evolución diaria y proporción
de cancelaciones.
*/


CREATE OR REPLACE VIEW `bsg-proyecto-final-jrg-2026.bsg_ecommerce.v_kpis_batch` AS
SELECT
    fecha_dia,
    pais,
    COUNT(DISTINCT invoice_no) AS facturas_unicas,
    SUM(IF(es_cancelacion = 1, 1, 0)) AS cancelaciones,
    SUM(IF(es_cancelacion = 0, 1, 0)) AS ventas_validas,
    SAFE_DIVIDE(
        SUM(IF(es_cancelacion = 1, 1, 0)),
        COUNT(*)
    ) AS tasa_cancelacion,
    SUM(IF(es_cancelacion = 0, monto_total, 0)) AS ingresos_netos,
    SUM(IF(es_cancelacion = 1, monto_total, 0)) AS monto_cancelado,
    AVG(IF(es_cancelacion = 0, monto_total, NULL)) AS ticket_promedio
FROM `bsg-proyecto-final-jrg-2026.bsg_ecommerce.ventas_analitica`
GROUP BY fecha_dia, pais;
