/*
Vista para el panel streaming de Looker Studio.

Combina los eventos recientes con la probabilidad de cancelación calculada en
línea por el endpoint de Vertex AI. Está diseñada para gráficos que se
refresquen cada minuto y muestren el pulso del flujo en vivo.
*/


CREATE OR REPLACE VIEW `bsg-proyecto-final-jrg-2026.bsg_ecommerce.v_kpis_streaming` AS
SELECT
    TIMESTAMP_TRUNC(event_timestamp, MINUTE) AS minuto,
    pais,
    COUNT(*) AS eventos,
    SUM(monto_total) AS monto_total,
    AVG(probabilidad_cancelacion) AS riesgo_promedio,
    SUM(prediccion_cancelacion) AS cancelaciones_estimadas
FROM `bsg-proyecto-final-jrg-2026.bsg_ecommerce.ventas_streaming`
WHERE event_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 2 HOUR)
GROUP BY minuto, pais
ORDER BY minuto DESC;
