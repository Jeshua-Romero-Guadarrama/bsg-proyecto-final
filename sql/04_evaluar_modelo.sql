/*
Genera la evaluación del modelo de cancelaciones y la persiste como vista
para conectarla a Looker Studio.

Incluye dos resultados clave:
    1. Métricas globales con ML.EVALUATE, precisión, recall, AUC, log loss.
    2. Matriz de confusión con ML.CONFUSION_MATRIX usando un umbral de 0.5.
*/


CREATE OR REPLACE VIEW `bsg-proyecto-final-jrg-2026.bsg_ecommerce.v_evaluacion_modelo` AS
SELECT
    "regresion_logistica" AS algoritmo,
    CAST(precision AS FLOAT64) AS precision_modelo,
    CAST(recall AS FLOAT64) AS recall_modelo,
    CAST(accuracy AS FLOAT64) AS exactitud,
    CAST(f1_score AS FLOAT64) AS f1_score,
    CAST(log_loss AS FLOAT64) AS log_loss,
    CAST(roc_auc AS FLOAT64) AS area_bajo_curva
FROM ML.EVALUATE(
    MODEL `bsg-proyecto-final-jrg-2026.bsg_ecommerce.modelo_cancelaciones`
);


CREATE OR REPLACE TABLE `bsg-proyecto-final-jrg-2026.bsg_ecommerce.matriz_confusion` AS
SELECT *
FROM ML.CONFUSION_MATRIX(
    MODEL `bsg-proyecto-final-jrg-2026.bsg_ecommerce.modelo_cancelaciones`,
    (
        SELECT
            es_cancelacion,
            cantidad,
            precio_unitario,
            monto_total,
            hora_compra,
            dia_semana,
            pais
        FROM `bsg-proyecto-final-jrg-2026.bsg_ecommerce.ventas_analitica`
    ),
    STRUCT(0.5 AS threshold)
);
