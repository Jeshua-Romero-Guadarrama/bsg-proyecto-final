/*
Entrena un modelo de regresión logística directamente en BigQuery ML.
El objetivo es predecir si una transacción será una cancelación, usando
variables sencillas y rápidas de calcular en línea, lo que permitirá luego
exportar el modelo y servirlo en Vertex AI como endpoint en tiempo real.

Se reserva un 20 por ciento de los datos para validación automática, con la
opción DATA_SPLIT_METHOD = "RANDOM" para mantener la simplicidad y reproducir
el resultado en la rúbrica.
*/


CREATE OR REPLACE MODEL `bsg-proyecto-final-jrg-2026.bsg_ecommerce.modelo_cancelaciones`
OPTIONS (
    model_type = "LOGISTIC_REG",
    input_label_cols = ["es_cancelacion"],
    auto_class_weights = TRUE,
    data_split_method = "RANDOM",
    data_split_eval_fraction = 0.2
) AS
SELECT
    es_cancelacion,
    cantidad,
    precio_unitario,
    monto_total,
    hora_compra,
    dia_semana,
    pais
FROM `bsg-proyecto-final-jrg-2026.bsg_ecommerce.ventas_analitica`
WHERE
    cantidad BETWEEN -2000 AND 2000
    AND precio_unitario BETWEEN 0 AND 10000;
