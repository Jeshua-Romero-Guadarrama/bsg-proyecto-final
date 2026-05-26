/*
Crea las tablas destino para la parte de streaming.

La tabla ventas_streaming guarda cada evento entregado por el pipeline de
Dataflow, con su timestamp de evento y el resultado de la inferencia online
hecha contra el endpoint de Vertex AI.

La tabla agregados_streaming acumula el resultado de las ventanas de tiempo
calculadas por Dataflow, útil para alimentar gráficas en vivo en Looker.
*/


CREATE OR REPLACE TABLE `bsg-proyecto-final-jrg-2026.bsg_ecommerce.ventas_streaming` (
    invoice_no STRING,
    stock_code STRING,
    descripcion STRING,
    cantidad INT64,
    precio_unitario FLOAT64,
    cliente_id INT64,
    pais STRING,
    fecha_compra TIMESTAMP,
    monto_total FLOAT64,
    hora_compra INT64,
    dia_semana INT64,
    event_timestamp TIMESTAMP OPTIONS (description = "Instante exacto en que el productor publicó el evento."),
    probabilidad_cancelacion FLOAT64 OPTIONS (description = "Salida del endpoint Vertex AI, riesgo estimado de cancelación."),
    prediccion_cancelacion INT64 OPTIONS (description = "Predicción binaria 0 o 1 al aplicar un umbral 0.5.")
)
PARTITION BY DATE(event_timestamp)
CLUSTER BY pais;


CREATE OR REPLACE TABLE `bsg-proyecto-final-jrg-2026.bsg_ecommerce.agregados_streaming` (
    ventana_inicio TIMESTAMP,
    ventana_fin TIMESTAMP,
    pais STRING,
    total_eventos INT64,
    monto_total FLOAT64,
    tasa_cancelacion_estimada FLOAT64
);
