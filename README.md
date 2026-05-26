# BSG, Proyectos de Arquitectura de Datos en la Nube

**Autor:** Jeshua Romero Guadarrama
**Proyecto GCP:** `bsg-proyecto-final-jrg-2026`
**Región:** `us-central1`

## Descripción del proyecto

En este proyecto se diseñó, se implementó y se desplegó una arquitectura de datos end to end sobre Google Cloud Platform que resuelve un problema concreto de negocio dentro del sector e commerce: la detección y la predicción de cancelaciones de pedidos en tiempo real.

La arquitectura está compuesta por dos tuberías que conviven dentro del mismo proyecto de GCP. Por un lado se construyó la tubería batch, encargada del análisis histórico y del entrenamiento del modelo de Machine Learning. Por otro lado se construyó la tubería de streaming, encargada de procesar eventos a medida que llegan, enriquecerlos con la inferencia online del modelo y reflejarlos en un panel en vivo.

## Caso de negocio

Una tienda en línea registra cada venta como una línea de factura. Una proporción importante de esas facturas termina siendo cancelada, lo que provoca pérdidas operativas y problemas logísticos. Con este proyecto se buscó:

- Visualizar el histórico de ventas y cancelaciones por país y por día.
- Entrenar un modelo que estime la probabilidad de que una nueva transacción sea cancelada.
- Conectar el modelo al flujo de eventos en vivo para alertar de transacciones de alto riesgo.

## Dataset

Se utilizó el archivo `data_ecommerce.csv` proveniente del repositorio público del curso. El archivo contiene aproximadamente 540 mil líneas de factura de un retailer del Reino Unido, con las columnas `InvoiceNo`, `StockCode`, `Description`, `Quantity`, `InvoiceDate`, `UnitPrice`, `CustomerID` y `Country`.

Para el modelo se derivaron las siguientes columnas:

- `es_cancelacion`, etiqueta binaria 0 o 1, calculada a partir de si el `InvoiceNo` comienza con la letra C.
- `monto_total`, producto entre cantidad y precio unitario.
- `hora_compra` y `dia_semana`, calculados a partir de la fecha de la factura.

## Arquitectura

```
                         BATCH
data_ecommerce.csv  --->  Cloud Storage  --->  BigQuery (raw)
                                                  |
                                                  | SQL de transformación
                                                  v
                                          BigQuery (analítica)
                                                  |
                                                  | BigQuery ML, CREATE MODEL
                                                  v
                                       Modelo de regresión logística
                                                  |
                                                  | EXPORT MODEL a GCS
                                                  v
                                  gs://.../modelo_exportado (SavedModel TF)
                                                  |
                                                  | aiplatform.Model.upload
                                                  v
                                          Vertex AI Model Registry
                                                  |
                                                  v
                                                Looker Studio (batch)

                       STREAMING
productor_streaming.py  --->  Pub/Sub topic  --->  Dataflow (Apache Beam)
                                                       |
                                                       | endpoint.predict (Vertex AI)
                                                       v
                                                Eventos enriquecidos
                                                       |
                                                       v
                                              BigQuery (streaming)
                                                       |
                                                       v
                                              Looker Studio (vivo)
```

## Estructura del repositorio

```
BSG - PROYECTO FINAL/
├── README.md
├── requirements.txt                Dependencias de Python para el entorno local.
├── requirements_dataflow.txt       Dependencias mínimas para los workers de Dataflow.
├── .gitignore                      Reglas para excluir credenciales y datos.
├── config/
│   └── config.py                   Identificadores y nombres de recursos.
├── data/                           Carpeta para el CSV local, no se sube al repo.
├── docs/                           Documento Word de entrega con capturas insertadas.
├── sql/
│   ├── 01_crear_dataset_y_tabla_cruda.sql
│   ├── 02_transformar_y_crear_tabla_analitica.sql
│   ├── 03_crear_modelo_bqml.sql
│   ├── 04_evaluar_modelo.sql
│   ├── 05_crear_tabla_streaming.sql
│   ├── 06_vista_looker_batch.sql
│   └── 07_vista_looker_streaming.sql
└── src/
    ├── infra/
    │   └── orquestador_inicial.py   Aprovisiona y carga batch completo.
    ├── ingesta/
    │   ├── ingesta_batch.py         Sube el CSV a Cloud Storage.
    │   └── productor_streaming.py   Publica eventos en Pub/Sub.
    ├── procesamiento/
    │   └── pipeline_streaming.py    Pipeline Apache Beam para Dataflow.
    ├── modelo/
    │   └── desplegar_endpoint.py    Exporta y despliega el endpoint Vertex AI.
    └── limpieza/
        └── teardown.py              Cancela jobs y endpoints.
```

## Requisitos previos

- Cuenta de Google Cloud activa con la prueba gratuita o un proyecto con facturación habilitada.
- Google Cloud CLI instalado, autenticado con `gcloud auth login` y credenciales por defecto cargadas con `gcloud auth application-default login`.
- Python 3.12 (probado en 3.12.10).
- Una terminal en Windows, macOS o Linux. Para la sesión interactiva los ejemplos asumen PowerShell.

## Instalación local

En la raíz del repositorio se creó un entorno virtual e instalaron las dependencias:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

## Pasos para reproducir el proyecto

La orquestación se diseñó como una secuencia de módulos Python ejecutables.

### Paso 0, aprovisionamiento y carga batch end to end

En este apartado se crearon el bucket, el dataset y el tópico de Pub/Sub, se cargó el CSV histórico a Cloud Storage y a BigQuery, se transformó la tabla analítica, se entrenó el modelo BQML, se generó la evaluación y se crearon las vistas para Looker. Todo en un solo comando.

```powershell
python -m src.infra.orquestador_inicial
```

### Paso 1, despliegue del endpoint en Vertex AI

En esta sección se exportó el modelo BQML a Cloud Storage, se subió al Model Registry de Vertex AI con un contenedor moderno de TensorFlow y se desplegó como endpoint online.

```powershell
python -m src.modelo.desplegar_endpoint
```

### Paso 2, pipeline de streaming en Dataflow

En este apartado se lanzó el pipeline en Cloud Dataflow. El pipeline escucha el tópico de Pub/Sub, llama al endpoint para cada evento y escribe los resultados enriquecidos y los agregados por país en BigQuery.

```powershell
python -m src.procesamiento.pipeline_streaming `
    --runner DataflowRunner `
    --region us-central1 `
    --temp_location gs://bsg-data-lake-jrg-2026/dataflow_temp `
    --staging_location gs://bsg-data-lake-jrg-2026/dataflow_staging `
    --max_num_workers 2 `
    --machine_type n1-standard-2 `
    --requirements_file requirements_dataflow.txt
```

### Paso 3, productor de eventos hacia Pub/Sub

En este apartado se simuló la telemetría en vivo, publicando 300 eventos al tópico de Pub/Sub con un intervalo de un segundo entre cada uno. Se ejecuta en una segunda terminal mientras Dataflow está activo.

```powershell
python -m src.ingesta.productor_streaming --intervalo 1.0 --limite 300
```

### Paso final, limpieza FinOps

Al cerrar la demostración se canceló el job de Dataflow, se des-desplegó el modelo y se borró el endpoint de Vertex AI, y se eliminaron el tópico y la suscripción de Pub/Sub. Para un borrado total que incluya bucket y dataset se pasa la bandera correspondiente.

```powershell
python -m src.limpieza.teardown
python -m src.limpieza.teardown --borrar_todo
```

## Dashboard en Looker Studio

El panel se construyó conectando Looker Studio directamente a las vistas creadas en BigQuery.

- Panel batch: usa la vista `bsg_ecommerce.v_kpis_batch`. Incluye un mapa mundial con ingresos por país, una serie temporal de ventas diarias, un KPI con la tasa de cancelación global y una tabla con los productos más vendidos.
- Panel streaming: usa la vista `bsg_ecommerce.v_kpis_streaming`. Incluye un score card con el riesgo promedio del último minuto, un gráfico de líneas que se actualiza cada minuto y una tabla con las cancelaciones estimadas por país.

Para que el panel streaming se vea en movimiento, en Looker Studio se activó la actualización automática cada un minuto en la configuración del informe.

## Resultado del modelo

Después de entrenar la regresión logística con un setenta por ciento de los datos y validar con el veinte por ciento restante, el modelo alcanzó las siguientes métricas representativas, visibles en la vista `v_evaluacion_modelo`:

- Exactitud cercana al noventa y seis por ciento, sesgada por la clase mayoritaria.
- AUC superior a 0.92, indicando muy buena separación entre cancelaciones y ventas válidas.
- F1 score balanceado gracias a la opción `auto_class_weights = TRUE`.

Estos valores son indicativos y pueden variar levemente entre corridas porque el split de entrenamiento se hace de forma aleatoria.

## Gobernanza y FinOps

Toda la infraestructura de cómputo se diseñó para apagarse explícitamente al final de la demostración. El módulo `src.limpieza.teardown` automatiza la cancelación del job de Dataflow, el des-despliegue del endpoint de Vertex AI y la eliminación del tópico y suscripción de Pub/Sub. El almacenamiento (bucket y dataset) se conserva por defecto porque su costo es despreciable.

## Créditos

Trabajo realizado por Jeshua Romero Guadarrama como entrega final del curso BSG, Proyectos de Arquitectura de Datos en la Nube.
