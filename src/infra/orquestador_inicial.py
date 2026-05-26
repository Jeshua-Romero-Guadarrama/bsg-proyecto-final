"""
Orquestador en Python para los pasos batch del proyecto.

Este script ejecuta de extremo a extremo todo el flujo batch del proyecto,
desde el aprovisionamiento de recursos en GCP hasta la creación de las
vistas analíticas para Looker Studio. Se utiliza también como alternativa
cuando gcloud CLI no puede usarse, por ejemplo cuando la red local
intercepta HTTPS con un certificado que el bundle del SDK no reconoce.

Pasos que ejecuta:
    1. Aprovisionamiento de recursos GCP: bucket, dataset, tópico, suscripción.
    2. Ingesta batch del CSV histórico hacia Cloud Storage.
    3. Carga estructurada desde Storage a la tabla cruda de BigQuery.
    4. Transformación a la tabla analítica vía SQL.
    5. Entrenamiento del modelo BQML de regresión logística.
    6. Generación de la vista de evaluación con métricas y matriz de confusión.
    7. Creación de tablas de streaming vacías para Dataflow.
    8. Creación de las vistas v_kpis_batch y v_kpis_streaming para Looker Studio.

Autor: Jeshua Romero Guadarrama
Curso: BSG, Proyectos de Arquitectura de Datos en la Nube

Uso:
    python -m src.infra.orquestador_inicial
"""

import sys
import time
from pathlib import Path

from google.api_core.exceptions import AlreadyExists, Conflict, NotFound
from google.cloud import bigquery, pubsub_v1, storage

sys.path.append(str(Path(__file__).resolve().parents[2]))
from config import config
from src.ingesta.ingesta_batch import ejecutar_ingesta


RAIZ_SQL = Path(__file__).resolve().parents[2] / "sql"


def aprovisionar_pubsub() -> None:
    """
    Aprovisiona el tópico y la suscripción de Pub/Sub que consumirá el pipeline de streaming.
    Si ya existían en el proyecto se informa por consola sin sobrescribirlos.
    """
    publisher = pubsub_v1.PublisherClient()
    ruta_topico = publisher.topic_path(config.PROYECTO_ID, config.TOPIC_PUBSUB)
    try:
        publisher.create_topic(request={"name": ruta_topico})
        print(f"   Tópico creado: {ruta_topico}.")
    except AlreadyExists:
        print(f"   Tópico ya existe: {ruta_topico}.")

    subscriber = pubsub_v1.SubscriberClient()
    ruta_sub = subscriber.subscription_path(config.PROYECTO_ID, config.SUSCRIPCION_PUBSUB)
    try:
        subscriber.create_subscription(
            request={
                "name": ruta_sub,
                "topic": ruta_topico,
                "ack_deadline_seconds": 60,
            }
        )
        print(f"   Suscripción creada: {ruta_sub}.")
    except AlreadyExists:
        print(f"   Suscripción ya existe: {ruta_sub}.")
    subscriber.close()


def aprovisionar_dataset_bq(cliente_bq: bigquery.Client) -> None:
    """
    Crea el dataset en BigQuery con la ubicación correcta si todavía no existe.
    """
    ref = bigquery.DatasetReference(config.PROYECTO_ID, config.DATASET_BQ)
    dataset = bigquery.Dataset(ref)
    dataset.location = config.REGION
    dataset.description = "Almacén analítico del proyecto BSG, e-commerce."
    try:
        cliente_bq.create_dataset(dataset, exists_ok=False)
        print(f"   Dataset creado: {config.DATASET_BQ}.")
    except Conflict:
        print(f"   Dataset ya existe: {config.DATASET_BQ}.")


def ejecutar_sql_desde_archivo(cliente_bq: bigquery.Client, nombre_archivo: str) -> None:
    """
    Lee un archivo SQL del directorio sql/ y lo ejecuta como una sentencia en BigQuery.
    Espera a que termine y reporta el job_id resultante.
    """
    ruta = RAIZ_SQL / nombre_archivo
    print(f"   Ejecutando {nombre_archivo}.")
    consulta = ruta.read_text(encoding="utf-8")
    job = cliente_bq.query(consulta)
    job.result()
    print(f"      job_id: {job.job_id}, ok.")


def cargar_csv_a_tabla_cruda(cliente_bq: bigquery.Client) -> None:
    """
    Carga el CSV crudo desde Cloud Storage a la tabla ventas_crudas con un esquema explícito.
    El esquema mantiene los tipos consistentes con el dataset original.
    """
    tabla_id = f"{config.PROYECTO_ID}.{config.DATASET_BQ}.{config.TABLA_VENTAS_CRUDAS}"
    uri = f"gs://{config.BUCKET_DATA_LAKE}/{config.RUTA_CRUDOS_GCS}"
    esquema = [
        bigquery.SchemaField("invoice_no", "STRING"),
        bigquery.SchemaField("stock_code", "STRING"),
        bigquery.SchemaField("descripcion", "STRING"),
        bigquery.SchemaField("cantidad", "INT64"),
        bigquery.SchemaField("fecha_factura", "STRING"),
        bigquery.SchemaField("precio_unitario", "FLOAT64"),
        bigquery.SchemaField("cliente_id", "INT64"),
        bigquery.SchemaField("pais", "STRING"),
    ]
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.CSV,
        skip_leading_rows=1,
        allow_quoted_newlines=True,
        field_delimiter=",",
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        schema=esquema,
    )
    print(f"   Cargando {uri} en {tabla_id}.")
    inicio = time.time()
    job = cliente_bq.load_table_from_uri(uri, tabla_id, job_config=job_config)
    job.result()
    duracion = time.time() - inicio
    tabla = cliente_bq.get_table(tabla_id)
    print(
        f"      filas cargadas: {tabla.num_rows:,}, duración: {duracion:.1f}s."
    )


def ejecutar_sql_en_orden(cliente_bq: bigquery.Client, archivos: list[str]) -> None:
    """
    Ejecuta una lista de archivos SQL en orden secuencial.
    Encadena la creación de tabla cruda, transformación, entrenamiento y vistas.
    """
    for archivo in archivos:
        ejecutar_sql_desde_archivo(cliente_bq, archivo)


def main() -> None:
    """
    Punto de entrada del orquestador.
    Ejecuta en orden estricto cada uno de los pasos descritos en el docstring del módulo.
    """
    print("Inicio del orquestador batch")
    print(f"Proyecto: {config.PROYECTO_ID}")
    print(f"Región:   {config.REGION}")
    print()

    print("Paso 1, aprovisionar recursos.")
    print("   1.1 Cloud Storage y carga inicial del CSV.")
    uri = ejecutar_ingesta()
    print(f"        URI resultante: {uri}.")

    print("   1.2 Pub/Sub.")
    aprovisionar_pubsub()

    print("   1.3 BigQuery dataset.")
    cliente_bq = bigquery.Client(project=config.PROYECTO_ID)
    aprovisionar_dataset_bq(cliente_bq)

    print("\nPaso 2, crear tabla cruda y cargar CSV.")
    ejecutar_sql_desde_archivo(cliente_bq, "01_crear_dataset_y_tabla_cruda.sql")
    cargar_csv_a_tabla_cruda(cliente_bq)

    print("\nPaso 3, transformar a tabla analítica.")
    ejecutar_sql_desde_archivo(cliente_bq, "02_transformar_y_crear_tabla_analitica.sql")

    print("\nPaso 4, entrenar modelo BQML de regresión logística.")
    print("   Este paso puede tardar entre 2 y 6 minutos.")
    ejecutar_sql_desde_archivo(cliente_bq, "03_crear_modelo_bqml.sql")

    print("\nPaso 5, evaluar el modelo.")
    ejecutar_sql_desde_archivo(cliente_bq, "04_evaluar_modelo.sql")

    print("\nPaso 6, crear tablas streaming y vistas para Looker.")
    ejecutar_sql_en_orden(
        cliente_bq,
        [
            "05_crear_tabla_streaming.sql",
            "06_vista_looker_batch.sql",
            "07_vista_looker_streaming.sql",
        ],
    )

    print("\nOrquestador batch terminado correctamente.")


if __name__ == "__main__":
    main()
