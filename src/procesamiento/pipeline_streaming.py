"""
Pipeline de streaming en Apache Beam, desplegable en Cloud Dataflow.

Lee los eventos publicados por el productor en Pub/Sub, los enriquece con la
predicción del endpoint de Vertex AI, calcula agregados por país en ventanas
de tiempo fijas y escribe los resultados en dos tablas de BigQuery.

Topología:
    Pub/Sub  ──►  Parseo JSON  ──►  Inferencia Vertex AI  ──►  BigQuery ventas_streaming
                                                          ──►  Ventana 1 min ──► BigQuery agregados_streaming

Autor: Jeshua Romero Guadarrama
Curso: BSG, Proyectos de Arquitectura de Datos en la Nube

Ejecución local con DirectRunner para pruebas rápidas:
    python -m src.procesamiento.pipeline_streaming --runner DirectRunner

Ejecución en Dataflow:
    python -m src.procesamiento.pipeline_streaming \\
        --runner DataflowRunner \\
        --region us-central1 \\
        --temp_location gs://bsg-data-lake-jrg-2026/dataflow_temp \\
        --staging_location gs://bsg-data-lake-jrg-2026/dataflow_staging \\
        --max_num_workers 2 \\
        --machine_type n1-standard-2 \\
        --requirements_file requirements_dataflow.txt
"""

import argparse
import json
import logging
import sys
from datetime import datetime
from pathlib import Path

import apache_beam as beam
from apache_beam.options.pipeline_options import (
    GoogleCloudOptions,
    PipelineOptions,
    StandardOptions,
    WorkerOptions,
)
from apache_beam.transforms.window import FixedWindows

sys.path.append(str(Path(__file__).resolve().parents[2]))
from config import config


CAMPOS_PREDICTORES = [
    "cantidad",
    "precio_unitario",
    "monto_total",
    "hora_compra",
    "dia_semana",
    "pais",
]


def construir_argumentos(argv: list[str] | None) -> tuple[argparse.Namespace, list[str]]:
    """
    Define los argumentos específicos del pipeline y deja pasar el resto a
    PipelineOptions de Beam, que entiende flags como --runner o --region.
    """
    parser = argparse.ArgumentParser(description="Pipeline streaming BSG en Beam.")
    parser.add_argument(
        "--ventana_segundos",
        type=int,
        default=60,
        help="Tamaño de la ventana fija para los agregados, por defecto 60 segundos.",
    )
    return parser.parse_known_args(argv)


def parsear_mensaje(mensaje_bytes: bytes) -> dict | None:
    """
    Decodifica el mensaje de Pub/Sub a JSON y normaliza tipos numéricos.
    Devuelve None si el mensaje viene corrupto, para que la pipeline lo descarte sin caerse.
    """
    try:
        evento = json.loads(mensaje_bytes.decode("utf-8"))
        evento["cantidad"] = int(evento.get("cantidad", 0))
        evento["precio_unitario"] = float(evento.get("precio_unitario", 0.0))
        evento["monto_total"] = float(evento.get("monto_total", 0.0))
        evento["hora_compra"] = int(evento.get("hora_compra", 0))
        evento["dia_semana"] = int(evento.get("dia_semana", 0))
        return evento
    except (json.JSONDecodeError, ValueError, TypeError):
        logging.warning("Mensaje descartado por error de parseo.")
        return None


class InferirCancelacion(beam.DoFn):
    """
    DoFn que llama al endpoint online de Vertex AI para cada evento.
    El cliente se construye una sola vez por worker en setup() para evitar el
    costo de inicialización por cada elemento procesado.
    """

    def __init__(self, proyecto_id: str, region: str, display_endpoint: str):
        self.proyecto_id = proyecto_id
        self.region = region
        self.display_endpoint = display_endpoint
        self.endpoint = None

    def setup(self) -> None:
        """
        Inicializa el cliente de Vertex AI una sola vez por worker.
        """
        from google.cloud import aiplatform

        aiplatform.init(project=self.proyecto_id, location=self.region)
        endpoints = aiplatform.Endpoint.list(
            filter=f'display_name="{self.display_endpoint}"'
        )
        if not endpoints:
            raise RuntimeError(
                "No se encontró el endpoint de Vertex AI. Verifica que el script "
                "desplegar_endpoint.py se ejecutó antes de iniciar Dataflow."
            )
        self.endpoint = endpoints[0]

    def process(self, evento: dict):
        """
        Invoca el endpoint con las variables predictoras del evento y agrega
        la probabilidad y la predicción binaria al diccionario resultante.
        """
        instancia = {campo: evento.get(campo) for campo in CAMPOS_PREDICTORES}
        try:
            respuesta = self.endpoint.predict(instances=[instancia])
            probabilidad = float(_extraer_probabilidad(respuesta.predictions[0]))
        except Exception as error:
            logging.warning("Fallo en predicción, asignando probabilidad 0. Detalle: %s", error)
            probabilidad = 0.0

        evento["probabilidad_cancelacion"] = probabilidad
        evento["prediccion_cancelacion"] = 1 if probabilidad >= 0.5 else 0
        evento["fecha_compra"] = _normalizar_timestamp(evento.get("fecha_compra"))
        evento["event_timestamp"] = _normalizar_timestamp(evento.get("event_timestamp"))
        yield evento


def _extraer_probabilidad(prediccion: dict) -> float:
    """
    Recupera la probabilidad de la clase positiva (cancelación) desde la
    respuesta del modelo servido en Vertex AI.

    El SavedModel exportado por BigQuery ML responde con dos arreglos
    paralelos, es_cancelacion_values y es_cancelacion_probs, donde el primer
    índice corresponde a la clase 1 (cancelación) y el segundo a la 0.
    Esta función localiza la posición de la clase 1 y devuelve su
    probabilidad asociada.
    """
    if isinstance(prediccion, dict):
        valores = prediccion.get("es_cancelacion_values") or []
        probas = prediccion.get("es_cancelacion_probs") or []
        for valor, prob in zip(valores, probas):
            if str(valor) == "1":
                return float(prob)
        if "predicted_es_cancelacion_probs" in prediccion:
            for par in prediccion["predicted_es_cancelacion_probs"]:
                if str(par.get("label")) == "1":
                    return float(par.get("prob", 0.0))
        if "scores" in prediccion:
            clases = prediccion.get("classes", [])
            scores = prediccion.get("scores", [])
            for clase, score in zip(clases, scores):
                if str(clase) == "1":
                    return float(score)
    return 0.0


def _normalizar_timestamp(valor) -> str | None:
    """
    Convierte distintos formatos de fecha a un string ISO compatible con BigQuery TIMESTAMP.
    """
    if valor is None:
        return None
    if isinstance(valor, (int, float)):
        return datetime.utcfromtimestamp(float(valor)).isoformat()
    return str(valor)


def agregar_por_pais(elementos):
    """
    Función de combinación para calcular los agregados por país dentro de una ventana de tiempo.
    Recibe una lista de eventos y devuelve un diccionario con totales y tasa de cancelación estimada.
    """
    elementos = list(elementos)
    if not elementos:
        return None
    total = len(elementos)
    monto = sum(float(e.get("monto_total", 0.0)) for e in elementos)
    cancelaciones = sum(int(e.get("prediccion_cancelacion", 0)) for e in elementos)
    pais = elementos[0].get("pais", "Desconocido")
    return {
        "pais": pais,
        "total_eventos": total,
        "monto_total": monto,
        "tasa_cancelacion_estimada": cancelaciones / total if total else 0.0,
    }


class AdjuntarVentana(beam.DoFn):
    """
    Adjunta los límites de la ventana actual al diccionario resultante.
    Permite que la tabla agregados_streaming guarde inicio y fin de la ventana.
    """

    def process(self, fila, ventana=beam.DoFn.WindowParam):
        if fila is None:
            return
        fila["ventana_inicio"] = ventana.start.to_utc_datetime().isoformat()
        fila["ventana_fin"] = ventana.end.to_utc_datetime().isoformat()
        yield fila


def construir_pipeline(opciones: PipelineOptions, ventana_segundos: int) -> beam.Pipeline:
    """
    Construye y devuelve el pipeline de Beam con las dos ramas de escritura.
    """
    proyecto = config.PROYECTO_ID
    dataset = config.DATASET_BQ
    suscripcion = (
        f"projects/{proyecto}/subscriptions/{config.SUSCRIPCION_PUBSUB}"
    )

    esquema_ventas = (
        "invoice_no:STRING,stock_code:STRING,descripcion:STRING,"
        "cantidad:INT64,precio_unitario:FLOAT64,cliente_id:INT64,"
        "pais:STRING,fecha_compra:TIMESTAMP,monto_total:FLOAT64,"
        "hora_compra:INT64,dia_semana:INT64,event_timestamp:TIMESTAMP,"
        "probabilidad_cancelacion:FLOAT64,prediccion_cancelacion:INT64"
    )
    esquema_agregados = (
        "ventana_inicio:TIMESTAMP,ventana_fin:TIMESTAMP,pais:STRING,"
        "total_eventos:INT64,monto_total:FLOAT64,"
        "tasa_cancelacion_estimada:FLOAT64"
    )

    pipeline = beam.Pipeline(options=opciones)
    enriquecidos = (
        pipeline
        | "Leer Pub/Sub" >> beam.io.ReadFromPubSub(subscription=suscripcion)
        | "Parsear JSON" >> beam.Map(parsear_mensaje)
        | "Filtrar nulos" >> beam.Filter(lambda x: x is not None).with_output_types(dict)
        | "Inferir Vertex" >> beam.ParDo(
            InferirCancelacion(
                proyecto_id=config.PROYECTO_ID,
                region=config.REGION,
                display_endpoint=config.ENDPOINT_VERTEX,
            )
        )
    )

    _ = (
        enriquecidos
        | "Escribir ventas streaming" >> beam.io.WriteToBigQuery(
            table=f"{proyecto}:{dataset}.{config.TABLA_VENTAS_STREAMING}",
            schema=esquema_ventas,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
        )
    )

    _ = (
        enriquecidos
        | "Ventana 1 minuto" >> beam.WindowInto(FixedWindows(ventana_segundos))
        | "Llave por país" >> beam.Map(lambda e: (e.get("pais", "Desconocido"), e))
        | "Agrupar por país" >> beam.GroupByKey()
        | "Calcular agregados" >> beam.Map(lambda kv: agregar_por_pais(kv[1]))
        | "Filtrar agregados nulos" >> beam.Filter(lambda x: x is not None).with_output_types(dict)
        | "Adjuntar ventana" >> beam.ParDo(AdjuntarVentana())
        | "Escribir agregados streaming" >> beam.io.WriteToBigQuery(
            table=f"{proyecto}:{dataset}.agregados_streaming",
            schema=esquema_agregados,
            write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
            create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
        )
    )

    return pipeline


def configurar_opciones(argv_restante: list[str]) -> PipelineOptions:
    """
    Construye las opciones de Beam, fija proyecto, región, job name y flag de streaming.
    Permite que el usuario sobreescriba runner y temp_location por línea de comandos.
    """
    opciones = PipelineOptions(argv_restante, streaming=True, save_main_session=True)
    google_opts = opciones.view_as(GoogleCloudOptions)
    google_opts.project = config.PROYECTO_ID
    if not google_opts.region:
        google_opts.region = config.REGION
    if not google_opts.job_name:
        google_opts.job_name = config.JOB_DATAFLOW
    if not google_opts.temp_location:
        google_opts.temp_location = f"gs://{config.BUCKET_DATA_LAKE}/dataflow_temp"
    if not google_opts.staging_location:
        google_opts.staging_location = f"gs://{config.BUCKET_DATA_LAKE}/dataflow_staging"

    standard_opts = opciones.view_as(StandardOptions)
    standard_opts.streaming = True

    worker_opts = opciones.view_as(WorkerOptions)
    if worker_opts.max_num_workers is None:
        worker_opts.max_num_workers = 2

    return opciones


def main(argv: list[str] | None = None) -> None:
    """
    Punto de entrada del pipeline streaming.
    """
    logging.getLogger().setLevel(logging.INFO)
    args, argv_restante = construir_argumentos(argv)
    opciones = configurar_opciones(argv_restante)
    pipeline = construir_pipeline(opciones, args.ventana_segundos)
    resultado = pipeline.run()
    logging.info("Pipeline lanzada, job_name: %s.", opciones.view_as(GoogleCloudOptions).job_name)
    if opciones.view_as(StandardOptions).runner == "DirectRunner":
        resultado.wait_until_finish()


if __name__ == "__main__":
    main()
