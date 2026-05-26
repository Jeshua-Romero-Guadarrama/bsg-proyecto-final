"""
Despliegue del modelo de cancelaciones como endpoint online en Vertex AI.

El flujo que sigue este script evita el contenedor de inferencia que BigQuery
ML registra automáticamente (presenta un conflicto de versiones de TensorFlow
con la opción de explicabilidad). En su lugar exporta el modelo entrenado a
Cloud Storage como un SavedModel de TensorFlow, lo sube al Model Registry de
Vertex AI usando un contenedor moderno y lo despliega en un endpoint online.

Autor: Jeshua Romero Guadarrama
Curso: BSG, Proyectos de Arquitectura de Datos en la Nube

Uso:
    python -m src.modelo.desplegar_endpoint
"""

import sys
from pathlib import Path

from google.cloud import aiplatform, bigquery

sys.path.append(str(Path(__file__).resolve().parents[2]))
from config import config


TIPO_MAQUINA = "n1-standard-2"
REPLICAS_MIN = 1
REPLICAS_MAX = 1

IMAGEN_SERVING = (
    "us-docker.pkg.dev/vertex-ai/prediction/tf2-cpu.2-15:latest"
)
RUTA_MODELO_GCS = f"gs://{config.BUCKET_DATA_LAKE}/modelo_exportado/"


def inicializar_vertex() -> None:
    """
    Inicializa el cliente global de Vertex AI con el proyecto y la región configurados.
    """
    aiplatform.init(project=config.PROYECTO_ID, location=config.REGION)
    print(
        f"Vertex AI inicializado, proyecto {config.PROYECTO_ID}, "
        f"región {config.REGION}."
    )


def exportar_modelo_a_gcs() -> str:
    """
    Exporta el modelo BQML a Cloud Storage en formato SavedModel.
    Produce los archivos saved_model.pb, variables y assets que necesita un
    contenedor estándar de TensorFlow para servir la predicción.
    Devuelve la URI de Cloud Storage donde quedó el modelo exportado.
    """
    cliente_bq = bigquery.Client(project=config.PROYECTO_ID)
    referencia_modelo = (
        f"`{config.PROYECTO_ID}.{config.DATASET_BQ}.{config.MODELO_BQML}`"
    )
    sentencia = (
        f"EXPORT MODEL {referencia_modelo} "
        f"OPTIONS (URI = '{RUTA_MODELO_GCS}')"
    )
    print(f"Exportando modelo a {RUTA_MODELO_GCS}.")
    job = cliente_bq.query(sentencia)
    job.result()
    print(f"Exportación terminada, job_id: {job.job_id}.")
    return RUTA_MODELO_GCS


def subir_modelo_al_registro(uri_modelo: str) -> aiplatform.Model:
    """
    Sube el SavedModel a Vertex AI Model Registry con un contenedor moderno de TensorFlow.
    Evita el conflicto de versiones del contenedor que usa el registro automático de BigQuery ML.
    Si ya existe una versión previa con el mismo nombre, se sube una nueva versión bajo el mismo modelo padre.
    """
    nombre_display = config.MODELO_VERTEX_DISPLAY
    modelos_existentes = aiplatform.Model.list(
        filter=f'display_name="{nombre_display}"'
    )
    parent_model = modelos_existentes[0].resource_name if modelos_existentes else None

    print(f"Subiendo modelo a Vertex AI, display_name: {nombre_display}.")
    modelo = aiplatform.Model.upload(
        display_name=nombre_display,
        artifact_uri=uri_modelo,
        serving_container_image_uri=IMAGEN_SERVING,
        parent_model=parent_model,
        is_default_version=True,
        sync=True,
    )
    print(f"Modelo subido, resource: {modelo.resource_name}.")
    return modelo


def crear_o_recuperar_endpoint() -> aiplatform.Endpoint:
    """
    Crea el endpoint online si no existía, o reutiliza el existente con el mismo display name.
    """
    endpoints = aiplatform.Endpoint.list(
        filter=f'display_name="{config.ENDPOINT_VERTEX}"'
    )
    if endpoints:
        endpoint = endpoints[0]
        print(f"Endpoint existente reutilizado, {endpoint.resource_name}.")
        return endpoint
    print(f"Creando endpoint {config.ENDPOINT_VERTEX}.")
    return aiplatform.Endpoint.create(display_name=config.ENDPOINT_VERTEX)


def desplegar_modelo_en_endpoint(
    modelo: aiplatform.Model, endpoint: aiplatform.Endpoint
) -> None:
    """
    Despliega el modelo en el endpoint, dejando lista la inferencia online para el pipeline de Dataflow.
    """
    print("Iniciando despliegue, este paso puede tardar entre 5 y 12 minutos.")
    endpoint.deploy(
        model=modelo,
        deployed_model_display_name=config.MODELO_VERTEX_DISPLAY,
        machine_type=TIPO_MAQUINA,
        min_replica_count=REPLICAS_MIN,
        max_replica_count=REPLICAS_MAX,
        traffic_percentage=100,
    )
    print("Despliegue terminado correctamente.")


def imprimir_resumen(endpoint: aiplatform.Endpoint) -> None:
    """
    Imprime los datos clave del endpoint resultante, útiles para validar y para configurar el pipeline.
    """
    print("\nResumen del endpoint:")
    print(f"   resource name: {endpoint.resource_name}")
    print(f"   región:        {config.REGION}")
    print(f"   display name:  {config.ENDPOINT_VERTEX}")
    for desplegado in endpoint.list_models():
        print(
            f"   modelo activo: {desplegado.display_name} "
            f"(id {desplegado.id})"
        )


def main() -> None:
    """
    Orquesta el flujo completo del despliegue, exporta, registra, crea endpoint y despliega.
    """
    inicializar_vertex()
    uri = exportar_modelo_a_gcs()
    modelo = subir_modelo_al_registro(uri)
    endpoint = crear_o_recuperar_endpoint()
    desplegar_modelo_en_endpoint(modelo, endpoint)
    imprimir_resumen(endpoint)


if __name__ == "__main__":
    main()
