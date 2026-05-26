"""
Script de limpieza, parte de la gobernanza FinOps del proyecto.

Apaga los recursos que generan costo continuo cuando ya no se necesitan:
    1. Cancela los jobs de Dataflow asociados al proyecto.
    2. Des-despliega los modelos del endpoint de Vertex AI y borra el endpoint.
    3. Elimina la suscripción y el tópico de Pub/Sub.

Conserva intencionalmente los recursos casi gratuitos: el dataset de BigQuery,
las tablas, el modelo BQML y el bucket de Cloud Storage, ya que cobran solo
por almacenamiento y son útiles para recuperar el dashboard de Looker. Si se
desea una limpieza total, basta con pasar la bandera --borrar_todo.

Autor: Jeshua Romero Guadarrama
Curso: BSG, Proyectos de Arquitectura de Datos en la Nube

Uso:
    python -m src.limpieza.teardown
    python -m src.limpieza.teardown --borrar_todo
"""

import argparse
import sys
from pathlib import Path

from google.api_core.exceptions import NotFound
from google.cloud import aiplatform, bigquery, dataflow_v1beta3, pubsub_v1, storage

sys.path.append(str(Path(__file__).resolve().parents[2]))
from config import config


def cancelar_jobs_dataflow() -> int:
    """
    Cancela los jobs de Dataflow que estén corriendo o en cola dentro del proyecto y la región configurados.
    Devuelve la cantidad de jobs que fueron cancelados.
    """
    print("Buscando jobs de Dataflow activos.")
    cliente = dataflow_v1beta3.JobsV1Beta3Client()
    peticion = dataflow_v1beta3.ListJobsRequest(
        project_id=config.PROYECTO_ID,
        filter=dataflow_v1beta3.ListJobsRequest.Filter.ACTIVE,
    )
    listados = cliente.aggregated_list_jobs(request=peticion)
    cancelados = 0
    for job in listados:
        if job.location != config.REGION:
            continue
        if job.current_state in (
            dataflow_v1beta3.JobState.JOB_STATE_CANCELLED,
            dataflow_v1beta3.JobState.JOB_STATE_DONE,
            dataflow_v1beta3.JobState.JOB_STATE_DRAINED,
        ):
            continue
        print(f"   Cancelando job {job.name} ({job.id}).")
        cliente.update_job(
            request=dataflow_v1beta3.UpdateJobRequest(
                project_id=config.PROYECTO_ID,
                location=config.REGION,
                job_id=job.id,
                job=dataflow_v1beta3.Job(
                    requested_state=dataflow_v1beta3.JobState.JOB_STATE_CANCELLED
                ),
            )
        )
        cancelados += 1
    print(f"Total de jobs de Dataflow cancelados: {cancelados}.")
    return cancelados


def apagar_endpoint_vertex() -> bool:
    """
    Des-despliega los modelos asociados al endpoint y luego borra el endpoint.
    Es la operación que más cuesta tener encendida, por lo que es la primera en apagarse.
    """
    aiplatform.init(project=config.PROYECTO_ID, location=config.REGION)
    endpoints = aiplatform.Endpoint.list(
        filter=f'display_name="{config.ENDPOINT_VERTEX}"'
    )
    if not endpoints:
        print("No hay endpoints de Vertex AI con el display name esperado.")
        return False
    endpoint = endpoints[0]
    print(f"Apagando endpoint {endpoint.resource_name}.")
    for desplegado in endpoint.list_models():
        print(f"   Removiendo modelo desplegado {desplegado.id}.")
        endpoint.undeploy(deployed_model_id=desplegado.id)
    endpoint.delete()
    print("Endpoint eliminado.")
    return True


def borrar_pubsub() -> None:
    """
    Borra la suscripción y el tópico de Pub/Sub.
    """
    sub_cliente = pubsub_v1.SubscriberClient()
    ruta_sub = sub_cliente.subscription_path(config.PROYECTO_ID, config.SUSCRIPCION_PUBSUB)
    try:
        sub_cliente.delete_subscription(request={"subscription": ruta_sub})
        print(f"Suscripción eliminada: {ruta_sub}.")
    except NotFound:
        print("La suscripción no existe, se omite.")

    pub_cliente = pubsub_v1.PublisherClient()
    ruta_top = pub_cliente.topic_path(config.PROYECTO_ID, config.TOPIC_PUBSUB)
    try:
        pub_cliente.delete_topic(request={"topic": ruta_top})
        print(f"Tópico eliminado: {ruta_top}.")
    except NotFound:
        print("El tópico no existe, se omite.")


def borrar_bigquery_y_bucket() -> None:
    """
    Borra el dataset de BigQuery con todas sus tablas y el bucket de Cloud Storage con todos sus objetos.
    Solo se ejecuta si se pasa --borrar_todo.
    """
    bq_cliente = bigquery.Client(project=config.PROYECTO_ID)
    ref_dataset = bigquery.DatasetReference(config.PROYECTO_ID, config.DATASET_BQ)
    try:
        bq_cliente.delete_dataset(ref_dataset, delete_contents=True, not_found_ok=True)
        print(f"Dataset eliminado: {config.DATASET_BQ}.")
    except Exception as error:
        print(f"No se pudo eliminar el dataset, motivo: {error}.")

    gcs_cliente = storage.Client(project=config.PROYECTO_ID)
    bucket = gcs_cliente.lookup_bucket(config.BUCKET_DATA_LAKE)
    if bucket is None:
        print("El bucket no existe, se omite.")
        return
    print(f"Vaciando y borrando bucket {config.BUCKET_DATA_LAKE}.")
    bucket.delete(force=True)
    print("Bucket eliminado.")


def main() -> None:
    """
    Punto de entrada del teardown.
    """
    parser = argparse.ArgumentParser(description="Teardown FinOps del proyecto BSG.")
    parser.add_argument(
        "--borrar_todo",
        action="store_true",
        help="Si se pasa, además elimina el dataset BigQuery y el bucket de GCS.",
    )
    args = parser.parse_args()

    print("Inicio del teardown")
    cancelar_jobs_dataflow()
    apagar_endpoint_vertex()
    borrar_pubsub()
    if args.borrar_todo:
        borrar_bigquery_y_bucket()
    print("\nTeardown completado. Revisa la consola GCP para confirmar que los recursos quedaron apagados.")


if __name__ == "__main__":
    main()
