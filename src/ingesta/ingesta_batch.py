"""
Ingesta batch del dataset histórico de e-commerce hacia Google Cloud Storage.

Este script forma parte del pipeline batch del proyecto. Se encarga de tomar
el archivo data_ecommerce.csv (si no está local lo descarga desde el
repositorio público) y subirlo a una ruta determinada del bucket que actúa
como data lake del proyecto.

Autor: Jeshua Romero Guadarrama
Curso: BSG, Proyectos de Arquitectura de Datos en la Nube

Uso:
    python -m src.ingesta.ingesta_batch
"""

import sys
import time
from pathlib import Path

import requests
from google.cloud import storage

sys.path.append(str(Path(__file__).resolve().parents[2]))
from config import config


def descargar_csv_si_falta(ruta_destino: Path, url_publica: str) -> Path:
    """
    Descarga el CSV histórico al disco local si todavía no existe.

    Parámetros
        ruta_destino: ubicación local donde se guardará el archivo.
        url_publica: URL desde la que se descarga el CSV en caso necesario.

    Devuelve la ruta del archivo en disco, ya garantizada.
    """
    if ruta_destino.exists():
        tamanio_mb = ruta_destino.stat().st_size / (1024 * 1024)
        print(f"CSV ya presente en disco, {tamanio_mb:.1f} MB, en {ruta_destino}.")
        return ruta_destino

    print(f"CSV no encontrado en disco. Descargando desde {url_publica}.")
    ruta_destino.parent.mkdir(parents=True, exist_ok=True)
    respuesta = requests.get(url_publica, stream=True, timeout=120)
    respuesta.raise_for_status()
    with ruta_destino.open("wb") as archivo:
        for bloque in respuesta.iter_content(chunk_size=1024 * 1024):
            if bloque:
                archivo.write(bloque)
    tamanio_mb = ruta_destino.stat().st_size / (1024 * 1024)
    print(f"Descarga completada, {tamanio_mb:.1f} MB.")
    return ruta_destino


def crear_bucket_si_falta(nombre_bucket: str, region: str, proyecto_id: str) -> storage.Bucket:
    """
    Crea el bucket de Cloud Storage si todavía no existe en el proyecto.

    Parámetros
        nombre_bucket: nombre globalmente único del bucket.
        region: región donde se creará, por ejemplo us-central1.
        proyecto_id: identificador del proyecto de GCP.

    Devuelve el objeto Bucket listo para usarse.
    """
    cliente = storage.Client(project=proyecto_id)
    bucket = cliente.lookup_bucket(nombre_bucket)
    if bucket is None:
        print(f"Bucket gs://{nombre_bucket} no existe, lo voy a crear en {region}.")
        bucket = cliente.create_bucket(nombre_bucket, location=region)
        print(f"Bucket creado, ubicación {bucket.location}.")
    else:
        print(f"Bucket gs://{nombre_bucket} ya existe, ubicación {bucket.location}.")
    return bucket


def subir_a_gcs(ruta_local: Path, bucket: storage.Bucket, ruta_remota: str) -> str:
    """
    Sube un archivo del disco local al bucket de Cloud Storage.

    Parámetros
        ruta_local: archivo en disco a subir.
        bucket: bucket destino.
        ruta_remota: ruta dentro del bucket donde se colocará el archivo.

    Devuelve la URI gs:// del objeto resultante.
    """
    print(f"Subiendo {ruta_local.name} a gs://{bucket.name}/{ruta_remota}.")
    inicio = time.time()
    blob = bucket.blob(ruta_remota)
    blob.upload_from_filename(str(ruta_local))
    duracion = time.time() - inicio
    uri = f"gs://{bucket.name}/{ruta_remota}"
    print(f"Subida completada en {duracion:.1f} segundos, destino {uri}.")
    return uri


def ejecutar_ingesta() -> str:
    """
    Orquesta el flujo completo de la ingesta batch.

    Devuelve la URI gs:// del archivo recién cargado en el data lake.
    """
    ruta_local = descargar_csv_si_falta(
        ruta_destino=config.RUTA_DATOS_LOCAL,
        url_publica=config.URL_DATASET_PUBLICO,
    )
    bucket = crear_bucket_si_falta(
        nombre_bucket=config.BUCKET_DATA_LAKE,
        region=config.REGION,
        proyecto_id=config.PROYECTO_ID,
    )
    return subir_a_gcs(
        ruta_local=ruta_local,
        bucket=bucket,
        ruta_remota=config.RUTA_CRUDOS_GCS,
    )


if __name__ == "__main__":
    uri_final = ejecutar_ingesta()
    print(f"\nIngesta batch terminada con éxito. Archivo disponible en {uri_final}.")
