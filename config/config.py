"""
Configuración central del proyecto BSG.

Aquí se definen los identificadores de GCP, nombres de recursos y rutas de datos
que utilizan todos los scripts del proyecto. Concentrarlos en un solo lugar
evita inconsistencias y facilita el redespliegue en otro proyecto de GCP.

Autor: Jeshua Romero Guadarrama
Curso: BSG, Proyectos de Arquitectura de Datos en la Nube
"""

import os
from pathlib import Path


PROYECTO_ID = "bsg-proyecto-final-jrg-2026"
REGION = "us-central1"


BUCKET_DATA_LAKE = "bsg-data-lake-jrg-2026"
RUTA_CRUDOS_GCS = "datos_crudos/ventas_ecommerce.csv"


DATASET_BQ = "bsg_ecommerce"
TABLA_VENTAS_CRUDAS = "ventas_crudas"
TABLA_VENTAS_ANALITICA = "ventas_analitica"
TABLA_VENTAS_STREAMING = "ventas_streaming"
TABLA_PREDICCIONES_STREAMING = "predicciones_streaming"

VISTA_LOOKER_BATCH = "v_kpis_batch"
VISTA_LOOKER_STREAMING = "v_kpis_streaming"
VISTA_EVALUACION_MODELO = "v_evaluacion_modelo"

MODELO_BQML = "modelo_cancelaciones"


TOPIC_PUBSUB = "ecommerce-eventos"
SUSCRIPCION_PUBSUB = "ecommerce-eventos-sub"


ENDPOINT_VERTEX = "endpoint-cancelaciones"
MODELO_VERTEX_DISPLAY = "modelo-cancelaciones-online"
JOB_DATAFLOW = "ecommerce-streaming-bsg"


URL_DATASET_PUBLICO = (
    "https://raw.githubusercontent.com/gabrielcespedes/"
    "proyecto_arquitectura_datos/main/data/data_ecommerce.csv"
)

RAIZ_PROYECTO = Path(__file__).resolve().parent.parent
RUTA_DATOS_LOCAL = RAIZ_PROYECTO / "data" / "data_ecommerce.csv"


VARIABLES_PREDICTORAS = [
    "cantidad",
    "precio_unitario",
    "monto_total",
    "hora_compra",
    "dia_semana",
    "pais",
]
VARIABLE_OBJETIVO = "es_cancelacion"


def credenciales_listas() -> bool:
    """
    Indica si el archivo de credenciales por defecto de la aplicacion existe.

    Las librerías de Google Cloud para Python buscan estas credenciales en la
    variable de entorno GOOGLE_APPLICATION_CREDENTIALS o en la ruta estándar
    creada por gcloud auth application-default login.

    Devuelve True si encuentra alguna de las dos opciones, False en caso contrario.
    """
    if os.environ.get("GOOGLE_APPLICATION_CREDENTIALS"):
        return True
    ruta_adc = (
        Path(os.environ.get("APPDATA", ""))
        / "gcloud"
        / "application_default_credentials.json"
    )
    return ruta_adc.exists()
