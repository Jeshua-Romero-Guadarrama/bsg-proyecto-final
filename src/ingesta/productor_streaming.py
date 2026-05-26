"""
Productor de eventos para la capa de streaming del proyecto.

Lee el CSV histórico de ventas, inyecta un timestamp actual a cada fila para
simular telemetría en vivo y publica los eventos uno a uno en el tópico de
Pub/Sub. Está pensado para correrse desde la terminal local mientras el
pipeline de Dataflow está activo en GCP, mostrando así el flujo completo.

Autor: Jeshua Romero Guadarrama
Curso: BSG, Proyectos de Arquitectura de Datos en la Nube

Uso:
    python -m src.ingesta.productor_streaming
    python -m src.ingesta.productor_streaming --intervalo 0.5 --limite 200
"""

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from google.cloud import pubsub_v1

sys.path.append(str(Path(__file__).resolve().parents[2]))
from config import config


def construir_argumentos() -> argparse.Namespace:
    """
    Define y parsea los argumentos opcionales de línea de comandos.

    Permite ajustar el ritmo de publicación y limitar la cantidad de eventos
    enviados, útil para demostraciones cortas.
    """
    parser = argparse.ArgumentParser(
        description="Productor de eventos hacia Pub/Sub para la demo de streaming."
    )
    parser.add_argument(
        "--intervalo",
        type=float,
        default=1.0,
        help="Segundos a esperar entre cada publicación, por defecto 1 segundo.",
    )
    parser.add_argument(
        "--limite",
        type=int,
        default=500,
        help="Número máximo de eventos a publicar en la corrida, por defecto 500.",
    )
    return parser.parse_args()


def cargar_eventos(ruta_csv: Path, limite: int) -> pd.DataFrame:
    """
    Lee el CSV local de ventas y devuelve un DataFrame limpio.

    Filtra filas sin precio o cantidad y mezcla aleatoriamente las filas para
    que la demostración no quede dominada por las primeras facturas.
    """
    print(f"Leyendo CSV local en {ruta_csv}.")
    df = pd.read_csv(
        ruta_csv,
        encoding="latin-1",
        dtype={"InvoiceNo": str, "StockCode": str, "Description": str, "Country": str},
    )
    df = df.dropna(subset=["Quantity", "UnitPrice"])
    df = df.sample(frac=1, random_state=42).head(limite).reset_index(drop=True)
    print(f"Total de eventos a publicar: {len(df)}.")
    return df


def construir_evento(fila: pd.Series) -> dict:
    """
    Transforma una fila del DataFrame en el diccionario que viajará por Pub/Sub.

    Calcula el monto total, deriva la hora y el día de la semana a partir de la
    fecha de factura y agrega un event_timestamp en UTC con el instante exacto
    en que se publica el evento.
    """
    fecha = pd.to_datetime(fila["InvoiceDate"], errors="coerce")
    if pd.isna(fecha):
        fecha = datetime.now(timezone.utc)
    cantidad = int(fila["Quantity"])
    precio_unitario = float(fila["UnitPrice"])
    return {
        "invoice_no": str(fila["InvoiceNo"]),
        "stock_code": str(fila["StockCode"]),
        "descripcion": str(fila.get("Description", "")),
        "cantidad": cantidad,
        "precio_unitario": precio_unitario,
        "monto_total": cantidad * precio_unitario,
        "cliente_id": None if pd.isna(fila.get("CustomerID")) else int(fila["CustomerID"]),
        "pais": str(fila.get("Country", "Unknown")),
        "fecha_compra": fecha.isoformat(),
        "hora_compra": int(fecha.hour),
        "dia_semana": int(fecha.dayofweek + 1),
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
    }


def crear_topico_si_falta(publisher: pubsub_v1.PublisherClient, ruta_topico: str) -> None:
    """
    Crea el tópico de Pub/Sub si todavía no existe en el proyecto.
    """
    try:
        publisher.get_topic(request={"topic": ruta_topico})
        print(f"Tópico {ruta_topico} ya existe.")
    except Exception:
        print(f"Creando tópico {ruta_topico}.")
        publisher.create_topic(request={"name": ruta_topico})


def publicar_eventos(df: pd.DataFrame, intervalo: float) -> None:
    """
    Publica cada fila del DataFrame como un mensaje en el tópico de Pub/Sub.

    Espera el intervalo indicado entre eventos para que la demo se vea en vivo
    en Looker Studio y en la consola de GCP.
    """
    publisher = pubsub_v1.PublisherClient()
    ruta_topico = publisher.topic_path(config.PROYECTO_ID, config.TOPIC_PUBSUB)
    crear_topico_si_falta(publisher, ruta_topico)

    print(f"Publicando en {ruta_topico} con intervalo de {intervalo} s.")
    total_publicados = 0
    for _, fila in df.iterrows():
        evento = construir_evento(fila)
        datos = json.dumps(evento, ensure_ascii=False).encode("utf-8")
        future = publisher.publish(ruta_topico, data=datos)
        future.result(timeout=30)
        total_publicados += 1
        if total_publicados % 25 == 0:
            print(f"   Eventos publicados hasta ahora: {total_publicados}.")
        time.sleep(intervalo)
    print(f"Productor finalizado. Total publicados: {total_publicados}.")


def main() -> None:
    """
    Punto de entrada del script de streaming.
    """
    args = construir_argumentos()
    if not config.RUTA_DATOS_LOCAL.exists():
        print(
            "No se encontró el CSV local. Ejecuta primero la ingesta batch "
            "para descargarlo: python -m src.ingesta.ingesta_batch"
        )
        sys.exit(1)
    df = cargar_eventos(config.RUTA_DATOS_LOCAL, args.limite)
    publicar_eventos(df, args.intervalo)


if __name__ == "__main__":
    main()
