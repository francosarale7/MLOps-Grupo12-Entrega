"""Tarea TopProduct del Grupo 12."""

from datetime import date
import os
import sys

import pipeline_io
import recommendation_models


def top_product(fecha_ejecucion: str | date) -> None:
    bucket = os.environ["S3_BUCKET"]
    vistas = pipeline_io.leer_filtrado(bucket, fecha_ejecucion, "product_views_filtered.csv")
    resultado = recommendation_models.top_product(vistas)
    pipeline_io.guardar_resultado(bucket, fecha_ejecucion, "top_product.csv", resultado)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Uso: python top_product.py AAAA-MM-DD")
    top_product(date.fromisoformat(sys.argv[1]))
