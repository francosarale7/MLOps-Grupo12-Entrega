"""Tarea FiltrarDatos del Grupo 12."""

from datetime import date
import os
import sys

import pipeline_io
import recommendation_models


def filtrar_datos(fecha_ejecucion: str | date) -> None:
    bucket = os.environ["S3_BUCKET"]
    activos, vistas, ads = pipeline_io.leer_datos_crudos(
        bucket, prefijo=os.environ.get("S3_RAW_PREFIX", "raw")
    )
    filtrados = recommendation_models.filtrar_datos(vistas, ads, activos, fecha_ejecucion)
    pipeline_io.guardar_filtrados(bucket, fecha_ejecucion, *filtrados)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Uso: python filtrar_datos.py AAAA-MM-DD")
    filtrar_datos(date.fromisoformat(sys.argv[1]))
