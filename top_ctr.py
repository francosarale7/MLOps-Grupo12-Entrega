"""Tarea TopCTR del Grupo 12."""

from datetime import date
import os
import sys

import pipeline_io
import recommendation_models


def top_ctr(fecha_ejecucion: str | date) -> None:
    bucket = os.environ["S3_BUCKET"]
    ads = pipeline_io.leer_filtrado(bucket, fecha_ejecucion, "ads_views_filtered.csv")
    resultado = recommendation_models.top_ctr(ads)
    pipeline_io.guardar_resultado(bucket, fecha_ejecucion, "top_ctr.csv", resultado)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("Uso: python top_ctr.py AAAA-MM-DD")
    top_ctr(date.fromisoformat(sys.argv[1]))
