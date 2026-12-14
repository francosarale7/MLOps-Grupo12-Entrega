"""Tarea DBWriting del Grupo 12."""

from datetime import date, timedelta
import os
import sys

import pipeline_io


def db_writing(
    fecha_ejecucion: str | date, fecha_recomendacion: str | date | None = None
) -> None:
    """Lee por fecha de los logs y publica por fecha de recomendación."""
    if isinstance(fecha_ejecucion, str):
        fecha_ejecucion = date.fromisoformat(fecha_ejecucion)
    if fecha_recomendacion is None:
        fecha_recomendacion = fecha_ejecucion + timedelta(days=1)
    productos, ctr = pipeline_io.leer_resultados(os.environ["S3_BUCKET"], fecha_ejecucion)
    pipeline_io.escribir_recomendaciones(productos, ctr, fecha_recomendacion)


if __name__ == "__main__":
    if len(sys.argv) not in (2, 3):
        raise SystemExit("Uso: python db_writing.py AAAA-MM-DD [FECHA_RECOMENDACION]")
    db_writing(*sys.argv[1:])
