"""Persistencia de los logs y las recomendaciones diarias del TP."""

from contextlib import closing
from datetime import date
from io import BytesIO
from math import isfinite
import os

import boto3
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values


_IDS = ["advertiser_id", "product_id"]
_MODELOS = ("TopProduct", "TopCTR")
_FILTRADOS = ("product_views_filtered.csv", "ads_views_filtered.csv")
_RESULTADOS = ("top_product.csv", "top_ctr.csv")
_BLOQUEO_RECOMENDACIONES = 202612


def _fecha(valor: str | date) -> date:
    return date.fromisoformat(valor if isinstance(valor, str) else valor.isoformat())


def _leer_csv(s3, bucket: str, clave: str) -> pd.DataFrame:
    respuesta = s3.get_object(Bucket=bucket, Key=clave)
    with closing(respuesta["Body"]) as cuerpo:
        return pd.read_csv(
            BytesIO(cuerpo.read()),
            dtype={columna: str for columna in _IDS},
            keep_default_na=False,
        )


def _guardar_csv(s3, bucket: str, clave: str, datos: pd.DataFrame) -> None:
    s3.put_object(
        Bucket=bucket,
        Key=clave,
        Body=datos.to_csv(index=False).encode("utf-8"),
        ContentType="text/csv",
    )


def leer_datos_crudos(
    bucket: str, *, prefijo: str = "raw", s3=None
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Devuelve advertiser_ids, product_views y ads_views, en ese orden."""
    s3 = boto3.client("s3") if s3 is None else s3
    prefijo = prefijo.strip("/")
    claves = ("advertiser_ids", "product_views", "ads_views")
    base = f"{prefijo}/" if prefijo else ""
    return tuple(_leer_csv(s3, bucket, base + clave) for clave in claves)


def guardar_filtrados(
    bucket: str, fecha_procesamiento: str | date,
    product_views: pd.DataFrame, ads_views: pd.DataFrame, *, s3=None,
) -> None:
    s3 = boto3.client("s3") if s3 is None else s3
    base = f"processed/{_fecha(fecha_procesamiento).isoformat()}"
    for nombre, datos in zip(_FILTRADOS, (product_views, ads_views)):
        _guardar_csv(s3, bucket, f"{base}/{nombre}", datos)


def leer_filtrados(
    bucket: str, fecha_procesamiento: str | date, *, s3=None
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Devuelve product_views y ads_views del día de los logs."""
    s3 = boto3.client("s3") if s3 is None else s3
    return tuple(
        leer_filtrado(bucket, fecha_procesamiento, nombre, s3=s3) for nombre in _FILTRADOS
    )


def leer_filtrado(
    bucket: str, fecha_procesamiento: str | date, nombre: str, *, s3=None
) -> pd.DataFrame:
    """Lee product_views_filtered.csv o ads_views_filtered.csv de una fecha."""
    if nombre not in _FILTRADOS:
        raise ValueError(f"Log filtrado desconocido: {nombre}")
    s3 = boto3.client("s3") if s3 is None else s3
    return _leer_csv(s3, bucket, f"processed/{_fecha(fecha_procesamiento).isoformat()}/{nombre}")


def guardar_resultados(
    bucket: str, fecha_procesamiento: str | date,
    top_product: pd.DataFrame, top_ctr: pd.DataFrame, *, s3=None,
) -> None:
    s3 = boto3.client("s3") if s3 is None else s3
    for nombre, datos in zip(_RESULTADOS, (top_product, top_ctr)):
        guardar_resultado(bucket, fecha_procesamiento, nombre, datos, s3=s3)


def _clave_resultado(fecha_procesamiento: str | date, nombre: str) -> str:
    if nombre not in _RESULTADOS:
        raise ValueError(f"Resultado de modelo desconocido: {nombre}")
    return f"processed/{_fecha(fecha_procesamiento).isoformat()}/{nombre}"


def guardar_resultado(
    bucket: str, fecha_procesamiento: str | date, nombre: str, datos: pd.DataFrame, *, s3=None
) -> None:
    """Guarda top_product.csv o top_ctr.csv de una fecha."""
    clave = _clave_resultado(fecha_procesamiento, nombre)
    s3 = boto3.client("s3") if s3 is None else s3
    _guardar_csv(s3, bucket, clave, datos)


def leer_resultado(
    bucket: str, fecha_procesamiento: str | date, nombre: str, *, s3=None
) -> pd.DataFrame:
    """Lee top_product.csv o top_ctr.csv de una fecha."""
    clave = _clave_resultado(fecha_procesamiento, nombre)
    s3 = boto3.client("s3") if s3 is None else s3
    return _leer_csv(s3, bucket, clave)


def leer_resultados(
    bucket: str, fecha_procesamiento: str | date, *, s3=None
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Devuelve TopProduct y TopCTR del día de los logs, en ese orden."""
    s3 = boto3.client("s3") if s3 is None else s3
    return tuple(
        leer_resultado(bucket, fecha_procesamiento, nombre, s3=s3) for nombre in _RESULTADOS
    )


def _filas_recomendaciones(
    datos: pd.DataFrame, modelo: str, columna_score: str, fecha: date
) -> list[tuple[str, str, str, float, date]]:
    columnas = [*_IDS, columna_score]
    if not isinstance(datos, pd.DataFrame) or not set(columnas).issubset(datos.columns):
        raise ValueError(f"{modelo} requiere las columnas {columnas}")

    ids = datos[_IDS]
    if ids.isna().any().any():
        raise ValueError(f"{modelo} contiene identificadores nulos")
    ids = ids.astype(str)
    if ids.apply(lambda columna: columna.str.strip().eq("")).any().any():
        raise ValueError(f"{modelo} contiene identificadores vacíos")
    if ids.duplicated().any():
        raise ValueError(f"{modelo} contiene recomendaciones duplicadas")

    scores = pd.to_numeric(datos[columna_score], errors="raise")
    if pd.api.types.is_complex_dtype(scores.dtype):
        raise ValueError(f"{modelo} contiene scores inválidos")
    scores = scores.astype(float)
    if not all(isfinite(score) and score >= 0 for score in scores):
        raise ValueError(f"{modelo} contiene scores inválidos")
    return [
        (advertiser_id, product_id, modelo, score, fecha)
        for (advertiser_id, product_id), score in zip(
            ids.itertuples(index=False, name=None), scores
        )
    ]


def escribir_recomendaciones(
    top_product: pd.DataFrame, top_ctr: pd.DataFrame, fecha_recomendacion: str | date
) -> int:
    """Reemplaza los dos modelos de la fecha indicada y devuelve las filas insertadas."""
    fecha = _fecha(fecha_recomendacion)
    filas = _filas_recomendaciones(top_product, _MODELOS[0], "views", fecha)
    filas.extend(_filas_recomendaciones(top_ctr, _MODELOS[1], "ctr", fecha))

    with closing(psycopg2.connect(
        user="postgres",
        dbname="postgres",
        password=os.environ.get("DB_PASSWORD"),
        host=os.environ.get("DB_HOST", "localhost"),
        port=int(os.environ.get("DB_PORT", "5433")),
        connect_timeout=10,
        sslmode="require",
    )) as conexion:
        try:
            with conexion.cursor() as cursor:
                # Serializa los reemplazos concurrentes de una misma fecha.
                cursor.execute(
                    "SELECT pg_advisory_xact_lock(%s, %s)",
                    (_BLOQUEO_RECOMENDACIONES, fecha.toordinal()),
                )
                cursor.execute(
                    "DELETE FROM recommendations "
                    "WHERE recommendation_date = %s AND model IN (%s, %s)",
                    (fecha, *_MODELOS),
                )
                if filas:
                    execute_values(
                        cursor,
                        "INSERT INTO recommendations "
                        "(advertiser_id, product_id, model, score, recommendation_date) "
                        "VALUES %s",
                        filas,
                    )
            conexion.commit()
        except Exception:
            conexion.rollback()
            raise
    return len(filas)
