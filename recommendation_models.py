"""Modelos diarios de recomendación a partir de los logs del TP."""

from datetime import date

import pandas as pd


_PRODUCT_KEYS = ["advertiser_id", "product_id"]


def filtrar_datos(
    product_views: pd.DataFrame,
    ads_views: pd.DataFrame,
    advertisers_activos: pd.DataFrame,
    fecha_procesamiento: str | date,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Devuelve copias de ambos logs para el día indicado y clientes activos."""
    fecha = pd.Timestamp(fecha_procesamiento).normalize()
    if pd.isna(fecha):
        raise ValueError("Se requiere una fecha de procesamiento válida")

    activos = advertisers_activos["advertiser_id"].dropna()
    filtrados = []
    for log in (product_views, ads_views):
        fechas = pd.to_datetime(log["date"], format="ISO8601").dt.normalize()
        mascara = log["advertiser_id"].isin(activos) & fechas.eq(fecha)
        filtrados.append(log.loc[mascara].copy())
    return filtrados[0], filtrados[1]


def _seleccionar_top20(resultados: pd.DataFrame, score: str) -> pd.DataFrame:
    return (
        resultados.sort_values(
            ["advertiser_id", score, "product_id"],
            ascending=[True, False, True],
        )
        .groupby("advertiser_id", observed=True)
        .head(20)
        .reset_index(drop=True)
    )


def top_product(product_views: pd.DataFrame) -> pd.DataFrame:
    """Ordena los productos por cantidad de vistas en el log filtrado."""
    vistas = (
        product_views.groupby(_PRODUCT_KEYS, observed=True)
        .size()
        .reset_index(name="views")
    )
    return _seleccionar_top20(vistas, "views")


def top_ctr(ads_views: pd.DataFrame) -> pd.DataFrame:
    """Ordena los productos con impresiones por clicks divididos por impresiones."""
    tipos = ["click", "impression"]
    eventos = ads_views.loc[ads_views["type"].isin(tipos)]
    conteos = (
        eventos.groupby([*_PRODUCT_KEYS, "type"], observed=True)
        .size()
        .unstack(fill_value=0)
        .reindex(columns=tipos, fill_value=0)
        .rename_axis(columns=None)
        .reset_index()
    )
    conteos = conteos.loc[conteos["impression"].gt(0)].copy()
    conteos["ctr"] = conteos["click"] / conteos["impression"]
    return _seleccionar_top20(conteos, "ctr")
