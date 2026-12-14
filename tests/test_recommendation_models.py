from datetime import date
from math import isfinite

import pandas as pd
import pytest
from pandas.testing import assert_frame_equal

from recommendation_models import filtrar_datos, top_ctr, top_product


KEYS = ["advertiser_id", "product_id"]


def test_filtrar_por_fecha_y_advertisers_activos():
    vistas = pd.DataFrame(
        [
            ("activo", "p1", "2026-12-12"),
            ("activo", "p2", "2026-12-11"),
            ("inactivo", "p1", "2026-12-12"),
        ],
        columns=[*KEYS, "date"],
    )
    ads = vistas.assign(type="impression")
    activos = pd.DataFrame({"advertiser_id": ["activo", "activo"]})

    filtradas, ads_filtrados = filtrar_datos(vistas, ads, activos, date(2026, 12, 12))
    assert_frame_equal(filtradas, vistas.iloc[:1])
    assert_frame_equal(ads_filtrados, ads.iloc[:1])
    filtradas.loc[0, "product_id"] = "cambio"
    ads_filtrados.loc[0, "type"] = "click"
    assert vistas.loc[0, "product_id"] == "p1"
    assert ads.loc[0, "type"] == "impression"


def test_top_product_cuenta_eventos_repetidos():
    vistas = pd.DataFrame([("a", "x"), ("a", "y"), ("a", "y")], columns=KEYS)
    original = vistas.copy(deep=True)
    esperado = pd.DataFrame([("a", "y", 2), ("a", "x", 1)], columns=[*KEYS, "views"])
    assert_frame_equal(top_product(vistas), esperado)
    assert_frame_equal(vistas, original)


def test_top_ctr_usa_el_cociente_y_excluye_cero_impresiones():
    filas = [
        ("a", "x", "impression"),
        ("a", "x", "click"),
        ("a", "y", "impression"),
        ("a", "y", "impression"),
        ("a", "y", "click"),
        ("a", "z", "click"),
        ("a", "w", "impression"),
    ]
    ads = pd.DataFrame(filas, columns=[*KEYS, "type"])
    original = ads.copy(deep=True)
    esperado = pd.DataFrame(
        [("a", "x", 1, 1, 1.0), ("a", "y", 1, 2, 0.5), ("a", "w", 0, 1, 0.0)],
        columns=[*KEYS, "click", "impression", "ctr"],
    )
    assert_frame_equal(top_ctr(ads), esperado)
    assert_frame_equal(ads, original)


@pytest.mark.parametrize("modelo,score", [(top_product, "views"), (top_ctr, "ctr")])
def test_limite_por_advertiser_empates_y_scores_validos(modelo, score):
    filas = [(a, f"p{i:02}", "impression") for a in ["b", "a"] for i in range(24, -1, -1)]
    log = pd.DataFrame(filas, columns=[*KEYS, "type"])
    resultado = modelo(log)
    assert resultado.groupby("advertiser_id").size().to_dict() == {"a": 20, "b": 20}
    assert list(zip(resultado["advertiser_id"], resultado["product_id"])) == [
        (a, f"p{i:02}") for a in ["a", "b"] for i in range(20)
    ]
    assert not resultado.duplicated(KEYS).any()
    assert resultado[score].map(isfinite).all()
    assert_frame_equal(resultado, modelo(log.iloc[::-1]))
    if score == "ctr":
        assert resultado["click"].eq(0).all()
        assert resultado["ctr"].eq(0).all()


def test_dia_sin_registros_devuelve_filtros_y_rankings_vacios():
    vistas = pd.DataFrame([("a", "x", "2026-12-11")], columns=[*KEYS, "date"])
    ads = vistas.assign(type="impression")
    activos = vistas[["advertiser_id"]]
    vistas, ads = filtrar_datos(vistas, ads, activos, "2026-12-12")
    assert vistas.empty and ads.empty
    productos, ctr = top_product(vistas), top_ctr(ads)
    assert productos.empty and list(productos) == [*KEYS, "views"]
    assert ctr.empty and list(ctr) == [*KEYS, "click", "impression", "ctr"]


def test_dia_sin_impresiones_devuelve_ctr_vacio():
    ads = pd.DataFrame([("a", "x", "click")], columns=[*KEYS, "type"])
    assert top_ctr(ads).empty
