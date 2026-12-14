from datetime import date, datetime, timezone
from decimal import Decimal
import re
import sqlite3
from unittest.mock import MagicMock
from zoneinfo import ZoneInfo

from fastapi.testclient import TestClient
import pytest

import main


ZONA = "America/Argentina/Buenos_Aires"
HOY = "2026-12-12"
FECHA_SQL = re.compile(r"CAST\(CURRENT_TIMESTAMP AT TIME ZONE '([^']+)' AS date\)")


@pytest.fixture
def api(monkeypatch):
    motor = MagicMock()
    conexion = motor.connect.return_value.__enter__.return_value
    monkeypatch.setattr(main, "engine", motor)
    with TestClient(main.app) as cliente:
        yield cliente, motor, conexion


@pytest.fixture
def recomendaciones(api):
    """Ejecuta los filtros contra filas locales mediante una conexión simulada."""
    _, _, conexion = api
    db = sqlite3.connect(":memory:", check_same_thread=False)
    db.row_factory = sqlite3.Row
    db.execute(
        "CREATE TABLE recommendations (advertiser_id TEXT, product_id TEXT, "
        "model TEXT, score REAL, recommendation_date TEXT)"
    )
    db.executemany(
        "INSERT INTO recommendations VALUES (?, ?, ?, ?, ?)",
        [
            ("a", "actual-ctr", "TopCTR", 0.75, HOY),
            ("a", "actual-producto", "TopProduct", 4, HOY),
            ("a", "ayer", "TopCTR", 1, "2026-12-11"),
            ("a", "limite", "TopProduct", 10, "2026-12-06"),
            ("a", "atrasado", "TopCTR", 1, "2026-12-05"),
            ("a", "futuro", "TopCTR", 1, "2026-12-13"),
            ("solo-historia", "viejo", "TopCTR", 1, "2026-12-11"),
        ],
    )
    reloj = {"utc": datetime(2026, 12, 12, 15, tzinfo=timezone.utc)}

    def ejecutar(consulta, parametros):
        sql = str(consulta)
        zonas = FECHA_SQL.findall(sql)
        assert zonas and set(zonas) == {ZONA}
        hoy_local = reloj["utc"].astimezone(ZoneInfo(zonas[0])).date()
        # Adapta únicamente el cálculo PostgreSQL de la fecha a SQLite.
        sql = FECHA_SQL.sub(":hoy", sql).replace(":hoy - 6", "date(:hoy, '-6 days')")
        filas = [
            {**fila, "recommendation_date": date.fromisoformat(fila["recommendation_date"])}
            for fila in db.execute(sql, {**parametros, "hoy": hoy_local.isoformat()})
        ]
        resultado = MagicMock()
        resultado.mappings.return_value = filas
        return resultado

    conexion.execute.side_effect = ejecutar
    yield reloj
    db.close()


@pytest.mark.parametrize(
    "modelo,producto,score",
    [("TopCTR", "actual-ctr", 0.75), ("TopProduct", "actual-producto", 4.0)],
)
def test_recomendaciones_del_dia_y_contrato_json(api, recomendaciones, modelo, producto, score):
    cliente, _, conexion = api
    respuesta = cliente.get(f"/recommendations/a/{modelo}")
    assert respuesta.status_code == 200
    assert respuesta.json() == [
        {
            "advertiser_id": "a",
            "product_id": producto,
            "model": modelo,
            "score": score,
            "recommendation_date": HOY,
        }
    ]
    consulta, parametros = conexion.execute.call_args.args
    assert "MAX(" not in str(consulta)
    assert set(consulta.compile().params) == {"advertiser_id", "model"}
    assert parametros == {"advertiser_id": "a", "model": modelo}


def test_modelo_invalido(api):
    cliente, motor, _ = api
    respuesta = cliente.get("/recommendations/a/otro")
    assert respuesta.status_code == 400
    assert respuesta.json() == {"detail": "Modelo no válido. Usar TopProduct o TopCTR"}
    motor.connect.assert_not_called()


@pytest.mark.parametrize("advertiser", ["inexistente", "solo-historia"])
def test_recomendaciones_sin_filas_del_dia(api, recomendaciones, advertiser):
    cliente, _, _ = api
    respuesta = cliente.get(f"/recommendations/{advertiser}/TopCTR")
    assert respuesta.status_code == 404
    assert respuesta.json() == {"detail": "No se encontraron recomendaciones"}


def test_historial_incluye_siete_dias_y_excluye_futuro(api, recomendaciones):
    cliente, _, conexion = api
    respuesta = cliente.get("/history/a/")
    assert respuesta.status_code == 200
    assert [(fila["recommendation_date"], fila["product_id"]) for fila in respuesta.json()] == [
        (HOY, "actual-ctr"),
        (HOY, "actual-producto"),
        ("2026-12-11", "ayer"),
        ("2026-12-06", "limite"),
    ]
    assert set(respuesta.json()[0]) == {
        "advertiser_id", "product_id", "model", "score", "recommendation_date"
    }
    consulta, parametros = conexion.execute.call_args.args
    assert set(consulta.compile().params) == {"advertiser_id"}
    assert parametros == {"advertiser_id": "a"}


def test_historial_sin_filas_preserva_error(api, recomendaciones):
    cliente, _, _ = api
    respuesta = cliente.get("/history/inexistente/")
    assert respuesta.status_code == 404
    assert respuesta.json() == {"detail": "No hay historial para este advertiser"}


@pytest.mark.parametrize(
    "hora,minuto,fecha,producto", [(2, 59, HOY, "actual-ctr"), (3, 0, "2026-12-13", "futuro")]
)
def test_ambos_endpoints_cambian_de_dia_a_medianoche_local(
    api, recomendaciones, hora, minuto, fecha, producto
):
    cliente, _, _ = api
    recomendaciones["utc"] = datetime(2026, 12, 13, hora, minuto, tzinfo=timezone.utc)
    recomendacion = cliente.get("/recommendations/a/TopCTR").json()
    historial = cliente.get("/history/a/").json()
    assert recomendacion[0]["product_id"] == producto
    assert recomendacion[0]["recommendation_date"] == historial[0]["recommendation_date"] == fecha
    assert all(fila["recommendation_date"] <= fecha for fila in historial)


def test_estadisticas_preservan_contrato(api):
    cliente, _, conexion = api
    generales, por_modelo, coincidencias = [MagicMock() for _ in range(3)]
    generales.mappings.return_value.one.return_value = {
        "cantidad_advertisers": 2,
        "dias_con_recomendaciones": 7,
        "ultima_fecha": date.fromisoformat(HOY),
    }
    por_modelo.mappings.return_value.all.return_value = [
        {"model": "TopCTR", "cantidad_recomendaciones": 3, "score_promedio": Decimal("0.2500")}
    ]
    coincidencias.mappings.return_value.one.return_value = {"productos_en_ambos_modelos": 1}
    conexion.execute.side_effect = [generales, por_modelo, coincidencias]

    respuesta = cliente.get("/stats/")
    assert respuesta.status_code == 200
    assert respuesta.json() == {
        "cantidad_advertisers": 2,
        "dias_con_recomendaciones": 7,
        "ultima_fecha": HOY,
        "por_modelo": [{"model": "TopCTR", "cantidad_recomendaciones": 3, "score_promedio": 0.25}],
        "productos_en_ambos_modelos": 1,
    }
    assert conexion.execute.call_count == 3


def test_health_check(api):
    cliente, motor, _ = api
    respuesta = cliente.get("/")
    assert respuesta.status_code == 200
    assert respuesta.json() == {"status": "ok", "api": "API de Recomendaciones"}
    motor.connect.assert_not_called()
