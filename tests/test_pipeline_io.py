from datetime import date
from io import BytesIO
from unittest.mock import MagicMock, Mock

from botocore.exceptions import ClientError
import pandas as pd
from pandas.testing import assert_frame_equal
import psycopg2
import pytest

import pipeline_io as io


DIA_LOGS = date(2026, 12, 12)
DIA_RECOMENDACION = date(2026, 12, 13)


@pytest.fixture
def s3():
    objetos = {}

    def guardar(*, Bucket, Key, Body, ContentType):
        assert ContentType == "text/csv"
        objetos[Bucket, Key] = Body

    def leer(*, Bucket, Key):
        if (Bucket, Key) not in objetos:
            raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
        return {"Body": BytesIO(objetos[Bucket, Key])}

    return Mock(put_object=Mock(side_effect=guardar), get_object=Mock(side_effect=leer))


@pytest.fixture
def resultados():
    productos = pd.DataFrame(
        [("001", "002", 7)], columns=["advertiser_id", "product_id", "views"]
    )
    ctr = pd.DataFrame(
        [("001", "002", 1, 4, 0.25)],
        columns=["advertiser_id", "product_id", "click", "impression", "ctr"],
    )
    return productos, ctr


@pytest.fixture
def db(monkeypatch):
    conexion = MagicMock()
    cursor = conexion.cursor.return_value.__enter__.return_value
    conectar = Mock(return_value=conexion)
    monkeypatch.setattr(io.psycopg2, "connect", conectar)
    insertar = Mock()
    monkeypatch.setattr(io, "execute_values", insertar)
    return conectar, conexion, cursor, insertar


@pytest.mark.parametrize("prefijo", [None, "/datos/fuente/"])
def test_leer_crudos_preserva_columnas_e_identificadores(s3, prefijo):
    archivos = {
        "advertiser_ids": b"advertiser_id\n001\n",
        "product_views": b"advertiser_id,product_id,date\n001,NA,2026-12-12\n",
        "ads_views": b"advertiser_id,product_id,type,date\n001,0004,click,2026-12-12\n",
    }
    base = prefijo.strip("/") if prefijo else "raw"
    for nombre, contenido in archivos.items():
        s3.put_object(Bucket="entrada", Key=f"{base}/{nombre}", Body=contenido, ContentType="text/csv")
    opciones = {"prefijo": prefijo} if prefijo else {}
    activos, vistas, ads = io.leer_datos_crudos("entrada", s3=s3, **opciones)

    assert activos.to_dict("list") == {"advertiser_id": ["001"]}
    assert vistas.to_dict("list") == {
        "advertiser_id": ["001"], "product_id": ["NA"], "date": ["2026-12-12"]
    }
    assert ads.to_dict("list") == {
        "advertiser_id": ["001"], "product_id": ["0004"],
        "type": ["click"], "date": ["2026-12-12"],
    }


def test_csv_filtrados_y_modelos_separados_por_fecha(s3, resultados):
    productos, ctr = resultados
    vistas = productos.drop(columns="views").assign(date=DIA_LOGS.isoformat())
    ads = vistas.assign(type="impression")[["advertiser_id", "product_id", "type", "date"]]
    io.guardar_filtrados("salida", DIA_LOGS, vistas, ads, s3=s3)
    io.guardar_resultados("salida", DIA_LOGS, productos, ctr, s3=s3)
    io.guardar_resultados("salida", DIA_RECOMENDACION, productos.iloc[:0], ctr.iloc[:0], s3=s3)
    assert [llamada.kwargs["Key"] for llamada in s3.put_object.call_args_list] == [
        "processed/2026-12-12/product_views_filtered.csv",
        "processed/2026-12-12/ads_views_filtered.csv",
        "processed/2026-12-12/top_product.csv",
        "processed/2026-12-12/top_ctr.csv",
        "processed/2026-12-13/top_product.csv",
        "processed/2026-12-13/top_ctr.csv",
    ]
    for esperado, leido in zip((vistas, ads), io.leer_filtrados("salida", DIA_LOGS, s3=s3)):
        assert_frame_equal(leido, esperado)
    for esperado, leido in zip(resultados, io.leer_resultados("salida", DIA_LOGS, s3=s3)):
        assert_frame_equal(leido, esperado)
    for esperado, leido in zip(resultados, io.leer_resultados("salida", DIA_RECOMENDACION, s3=s3)):
        assert leido.empty
        assert list(leido.columns) == list(esperado.columns)


def test_objeto_faltante_propaga_error(s3, resultados):
    productos, _ = resultados
    s3.put_object(
        Bucket="salida", Key="processed/2026-12-12/top_product.csv",
        Body=productos.iloc[:0].to_csv(index=False).encode(), ContentType="text/csv",
    )
    with pytest.raises(ClientError) as error:
        io.leer_resultados("salida", DIA_LOGS, s3=s3)
    assert error.value.response["Error"]["Code"] == "NoSuchKey"


def test_acceso_individual_usa_solo_el_objeto_solicitado(s3, resultados):
    productos, ctr = resultados
    io.guardar_resultado("salida", DIA_LOGS, "top_ctr.csv", ctr, s3=s3)
    s3.put_object.assert_called_once()
    assert s3.put_object.call_args.kwargs["Key"] == "processed/2026-12-12/top_ctr.csv"
    assert_frame_equal(io.leer_resultado("salida", DIA_LOGS, "top_ctr.csv", s3=s3), ctr)

    vistas = productos.drop(columns="views").assign(date=DIA_LOGS.isoformat())
    s3.put_object(
        Bucket="salida", Key="processed/2026-12-12/product_views_filtered.csv",
        Body=vistas.to_csv(index=False).encode(), ContentType="text/csv",
    )
    assert_frame_equal(io.leer_filtrado("salida", DIA_LOGS, "product_views_filtered.csv", s3=s3), vistas)
    assert [llamada.kwargs["Key"] for llamada in s3.get_object.call_args_list] == [
        "processed/2026-12-12/top_ctr.csv", "processed/2026-12-12/product_views_filtered.csv"
    ]


def test_escritura_parametrizada_limitada_a_fecha_y_modelos(db, resultados, monkeypatch):
    conectar, conexion, cursor, insertar = db
    monkeypatch.setenv("DB_HOST", "servidor-de-prueba")
    monkeypatch.setenv("DB_PORT", "5544")

    assert io.escribir_recomendaciones(*resultados, DIA_RECOMENDACION.isoformat()) == 2

    assert conectar.call_args.kwargs["host"] == "servidor-de-prueba"
    assert conectar.call_args.kwargs["port"] == 5544
    bloqueo, borrado = cursor.execute.call_args_list
    assert bloqueo.args[0] == "SELECT pg_advisory_xact_lock(%s, %s)"
    assert bloqueo.args[1][1] == DIA_RECOMENDACION.toordinal()
    assert borrado.args == (
        "DELETE FROM recommendations WHERE recommendation_date = %s AND model IN (%s, %s)",
        (DIA_RECOMENDACION, "TopProduct", "TopCTR"),
    )
    insertar.assert_called_once_with(
        cursor,
        "INSERT INTO recommendations "
        "(advertiser_id, product_id, model, score, recommendation_date) VALUES %s",
        [
            ("001", "002", "TopProduct", 7.0, DIA_RECOMENDACION),
            ("001", "002", "TopCTR", 0.25, DIA_RECOMENDACION),
        ],
    )
    conexion.commit.assert_called_once_with()
    conexion.rollback.assert_not_called()
    conexion.close.assert_called_once_with()


@pytest.mark.parametrize("etapa", ["borrado", "insercion", "commit"])
def test_falla_hace_rollback(db, resultados, etapa):
    _, conexion, cursor, insertar = db
    error = psycopg2.DatabaseError("falla simulada")
    if etapa == "borrado":
        cursor.execute.side_effect = [None, error]
    elif etapa == "insercion":
        insertar.side_effect = error
    else:
        conexion.commit.side_effect = error

    with pytest.raises(psycopg2.DatabaseError, match="falla simulada"):
        io.escribir_recomendaciones(*resultados, DIA_RECOMENDACION)

    if etapa != "commit":
        conexion.commit.assert_not_called()
    conexion.rollback.assert_called_once_with()
    conexion.close.assert_called_once_with()


@pytest.mark.parametrize("score", [float("nan"), float("inf"), float("-inf"), -1, 1j, "inválido"])
def test_rechaza_score_invalido_antes_de_conectar(db, resultados, score):
    conectar, _, _, _ = db
    productos, ctr = resultados
    with pytest.raises(ValueError):
        io.escribir_recomendaciones(productos, ctr.assign(ctr=score), DIA_RECOMENDACION)
    conectar.assert_not_called()


@pytest.mark.parametrize("problema", ["duplicado", "columnas", "id_vacio"])
def test_rechaza_resultado_invalido_antes_de_conectar(db, resultados, problema):
    conectar, _, _, _ = db
    productos, ctr = resultados
    if problema == "duplicado":
        ctr = pd.concat([ctr, ctr], ignore_index=True)
    elif problema == "columnas":
        ctr = ctr.drop(columns="ctr").iloc[:0]
    else:
        ctr = ctr.assign(product_id="")
    with pytest.raises(ValueError):
        io.escribir_recomendaciones(productos, ctr, DIA_RECOMENDACION)
    conectar.assert_not_called()


def test_resultados_vacios_con_columnas_reemplazan_el_dia(db, s3, resultados):
    _, conexion, cursor, insertar = db
    productos, ctr = (resultado.iloc[:0] for resultado in resultados)
    io.guardar_resultados("salida", DIA_LOGS, productos, ctr, s3=s3)
    vacios = io.leer_resultados("salida", DIA_LOGS, s3=s3)
    assert io.escribir_recomendaciones(*vacios, DIA_RECOMENDACION) == 0
    assert cursor.execute.call_args.args[1] == (DIA_RECOMENDACION, "TopProduct", "TopCTR")
    insertar.assert_not_called()
    conexion.commit.assert_called_once_with()
