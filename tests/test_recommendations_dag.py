from collections import Counter
from contextlib import ExitStack
from datetime import date, timedelta
from io import BytesIO
from math import isfinite
import os
import sqlite3
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, call, patch

from airflow.dag_processing.dagbag import DagBag
from airflow.timetables.base import TimeRestriction
from airflow.utils.types import DagRunType
import pandas as pd
import pendulum

from botocore.exceptions import ClientError
from dags import grupo_12_recommendations as modulo


DAG = modulo.dag
DIA_LOGS = date(2026, 12, 12)
DIA_RECOMENDACION = date(2026, 12, 13)
ZONA = "America/Argentina/Buenos_Aires"


def contexto_programado(dia=12):
    return {
        "dag_run": SimpleNamespace(run_type=DagRunType.SCHEDULED, conf={}),
        "data_interval_start": pendulum.datetime(2026, 12, dia, 3, tz="UTC"),
        "data_interval_end": pendulum.datetime(2026, 12, dia + 1, 3, tz="UTC"),
    }


def contexto_manual(valor):
    return {
        **contexto_programado(),
        "dag_run": SimpleNamespace(
            run_type=DagRunType.MANUAL, conf={"fecha_procesamiento": valor}
        ),
    }


def ejecutar(tarea, contexto):
    with patch.object(modulo, "get_current_context", return_value=contexto):
        return DAG.get_task(tarea).python_callable()


class TestDefinicion(unittest.TestCase):
    def test_airflow_reconoce_dag_sin_conexiones(self):
        ruta = Path(modulo.__file__).parent
        with (
            patch("pipeline_io.boto3.client") as cliente,
            patch("pipeline_io.psycopg2.connect") as conectar,
        ):
            bag = DagBag(dag_folder=ruta)
        self.assertFalse(bag.import_errors)
        self.assertEqual(set(bag.dags), {"grupo_12_recommendations"})
        dag_cargado = bag.dags["grupo_12_recommendations"]
        self.assertEqual(set(dag_cargado.task_ids), {"FiltrarDatos", "TopCTR", "TopProduct", "DBWriting"})
        self.assertEqual(dag_cargado.get_task("FiltrarDatos").downstream_task_ids, {"TopCTR", "TopProduct"})
        for nombre in ("TopCTR", "TopProduct"):
            tarea = dag_cargado.get_task(nombre)
            self.assertEqual(tarea.upstream_task_ids, {"FiltrarDatos"})
            self.assertEqual(tarea.downstream_task_ids, {"DBWriting"})
        escritura = dag_cargado.get_task("DBWriting")
        self.assertEqual(escritura.upstream_task_ids, {"TopCTR", "TopProduct"})
        self.assertEqual(escritura.trigger_rule, "all_success")
        cliente.assert_not_called()
        conectar.assert_not_called()
        for tarea in dag_cargado.tasks:
            self.assertEqual(tarea.retries, 1)
            self.assertEqual(tarea.retry_delay, timedelta(minutes=5))
            self.assertFalse(tarea.do_xcom_push)

    def test_programacion_diaria_local(self):
        self.assertFalse(DAG.catchup)
        self.assertEqual(DAG.max_active_runs, 1)
        self.assertEqual(DAG.timezone.name, ZONA)
        inicio = pendulum.datetime(2026, 11, 15, tz=ZONA)
        self.assertEqual(DAG.start_date, inicio)
        intervalo = DAG.timetable.next_dagrun_info(
            last_automated_data_interval=None,
            restriction=TimeRestriction(earliest=inicio, latest=None, catchup=True),
        )
        siguiente = pendulum.datetime(2026, 11, 16, tz=ZONA)
        self.assertEqual(intervalo.data_interval.start, inicio)
        self.assertEqual(intervalo.data_interval.end, siguiente)
        self.assertEqual(intervalo.run_after, siguiente)


class TestFechas(unittest.TestCase):
    def test_intervalo_programado(self):
        self.assertEqual(modulo._fechas(contexto_programado()), (DIA_LOGS, DIA_RECOMENDACION))

    def test_medianoche_del_14_procesa_el_13(self):
        self.assertEqual(
            modulo._fechas(contexto_programado(13)),
            (date(2026, 12, 13), date(2026, 12, 14)),
        )

    def test_configuracion_manual_prevalece_sobre_intervalo(self):
        self.assertEqual(
            modulo._fechas(contexto_manual("2026-11-30")),
            (date(2026, 11, 30), date(2026, 12, 1)),
        )

    def test_fecha_manual_obligatoria_en_formato_iso(self):
        for valor in (None, "2026-02-30", "20261212", "12/12/2026", 20261212):
            with self.subTest(valor=valor), self.assertRaisesRegex(ValueError, "YYYY-MM-DD"):
                modulo._fechas(contexto_manual(valor))


class TestTareas(unittest.TestCase):
    def setUp(self):
        entorno = patch.dict(os.environ, {"S3_BUCKET": "bucket-prueba", "S3_RAW_PREFIX": "fuente"})
        entorno.start()
        self.addCleanup(entorno.stop)
        pila = self.enterContext(ExitStack())
        self.io = Mock()
        for nombre in (
            "leer_datos_crudos", "guardar_filtrados", "leer_filtrado", "guardar_resultado",
            "leer_resultados", "escribir_recomendaciones",
        ):
            pila.enter_context(patch(f"pipeline_io.{nombre}", getattr(self.io, nombre)))
        self.modelos = Mock()
        for nombre in ("filtrar_datos", "top_ctr", "top_product"):
            pila.enter_context(patch(f"recommendation_models.{nombre}", getattr(self.modelos, nombre)))

    def test_filtrar_y_guardar_logs(self):
        activos, vistas, ads = pd.DataFrame(), pd.DataFrame(), pd.DataFrame()
        vistas_filtradas, ads_filtrados = pd.DataFrame(), pd.DataFrame()
        self.io.leer_datos_crudos.return_value = activos, vistas, ads
        self.modelos.filtrar_datos.return_value = vistas_filtradas, ads_filtrados

        ejecutar("FiltrarDatos", contexto_programado())

        self.io.leer_datos_crudos.assert_called_once_with("bucket-prueba", prefijo="fuente")
        self.modelos.filtrar_datos.assert_called_once_with(vistas, ads, activos, DIA_LOGS)
        self.io.guardar_filtrados.assert_called_once_with(
            "bucket-prueba", DIA_LOGS, vistas_filtradas, ads_filtrados
        )

    def test_cada_modelo_lee_y_escribe_solo_su_archivo(self):
        for tarea, funcion, entrada, salida in (
            ("TopCTR", "top_ctr", "ads_views_filtered.csv", "top_ctr.csv"),
            ("TopProduct", "top_product", "product_views_filtered.csv", "top_product.csv"),
        ):
            with self.subTest(tarea=tarea):
                self.io.reset_mock()
                filtrado, resultado = pd.DataFrame(), pd.DataFrame()
                self.io.leer_filtrado.return_value = filtrado
                calcular = getattr(self.modelos, funcion)
                calcular.return_value = resultado

                ejecutar(tarea, contexto_programado())

                calcular.assert_called_once_with(filtrado)
                self.assertEqual(
                    self.io.mock_calls,
                    [
                        call.leer_filtrado("bucket-prueba", DIA_LOGS, entrada),
                        call.guardar_resultado("bucket-prueba", DIA_LOGS, salida, resultado),
                    ],
                )

    def test_dbwriting_usa_ambos_resultados_y_fecha_siguiente(self):
        productos, ctr = pd.DataFrame(), pd.DataFrame()
        self.io.leer_resultados.return_value = productos, ctr
        ejecutar("DBWriting", contexto_manual("2026-12-12"))
        self.io.leer_resultados.assert_called_once_with("bucket-prueba", DIA_LOGS)
        self.io.escribir_recomendaciones.assert_called_once_with(productos, ctr, DIA_RECOMENDACION)

    def test_reintento_mantiene_fecha_y_otra_ejecucion_usa_su_propio_dia(self):
        self.io.leer_resultados.side_effect = [
            OSError("fallo temporal"), (Mock(), Mock()), (Mock(), Mock())
        ]
        contexto = contexto_programado()
        contexto["ti"] = SimpleNamespace(try_number=1)
        with self.assertRaisesRegex(OSError, "fallo temporal"):
            ejecutar("DBWriting", contexto)
        self.io.escribir_recomendaciones.assert_not_called()
        contexto["ti"].try_number = 2
        ejecutar("DBWriting", contexto)
        ejecutar("DBWriting", contexto_programado(13))
        self.assertEqual(
            self.io.leer_resultados.call_args_list,
            [call("bucket-prueba", DIA_LOGS)] * 2 + [call("bucket-prueba", DIA_RECOMENDACION)],
        )
        self.assertEqual(
            [llamada.args[2] for llamada in self.io.escribir_recomendaciones.call_args_list],
            [DIA_RECOMENDACION, date(2026, 12, 14)],
        )

    def test_errores_de_escritura_se_propagan(self):
        self.io.leer_datos_crudos.return_value = Mock(), Mock(), Mock()
        self.modelos.filtrar_datos.return_value = Mock(), Mock()
        self.io.leer_resultados.return_value = Mock(), Mock()
        for tarea, operacion in (
            ("FiltrarDatos", self.io.guardar_filtrados),
            ("TopCTR", self.io.guardar_resultado),
            ("TopProduct", self.io.guardar_resultado),
            ("DBWriting", self.io.escribir_recomendaciones),
        ):
            with self.subTest(tarea=tarea):
                operacion.side_effect = OSError("escritura fallida")
                with self.assertRaisesRegex(OSError, "escritura fallida"):
                    ejecutar(tarea, contexto_programado())


class TestIntegracionOffline(unittest.TestCase):
    def test_datos_originales_reejecucion_y_fallo(self):
        raiz = Path(__file__).resolve().parents[1]
        objetos = {
            f"raw/{nombre}": (raiz / nombre).read_bytes()
            for nombre in ("advertiser_ids", "product_views", "ads_views")
        }

        def leer(*, Bucket, Key):
            self.assertEqual(Bucket, "bucket-prueba")
            if Key not in objetos:
                raise ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
            return {"Body": BytesIO(objetos[Key])}

        def guardar(*, Bucket, Key, Body, ContentType):
            self.assertEqual((Bucket, ContentType), ("bucket-prueba", "text/csv"))
            objetos[Key] = Body

        s3 = Mock(get_object=Mock(side_effect=leer), put_object=Mock(side_effect=guardar))
        base = sqlite3.connect(":memory:")
        self.addCleanup(base.close)
        base.execute("CREATE TABLE recommendations (advertiser_id, product_id, model, score, recommendation_date)")
        ajenas = [
            ("a", "historia", "TopCTR", 0.5, "2026-12-12"),
            ("a", "otro-modelo", "Otro", 1, "2026-12-13"),
            ("a", "futuro", "TopProduct", 2, "2026-12-14"),
        ]
        base.executemany("INSERT INTO recommendations VALUES (?, ?, ?, ?, ?)", ajenas)
        base.commit()

        def ejecutar_sql(sql, parametros):
            if sql == "SELECT pg_advisory_xact_lock(%s, %s)":
                self.assertEqual(parametros[1], DIA_RECOMENDACION.toordinal())
                return
            fecha, *modelos = parametros
            base.execute(sql.replace("%s", "?"), (fecha.isoformat(), *modelos))

        def insertar(cursor_recibido, sql, filas):
            self.assertIs(cursor_recibido, cursor)
            base.executemany(
                sql.replace("VALUES %s", "VALUES (?, ?, ?, ?, ?)"),
                [(*fila[:4], fila[4].isoformat()) for fila in filas],
            )

        conexion = self.enterContext(patch("pipeline_io.psycopg2.connect")).return_value
        cursor = conexion.cursor.return_value.__enter__.return_value
        cursor.execute.side_effect = ejecutar_sql
        conexion.commit.side_effect = base.commit
        conexion.rollback.side_effect = base.rollback
        lote = self.enterContext(patch("pipeline_io.execute_values", side_effect=insertar))
        self.enterContext(patch("pipeline_io.boto3.client", return_value=s3))
        self.enterContext(patch.dict(os.environ, {"S3_BUCKET": "bucket-prueba", "S3_RAW_PREFIX": "raw"}))

        contexto = contexto_programado()
        for tarea in ("FiltrarDatos", "TopCTR", "TopProduct", "DBWriting"):
            ejecutar(tarea, contexto)

        prefijo = "processed/2026-12-12/"
        esperados = {
            "product_views_filtered.csv": 2272, "ads_views_filtered.csv": 2262,
            "top_product.csv": 400, "top_ctr.csv": 400,
        }
        self.assertEqual(set(objetos) - {k for k in objetos if k.startswith("raw/")},
                         {prefijo + nombre for nombre in esperados})
        for nombre, cantidad in esperados.items():
            self.assertEqual(len(pd.read_csv(BytesIO(objetos[prefijo + nombre]))), cantidad)

        def listar():
            return set(base.execute("SELECT * FROM recommendations"))

        primera = listar()
        generadas = primera - set(ajenas)
        self.assertTrue(set(ajenas) <= primera)
        self.assertEqual(len(primera), 803)
        self.assertEqual({fila[4] for fila in generadas}, {"2026-12-13"})
        self.assertEqual(Counter(fila[2] for fila in generadas), {"TopProduct": 400, "TopCTR": 400})
        self.assertEqual(len({fila[:3] for fila in generadas}), 800)
        self.assertTrue(all(isfinite(fila[3]) for fila in generadas))
        for modelo, rango in {"TopProduct": (1, 7), "TopCTR": (0, 1)}.items():
            filas = [fila for fila in generadas if fila[2] == modelo]
            self.assertEqual(sorted(Counter(fila[0] for fila in filas).values()), [20] * 20)
            self.assertEqual((min(fila[3] for fila in filas), max(fila[3] for fila in filas)), rango)

        ejecutar("DBWriting", contexto)
        self.assertEqual(listar(), primera)
        self.assertEqual(base.execute("SELECT COUNT(*) FROM recommendations").fetchone()[0], 803)

        lote.side_effect = OSError("fallo al insertar")
        with self.assertRaisesRegex(OSError, "fallo al insertar"):
            ejecutar("DBWriting", contexto)
        conexion.rollback.assert_called_once_with()
        self.assertEqual(listar(), primera)

        del objetos[prefijo + "top_ctr.csv"]
        with self.assertRaises(ClientError):
            ejecutar("DBWriting", contexto)
        self.assertEqual(listar(), primera)
