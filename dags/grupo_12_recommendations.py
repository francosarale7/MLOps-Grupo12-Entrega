"""Pipeline diario de recomendaciones del Grupo 12.

Desde la raíz del repositorio, exportar
PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}" en el entorno de Airflow
(procesador de DAGs y workers) para importar los módulos del proyecto.
"""

from datetime import date, timedelta

from airflow.sdk import dag, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable
import pendulum

from db_writing import db_writing
from filtrar_datos import filtrar_datos
from top_ctr import top_ctr
from top_product import top_product


_ZONA = "America/Argentina/Buenos_Aires"


def _fechas(contexto) -> tuple[date, date]:
    ejecucion = contexto["dag_run"]
    if ejecucion.run_type == "manual":
        valor = (ejecucion.conf or {}).get("fecha_procesamiento")
        try:
            fecha = date.fromisoformat(valor)
            if fecha.isoformat() != valor:
                raise ValueError
        except (TypeError, ValueError):
            raise ValueError("Indicar fecha_procesamiento en dag_run.conf como YYYY-MM-DD") from None
        return fecha, fecha + timedelta(days=1)

    # El intervalo local [medianoche, medianoche) se ejecuta al cierre.
    inicio = pendulum.instance(contexto["data_interval_start"]).in_timezone(_ZONA)
    fin = pendulum.instance(contexto["data_interval_end"]).in_timezone(_ZONA)
    return inicio.date(), fin.date()


@dag(
    dag_id="grupo_12_recommendations",
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone=_ZONA),
    start_date=pendulum.datetime(2026, 11, 15, tz=_ZONA),
    catchup=False,
    max_active_runs=1,
    tags=["MLOps", "grupo-12"],
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
)
def _pipeline():
    @task(task_id="FiltrarDatos", do_xcom_push=False)
    def filtrar():
        fecha, _ = _fechas(get_current_context())
        filtrar_datos(fecha)

    @task(task_id="TopCTR", do_xcom_push=False)
    def calcular_ctr():
        fecha, _ = _fechas(get_current_context())
        top_ctr(fecha)

    @task(task_id="TopProduct", do_xcom_push=False)
    def calcular_producto():
        fecha, _ = _fechas(get_current_context())
        top_product(fecha)

    @task(task_id="DBWriting", trigger_rule="all_success", do_xcom_push=False)
    def escribir():
        fecha, fecha_recomendacion = _fechas(get_current_context())
        db_writing(fecha, fecha_recomendacion)

    filtrar() >> [calcular_ctr(), calcular_producto()] >> escribir()


dag = _pipeline()
