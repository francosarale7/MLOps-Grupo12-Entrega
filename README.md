# TP Final MLOps 2026 · Grupo 12

El sistema genera hasta 20 recomendaciones diarias por advertiser y modelo y las sirve desde una API pública en [ECS Express Mode](https://gr-08cfeff6f6534e959ef30f913d2397fd.ecs.us-east-2.on.aws).

## Arquitectura

- **Amazon S3** aloja los logs de vistas de productos y eventos publicitarios, la lista de advertisers activos y los resultados intermedios. Las entradas son `raw/advertiser_ids`, `raw/product_views` y `raw/ads_views`. Bajo `processed/YYYY-MM-DD/`, por fecha de procesamiento, quedan `product_views_filtered.csv`, `ads_views_filtered.csv`, `top_product.csv` y `top_ctr.csv`.
- **Airflow 3.3.2 en Amazon EC2** ejecuta el DAG `grupo_12_recommendations`. FiltrarDatos selecciona los eventos del día de los advertisers activos. TopProduct ordena por vistas y TopCTR por clics divididos por impresiones. DBWriting publica ambos resultados cuando los dos modelos terminan correctamente.
- **PostgreSQL en Amazon RDS** almacena los metadatos de Airflow y la tabla de recomendaciones. DBWriting usa psycopg2 y reemplaza en una transacción los resultados de ambos modelos para la fecha de recomendación. Un bloqueo transaccional por fecha serializa las reejecuciones concurrentes.
- **FastAPI con Uvicorn en Amazon ECS Express Mode** consulta las recomendaciones precalculadas en RDS mediante SQLAlchemy con el driver psycopg2. La imagen se publica en Amazon ECR.

## Instalación y pruebas

Descomprimí el ZIP en Linux o WSL2 y abrí Bash en la raíz del proyecto. Con `uv` disponible en el PATH, prepará los entornos y ejecutá las pruebas.

```bash
bash scripts/setup.sh
bash scripts/run_tests.sh
```

El primer comando usa Python 3.12 y prepara `.venv` con `requirements-dev.lock.txt` y `.venv-airflow` con `requirements-airflow.lock.txt`. La instalación inicial necesita acceso al índice de paquetes y, si falta Python 3.12, a su distribución. Ejecutá las pruebas desde una terminal sin la configuración de conexión del despliegue. Las pruebas usan datos locales, dobles de prueba y un `AIRFLOW_HOME` temporal.

## Notebooks

Desde la raíz del proyecto, con `.venv` preparado, abrí JupyterLab y seleccioná el kernel `Python 3 (ipykernel)` (`python3`).

```bash
source .venv/bin/activate
python -m jupyterlab
```

- `GenerateTPData.ipynb` reproduce la generación de datos sintéticos y guarda los archivos en un directorio temporal nuevo.
- `top_product.ipynb` aplica TopProduct y TopCTR a los datos locales del 12/12/2026 y muestra cantidades por anunciante y ejemplos de recomendaciones.
- `TP_MLOps.ipynb` demuestra la consolidación de ambos modelos en memoria, valida el resultado y documenta los endpoints de la API.

La API desplegada consulta las recomendaciones precalculadas en PostgreSQL.

## Ejecutar la API

Copiá `.env.example` a `.env` y completá `DB_HOST`, `DB_PORT` y `DB_PASSWORD` para el PostgreSQL que vas a usar. La API y DBWriting esperan el usuario y la base `postgres`, una conexión con `sslmode=require` y la tabla `recommendations` ya creada. La tabla necesita las columnas `advertiser_id` y `product_id` de texto, `model` de texto, `score` numérico y `recommendation_date` de tipo `date`. Para consultar recomendaciones del día con éxito, la tabla debe contener datos para la fecha actual de Buenos Aires.

Cargá las variables y arrancá la API local en `http://127.0.0.1:8000`.

```bash
set -a
source ./.env
set +a
bash scripts/run_api.sh
```

Con Docker y las mismas variables ya exportadas, podés construir y ejecutar el contenedor en el mismo puerto local.

```bash
docker build --platform linux/amd64 -t grupo12-api .
docker run --rm -e DB_HOST -e DB_PORT -e DB_PASSWORD -p 127.0.0.1:8000:8000 grupo12-api
```

El Dockerfile fija Python 3.11 slim mediante el digest original de construcción e instala las versiones de `requirements-docker.lock.txt`, obtenido directamente de la imagen desplegada. Para reproducir la construcción se necesita acceso a la imagen base y al índice de paquetes. Si la base corre fuera del contenedor, configurá un `DB_HOST` alcanzable desde este.

## Airflow en EC2

Prepará `.venv-airflow` con el script de instalación y conservá el `AIRFLOW_HOME` configurado en el servicio. En una instalación desde el ZIP, exportá estas variables para el scheduler, el procesador de DAGs, el servidor API y los procesos que ejecutan tareas.

```bash
export PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__PARALLELISM=2
export S3_BUCKET=grupo-12-2026-mlops
export S3_RAW_PREFIX=raw
```

Ejecutá los comandos desde la raíz del proyecto. En EC2, usá el acceso a S3 configurado para la instancia en `us-east-2` y cargá `DB_HOST`, `DB_PORT` y `DB_PASSWORD` en el entorno de las tareas para escribir recomendaciones.

Para los metadatos, configurá `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN` en el entorno de los procesos de Airflow. El formato es `postgresql+psycopg2://USUARIO:CONTRASEÑA@HOST_RDS:PUERTO/airflow_db?sslmode=require`. Inyectá el valor real desde la configuración privada del servicio y codificá los caracteres reservados del usuario y la contraseña como URL. Esta conexión administra los metadatos de Airflow. Las variables `DB_*` configuran la conexión de la aplicación.

En una instalación nueva sobre la base de metadatos ya provisionada, aplicá las migraciones y arrancá los componentes en el mismo entorno de configuración.

```bash
.venv-airflow/bin/airflow db migrate
.venv-airflow/bin/airflow api-server -D
.venv-airflow/bin/airflow scheduler -D
.venv-airflow/bin/airflow dag-processor -D
.venv-airflow/bin/airflow dags unpause grupo_12_recommendations
```

El DAG está programado a las 00:00 de `America/Argentina/Buenos_Aires`, con una ejecución activa como máximo y sin recuperación automática de intervalos anteriores. El inicio del intervalo local determina la fecha de los logs y su cierre, la fecha de recomendación. Por ejemplo, el cierre del 14/12/2026 procesa los logs del 13/12/2026 y publica para el 14/12/2026. Para una corrida manual, indicá la fecha de los logs en `dag_run.conf.fecha_procesamiento` con formato `YYYY-MM-DD`.

## Endpoints

```bash
API='https://gr-08cfeff6f6534e959ef30f913d2397fd.ecs.us-east-2.on.aws'
ADV='2WPF1NXECF3G6NUMWDO7'

curl -fsS "$API/"
curl -fsS "$API/recommendations/$ADV/TopProduct"
curl -fsS "$API/recommendations/$ADV/TopCTR"
curl -fsS "$API/stats/"
curl -fsS "$API/history/$ADV/"
```

| GET | Respuesta |
|---|---|
| `/` | Estado del proceso de la API. |
| `/recommendations/{advertiser_id}/{model}` | Hasta 20 recomendaciones del día para `TopProduct` o `TopCTR`. Un modelo inválido devuelve 400. Una consulta sin resultados devuelve 404. |
| `/stats/` | Cantidad de advertisers y días, última fecha, cantidad y score promedio por modelo y coincidencias de productos por advertiser entre ambos modelos en la última fecha disponible. |
| `/history/{advertiser_id}/` | Recomendaciones de ambos modelos de los últimos siete días calendario, incluido el actual en Buenos Aires. Una consulta sin resultados devuelve 404. |

FastAPI también ofrece Swagger UI en `$API/docs`, ReDoc en `$API/redoc` y el esquema con `curl -fsS "$API/openapi.json"`.

## Validación y estado de entrega

- En una instalación limpia se aprobaron 49 pruebas, 37 funcionales y 12 de Airflow. El DAG unificado completó ocho ejecuciones exitosas y la idempotencia se comprobó mediante SHA256. Las dos corridas de validación promediaron 6,33 segundos.
- Al 14/12/2026, PostgreSQL registra 6.400 recomendaciones correspondientes a ocho días, con 20 advertisers por día y 400 recomendaciones diarias por modelo. En las validaciones realizadas hasta el 13/12 se observaron cero duplicados y cero scores nulos o no finitos.
- En EC2, reducir el paralelismo de 32 a 2 elevó la memoria disponible de 204 a 544 MiB.
- Se confirmó que Airflow guarda sus metadatos en la base `airflow_db` de PostgreSQL RDS mediante el driver `postgresql+psycopg2`. Se verificó la existencia de las tablas `dag_run`, `task_instance` y `dag`.
- La construcción Docker con la imagen base y las dependencias fijadas terminó correctamente. La comparación con `diff` de las salidas de `pip freeze` de la imagen reconstruida y la desplegada no mostró diferencias.
- La imagen se publicó en ECR y la transición en ECS Express Mode finalizó con la implementación en estado `PRIMARY` y el rollout en estado `COMPLETED`. Todos los endpoints de la aplicación respondieron con HTTP 200 durante la validación.
- El 14/12/2026 se verificó la publicación de nuevas recomendaciones sin intervención manual, mediante la ejecución compensatoria programada. Airflow permanece configurado para ejecutarse diariamente a las 00:00, hora de Argentina. La primera ejecución regular está prevista para el 15/12/2026.

## Limitaciones

- La API pública carece de autenticación, autorización por advertiser y limitación de solicitudes en la aplicación. La API y DBWriting usan el mismo usuario de PostgreSQL, sin separación de privilegios entre lectura y escritura. `sslmode=require` exige cifrado de la conexión, con verificación de identidad del servidor fuera de esta configuración.
- El dataset sintético produjo un CTR de 2,0 cuando se registraron más clics que impresiones. TopCTR conserva la fórmula clics / impresiones y excluye los casos con cero impresiones.
- Armá el ZIP con los archivos de entrega, incluidos los datos originales y los tres locks. Excluí `.git`, `.env`, `.aws/`, las claves privadas y los entornos virtuales.
