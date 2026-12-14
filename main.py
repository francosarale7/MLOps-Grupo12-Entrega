from fastapi import FastAPI, HTTPException
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
import os

app = FastAPI(title="API de Recomendaciones")

url = URL.create(
    "postgresql+psycopg2",
    username="postgres",
    password=os.environ.get("DB_PASSWORD"),
    host=os.environ.get("DB_HOST", "localhost"),
    port=int(os.environ.get("DB_PORT", "5433")),
    database="postgres"
)

engine = create_engine(
    url,
    connect_args={"connect_timeout": 10, "sslmode": "require"},
    pool_pre_ping=True
)

MODELOS = ["TopProduct", "TopCTR"]
_FECHA_LOCAL_SQL = "CAST(CURRENT_TIMESTAMP AT TIME ZONE 'America/Argentina/Buenos_Aires' AS date)"


# ENDPOINT 1: Recomendaciones del día
@app.get("/recommendations/{advertiser_id}/{model}")
def obtener_recomendaciones(advertiser_id: str, model: str):

    if model not in MODELOS:
        raise HTTPException(status_code=400, detail="Modelo no válido. Usar TopProduct o TopCTR")

    with engine.connect() as conn:
        resultado = conn.execute(text(f"""
            SELECT advertiser_id, product_id, model, score, recommendation_date
            FROM recommendations
            WHERE advertiser_id = :advertiser_id
              AND model = :model
              AND recommendation_date = {_FECHA_LOCAL_SQL}
            ORDER BY score DESC
            LIMIT 20
        """), {"advertiser_id": advertiser_id, "model": model})

        recomendaciones = [dict(fila) for fila in resultado.mappings()]

    if not recomendaciones:
        raise HTTPException(status_code=404, detail="No se encontraron recomendaciones")

    return recomendaciones


# ENDPOINT 2: Estadísticas
@app.get("/stats/")
def obtener_estadisticas():

    with engine.connect() as conn:
        generales = conn.execute(text("""
            SELECT
                COUNT(DISTINCT advertiser_id) AS cantidad_advertisers,
                COUNT(DISTINCT recommendation_date) AS dias_con_recomendaciones,
                MAX(recommendation_date) AS ultima_fecha
            FROM recommendations
        """)).mappings().one()

        por_modelo = conn.execute(text("""
            SELECT
                model,
                COUNT(*) AS cantidad_recomendaciones,
                ROUND(AVG(score)::numeric, 4) AS score_promedio
            FROM recommendations
            GROUP BY model
        """)).mappings().all()

        coincidencias = conn.execute(text("""
            SELECT COUNT(*) AS productos_en_ambos_modelos
            FROM (
                SELECT advertiser_id, product_id
                FROM recommendations
                WHERE recommendation_date = (SELECT MAX(recommendation_date) FROM recommendations)
                GROUP BY advertiser_id, product_id
                HAVING COUNT(DISTINCT model) = 2
            ) t
        """)).mappings().one()

    return {
        **dict(generales),
        "por_modelo": [dict(fila) for fila in por_modelo],
        **dict(coincidencias)
    }


# ENDPOINT 3: Historial de los últimos 7 días
@app.get("/history/{advertiser_id}/")
def obtener_historial(advertiser_id: str):

    with engine.connect() as conn:
        resultado = conn.execute(text(f"""
            SELECT advertiser_id, product_id, model, score, recommendation_date
            FROM recommendations
            WHERE advertiser_id = :advertiser_id
              AND recommendation_date BETWEEN {_FECHA_LOCAL_SQL} - 6 AND {_FECHA_LOCAL_SQL}
            ORDER BY recommendation_date DESC, model, score DESC
        """), {"advertiser_id": advertiser_id})

        historial = [dict(fila) for fila in resultado.mappings()]

    if not historial:
        raise HTTPException(status_code=404, detail="No hay historial para este advertiser")

    return historial


@app.get("/")
def inicio():
    return {"status": "ok", "api": "API de Recomendaciones"}
