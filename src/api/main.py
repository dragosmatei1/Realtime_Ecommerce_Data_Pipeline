import os
from typing import List, Optional
import clickhouse_connect
import psycopg2
from psycopg2.extras import RealDictCursor
from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel

app = FastAPI(
    title="E-Commerce Realtime Data Pipeline API",
    description="API analitic și operațional peste PostgreSQL (OLTP) și ClickHouse (OLAP).",
    version="1.0.0"
)

# Configurari citite din variabile de mediu
PG_CONFIG = {
    "host": os.getenv("POSTGRES_HOST", "localhost"),
    "port": int(os.getenv("POSTGRES_PORT", 5432)),
    "dbname": os.getenv("POSTGRES_DB", "ecommerce_dw"),
    "user": os.getenv("POSTGRES_USER", "admin"),
    "password": os.getenv("POSTGRES_PASSWORD", "adminpassword"),
}

CH_CONFIG = {
    "host": os.getenv("CLICKHOUSE_HOST", "localhost"),
    "port": int(os.getenv("CLICKHOUSE_PORT", 8123)),
    "username": os.getenv("CLICKHOUSE_USER", "admin"),
    "password": os.getenv("CLICKHOUSE_PASSWORD", "adminpassword"),
    "database": os.getenv("CLICKHOUSE_DB", "ecommerce_analytics"),
}


# Modele de raspuns Pydantic
class HealthResponse(BaseModel):
    status: str
    postgres: str
    clickhouse: str


class CountryRevenueMetric(BaseModel):
    country: str
    category: str
    total_orders: int
    total_revenue: float
    avg_order_value: float


class OrderDetail(BaseModel):
    order_id: str
    user_id: int
    product_id: int
    amount: float
    tax_amount: float
    total_amount: float
    country: str
    order_timestamp: str


@app.get("/health", response_model=HealthResponse, tags=["System"])
def health_check():
    pg_status = "ok"
    ch_status = "ok"

    try:
        conn = psycopg2.connect(**PG_CONFIG)
        conn.close()
    except Exception as e:
        pg_status = f"error: {str(e)}"

    try:
        client = clickhouse_connect.get_client(**CH_CONFIG)
        client.command("SELECT 1")
    except Exception as e:
        ch_status = f"error: {str(e)}"

    return HealthResponse(
        status="healthy" if pg_status == "ok" and ch_status == "ok" else "degraded",
        postgres=pg_status,
        clickhouse=ch_status,
    )


@app.get("/analytics/revenue", response_model=List[CountryRevenueMetric], tags=["Analytics (ClickHouse)"])
def get_revenue_by_country_and_category(
    country: Optional[str] = Query(None, min_length=2, max_length=2, description="Filtrare după cod țară (ex: RO, US)")
):
    try:
        client = clickhouse_connect.get_client(**CH_CONFIG)
        query = """
            SELECT 
                country,
                category,
                count() AS total_orders,
                round(sum(total_amount), 2) AS total_revenue,
                round(avg(total_amount), 2) AS avg_order_value
            FROM orders_analytics
        """
        parameters = {}
        if country:
            query += " WHERE country = %(country)s"
            parameters["country"] = country.upper()

        query += " GROUP BY country, category ORDER BY total_revenue DESC"

        result = client.query(query, parameters=parameters)
        return [
            CountryRevenueMetric(
                country=row[0],
                category=row[1],
                total_orders=row[2],
                total_revenue=float(row[3]),
                avg_order_value=float(row[4]),
            )
            for row in result.result_rows
        ]
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Eroare ClickHouse: {str(e)}")


@app.get("/orders/user/{user_id}", response_model=List[OrderDetail], tags=["Operational (PostgreSQL)"])
def get_user_orders(user_id: int, limit: int = Query(10, ge=1, le=100)):
    try:
        conn = psycopg2.connect(**PG_CONFIG)
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(
                """
                SELECT 
                    order_id::text, user_id, product_id, 
                    amount, tax_amount, total_amount, 
                    country, order_timestamp::text
                FROM fact_orders
                WHERE user_id = %s
                ORDER BY order_timestamp DESC
                LIMIT %s;
                """,
                (user_id, limit),
            )
            rows = cur.fetchall()
        conn.close()
        return [OrderDetail(**row) for row in rows]
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Eroare PostgreSQL: {str(e)}")