import io
import logging
from datetime import datetime, timedelta
import boto3
import clickhouse_connect
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from airflow.decorators import dag, task

logger = logging.getLogger("airflow.task")

S3_CONFIG = {
    "endpoint_url": "http://s3-storage:9000",
    "aws_access_key_id": "minioadmin",
    "aws_secret_access_key": "minioadminpassword",
    "region_name": "us-east-1"
}
BUCKET_NAME = "raw-data"

CATEGORIES = ["Electronics", "Clothing", "Home", "Books"]


@dag(
    dag_id="ecommerce_orders_etl",
    description="ETL pipeline: S3 Parquet -> Transform -> PostgreSQL & ClickHouse",
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args={
        "owner": "data_engineering",
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["ecommerce", "etl", "production"],
)
def ecommerce_etl_pipeline():

    @task()
    def extract_and_transform() -> str:
        s3 = boto3.client("s3", **S3_CONFIG)
        response = s3.list_objects_v2(Bucket=BUCKET_NAME, Prefix="orders/")

        if "Contents" not in response:
            logger.info("Nu există fișiere noi în S3.")
            return ""

        dfs = []
        processed_keys = []

        for obj in response["Contents"]:
            key = obj["Key"]
            if not key.endswith(".parquet"):
                continue

            file_obj = s3.get_object(Bucket=BUCKET_NAME, Key=key)
            df_part = pd.read_parquet(io.BytesIO(file_obj["Body"].read()))
            dfs.append(df_part)
            processed_keys.append(key)

        if not dfs:
            return ""

        df = pd.concat(dfs, ignore_index=True)
        logger.info(f"Extras {len(df)} rânduri din {len(processed_keys)} fișiere Parquet.")

        df = df.drop_duplicates(subset=["order_id"])
        df = df[df["amount"] > 0]
        df["tax_amount"] = (df["amount"] * 0.19).round(2)
        df["total_amount"] = (df["amount"] + df["tax_amount"]).round(2)
        df["category"] = df["product_id"].apply(lambda pid: CATEGORIES[pid % 4])

        for key in processed_keys:
            archive_key = key.replace("orders/", "processed/", 1)
            s3.copy_object(Bucket=BUCKET_NAME, CopySource={"Bucket": BUCKET_NAME, "Key": key}, Key=archive_key)
            s3.delete_object(Bucket=BUCKET_NAME, Key=key)

        return df.to_json(orient="records")

    @task()
    def load_to_postgres(records_json: str):
        if not records_json:
            logger.info("Nimic de încărcat în PostgreSQL.")
            return

        df = pd.read_json(io.StringIO(records_json))
        conn = psycopg2.connect(
            host="postgres",
            port=5432,
            dbname="ecommerce_dw",
            user="admin",
            password="adminpassword"
        )
        try:
            with conn.cursor() as cur:
                rows = [
                    (
                        row["order_id"],
                        int(row["user_id"]),
                        int(row["product_id"]),
                        float(row["amount"]),
                        float(row["tax_amount"]),
                        float(row["total_amount"]),
                        row["country"],
                        row["created_at"],
                    )
                    for _, row in df.iterrows()
                ]
                insert_query = """
                    INSERT INTO fact_orders (
                        order_id, user_id, product_id, amount, tax_amount, total_amount, country, order_timestamp
                    ) VALUES %s
                    ON CONFLICT (order_id) DO NOTHING;
                """
                execute_values(cur, insert_query, rows)
            conn.commit()
            logger.info(f"Încărcat {len(rows)} rânduri în PostgreSQL (fact_orders).")
        finally:
            conn.close()

    @task()
    def load_to_clickhouse(records_json: str):
        if not records_json:
            logger.info("Nimic de încărcat în ClickHouse.")
            return

        df = pd.read_json(io.StringIO(records_json))
        df["created_at"] = pd.to_datetime(df["created_at"], utc=True)

        client = clickhouse_connect.get_client(
            host="clickhouse",
            port=8123,
            username="admin",
            password="adminpassword",
            database="ecommerce_analytics"
        )

        data_to_insert = [
            [
                row["order_id"],
                int(row["user_id"]),
                int(row["product_id"]),
                row["category"],
                float(row["amount"]),
                float(row["tax_amount"]),
                float(row["total_amount"]),
                row["country"],
                row["created_at"].to_pydatetime(),
            ]
            for _, row in df.iterrows()
        ]

        client.insert(
            "orders_analytics",
            data_to_insert,
            column_names=[
                "order_id", "user_id", "product_id", "category",
                "amount", "tax_amount", "total_amount", "country", "order_timestamp"
            ]
        )
        logger.info(f"Încărcat {len(data_to_insert)} rânduri în ClickHouse (orders_analytics).")

    cleaned_data = extract_and_transform()
    load_to_postgres(cleaned_data)
    load_to_clickhouse(cleaned_data)


ecommerce_etl_pipeline()