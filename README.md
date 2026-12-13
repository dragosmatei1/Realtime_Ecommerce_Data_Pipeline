# Realtime E-Commerce Data Engineering Pipeline

End-to-end streaming and batch data engineering pipeline built with **Apache Kafka**, **RustFS (S3)**, **Apache Airflow**, **PostgreSQL**, **ClickHouse**, and **FastAPI**, orchestrated via **Docker Compose** and tested with **GitHub Actions CI**.

## Architecture

```text
[Faker Producer] ──> [Kafka: raw_orders] ──> [Python Consumer + Pydantic]
                                                  │               │
                                        (invalid data)     (valid batch)
                                                  ▼               ▼
                                         [Kafka: DLQ]    [S3 / Parquet]
                                                                  │
                                                          [Apache Airflow]
                                                           │            │
                                                           ▼            ▼
                                             [PostgreSQL OLTP]  [ClickHouse OLAP]
                                                           │            │
                                                           └─────┬──────┘
                                                                 ▼
                                                           [FastAPI REST]