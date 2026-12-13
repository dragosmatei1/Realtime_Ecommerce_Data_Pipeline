import io
import json
import logging
from datetime import datetime, timezone
import boto3
import pandas as pd
from confluent_kafka import Consumer, Producer, KafkaError
from pydantic import BaseModel, Field, ValidationError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("OrderConsumer")

class OrderEvent(BaseModel):
    order_id: str
    user_id: int = Field(gt=0)
    product_id: int = Field(gt=0)
    amount: float = Field(gt=0)
    country: str = Field(min_length=2, max_length=2)
    created_at: str

CONSUMER_CONFIG = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "s3-parquet-writer-group",
    "auto.offset.reset": "earliest"
}
DLQ_PRODUCER_CONFIG = {"bootstrap.servers": "localhost:9092"}

RAW_TOPIC = "raw_orders"
DLQ_TOPIC = "dead_letter_queue"
BATCH_SIZE = 10

s3_client = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id="minioadmin",
    aws_secret_access_key="minioadminpassword",
    region_name="us-east-1"
)
BUCKET_NAME = "raw-data"


def flush_batch_to_s3(batch: list[dict]):
    if not batch:
        return

    df = pd.DataFrame(batch)
    parquet_buffer = io.BytesIO()
    df.to_parquet(parquet_buffer, index=False, engine="pyarrow")
    parquet_buffer.seek(0)

    now = datetime.now(timezone.utc)
    s3_key = f"orders/year={now.year}/month={now.month:02d}/day={now.day:02d}/orders_{int(now.timestamp())}.parquet"

    s3_client.put_object(
        Bucket=BUCKET_NAME,
        Key=s3_key,
        Body=parquet_buffer.getvalue()
    )
    logger.info(f"Salvat batch de {len(batch)} comenzi în s3://{BUCKET_NAME}/{s3_key}")


def run():
    consumer = Consumer(CONSUMER_CONFIG)
    dlq_producer = Producer(DLQ_PRODUCER_CONFIG)
    consumer.subscribe([RAW_TOPIC])

    valid_batch = []
    logger.info("Consumer pornit. Aștept mesaje din Kafka...")

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    logger.error(f"Eroare Kafka: {msg.error()}")
                continue

            raw_value = msg.value().decode("utf-8")
            try:
                data = json.loads(raw_value)
                validated_order = OrderEvent(**data)
                valid_batch.append(validated_order.model_dump())

                if len(valid_batch) >= BATCH_SIZE:
                    flush_batch_to_s3(valid_batch)
                    valid_batch.clear()
                    consumer.commit(asynchronous=False)

            except (ValidationError, json.JSONDecodeError) as e:
                logger.warning(f"Mesaj invalid trimis în DLQ: {raw_value} | Motiv: {e}")
                dlq_producer.produce(
                    topic=DLQ_TOPIC,
                    value=raw_value.encode("utf-8")
                )
                dlq_producer.poll(0)
                consumer.commit(asynchronous=False)

    except KeyboardInterrupt:
        logger.info("Oprire consumer...")
        if valid_batch:
            flush_batch_to_s3(valid_batch)
    finally:
        consumer.close()
        dlq_producer.flush()


if __name__ == "__main__":
    run()