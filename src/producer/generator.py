import json
import logging
import random
import time
from datetime import datetime, timezone
from confluent_kafka import Producer
from faker import Faker

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("OrderProducer")
fake = Faker()

KAFKA_CONFIG = {
    "bootstrap.servers": "localhost:9092",
    "client.id": "ecommerce-order-producer"
}
TOPIC = "raw_orders"


def delivery_report(err, msg):
    if err is not None:
        logger.error(f"Eroare la trimitere: {err}")
    else:
        logger.info(f"Trimis în {msg.topic()} [partitia {msg.partition()}] @ offset {msg.offset()}")


def generate_order() -> dict:
    is_corrupted = random.random() < 0.15

    return {
        "order_id": fake.uuid4(),
        "user_id": None if is_corrupted else random.randint(1000, 1050),
        "product_id": random.randint(1, 20),
        "amount": round(random.uniform(-100.0, -5.0), 2) if is_corrupted else round(random.uniform(15.0, 500.0), 2),
        "country": random.choice(["RO", "DE", "FR", "US", "UK"]),
        "created_at": datetime.now(timezone.utc).isoformat()
    }


def run():
    producer = Producer(KAFKA_CONFIG)
    logger.info("Pornire generator de comenzi. Apasă Ctrl+C pentru oprire.")

    try:
        while True:
            order = generate_order()
            producer.produce(
                topic=TOPIC,
                key=str(order["order_id"]),
                value=json.dumps(order).encode("utf-8"),
                callback=delivery_report
            )
            producer.poll(0)
            time.sleep(0.5)
    except KeyboardInterrupt:
        logger.info("Oprire producer...")
    finally:
        producer.flush()


if __name__ == "__main__":
    run()