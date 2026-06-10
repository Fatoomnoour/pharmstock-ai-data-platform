# ingestion/kafka_producer.py
# Entry point للـ ingestion pipeline — بيشغّل كل حاجة مع بعض

import json
import logging
import os
import time

from dotenv import load_dotenv
from kafka import KafkaProducer
from kafka.errors import KafkaError

from ingestion.dead_letter.dlq_handler import DLQHandler
from ingestion.event_generator import EventGenerator
from ingestion.schema_validator.pydantic_models import validate_event
from ingestion.simulator import PharmacySimulator

load_dotenv()
logging.basicConfig(level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s")
logger = logging.getLogger(__name__)

# ---- Kafka topics (واحد لكل event type) ----
TOPICS = {
    "sale":    "stock.sale.transaction",
    "restock": "stock.inventory.updated",
    "expiry":  "stock.expiry.alert",
    "return":  "stock.return.processed",
}


class PharmacyKafkaProducer:
    """
    Wraps kafka-python producer مع:
    - validation قبل كل send
    - retry logic (3 محاولات)
    - DLQ لو فشلت كل المحاولات
    """

    def __init__(self):
        self.bootstrap = os.getenv(
            "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"
        )
        self.producer = KafkaProducer(
            bootstrap_servers=self.bootstrap,
            value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            retries=3,
            acks="all",          # strongest durability guarantee
            compression_type="gzip",
        )
        self.dlq = DLQHandler()
        logger.info(f"Producer connected to Kafka @ {self.bootstrap}")

    def send_event(self, event: dict):
        """
        Pipeline:
        1. Validate schema
        2. Pick correct topic
        3. Send با retry
        4. DLQ لو فشل
        """
        # 1. Validate
        ok, err = validate_event(event)
        if not ok:
            self.dlq.send_to_dlq(event, reason=err, source="validation")
            return

        # 2. Pick topic
        etype = event.get("event_type")
        topic = TOPICS.get(etype)
        if not topic:
            self.dlq.send_to_dlq(
                event, reason=f"No topic for {etype}", source="routing"
            )
            return

        # 3. Send
        try:
            future = self.producer.send(
                topic,
                key=event.get("pharmacy_id"),
                value=event,
            )
            record_metadata = future.get(timeout=10)
            logger.info(
                f"✓ Sent {etype} → {topic} "
                f"[partition={record_metadata.partition}, "
                f"offset={record_metadata.offset}]"
            )
        except KafkaError as e:
            logger.error(f"Kafka send failed: {e}")
            self.dlq.send_to_dlq(event, reason=str(e), source="kafka")

    def flush(self):
        self.producer.flush()

    def close(self):
        self.producer.close()


# ---- Main loop ----
def run_producer(
    pharmacy_id: str = "PH001",
    interval_sec: float = 1.0,
    max_events: int = None,
):
    """
    يشغّل الـ ingestion pipeline:
    Simulator → EventGenerator → Validate → Kafka
    """
    sim      = PharmacySimulator(pharmacy_id=pharmacy_id)
    gen      = EventGenerator(sim)
    producer = PharmacyKafkaProducer()

    count = 0
    logger.info(f"Starting producer for pharmacy {pharmacy_id} ...")
    try:
        while True:
            event = gen.next_event()
            if event:
                producer.send_event(event)
                count += 1
            if max_events and count >= max_events:
                logger.info(f"Reached max_events={max_events}, stopping.")
                break
            time.sleep(interval_sec)
    except KeyboardInterrupt:
        logger.info("Producer stopped by user.")
    finally:
        producer.flush()
        producer.close()
        logger.info(f"Total events sent: {count} | DLQ size: {producer.dlq.count()}")


if __name__ == "__main__":
    run_producer(interval_sec=0.5)
    