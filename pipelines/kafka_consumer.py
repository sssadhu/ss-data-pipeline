"""
kafka_consumer.py
-----------------
Confluent Kafka → Snowflake streaming pipeline.

Consumes messages from a Confluent Cloud Kafka topic, batches them,
and loads into a Snowflake staging table via the Snowflake Python connector.
Supports schema evolution, dead-letter queue (DLQ) routing, and graceful shutdown.

Author: Sudheer Sadhu
"""

import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone
from typing import Any

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from utils.snowflake_connector import SnowflakeConnector
from utils.data_quality import DataQualityChecker
from utils.logger import get_logger

logger = get_logger(__name__)

# ── Config ────────────────────────────────────────────────────────────────────

KAFKA_CONFIG = {
    "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
    "security.protocol": "SASL_SSL",
    "sasl.mechanisms": "PLAIN",
    "sasl.username": os.environ["KAFKA_API_KEY"],
    "sasl.password": os.environ["KAFKA_API_SECRET"],
    "group.id": os.getenv("KAFKA_CONSUMER_GROUP", "data-pipeline-cg"),
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,       # manual commit after successful load
    "max.poll.interval.ms": 300_000,
    "session.timeout.ms": 45_000,
}

BATCH_SIZE = int(os.getenv("BATCH_SIZE", 500))
FLUSH_INTERVAL_SECONDS = int(os.getenv("FLUSH_INTERVAL_SECONDS", 30))
DLQ_TOPIC_SUFFIX = "_dlq"


# ── Main Consumer Class ───────────────────────────────────────────────────────

class KafkaSnowflakePipeline:
    """
    Reads from a Kafka topic in batches and upserts into Snowflake.
    Malformed or schema-mismatched records are routed to a DLQ topic.
    """

    def __init__(self, topic: str, target_table: str, target_schema: str = "STAGING"):
        self.topic = topic
        self.target_table = target_table
        self.target_schema = target_schema
        self.dlq_topic = f"{topic}{DLQ_TOPIC_SUFFIX}"

        self.consumer = Consumer(KAFKA_CONFIG)
        self.dlq_producer = Producer(
            {k: v for k, v in KAFKA_CONFIG.items() if "group" not in k and "auto" not in k}
        )
        self.sf = SnowflakeConnector()
        self.dq = DataQualityChecker()
        self._running = True

        # Graceful shutdown on SIGINT / SIGTERM
        signal.signal(signal.SIGINT, self._shutdown)
        signal.signal(signal.SIGTERM, self._shutdown)

    # ── Lifecycle ──────────────────────────────────────────────────────────

    def run(self) -> None:
        """Main consume loop."""
        self.consumer.subscribe([self.topic])
        logger.info("Subscribed to topic", extra={"topic": self.topic})

        batch: list[dict[str, Any]] = []
        last_flush = time.monotonic()

        try:
            while self._running:
                msg = self.consumer.poll(timeout=1.0)

                if msg is None:
                    # No message — flush if interval exceeded
                    if self._should_flush(batch, last_flush):
                        last_flush = self._flush(batch)
                        batch = []
                    continue

                if msg.error():
                    self._handle_kafka_error(msg)
                    continue

                record = self._deserialize(msg)
                if record is None:
                    self._send_to_dlq(msg, reason="deserialization_error")
                    continue

                if not self._validate(record):
                    self._send_to_dlq(msg, reason="validation_error")
                    continue

                batch.append(record)

                if self._should_flush(batch, last_flush):
                    last_flush = self._flush(batch)
                    batch = []
                    self.consumer.commit(asynchronous=False)

        except KafkaException as exc:
            logger.error("Kafka exception", exc_info=exc)
            sys.exit(1)
        finally:
            if batch:
                self._flush(batch)
            self.consumer.close()
            logger.info("Consumer closed cleanly")

    def _shutdown(self, *_) -> None:
        logger.info("Shutdown signal received")
        self._running = False

    # ── Helpers ────────────────────────────────────────────────────────────

    def _should_flush(self, batch: list, last_flush: float) -> bool:
        return len(batch) >= BATCH_SIZE or (
            batch and (time.monotonic() - last_flush) >= FLUSH_INTERVAL_SECONDS
        )

    def _flush(self, batch: list[dict]) -> float:
        """Load batch into Snowflake and return new last_flush timestamp."""
        if not batch:
            return time.monotonic()

        start = time.monotonic()
        rows_loaded = self.sf.bulk_insert(
            schema=self.target_schema,
            table=self.target_table,
            records=batch,
        )
        elapsed = round(time.monotonic() - start, 2)

        # Post-load quality check
        self.dq.check_row_count(
            expected=len(batch),
            actual=rows_loaded,
            table=f"{self.target_schema}.{self.target_table}",
        )

        logger.info(
            "Batch flushed to Snowflake",
            extra={
                "rows": rows_loaded,
                "table": self.target_table,
                "elapsed_seconds": elapsed,
            },
        )
        return time.monotonic()

    def _deserialize(self, msg) -> dict | None:
        try:
            value = msg.value()
            if isinstance(value, bytes):
                value = value.decode("utf-8")
            record = json.loads(value)
            record["_kafka_offset"] = msg.offset()
            record["_kafka_partition"] = msg.partition()
            record["_ingested_at"] = datetime.now(timezone.utc).isoformat()
            return record
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            logger.warning("Deserialization failed", exc_info=exc)
            return None

    def _validate(self, record: dict) -> bool:
        """Basic schema validation — extend per topic requirements."""
        required_keys = {"id", "event_type", "timestamp"}
        return required_keys.issubset(record.keys())

    def _send_to_dlq(self, msg, reason: str) -> None:
        payload = {
            "original_topic": self.topic,
            "offset": msg.offset(),
            "partition": msg.partition(),
            "reason": reason,
            "raw_value": msg.value().decode("utf-8", errors="replace") if msg.value() else None,
            "failed_at": datetime.now(timezone.utc).isoformat(),
        }
        self.dlq_producer.produce(
            topic=self.dlq_topic,
            value=json.dumps(payload).encode("utf-8"),
        )
        self.dlq_producer.poll(0)
        logger.warning("Record sent to DLQ", extra={"reason": reason, "topic": self.dlq_topic})

    def _handle_kafka_error(self, msg) -> None:
        if msg.error().code() == KafkaError._PARTITION_EOF:
            logger.debug("End of partition", extra={"partition": msg.partition()})
        else:
            raise KafkaException(msg.error())


# ── Entrypoint ────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Kafka → Snowflake streaming pipeline")
    parser.add_argument("--topic", required=True, help="Kafka topic to consume")
    parser.add_argument("--target-table", required=True, help="Snowflake target table")
    parser.add_argument("--target-schema", default="STAGING", help="Snowflake schema")
    args = parser.parse_args()

    pipeline = KafkaSnowflakePipeline(
        topic=args.topic,
        target_table=args.target_table,
        target_schema=args.target_schema,
    )
    pipeline.run()
