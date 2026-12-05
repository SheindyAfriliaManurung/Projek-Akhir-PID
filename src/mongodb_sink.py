"""Persist every Kafka Delivery and cold-chain alert in MongoDB."""

from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import datetime, timezone
from typing import Any

from .storage_config import mongo_database, mongo_uri

logger = logging.getLogger(__name__)


class MongoDeliveryStore:
    def __init__(self, database: Any) -> None:
        self.readings = database["raw_deliveries"]
        self.alerts = database["raw_alerts"]
        self.readings.create_index("delivery_id", unique=True)
        self.readings.create_index([("event_id", 1), ("timestamp", 1)])
        self.alerts.create_index("event_id", unique=True)
        self.alerts.create_index([("device_id", 1), ("timestamp", 1)])

    def store_reading(self, reading: dict[str, Any]) -> None:
        for field in ("delivery_id", "event_id", "device_id", "timestamp", "data"):
            if field not in reading:
                raise ValueError(f"Reading Delivery is missing {field}")
        if not isinstance(reading["delivery_id"], str) or not reading["delivery_id"]:
            raise ValueError("Reading delivery_id must be a non-empty string")
        if not isinstance(reading["event_id"], str) or not reading["event_id"]:
            raise ValueError("Reading event_id must be a non-empty string")
        if not isinstance(reading["data"], dict):
            raise ValueError("Reading data must be an object")

        document = {
            **reading,
            "received_at": datetime.now(timezone.utc).isoformat(),
        }
        self.readings.update_one(
            {"delivery_id": reading["delivery_id"]},
            {"$setOnInsert": document},
            upsert=True,
        )

    def store_alert(self, alert: dict[str, Any]) -> None:
        for field in ("event_id", "device_id", "location_id", "timestamp", "severity"):
            if field not in alert:
                raise ValueError(f"Alert event is missing {field}")
        if not isinstance(alert["event_id"], str) or not alert["event_id"]:
            raise ValueError("Alert event_id must be a non-empty string")

        document = {
            **alert,
            "received_at": datetime.now(timezone.utc).isoformat(),
        }
        self.alerts.update_one(
            {"event_id": alert["event_id"]},
            {"$setOnInsert": document},
            upsert=True,
        )


def persist_record(
    store: MongoDeliveryStore,
    topic: str,
    payload: bytes,
    *,
    readings_topic: str = "hospital.readings",
    alerts_topic: str = "hospital.alerts",
) -> None:
    try:
        record = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise ValueError("Kafka payload must be valid UTF-8 JSON") from error
    if not isinstance(record, dict):
        raise ValueError("Kafka payload must be a JSON object")

    if topic == readings_topic:
        store.store_reading(record)
    elif topic == alerts_topic:
        store.store_alert(record)
    else:
        raise ValueError(f"Unsupported Kafka topic: {topic}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kafka-bootstrap-servers", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    parser.add_argument("--readings-topic", default="hospital.readings")
    parser.add_argument("--alerts-topic", default="hospital.alerts")
    return parser.parse_args()


def main() -> None:
    from kafka import KafkaConsumer
    from pymongo import MongoClient

    args = parse_args()
    consumer = KafkaConsumer(
        args.readings_topic,
        args.alerts_topic,
        bootstrap_servers=args.kafka_bootstrap_servers.split(","),
        group_id="hospital-mongodb-sink",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )
    client = MongoClient(mongo_uri(), serverSelectionTimeoutMS=10000)
    try:
        client.admin.command("ping")
        database = client[mongo_database()]
        store = MongoDeliveryStore(database)
        for message in consumer:
            persist_record(
                store,
                message.topic,
                message.value,
                readings_topic=args.readings_topic,
                alerts_topic=args.alerts_topic,
            )
            consumer.commit()
    finally:
        consumer.close()
        client.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
