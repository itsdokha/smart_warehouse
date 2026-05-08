import argparse
import json
import os
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext


FIELDS = [
    "event_id",
    "event_type",
    "event_timestamp",
    "product_id",
    "zone_id",
    "from_zone_id",
    "to_zone_id",
    "quantity",
    "counted_quantity",
    "order_id",
    "items",
]


SAMPLES = {
    "received": {
        "event_type": "PRODUCT_RECEIVED",
        "product_id": "SKU-001",
        "zone_id": "ZONE-A",
        "quantity": 100,
    },
    "reserved": {
        "event_type": "PRODUCT_RESERVED",
        "product_id": "SKU-001",
        "zone_id": "ZONE-A",
        "quantity": 30,
    },
    "moved": {
        "event_type": "PRODUCT_MOVED",
        "product_id": "SKU-001",
        "from_zone_id": "ZONE-A",
        "to_zone_id": "ZONE-B",
        "quantity": 20,
    },
    "shipped": {
        "event_type": "PRODUCT_SHIPPED",
        "product_id": "SKU-001",
        "zone_id": "ZONE-A",
        "quantity": 10,
    },
    "order_created": {
        "event_type": "ORDER_CREATED",
        "order_id": "ORDER-001",
        "items": [
            {
                "product_id": "SKU-001",
                "zone_id": "ZONE-A",
                "quantity": 15,
            }
        ],
    },
    "order_completed": {
        "event_type": "ORDER_COMPLETED",
        "order_id": "ORDER-001",
    },
    "invalid_ship": {
        "event_type": "PRODUCT_SHIPPED",
        "product_id": "SKU-001",
        "zone_id": "ZONE-A",
        "quantity": -5,
    },
}


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def load_event(args):
    if args.sample:
        event = dict(SAMPLES[args.sample])
    elif args.event_json:
        event = json.loads(args.event_json)
    elif args.file:
        with open(args.file, "r", encoding="utf-8") as file:
            event = json.load(file)
    else:
        event = dict(SAMPLES["received"])
    event.setdefault("event_id", str(uuid.uuid4()))
    event.setdefault("event_timestamp", now_iso())
    return {field: event.get(field) for field in FIELDS}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--sample", choices=sorted(SAMPLES))
    parser.add_argument("--event-json")
    parser.add_argument("--file")
    args = parser.parse_args()
    topic = os.getenv("KAFKA_TOPIC", "warehouse-events")
    schema_registry = SchemaRegistryClient(
        {
            "url": os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081"),
        }
    )
    with open("/app/schemas/warehouse_event.avsc", "r", encoding="utf-8") as schema_file:
        serializer = AvroSerializer(schema_registry, schema_file.read())
    producer = Producer(
        {
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
        }
    )
    event = load_event(args)
    payload = serializer(event, SerializationContext(topic, MessageField.VALUE))
    producer.produce(topic, key=event["event_id"].encode("utf-8"), value=payload)
    producer.flush(10)
    print(json.dumps(event, ensure_ascii=False, sort_keys=True))


if __name__ == "__main__":
    main()
