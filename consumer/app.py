import json
import logging
import os
import time
from datetime import datetime, timezone

from cassandra.cluster import Cluster
from cassandra.query import BatchStatement, BatchType
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext


EVENT_TYPES = {
    "PRODUCT_RECEIVED",
    "PRODUCT_SHIPPED",
    "PRODUCT_MOVED",
    "PRODUCT_RESERVED",
    "PRODUCT_RELEASED",
    "INVENTORY_COUNTED",
    "ORDER_CREATED",
    "ORDER_COMPLETED",
}


class ValidationError(Exception):
    code = "VALIDATION_ERROR"


class ProcessingError(Exception):
    code = "PROCESSING_ERROR"


def utcnow():
    return datetime.now(timezone.utc)


def parse_timestamp(value):
    if not value:
        raise ValidationError("event_timestamp is required")
    normalized = value.replace("Z", "+00:00")
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise ValidationError(f"Invalid event_timestamp: {value}") from exc
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def require_text(event, field):
    value = event.get(field)
    if not isinstance(value, str) or not value.strip():
        raise ValidationError(f"{field} is required")
    return value


def require_positive_quantity(event, field="quantity"):
    value = event.get(field)
    if not isinstance(value, int) or value <= 0:
        raise ValidationError(f"Invalid {field}: {value} must be positive")
    return value


def require_non_negative_count(event):
    value = event.get("counted_quantity")
    if not isinstance(value, int) or value < 0:
        raise ValidationError(f"Invalid counted_quantity: {value} must be non-negative")
    return value


def validate_item(item):
    if not isinstance(item, dict):
        raise ValidationError("Order item must be an object")
    product_id = item.get("product_id")
    zone_id = item.get("zone_id")
    quantity = item.get("quantity")
    if not isinstance(product_id, str) or not product_id.strip():
        raise ValidationError("Order item product_id is required")
    if not isinstance(zone_id, str) or not zone_id.strip():
        raise ValidationError("Order item zone_id is required")
    if not isinstance(quantity, int) or quantity <= 0:
        raise ValidationError(f"Invalid order item quantity: {quantity} must be positive")
    return {
        "product_id": product_id,
        "zone_id": zone_id,
        "quantity": quantity,
    }


class WarehouseStateConsumer:
    def __init__(self):
        self.kafka_topic = os.getenv("KAFKA_TOPIC", "warehouse-events")
        self.dlq_topic = os.getenv("KAFKA_DLQ_TOPIC", "warehouse-events-dlq")
        self.group_id = os.getenv("KAFKA_GROUP_ID", "warehouse-state-consumer")
        self.keyspace = os.getenv("CASSANDRA_KEYSPACE", "smart_warehouse")
        self.consumer = Consumer(
            {
                "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
                "group.id": self.group_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
            }
        )
        self.dlq_producer = Producer(
            {
                "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
            }
        )
        schema_registry = SchemaRegistryClient(
            {
                "url": os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081"),
            }
        )
        with open("/app/schemas/warehouse_event.avsc", "r", encoding="utf-8") as schema_file:
            self.deserializer = AvroDeserializer(schema_registry, schema_file.read())
        self.session = self.connect_cassandra()
        self.prepare_statements()

    def connect_cassandra(self):
        hosts = [host.strip() for host in os.getenv("CASSANDRA_HOSTS", "localhost").split(",") if host.strip()]
        last_error = None
        for _ in range(60):
            try:
                cluster = Cluster(hosts)
                session = cluster.connect()
                self.apply_schema(session)
                session.set_keyspace(self.keyspace)
                return session
            except Exception as exc:
                last_error = exc
                time.sleep(3)
        raise RuntimeError(f"Could not connect to Cassandra: {last_error}")

    def apply_schema(self, session):
        with open("/app/cassandra/schema.cql", "r", encoding="utf-8") as cql_file:
            statements = [statement.strip() for statement in cql_file.read().split(";") if statement.strip()]
        for statement in statements:
            session.execute(statement)

    def prepare_statements(self):
        self.select_processed = self.session.prepare(
            f"SELECT event_id FROM {self.keyspace}.processed_events WHERE event_id = ?"
        )
        self.select_inventory = self.session.prepare(
            f"SELECT available_quantity, reserved_quantity, last_event_timestamp "
            f"FROM {self.keyspace}.inventory_by_product_zone WHERE product_id = ? AND zone_id = ?"
        )
        self.select_product = self.session.prepare(
            f"SELECT total_available, total_reserved, last_event_timestamp "
            f"FROM {self.keyspace}.inventory_by_product WHERE product_id = ?"
        )
        self.select_order = self.session.prepare(
            f"SELECT status FROM {self.keyspace}.orders_by_id WHERE order_id = ?"
        )
        self.select_order_items = self.session.prepare(
            f"SELECT product_id, zone_id, quantity FROM {self.keyspace}.order_items_by_order WHERE order_id = ?"
        )
        self.upsert_inventory = self.session.prepare(
            f"INSERT INTO {self.keyspace}.inventory_by_product_zone "
            f"(product_id, zone_id, available_quantity, reserved_quantity, last_event_timestamp, updated_at) "
            f"VALUES (?, ?, ?, ?, ?, ?)"
        )
        self.upsert_product = self.session.prepare(
            f"INSERT INTO {self.keyspace}.inventory_by_product "
            f"(product_id, total_available, total_reserved, last_event_timestamp, updated_at) "
            f"VALUES (?, ?, ?, ?, ?)"
        )
        self.upsert_zone = self.session.prepare(
            f"INSERT INTO {self.keyspace}.inventory_by_zone "
            f"(zone_id, product_id, available_quantity, reserved_quantity, last_event_timestamp, updated_at) "
            f"VALUES (?, ?, ?, ?, ?, ?)"
        )
        self.upsert_order = self.session.prepare(
            f"INSERT INTO {self.keyspace}.orders_by_id "
            f"(order_id, status, created_at, completed_at, last_event_timestamp, updated_at) "
            f"VALUES (?, ?, ?, ?, ?, ?)"
        )
        self.complete_order = self.session.prepare(
            f"UPDATE {self.keyspace}.orders_by_id "
            f"SET status = ?, completed_at = ?, last_event_timestamp = ?, updated_at = ? WHERE order_id = ?"
        )
        self.upsert_order_item = self.session.prepare(
            f"INSERT INTO {self.keyspace}.order_items_by_order (order_id, product_id, zone_id, quantity) "
            f"VALUES (?, ?, ?, ?)"
        )
        self.insert_processed = self.session.prepare(
            f"INSERT INTO {self.keyspace}.processed_events "
            f"(event_id, event_type, event_timestamp, processed_at, status, kafka_partition, kafka_offset) "
            f"VALUES (?, ?, ?, ?, ?, ?, ?)"
        )
        self.insert_history = self.session.prepare(
            f"INSERT INTO {self.keyspace}.event_history_by_product "
            f"(product_id, event_timestamp, event_id, event_type, payload) VALUES (?, ?, ?, ?, ?)"
        )

    def run(self):
        self.consumer.subscribe([self.kafka_topic])
        logging.info("consumer_started group_id=%s topic=%s", self.group_id, self.kafka_topic)
        while True:
            message = self.consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                    logging.warning("topic_not_available topic=%s error=%s", self.kafka_topic, message.error())
                    time.sleep(3)
                    continue
                raise KafkaException(message.error())
            event = None
            try:
                event = self.deserializer(
                    message.value(),
                    SerializationContext(message.topic(), MessageField.VALUE),
                )
                self.handle_message(event, message.partition(), message.offset())
                self.consumer.store_offsets(message=message)
                self.consumer.commit(message=message, asynchronous=False)
            except Exception as exc:
                self.send_to_dlq(message, exc, event)
                self.consumer.store_offsets(message=message)
                self.consumer.commit(message=message, asynchronous=False)

    def handle_message(self, event, partition, offset):
        event_id = require_text(event, "event_id")
        event_type = require_text(event, "event_type")
        if event_type not in EVENT_TYPES:
            raise ValidationError(f"Unsupported event_type: {event_type}")
        event_time = parse_timestamp(event.get("event_timestamp"))
        if self.is_processed(event_id):
            self.mark_duplicate(event, event_time, partition, offset)
            logging.info(
                "event_skipped_duplicate event_id=%s event_type=%s offset=%s partition=%s",
                event_id,
                event_type,
                offset,
                partition,
            )
            return
        self.validate_event(event)
        affected = self.affected_inventory_keys(event)
        if self.is_stale(event_time, affected):
            self.mark_old_event(event, event_time, partition, offset)
            logging.info(
                "event_skipped_old event_id=%s event_type=%s offset=%s partition=%s",
                event_id,
                event_type,
                offset,
                partition,
            )
            return
        batch = BatchStatement(batch_type=BatchType.LOGGED)
        now = utcnow()
        self.inventory_cache = {}
        self.product_cache = {}
        self.apply_event(batch, event, event_time, now)
        self.flush_product_updates(batch, event_time, now)
        self.add_history(batch, event, event_time)
        batch.add(
            self.insert_processed,
            (event_id, event_type, event_time, now, "PROCESSED", partition, offset),
        )
        self.session.execute(batch)
        logging.info(
            "event_processed event_id=%s event_type=%s offset=%s partition=%s",
            event_id,
            event_type,
            offset,
            partition,
        )

    def validate_event(self, event):
        event_type = event["event_type"]
        if event_type in {"PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_RESERVED", "PRODUCT_RELEASED"}:
            require_text(event, "product_id")
            require_text(event, "zone_id")
            require_positive_quantity(event)
        elif event_type == "PRODUCT_MOVED":
            require_text(event, "product_id")
            require_text(event, "from_zone_id")
            require_text(event, "to_zone_id")
            require_positive_quantity(event)
            if event["from_zone_id"] == event["to_zone_id"]:
                raise ValidationError("from_zone_id and to_zone_id must be different")
        elif event_type == "INVENTORY_COUNTED":
            require_text(event, "product_id")
            require_text(event, "zone_id")
            require_non_negative_count(event)
        elif event_type == "ORDER_CREATED":
            require_text(event, "order_id")
            items = event.get("items")
            if not isinstance(items, list) or not items:
                raise ValidationError("ORDER_CREATED requires non-empty items")
            event["items"] = [validate_item(item) for item in items]
        elif event_type == "ORDER_COMPLETED":
            require_text(event, "order_id")
            if event.get("items"):
                event["items"] = [validate_item(item) for item in event["items"]]

    def affected_inventory_keys(self, event):
        event_type = event["event_type"]
        if event_type in {"PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_RESERVED", "PRODUCT_RELEASED", "INVENTORY_COUNTED"}:
            return {(event["product_id"], event["zone_id"])}
        if event_type == "PRODUCT_MOVED":
            return {
                (event["product_id"], event["from_zone_id"]),
                (event["product_id"], event["to_zone_id"]),
            }
        if event_type == "ORDER_CREATED":
            return {(item["product_id"], item["zone_id"]) for item in event["items"]}
        if event_type == "ORDER_COMPLETED":
            return {(item["product_id"], item["zone_id"]) for item in self.order_items(event)}
        return set()

    def is_processed(self, event_id):
        row = self.session.execute(self.select_processed, (event_id,)).one()
        return row is not None

    def is_stale(self, event_time, affected):
        for product_id, zone_id in affected:
            row = self.session.execute(self.select_inventory, (product_id, zone_id)).one()
            if row and row.last_event_timestamp and event_time <= row.last_event_timestamp.replace(tzinfo=timezone.utc):
                return True
        return False

    def mark_duplicate(self, event, event_time, partition, offset):
        now = utcnow()
        batch = BatchStatement(batch_type=BatchType.LOGGED)
        batch.add(
            self.insert_processed,
            (event["event_id"], event["event_type"], event_time, now, "DUPLICATE", partition, offset),
        )

    def mark_old_event(self, event, event_time, partition, offset):
        now = utcnow()
        batch = BatchStatement(batch_type=BatchType.LOGGED)
        batch.add(
            self.insert_processed,
            (event["event_id"], event["event_type"], event_time, now, "SKIPPED_OLD", partition, offset),
        )
        self.add_history(batch, event, event_time)
        self.session.execute(batch)

    def inventory_state(self, product_id, zone_id):
        key = (product_id, zone_id)
        if key in self.inventory_cache:
            return self.inventory_cache[key]
        row = self.session.execute(self.select_inventory, (product_id, zone_id)).one()
        if not row:
            return 0, 0
        return row.available_quantity or 0, row.reserved_quantity or 0

    def product_totals(self, product_id):
        if product_id in self.product_cache:
            return self.product_cache[product_id]
        row = self.session.execute(self.select_product, (product_id,)).one()
        if not row:
            return 0, 0
        return row.total_available or 0, row.total_reserved or 0

    def add_inventory_delta(self, batch, product_id, zone_id, available_delta, reserved_delta, event_time, now):
        available, reserved = self.inventory_state(product_id, zone_id)
        new_available = available + available_delta
        new_reserved = reserved + reserved_delta
        if new_available < 0:
            raise ProcessingError(f"Insufficient available quantity for {product_id} in {zone_id}")
        if new_reserved < 0:
            raise ProcessingError(f"Insufficient reserved quantity for {product_id} in {zone_id}")
        total_available, total_reserved = self.product_totals(product_id)
        new_total_available = total_available + available_delta
        new_total_reserved = total_reserved + reserved_delta
        if new_total_available < 0 or new_total_reserved < 0:
            raise ProcessingError(f"Negative aggregate inventory for {product_id}")
        self.inventory_cache[(product_id, zone_id)] = (new_available, new_reserved)
        self.product_cache[product_id] = (new_total_available, new_total_reserved)
        batch.add(self.upsert_inventory, (product_id, zone_id, new_available, new_reserved, event_time, now))
        batch.add(self.upsert_zone, (zone_id, product_id, new_available, new_reserved, event_time, now))

    def flush_product_updates(self, batch, event_time, now):
        for product_id, totals in self.product_cache.items():
            batch.add(self.upsert_product, (product_id, totals[0], totals[1], event_time, now))

    def set_inventory_available(self, batch, product_id, zone_id, available_value, event_time, now):
        current_available, current_reserved = self.inventory_state(product_id, zone_id)
        available_delta = available_value - current_available
        self.add_inventory_delta(batch, product_id, zone_id, available_delta, 0, event_time, now)

    def apply_event(self, batch, event, event_time, now):
        event_type = event["event_type"]
        if event_type == "PRODUCT_RECEIVED":
            self.add_inventory_delta(batch, event["product_id"], event["zone_id"], event["quantity"], 0, event_time, now)
        elif event_type == "PRODUCT_SHIPPED":
            self.add_inventory_delta(batch, event["product_id"], event["zone_id"], -event["quantity"], 0, event_time, now)
        elif event_type == "PRODUCT_MOVED":
            self.add_inventory_delta(batch, event["product_id"], event["from_zone_id"], -event["quantity"], 0, event_time, now)
            self.add_inventory_delta(batch, event["product_id"], event["to_zone_id"], event["quantity"], 0, event_time, now)
        elif event_type == "PRODUCT_RESERVED":
            self.add_inventory_delta(batch, event["product_id"], event["zone_id"], -event["quantity"], event["quantity"], event_time, now)
        elif event_type == "PRODUCT_RELEASED":
            self.add_inventory_delta(batch, event["product_id"], event["zone_id"], event["quantity"], -event["quantity"], event_time, now)
        elif event_type == "INVENTORY_COUNTED":
            self.set_inventory_available(batch, event["product_id"], event["zone_id"], event["counted_quantity"], event_time, now)
        elif event_type == "ORDER_CREATED":
            self.apply_order_created(batch, event, event_time, now)
        elif event_type == "ORDER_COMPLETED":
            self.apply_order_completed(batch, event, event_time, now)

    def apply_order_created(self, batch, event, event_time, now):
        order_id = event["order_id"]
        existing = self.session.execute(self.select_order, (order_id,)).one()
        if existing:
            raise ProcessingError(f"Order already exists: {order_id}")
        batch.add(self.upsert_order, (order_id, "CREATED", event_time, None, event_time, now))
        for item in event["items"]:
            self.add_inventory_delta(batch, item["product_id"], item["zone_id"], -item["quantity"], item["quantity"], event_time, now)
            batch.add(self.upsert_order_item, (order_id, item["product_id"], item["zone_id"], item["quantity"]))

    def apply_order_completed(self, batch, event, event_time, now):
        order_id = event["order_id"]
        existing = self.session.execute(self.select_order, (order_id,)).one()
        if not existing:
            raise ProcessingError(f"Order does not exist: {order_id}")
        if existing.status == "COMPLETED":
            raise ProcessingError(f"Order already completed: {order_id}")
        items = self.order_items(event)
        batch.add(self.complete_order, ("COMPLETED", event_time, event_time, now, order_id))
        for item in items:
            self.add_inventory_delta(batch, item["product_id"], item["zone_id"], 0, -item["quantity"], event_time, now)

    def order_items(self, event):
        if event.get("items"):
            return event["items"]
        rows = self.session.execute(self.select_order_items, (event["order_id"],))
        items = [{"product_id": row.product_id, "zone_id": row.zone_id, "quantity": row.quantity} for row in rows]
        if not items:
            raise ProcessingError(f"Order has no items: {event['order_id']}")
        return items

    def add_history(self, batch, event, event_time):
        products = set()
        if event.get("product_id"):
            products.add(event["product_id"])
        for item in event.get("items") or []:
            products.add(item["product_id"])
        payload = json.dumps(event, sort_keys=True, default=str)
        for product_id in products:
            batch.add(self.insert_history, (product_id, event_time, event["event_id"], event["event_type"], payload))

    def send_to_dlq(self, message, exc, event):
        try:
            raw_event = message.value()
            decoded = raw_event.decode("utf-8", errors="replace") if isinstance(raw_event, bytes) else str(raw_event)
            error_code = getattr(exc, "code", "PROCESSING_ERROR")
            payload = {
                "original_event": event if event is not None else decoded,
                "error_reason": str(exc),
                "error_code": error_code,
                "failed_at": utcnow().isoformat(),
                "kafka_metadata": {
                    "partition": message.partition(),
                    "offset": message.offset(),
                },
            }
            self.dlq_producer.produce(self.dlq_topic, json.dumps(payload, sort_keys=True).encode("utf-8"))
            self.dlq_producer.flush(10)
            logging.exception(
                "event_sent_to_dlq topic=%s offset=%s partition=%s",
                self.dlq_topic,
                message.offset(),
                message.partition(),
            )
        except Exception:
            logging.exception("dlq_publish_failed offset=%s partition=%s", message.offset(), message.partition())
            raise


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    WarehouseStateConsumer().run()
