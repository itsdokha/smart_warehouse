CREATE KEYSPACE IF NOT EXISTS smart_warehouse
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE TABLE IF NOT EXISTS smart_warehouse.inventory_by_product_zone (
    product_id text,
    zone_id text,
    available_quantity int,
    reserved_quantity int,
    last_event_timestamp timestamp,
    updated_at timestamp,
    PRIMARY KEY ((product_id), zone_id)
);

CREATE TABLE IF NOT EXISTS smart_warehouse.inventory_by_product (
    product_id text PRIMARY KEY,
    total_available int,
    total_reserved int,
    last_event_timestamp timestamp,
    updated_at timestamp
);

CREATE TABLE IF NOT EXISTS smart_warehouse.inventory_by_zone (
    zone_id text,
    product_id text,
    available_quantity int,
    reserved_quantity int,
    last_event_timestamp timestamp,
    updated_at timestamp,
    PRIMARY KEY ((zone_id), product_id)
);

CREATE TABLE IF NOT EXISTS smart_warehouse.orders_by_id (
    order_id text PRIMARY KEY,
    status text,
    created_at timestamp,
    completed_at timestamp,
    last_event_timestamp timestamp,
    updated_at timestamp
);

CREATE TABLE IF NOT EXISTS smart_warehouse.order_items_by_order (
    order_id text,
    product_id text,
    zone_id text,
    quantity int,
    PRIMARY KEY ((order_id), product_id, zone_id)
);

CREATE TABLE IF NOT EXISTS smart_warehouse.processed_events (
    event_id text PRIMARY KEY,
    event_type text,
    event_timestamp timestamp,
    processed_at timestamp,
    status text,
    kafka_partition int,
    kafka_offset bigint
);

CREATE TABLE IF NOT EXISTS smart_warehouse.event_history_by_product (
    product_id text,
    event_timestamp timestamp,
    event_id text,
    event_type text,
    payload text,
    PRIMARY KEY ((product_id), event_timestamp, event_id)
) WITH CLUSTERING ORDER BY (event_timestamp DESC, event_id ASC);
