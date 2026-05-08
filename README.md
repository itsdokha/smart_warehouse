# Smart Warehouse

Event-driven система управления складом на Kafka, Schema Registry и Cassandra.

Реализованы пункты на 7 баллов:

1. Kafka consumer с ручным commit offset после успешной обработки.
2. Cassandra-модель под запросы.
3. Обработка складских событий с записью состояния.
4. Идемпотентность по `event_id`.
5. Консистентное обновление денормализованных таблиц через Cassandra `LOGGED BATCH`.
6. Игнорирование старых событий по `event_timestamp`.
7. Dead Letter Queue для невалидных и проблемных событий.

Пункты 8-10 не реализованы.

**Архитектура**
Состав системы:

- `wms`: producer складских событий.
- `kafka`: брокер сообщений.
- `schema-registry`: регистрация Avro-схемы `WarehouseEvent`.
- `consumer`: сервис, читающий `warehouse-events`.
- `cassandra`: хранилище состояния склада.
- `warehouse-events-dlq`: topic для событий, которые не удалось обработать.

Все основные компоненты поднимаются командой:

```bash
docker-compose up --build
```

Producer запускается как tool-контейнер:

```bash
docker-compose run --rm wms --sample received
```

**Kafka Topics**
Используются два topic:

- `warehouse-events`: основной поток событий склада.
- `warehouse-events-dlq`: события, которые не прошли валидацию или не смогли быть обработаны.

Consumer работает в группе:

```text
warehouse-state-consumer
```

Offset commit выполняется только после успешной записи состояния в Cassandra. Для проблемных событий commit выполняется после успешной публикации сообщения в DLQ.

**Avro Schema**
События сериализуются Avro и проходят через Schema Registry. Схема находится в:

```text
schemas/warehouse_event.avsc
```

Основной тип события универсальный: `WarehouseEvent`. Поле `event_type` определяет бизнес-операцию:

- `PRODUCT_RECEIVED`
- `PRODUCT_SHIPPED`
- `PRODUCT_MOVED`
- `PRODUCT_RESERVED`
- `PRODUCT_RELEASED`
- `INVENTORY_COUNTED`
- `ORDER_CREATED`
- `ORDER_COMPLETED`

**Cassandra Tables**
Миграция применяется consumer-сервисом при старте из файла:

```text
cassandra/schema.cql
```

Таблицы спроектированы под запросы без `JOIN`.

`inventory_by_product_zone`

Хранит остаток товара в конкретной зоне.

```sql
SELECT *
FROM inventory_by_product_zone
WHERE product_id = ?
  AND zone_id = ?;
```

Partition key: `product_id`. Clustering key: `zone_id`.

`inventory_by_product`

Хранит агрегированный остаток товара по всем зонам.

```sql
SELECT *
FROM inventory_by_product
WHERE product_id = ?;
```

Partition key: `product_id`.

`inventory_by_zone`

Хранит все товары в конкретной зоне.

```sql
SELECT *
FROM inventory_by_zone
WHERE zone_id = ?;
```

Partition key: `zone_id`. Clustering key: `product_id`.

`processed_events`

Хранит обработанные `event_id` и защищает состояние от повторной обработки одного и того же события.

`orders_by_id` и `order_items_by_order`

Хранят состояние заказов и позиции заказа.

`event_history_by_product`

Хранит историю событий по товару для аудита.

**Обработка Событий**
Каждое событие приводит к детерминированному изменению состояния:

- `PRODUCT_RECEIVED`: увеличивает `available_quantity`.
- `PRODUCT_SHIPPED`: уменьшает `available_quantity`.
- `PRODUCT_MOVED`: уменьшает `available_quantity` в исходной зоне и увеличивает в целевой.
- `PRODUCT_RESERVED`: уменьшает `available_quantity`, увеличивает `reserved_quantity`.
- `PRODUCT_RELEASED`: уменьшает `reserved_quantity`, увеличивает `available_quantity`.
- `INVENTORY_COUNTED`: устанавливает `available_quantity` в значение пересчета.
- `ORDER_CREATED`: создает заказ и резервирует товары из позиций заказа.
- `ORDER_COMPLETED`: переводит заказ в `COMPLETED` и уменьшает `reserved_quantity`.

Для каждого события consumer обновляет связанные таблицы:

- `inventory_by_product_zone`
- `inventory_by_product`
- `inventory_by_zone`
- `processed_events`
- `event_history_by_product`

Все связанные записи одного события отправляются в Cassandra одним `LOGGED BATCH`.

**Идемпотентность**
Перед обработкой consumer проверяет таблицу `processed_events`:

```sql
SELECT event_id
FROM processed_events
WHERE event_id = ?;
```

Если `event_id` уже есть, событие пропускается, offset коммитится, состояние склада не меняется.

**События Вне Порядка**
Для каждой строки остатка хранится `last_event_timestamp`. Если событие пришло позже в Kafka, но его `event_timestamp` старее или равен последнему примененному timestamp для затронутой пары `product_id` и `zone_id`, событие игнорируется.

Так старые события не затирают более новое состояние.

**DLQ**
Если событие невалидно или обработка завершилась ошибкой, consumer отправляет сообщение в `warehouse-events-dlq`.

DLQ-сообщение содержит:

- исходное событие;
- текст ошибки;
- код ошибки;
- timestamp ошибки;
- Kafka partition и offset.

После успешной публикации в DLQ consumer коммитит offset, поэтому плохое сообщение не блокирует поток.

**E2E Проверка**
Запуск:

```bash
docker-compose up --build
```

Отправить приемку:

```bash
docker-compose run --rm wms --event-json '{"event_id":"evt-001","event_type":"PRODUCT_RECEIVED","event_timestamp":"2026-04-01T12:00:00Z","product_id":"SKU-001","zone_id":"ZONE-A","quantity":100}'
```

Проверить Cassandra:

```bash
docker exec -it warehouse-cassandra cqlsh -e "SELECT * FROM smart_warehouse.inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-A';"
docker exec -it warehouse-cassandra cqlsh -e "SELECT * FROM smart_warehouse.inventory_by_product WHERE product_id='SKU-001';"
docker exec -it warehouse-cassandra cqlsh -e "SELECT * FROM smart_warehouse.inventory_by_zone WHERE zone_id='ZONE-A';"
```

Отправить резерв:

```bash
docker-compose run --rm wms --event-json '{"event_id":"evt-002","event_type":"PRODUCT_RESERVED","event_timestamp":"2026-04-01T12:01:00Z","product_id":"SKU-001","zone_id":"ZONE-A","quantity":30}'
```

Ожидаемое состояние для `SKU-001` в `ZONE-A`:

```text
available_quantity = 70
reserved_quantity = 30
```

Отправить перемещение:

```bash
docker-compose run --rm wms --event-json '{"event_id":"evt-003","event_type":"PRODUCT_MOVED","event_timestamp":"2026-04-01T12:02:00Z","product_id":"SKU-001","from_zone_id":"ZONE-A","to_zone_id":"ZONE-B","quantity":20}'
```

Отправить отгрузку:

```bash
docker-compose run --rm wms --event-json '{"event_id":"evt-004","event_type":"PRODUCT_SHIPPED","event_timestamp":"2026-04-01T12:03:00Z","product_id":"SKU-001","zone_id":"ZONE-A","quantity":10}'
```

Создать заказ:

```bash
docker-compose run --rm wms --event-json '{"event_id":"evt-005","event_type":"ORDER_CREATED","event_timestamp":"2026-04-01T12:04:00Z","order_id":"ORDER-001","items":[{"product_id":"SKU-001","zone_id":"ZONE-A","quantity":15}]}'
```

Завершить заказ:

```bash
docker-compose run --rm wms --event-json '{"event_id":"evt-006","event_type":"ORDER_COMPLETED","event_timestamp":"2026-04-01T12:05:00Z","order_id":"ORDER-001"}'
```

Проверка идемпотентности:

```bash
docker-compose run --rm wms --event-json '{"event_id":"evt-duplicate","event_type":"PRODUCT_RECEIVED","event_timestamp":"2026-04-01T13:00:00Z","product_id":"SKU-002","zone_id":"ZONE-A","quantity":50}'
docker-compose run --rm wms --event-json '{"event_id":"evt-duplicate","event_type":"PRODUCT_RECEIVED","event_timestamp":"2026-04-01T13:00:00Z","product_id":"SKU-002","zone_id":"ZONE-A","quantity":50}'
```

Ожидаемый результат: `available_quantity` остается `50`, а не становится `100`.

Проверка событий вне порядка:

```bash
docker-compose run --rm wms --event-json '{"event_id":"evt-order-1","event_type":"PRODUCT_RECEIVED","event_timestamp":"2026-04-01T12:00:00Z","product_id":"SKU-004","zone_id":"ZONE-A","quantity":100}'
docker-compose run --rm wms --event-json '{"event_id":"evt-order-2","event_type":"PRODUCT_SHIPPED","event_timestamp":"2026-04-01T12:05:00Z","product_id":"SKU-004","zone_id":"ZONE-A","quantity":20}'
docker-compose run --rm wms --event-json '{"event_id":"evt-order-3","event_type":"PRODUCT_RECEIVED","event_timestamp":"2026-04-01T12:02:00Z","product_id":"SKU-004","zone_id":"ZONE-A","quantity":50}'
```

Ожидаемый результат: `available_quantity` остается `80`, третье событие игнорируется как старое.

Проверка DLQ:

```bash
docker-compose run --rm wms --event-json '{"event_id":"evt-bad-1","event_type":"PRODUCT_SHIPPED","event_timestamp":"2026-04-01T14:00:00Z","product_id":"SKU-001","zone_id":"ZONE-A","quantity":-5}'
docker exec -it warehouse-kafka kafka-console-consumer --bootstrap-server kafka:9092 --topic warehouse-events-dlq --from-beginning --max-messages 1
```

Ожидаемый результат: consumer продолжает работать, а в `warehouse-events-dlq` появляется сообщение с `error_code`, `error_reason`, `original_event` и Kafka metadata.
