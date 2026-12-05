# Reference application ground truth

| ID | Deliberate behavior | Implementation | Verification | Used by |
|---|---|---|---|---|
| GT-1 | Order reads and writes `orders.status` through SQLAlchemy. | `services/order/app/models.py::Order` and `app/main.py::create_app` | API create, read, cancel tests and migration constraints | DB and code extractors |
| GT-2 | Notification selects `orders.status` using a literal SQL statement and a psycopg cursor. | `services/notification/app/handler.py::process` | Base workload, deterministic cancellation, and NR-1 on the head | Code extractor, evidence agent, mutation benchmark |
| GT-3 | Payment v1 rejects field numbers absent from the v1 descriptor. | `services/payment/app/handler.py::decode` | Field 4 parser test and crafted-message Compose test | Evidence agent and cross-layer benchmark |
| GT-4 | Notification uses lenient Protobuf parsing. | `services/notification/app/handler.py::decode` | Crafted field 4 produces a notification | Evidence agent and evaluation |
| GT-5 | `order.created` has three partitions and seven days of explicit retention. | `docker-compose.yml`, `redpanda-init` | `rpk topic describe` during the Compose test | Message extractor and retention scenarios |
| GT-6 | Both consumers use the order ID key for idempotent database effects. | Both consumer handlers use a primary key and `ON CONFLICT DO NOTHING`. | Duplicate replay and consumer restart | Data-integrity oracle |
| GT-7 | The API response field is `status` in both releases. | `services/order/app/main.py::OrderView` | OpenAPI drift test and base/head byte comparison | API and cross-layer comparisons |
| GT-8 | Logs, counters, and offset handling make outcomes observable. | Each `app/runtime.py::Observability` and consumer `app/consumer.py` | Logging, readiness, malformed payload, and restart tests | Sandbox and oracle |

## Consumer policy and observability

Consumers commit the offset after a successful or idempotently skipped effect. They retry the same message with bounded backoff on a retryable database error and leave the offset uncommitted if they stop. They commit and continue after a terminal parse or SQL error. A missing order is skipped after a short visibility window for the producer transaction. The application does not send real notifications.

Logs are JSON lines with `ts`, `service`, `version`, `level`, and `event`, plus `order_id` and `error` when applicable. Order emits `order_created`, `order_cancelled`, `event_published`, and `publish_failed`. Consumers emit `event_received`, `event_processed`, `event_rejected`, `processing_error`, and `event_skipped`.

`/health` reports status, service, version, and in-memory counters. Order counters are `orders_created`, `events_published`, and `publish_failures`. Consumer counters are `events_received`, `events_processed`, `events_rejected`, and `processing_errors`. `/ready` checks dependencies. Use the `VERSION` value to attribute mixed-version activity.

Order flushes its insert, waits for a broker acknowledgment, then commits. A broker acknowledgment followed by a database commit failure can leave a message without an order row. Delivery is at-least-once, counters reset when a process restarts, and the sample uses one shared development database user.

## F1 mapping

| F1 element | Artifact |
|---|---|
| `order`, `payment`, `notification` | Compose service names |
| `col:orders.status`, then `col:orders.state` | `0001_orders` and the head-only atomic rename |
| `topic:order.created` v1 and v2 | Protobuf schema without and with string field 4 (`currency`) |
| Retention 7 | The broker's `retention.ms=604800000` represents seven days. |
| Order v1 and v2 needs and emits | ORM column and published Protobuf variant |
| Payment v1/v2 acceptance | Strict unknown-field check in v1 and its relaxation in the head |
| Notification v1/v2 needs and acceptance | Raw SQL column and lenient parser |
| Population and synchronization facts, coexistence rules, and expand-and-contract actions | Derived later by ReleaseWeaver from the application and release evidence. |

Run the scenarios with `uv run --project services/order pytest tests/e2e -m docker`.

## Base verification

The final base configuration passed all nine Docker scenarios twice. The twenty-order workload produced twenty rows in each application table and no consumer parse or processing errors. The broker reported three partitions and `retention.ms=604800000`. The crafted field-4 message produced a notification, logged the unknown field at Payment, and created no payment. Both consumers rejected malformed bytes and continued processing. Tests also verified a clean consumer exit, restart replay, rollback on a broker outage, retry after a database outage, reversible migrations, and independent Compose projects.
