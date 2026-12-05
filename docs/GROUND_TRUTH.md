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

## Head release and naive rollout results

The head renames `orders.status` to `orders.state`, emits Protobuf string field 4 (`currency`), and updates Payment and Notification to handle the release. Order still returns the API field `status`. The committed OpenAPI file matched the base byte for byte.

| Demonstration | Observed outcome |
|---|---|
| NR-1, schema first | The migration reached `0004_rename_status`. Head Order returned HTTP 201 and head Payment created one row. Base Notification logged `processing_error` with `column "status" does not exist` and created zero rows. Downgrading restored the `status` column and preserved the order. |
| NR-2, producer first | The base stack kept its original schema. The crafted publisher added string field 4 to a payload for a seeded order. Base Payment logged `event_rejected` with `unknown Protobuf fields: 4` and created zero rows. Base Notification created one row. |

NR-1 upgrades Order along with the migration so the API can use the renamed column. It upgrades Payment to isolate the Notification failure. NR-2 uses a crafted publisher so the head ORM does not have to write to the old schema.

Run the demonstrations from the head checkout with a separate base checkout:

```sh
git worktree add --detach ../releaseweaver-sample-v1 v1
uv run --project services/order python tests/e2e/naive_rollout.py ../releaseweaver-sample-v1
```

The complete head stack passed all nine Docker scenarios, including the migration round trip and recovery tests.
