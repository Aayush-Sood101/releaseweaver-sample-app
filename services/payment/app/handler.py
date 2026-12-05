"""Compatible message parsing and simulated payments."""

from .consumer import Delivery, Result, order_delivery, parse_payload
from .runtime import Config


def decode(value: bytes | None) -> Delivery:
    return order_delivery(parse_payload(value))


def process(config: Config, delivery: Delivery) -> Result:
    with config.db() as connection, connection.cursor() as cursor:
        cursor.execute(
            """
            INSERT INTO payments (order_id, amount_cents, outcome, processed_at)
            VALUES (%s, %s, 'approved', now())
            ON CONFLICT (order_id) DO NOTHING
            """,
            (delivery.order_id, delivery.total_cents),
        )
        return Result(skipped="duplicate" if cursor.rowcount == 0 else None)
