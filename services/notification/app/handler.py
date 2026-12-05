"""Lenient decoding, raw order lookups and simulated notifications."""

from time import monotonic, sleep

from .consumer import Delivery, Result, order_delivery, parse_payload
from .runtime import Config


def decode(value: bytes | None) -> Delivery:
    return order_delivery(parse_payload(value))


def process(config: Config, delivery: Delivery) -> Result:
    with config.db() as connection, connection.cursor() as cursor:
        # Order publishes just before commit. Allow a bounded read-committed
        # visibility window before classifying a genuinely missing order.
        deadline = monotonic() + 1
        while True:
            cursor.execute(
                "SELECT customer_email, status FROM orders WHERE id = %s",
                (delivery.order_id,),
            )
            row = cursor.fetchone()
            if row is not None:
                break
            if monotonic() >= deadline:
                return Result(skipped="order_missing")
            sleep(0.025)
        email, order_state = row
        if order_state == "cancelled":
            return Result(skipped="order_cancelled")
        cursor.execute(
            """
            INSERT INTO notifications (order_id, recipient, kind, sent_at)
            VALUES (%s, %s, 'order_confirmation', now())
            ON CONFLICT (order_id) DO NOTHING
            """,
            (delivery.order_id, email),
        )
        if cursor.rowcount == 0:
            return Result(skipped="duplicate")
        return Result(recipient=email)
