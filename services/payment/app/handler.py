"""Strict parsing and simulated payments."""

from google.protobuf.unknown_fields import UnknownFieldSet

from .consumer import Delivery, InvalidEvent, Result, order_delivery, parse_payload
from .runtime import Config


def decode(value: bytes | None) -> Delivery:
    message = parse_payload(value)
    unknown = sorted(
        {
            field.field_number
            for field in UnknownFieldSet(message)
            if field.field_number not in message.DESCRIPTOR.fields_by_number
        }
    )
    if unknown:
        raise InvalidEvent("unknown Protobuf fields: " + ", ".join(map(str, unknown)))
    return order_delivery(message)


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
