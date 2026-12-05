"""Decode events, handle retries and commit only completed deliveries."""

from collections.abc import Callable
from dataclasses import dataclass
from threading import Event
from uuid import UUID

from confluent_kafka import Consumer, KafkaError, KafkaException
from google.protobuf.message import DecodeError
from psycopg import Error as DatabaseError
from psycopg import InterfaceError, OperationalError
from psycopg.errors import DeadlockDetected, LockNotAvailable, QueryCanceled, SerializationFailure

from .generated.order_created_pb2 import OrderCreated
from .runtime import Config, Observability


class InvalidEvent(ValueError):
    pass


@dataclass(frozen=True)
class Delivery:
    order_id: UUID
    total_cents: int


@dataclass(frozen=True)
class Result:
    skipped: str | None = None
    recipient: str | None = None


def parse_payload(value: bytes | None) -> OrderCreated:
    if not value:
        raise InvalidEvent("empty event")
    message = OrderCreated()
    try:
        message.ParseFromString(value)
    except DecodeError as error:
        raise InvalidEvent("malformed Protobuf") from error
    return message


def order_delivery(message: OrderCreated) -> Delivery:
    try:
        order_id = UUID(message.order_id)
    except ValueError as error:
        raise InvalidEvent("order_id is not a UUID") from error
    if message.total_cents <= 0:
        raise InvalidEvent("total_cents must be positive")
    return Delivery(order_id, message.total_cents)


def retryable(error: DatabaseError) -> bool:
    return isinstance(
        error,
        (
            OperationalError,
            InterfaceError,
            SerializationFailure,
            DeadlockDetected,
            LockNotAvailable,
            QueryCanceled,
        ),
    )


def error_detail(error: DatabaseError) -> str:
    return error.diag.message_primary or type(error).__name__


def consume(
    config: Config,
    stats: Observability,
    stop: Event,
    decode: Callable[[bytes | None], Delivery],
    process: Callable[[Config, Delivery], Result],
) -> None:
    while not stop.is_set():
        broker = Consumer(
            {
                "bootstrap.servers": config.brokers,
                "group.id": config.consumer_group,
                "client.id": config.client_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "allow.auto.create.topics": False,
                "socket.timeout.ms": 3000,
                "session.timeout.ms": 6000,
            }
        )
        try:
            broker.subscribe([config.topic])
            while not stop.is_set():
                message = broker.poll(0.25)
                if message is None:
                    continue
                if message.error() is not None:
                    if message.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                        stats.log(
                            "processing_error", level="ERROR", error="order topic unavailable"
                        )
                    continue
                order_id = (message.key() or b"").decode("utf-8", errors="replace") or None
                stats.count("events_received")
                stats.log("event_received", order_id=order_id)
                try:
                    delivery = decode(message.value())
                except InvalidEvent as error:
                    stats.count("events_rejected")
                    stats.log("event_rejected", level="ERROR", order_id=order_id, error=str(error))
                else:
                    if not handle_delivery(config, stats, stop, delivery, process):
                        break
                offsets = broker.commit(message=message, asynchronous=False) or ()
                for offset in offsets:
                    if offset.error is not None:
                        raise KafkaException(offset.error)
        except KafkaException as error:
            if not stop.is_set():
                stats.count("processing_errors")
                stats.log("processing_error", level="ERROR", error=str(error))
                stop.wait(0.25)
        finally:
            broker.close()


def handle_delivery(
    config: Config,
    stats: Observability,
    stop: Event,
    delivery: Delivery,
    process: Callable[[Config, Delivery], Result],
) -> bool:
    delay = 0.1
    while True:
        try:
            result = process(config, delivery)
        except DatabaseError as error:
            should_retry = retryable(error)
            stats.count("processing_errors")
            stats.log(
                "processing_error",
                level="ERROR",
                order_id=delivery.order_id,
                error=error_detail(error),
                retryable=should_retry,
            )
            if not should_retry:
                return True
            if stop.wait(delay):
                return False
            delay = min(delay * 2, 2.0)
        else:
            if result.skipped:
                stats.log("event_skipped", order_id=delivery.order_id, reason=result.skipped)
            else:
                stats.count("events_processed")
                fields = (
                    {"recipient": result.recipient, "kind": "order_confirmation"}
                    if result.recipient
                    else {}
                )
                stats.log("event_processed", order_id=delivery.order_id, **fields)
            return True
