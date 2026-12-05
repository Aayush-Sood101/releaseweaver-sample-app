"""Synchronous broker acknowledgement for order creation."""

from dataclasses import dataclass

from confluent_kafka import KafkaError, KafkaException, Producer

from .generated.order_created_pb2 import OrderCreated
from .models import Order
from .runtime import Config, is_ready


class PublishError(RuntimeError):
    pass


@dataclass
class Publisher:
    config: Config
    client: Producer

    @classmethod
    def connect(cls, config: Config) -> "Publisher":
        return cls(
            config,
            Producer(
                {
                    "bootstrap.servers": config.brokers,
                    "client.id": config.client_id,
                    "acks": "all",
                    "enable.idempotence": True,
                    "message.timeout.ms": 3000,
                    "socket.timeout.ms": 2000,
                }
            ),
        )

    def ready(self) -> bool:
        return is_ready(self.config, self.client)

    def publish(self, order: Order) -> None:
        message = OrderCreated(
            order_id=str(order.id),
            total_cents=order.total_cents,
            created_at_ms=int(order.created_at.timestamp() * 1000),
            currency="USD",
        )
        delivered: list[KafkaError | None] = []

        def acknowledgement(error: KafkaError | None, _message) -> None:
            delivered.append(error)

        try:
            self.client.produce(
                self.config.topic,
                key=str(order.id),
                value=message.SerializeToString(),
                on_delivery=acknowledgement,
            )
            self.client.flush(4)
        except (BufferError, KafkaException) as error:
            raise PublishError("broker did not acknowledge the event") from error
        if not delivered or delivered[0] is not None:
            raise PublishError(
                str(delivered[0]) if delivered else "broker acknowledgement timed out"
            )

    def close(self) -> None:
        self.client.flush(4)
