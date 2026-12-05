"""Environment configuration and versioned JSON logs."""

import json
import logging
import os
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from threading import Lock
from urllib.parse import urlsplit
from uuid import uuid4

from confluent_kafka import KafkaException
from psycopg import Error as DatabaseError
from psycopg import connect


def required(name: str) -> str:
    value = os.getenv(name, "")
    if not value.strip():
        raise ValueError(f"{name} is required")
    return value


@dataclass(frozen=True)
class Config:
    service: str
    version: str
    database_url: str
    brokers: str
    topic: str
    log_level: int
    client_id: str
    consumer_group: str | None

    @classmethod
    def load(cls, service: str, *, consumer: bool = False) -> "Config":
        if required("SERVICE_NAME") != service:
            raise ValueError(f"SERVICE_NAME must be {service}")
        version = required("VERSION")
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]*", version):
            raise ValueError("VERSION must be a nonempty version label")
        database_url = required("DATABASE_URL")
        if urlsplit(database_url).scheme not in {"postgres", "postgresql"}:
            raise ValueError("DATABASE_URL must be a PostgreSQL URL")
        brokers = required("KAFKA_BOOTSTRAP_SERVERS")
        topic = os.getenv("ORDER_TOPIC", "order.created")
        if not re.fullmatch(r"[A-Za-z0-9_.-]{1,249}", topic) or topic in {".", ".."}:
            raise ValueError("ORDER_TOPIC must be a Kafka topic")
        level_name = os.getenv("LOG_LEVEL", "INFO").upper()
        try:
            level = logging.getLevelNamesMapping()[level_name]
        except KeyError as error:
            raise ValueError("LOG_LEVEL must name a Python log level") from error
        return cls(
            service,
            version,
            database_url,
            brokers,
            topic,
            level,
            f"{os.getenv('KAFKA_CLIENT_ID', service)}-{uuid4().hex}",
            required("CONSUMER_GROUP") if consumer else None,
        )

    def db(self):
        return connect(
            self.database_url,
            connect_timeout=2,
            options="-c statement_timeout=2000 -c lock_timeout=1500",
        )


class Observability:
    def __init__(self, config: Config, counter_names: tuple[str, ...]) -> None:
        self.config = config
        self._counters = dict.fromkeys(counter_names, 0)
        self._lock = Lock()

    def count(self, name: str) -> None:
        with self._lock:
            self._counters[name] += 1

    def health(self, status: str = "ok") -> dict:
        with self._lock:
            return {
                "status": status,
                "service": self.config.service,
                "version": self.config.version,
                "counters": self._counters.copy(),
            }

    def log(self, event: str, *, level: str = "INFO", **fields: object) -> None:
        if logging.getLevelNamesMapping()[level] < self.config.log_level:
            return
        line = json.dumps(
            {
                "ts": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                "service": self.config.service,
                "version": self.config.version,
                "level": level,
                "event": event,
                **fields,
            },
            default=str,
        )
        with self._lock:
            print(line, flush=True)


def is_ready(config: Config, kafka) -> bool:
    try:
        with config.db() as connection:
            connection.execute("SELECT 1").fetchone()
        return config.topic in kafka.list_topics(timeout=2).topics
    except (DatabaseError, KafkaException):
        return False
