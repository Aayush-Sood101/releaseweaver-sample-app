import os
from threading import Event
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from psycopg import OperationalError
from psycopg.errors import UndefinedColumn, UniqueViolation

from app import main
from app.consumer import InvalidEvent, retryable
from app.generated.order_created_pb2 import OrderCreated
from app.handler import decode
from app.runtime import Config

SERVICE = "notification"


@pytest.fixture
def config(monkeypatch):
    for key, value in {
        "SERVICE_NAME": SERVICE,
        "VERSION": "v1",
        "DATABASE_URL": "postgresql://sample@db/sample",
        "KAFKA_BOOTSTRAP_SERVERS": "redpanda:9092",
        "CONSUMER_GROUP": f"{SERVICE}-service",
    }.items():
        monkeypatch.setenv(key, value)
    return Config.load(SERVICE, consumer=True)


def test_config_requires_env_and_distinct_client_ids(config, monkeypatch):
    assert config.client_id != Config.load(SERVICE, consumer=True).client_id
    monkeypatch.delenv("DATABASE_URL")
    with pytest.raises(ValueError, match="DATABASE_URL"):
        Config.load(SERVICE, consumer=True)
    monkeypatch.setenv("VERSION", "bad version")
    with pytest.raises(ValueError, match="VERSION"):
        Config.load(SERVICE, consumer=True)


def test_known_and_extra_field():
    order_id = uuid4()
    message = OrderCreated(order_id=str(order_id), total_cents=17, created_at_ms=3)
    payload = message.SerializeToString()
    assert decode(payload).order_id == order_id
    with_currency = payload + b"\x22\x03USD"
    if SERVICE == "payment" and "currency" not in message.DESCRIPTOR.fields_by_name:
        with pytest.raises(InvalidEvent, match="unknown Protobuf fields: 4"):
            decode(with_currency)
    else:
        assert decode(with_currency).total_cents == 17


@pytest.mark.parametrize("value", [None, b"", b"\xff", b"\x0a\x01x"])
def test_invalid_payload(value):
    with pytest.raises(InvalidEvent):
        decode(value)


def test_error_classification():
    assert retryable(OperationalError("connection unavailable"))
    assert not retryable(UndefinedColumn("column missing"))
    assert not retryable(UniqueViolation("constraint violation"))


def test_liveness_readiness_and_shutdown(config, monkeypatch):
    stopped = Event()

    def worker(_config, _stats, stop, *_handlers):
        stop.wait()
        stopped.set()

    monkeypatch.setattr(main, "consume", worker)
    monkeypatch.setattr(main, "Producer", lambda _settings: object())
    monkeypatch.setattr(main, "is_ready", lambda *_args: True)
    with TestClient(main.create_app()) as client:
        assert client.get("/health").json()["service"] == SERVICE
        assert client.get("/ready").status_code == 200
        monkeypatch.setattr(main, "is_ready", lambda *_args: False)
        assert client.get("/ready").status_code == 503
        assert client.get("/health").json()["version"] == os.environ["VERSION"]
    assert stopped.is_set()
