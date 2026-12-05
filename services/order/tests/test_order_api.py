import json
from pathlib import Path
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, func, select
from sqlalchemy.pool import StaticPool

from app.events import PublishError
from app.generated.order_created_pb2 import OrderCreated
from app.main import app, create_app
from app.models import Base, Order

REPO = Path(__file__).resolve().parents[3]


class Broker:
    def __init__(self):
        self.fail = False
        self.orders = []

    def ready(self):
        return not self.fail

    def publish(self, order: Order):
        if self.fail:
            raise PublishError("offline")
        self.orders.append(order.id)

    def close(self):
        pass


@pytest.fixture
def order_api(monkeypatch):
    monkeypatch.setenv("SERVICE_NAME", "order")
    monkeypatch.setenv("VERSION", "test-v1")
    monkeypatch.setenv("DATABASE_URL", "postgresql://sample:sample@postgres/sample")
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092")
    monkeypatch.setenv("MAX_ORDER_TOTAL_CENTS", "100")
    engine = create_engine(
        "sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool
    )
    Base.metadata.create_all(engine)
    broker = Broker()
    with TestClient(create_app(engine=engine, publisher=broker)) as client:
        yield client, broker, engine


@pytest.mark.parametrize(
    ("email", "total"),
    [
        ("invalid", 1),
        ("a@example.com", 0),
        ("a@example.com", -1),
        ("a@example.com", 101),
        ("a@example.com", "1"),
    ],
)
def test_input_validation(order_api, email, total):
    client, _, _ = order_api
    assert (
        client.post("/orders", json={"customer_email": email, "total_cents": total}).status_code
        == 422
    )


def test_create_get_cancel_and_health(order_api, capsys):
    client, broker, _ = order_api
    assert client.get("/ready").status_code == 200
    response = client.post(
        "/orders", json={"customer_email": "buyer@example.com", "total_cents": 100}
    )
    assert response.status_code == 201
    order = response.json()
    assert order["status"] == "created"
    assert len(broker.orders) == 1
    path = f"/orders/{order['id']}"
    assert client.get(path).json()["id"] == order["id"]
    assert client.get("/orders/no-uuid").status_code == 422
    assert client.get(f"/orders/{uuid4()}").status_code == 404
    assert client.post(f"{path}/cancel").json()["status"] == "cancelled"
    assert client.post(f"{path}/cancel").status_code == 409
    assert len(broker.orders) == 1
    assert client.get("/health").json()["counters"] == {
        "orders_created": 1,
        "events_published": 1,
        "publish_failures": 0,
    }
    logs = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [item["event"] for item in logs] == [
        "event_published",
        "order_created",
        "order_cancelled",
    ]
    for item in logs:
        assert item["order_id"] == order["id"]
        assert {"ts", "service", "version", "level", "event"} <= item.keys()
        assert item["version"] == "test-v1"


def test_broker_failure_rolls_back_order(order_api):
    client, broker, engine = order_api
    broker.fail = True
    assert client.get("/ready").status_code == 503
    assert (
        client.post(
            "/orders",
            json={"customer_email": "buyer@example.com", "total_cents": 1},
        ).status_code
        == 503
    )
    with engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(Order)) == 0
    assert client.get("/health").json()["counters"]["publish_failures"] == 1


def test_unchanged_openapi_contract():
    assert json.loads((REPO / "openapi/order-service.yaml").read_text()) == app.openapi()


def test_proto_round_trip():
    event = OrderCreated(order_id=str(uuid4()), total_cents=100, created_at_ms=3)
    assert OrderCreated.FromString(event.SerializeToString()) == event


@pytest.mark.parametrize("address", ["buyer+é@example.com", "a" * 60 + "@example.com"])
def test_email_boundaries(order_api, address):
    client, _, _ = order_api
    response = client.post("/orders", json={"customer_email": address, "total_cents": 1})
    assert response.status_code == 201
    assert response.json()["customer_email"] == address
