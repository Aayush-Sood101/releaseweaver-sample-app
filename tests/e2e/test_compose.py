"""Verify the sample application against PostgreSQL and Redpanda."""

import json
import os
import re
import subprocess
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from time import monotonic, sleep
from uuid import UUID, uuid4

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[2]
pytestmark = pytest.mark.docker


@dataclass
class Stack:
    root: Path = ROOT
    project: str = field(default_factory=lambda: f"rw-phase2-{uuid4().hex[:10]}")
    version: str = "v1"
    overrides: tuple[Path, ...] = ()

    def run(self, *args: str, check: bool = True, timeout: int = 180) -> str:
        overrides = {
            key: value
            for key, value in os.environ.items()
            if key
            not in {
                "ORDER_VERSION",
                "PAYMENT_VERSION",
                "NOTIFICATION_VERSION",
                "ORDER_PORT",
                "PAYMENT_PORT",
                "NOTIFICATION_PORT",
                "COMPOSE_FILE",
                "COMPOSE_PROJECT_NAME",
            }
        }
        overrides["VERSION"] = self.version
        files = [
            token for path in ("docker-compose.yml", *self.overrides) for token in ("-f", str(path))
        ]
        result = subprocess.run(
            ["docker", "compose", "--env-file", ".env.example", "-p", self.project, *files, *args],
            cwd=self.root,
            env=overrides,
            capture_output=True,
            text=True,
            timeout=timeout,
        )
        if check and result.returncode:
            raise AssertionError(f"Compose {args!r} failed\n{result.stdout}\n{result.stderr}")
        return result.stdout.strip()

    def address(self, service: str) -> str:
        return "http://" + self.run("port", service, "8000").splitlines()[0]

    def sql(self, statement: str) -> str:
        return self.run(
            "exec",
            "-T",
            "postgres",
            "psql",
            "-v",
            "ON_ERROR_STOP=1",
            "-U",
            "sample",
            "-d",
            "sample",
            "-qAt",
            "-c",
            statement,
        )

    def count(self, table: str, order_id: str | None = None) -> int:
        assert table in {"orders", "payments", "notifications"}
        column = "id" if table == "orders" else "order_id"
        condition = f" WHERE {column} = '{UUID(order_id)}'" if order_id else ""
        return int(self.sql(f"SELECT count(*) FROM {table}" + condition))

    def logs(self, service: str, order_id: str, event: str) -> list[dict]:
        candidates = self.run("logs", "--no-log-prefix", "--no-color", service).splitlines()
        records = [json.loads(line) for line in candidates if line.startswith("{")]
        return [
            record
            for record in records
            if record.get("order_id") == order_id and record.get("event") == event
        ]

    def create_order(self, amount: int = 250) -> dict:
        response = httpx.post(
            f"{self.address('order')}/orders",
            json={"customer_email": "buyer@example.com", "total_cents": amount},
            timeout=10,
        )
        assert response.status_code == 201, response.text
        return response.json()

    def seed_order(self) -> str:
        order_id = str(uuid4())
        self.sql(
            "INSERT INTO orders (id, customer_email, total_cents, created_at) "
            f"VALUES ('{order_id}', 'buyer@example.com', 250, now())"
        )
        return order_id

    def publish(self, order_id: str, mode: str = "standard") -> None:
        self.run("exec", "-T", "order", "python", "-c", _PUBLISH, order_id, mode)


_PUBLISH = """
from sys import argv
import os
from confluent_kafka import Producer
from app.generated.order_created_pb2 import OrderCreated
order, mode = argv[1:]
event = OrderCreated(order_id=order, total_cents=250, created_at_ms=1)
payload = event.SerializeToString()
if mode == 'currency':
    payload += bytes((34, 3)) + b'USD'
elif mode == 'malformed':
    payload = bytes((255,))
errors = []
producer = Producer({
    'bootstrap.servers': os.environ['KAFKA_BOOTSTRAP_SERVERS'],
    'message.timeout.ms': 3000,
})
producer.produce(os.environ['ORDER_TOPIC'], key=order, value=payload,
                 on_delivery=lambda error, _: errors.append(error) if error else None)
if producer.flush(5) or errors:
    raise RuntimeError(f'Crafted event delivery failed: {errors}')
"""


def wait_for(condition, timeout=25):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if result := condition():
            return result
        sleep(0.2)
    pytest.fail("Timed out waiting for observable stack state")


@pytest.fixture(scope="module")
def stack():
    version = (
        "v2-rename-column"
        if "currency" in (ROOT / "proto/events/order_created.proto").read_text()
        else "v1"
    )
    target = Stack(version=version)
    try:
        target.run("up", "-d", "--build", "--wait", "--wait-timeout", "120", timeout=420)
        yield target
    finally:
        target.run("down", "--volumes", "--remove-orphans", check=False)


def test_topic_and_twenty_orders(stack: Stack):
    topic = stack.run(
        "exec",
        "-T",
        "redpanda",
        "rpk",
        "topic",
        "describe",
        "order.created",
        "-c",
        "-p",
        "-X",
        "brokers=localhost:9092",
    )
    assert re.search(r"retention\.ms\s+604800000", topic)
    assert re.search(r"(?m)^0\s", topic) and re.search(r"(?m)^2\s", topic)
    for service in ("order", "payment", "notification"):
        assert httpx.get(f"{stack.address(service)}/ready").status_code == 200
    initial = {table: stack.count(table) for table in ("orders", "payments", "notifications")}
    with ThreadPoolExecutor(max_workers=5) as pool:
        orders = list(pool.map(stack.create_order, range(250, 270)))
    assert len({order["id"] for order in orders}) == 20
    wait_for(lambda: all(stack.count(table) == initial[table] + 20 for table in initial))
    for service in ("payment", "notification"):
        counters = httpx.get(f"{stack.address(service)}/health").json()["counters"]
        assert counters["events_rejected"] == counters["processing_errors"] == 0


def test_cancel_before_notification_then_create(stack: Stack):
    stack.run("stop", "notification")
    order = stack.create_order()
    response = httpx.post(f"{stack.address('order')}/orders/{order['id']}/cancel")
    assert response.json()["status"] == "cancelled"
    assert httpx.post(f"{stack.address('order')}/orders/{order['id']}/cancel").status_code == 409
    stack.run("up", "-d", "--no-deps", "notification")
    another = stack.create_order()
    records = wait_for(lambda: stack.logs("notification", order["id"], "event_skipped"))
    assert records[-1]["reason"] == "order_cancelled"
    assert stack.count("notifications", order["id"]) == 0
    wait_for(lambda: stack.count("notifications", another["id"]) == 1)


def test_duplicate_delivery(stack: Stack):
    order_id = stack.create_order()["id"]
    wait_for(
        lambda: (
            stack.count("notifications", order_id) == 1 and stack.count("payments", order_id) == 1
        )
    )
    for _ in range(2):
        stack.publish(order_id)
    for service, table in (("payment", "payments"), ("notification", "notifications")):
        wait_for(lambda service=service: len(stack.logs(service, order_id, "event_skipped")) >= 2)
        assert stack.count(table, order_id) == 1


def test_consumer_restart_replays_unprocessed_orders(stack: Stack):
    first = stack.create_order()["id"]
    wait_for(lambda: stack.count("payments", first) == 1)
    stack.run("stop", "payment")
    try:
        stopped = json.loads(stack.run("ps", "--all", "--format", "json", "payment"))
        if isinstance(stopped, list):
            (stopped,) = stopped
        pending = [stack.create_order()["id"] for _ in range(6)]
    finally:
        stack.run("up", "-d", "--no-deps", "payment")
    assert (stopped["State"], stopped["ExitCode"]) == ("exited", 0)
    wait_for(lambda: all(stack.count("payments", order_id) == 1 for order_id in [first, *pending]))


def test_unknown_fields_and_malformed_messages(stack: Stack):
    crafted = stack.seed_order()
    stack.publish(crafted, "currency")
    wait_for(lambda: stack.count("notifications", crafted) == 1)
    if stack.version == "v1":
        records = wait_for(lambda: stack.logs("payment", crafted, "event_rejected"))
        assert "unknown Protobuf fields: 4" in records[-1]["error"]
        assert stack.count("payments", crafted) == 0
    else:
        wait_for(lambda: stack.count("payments", crafted) == 1)

    malformed = str(uuid4())
    stack.publish(malformed, "malformed")
    for service in ("payment", "notification"):
        records = wait_for(lambda service=service: stack.logs(service, malformed, "event_rejected"))
        assert records[-1]["error"] == "malformed Protobuf"
    next_order = stack.create_order()["id"]
    wait_for(
        lambda: stack.count("payments", next_order) == stack.count("notifications", next_order) == 1
    )


def test_broker_failure_leaves_no_order(stack: Stack):
    before = stack.count("orders")
    stack.run("stop", "redpanda")
    try:
        response = httpx.post(
            f"{stack.address('order')}/orders",
            json={"customer_email": "offline@example.com", "total_cents": 100},
            timeout=10,
        )
        assert response.status_code == 503
        assert stack.count("orders") == before
    finally:
        stack.run("start", "redpanda")
        stack.run(
            "exec",
            "-T",
            "redpanda",
            "rpk",
            "cluster",
            "health",
            "--exit-when-healthy",
            "-X",
            "brokers=localhost:9092",
            timeout=45,
        )


def test_database_outage_retries_without_losing_message(stack: Stack):
    order_id = stack.seed_order()
    stack.run("stop", "postgres")
    try:
        stack.publish(order_id)
        for service in ("payment", "notification"):
            records = wait_for(
                lambda service=service: stack.logs(service, order_id, "processing_error")
            )
            assert records[-1]["retryable"] is True
    finally:
        stack.run("start", "postgres")
        wait_for(
            lambda: (
                "accepting connections"
                in stack.run(
                    "exec",
                    "-T",
                    "postgres",
                    "pg_isready",
                    "-U",
                    "sample",
                    "-d",
                    "sample",
                    check=False,
                )
            )
        )
    wait_for(
        lambda: stack.count("payments", order_id) == stack.count("notifications", order_id) == 1
    )


def test_missing_order_is_skipped(stack: Stack):
    order_id = str(uuid4())
    stack.publish(order_id)
    records = wait_for(lambda: stack.logs("notification", order_id, "event_skipped"))
    assert records[-1]["reason"] == "order_missing"
    assert stack.count("notifications", order_id) == 0
    wait_for(lambda: stack.count("payments", order_id) == 1)


def test_second_project_and_migration_round_trip(stack: Stack, tmp_path: Path):
    other = Stack(version=stack.version)
    try:
        other.run("up", "-d", "--wait", "--wait-timeout", "120", timeout=240)
        assert other.address("order") != stack.address("order")
        assert other.count("orders") == 0
        for service in ("order", "payment", "notification"):
            assert httpx.get(f"{other.address(service)}/ready").status_code == 200
        other.run("stop", "order", "payment", "notification")
        migrate = ("run", "--rm", "--no-deps", "migrate", "alembic", "-c", "/release/alembic.ini")
        other.run(*migrate, "downgrade", "base")
        assert other.sql("SELECT to_regclass('orders')") == ""
        other.run(*migrate, "upgrade", "head")
        other.run(*migrate, "upgrade", "head")
        assert other.sql("SELECT count(*) FROM alembic_version") == "1"
        assert other.count("orders") == 0
        with pytest.raises(AssertionError, match="orders_positive_total"):
            other.sql(
                "INSERT INTO orders (id, customer_email, total_cents, created_at) "
                f"VALUES ('{uuid4()}', 'buyer@example.com', 0, now())"
            )
        column = "status" if stack.version == "v1" else "state"
        with pytest.raises(AssertionError, match="orders_allowed_status"):
            other.sql(
                f"INSERT INTO orders (id, customer_email, total_cents, {column}, created_at) "
                f"VALUES ('{uuid4()}', 'buyer@example.com', 10, 'invalid', now())"
            )
        override = tmp_path / "broken-migration.yml"
        override.write_text(
            "services:\n  migrate:\n"
            '    command: ["alembic", "-c", "/missing.ini", "upgrade", "head"]\n'
        )
        broken = Stack(project=other.project, version=other.version, overrides=(override,))
        with pytest.raises(
            AssertionError, match="didn't complete successfully|exit 255|exited|exit code"
        ):
            broken.run("up", "-d", "order")
        assert "order" not in broken.run("ps", "--status", "running", "--services").splitlines()
    finally:
        other.run("down", "--volumes", "--remove-orphans", check=False)
