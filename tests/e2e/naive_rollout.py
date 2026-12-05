"""Reproduce NR-1 and NR-2 using a v1 checkout and a head checkout."""

import argparse
import json
from pathlib import Path

from test_compose import ROOT, Stack, wait_for


def schema_first(base_path: Path) -> dict:
    base = Stack(root=base_path, version="v1")
    head = Stack(root=ROOT, project=base.project, version="v2-rename-column")
    try:
        base.run("up", "-d", "--build", "--wait", "--wait-timeout", "120", timeout=420)
        head.run("build", "migrate", "order", "payment", timeout=420)
        head.run("run", "--rm", "--no-deps", "migrate")
        head.run("up", "-d", "--no-deps", "--wait", "--wait-timeout", "90", "order", "payment")
        order_id = head.create_order()["id"]
        records = wait_for(lambda: base.logs("notification", order_id, "processing_error"))
        assert "column" in records[-1]["error"] and "status" in records[-1]["error"]
        assert records[-1]["retryable"] is False and records[-1]["version"] == "v1"
        wait_for(lambda: head.count("payments", order_id) == 1)
        assert base.count("notifications", order_id) == 0
        revision = base.sql("SELECT version_num FROM alembic_version")
        assert revision == "0004_rename_status"
        head.run(
            "run",
            "--rm",
            "--no-deps",
            "migrate",
            "alembic",
            "-c",
            "/release/alembic.ini",
            "downgrade",
            "0003_notifications",
        )
        assert base.sql("SELECT version_num FROM alembic_version") == "0003_notifications"
        assert base.sql("SELECT status FROM orders WHERE id = '" + order_id + "'") == "created"
        return {
            "api_status": 201,
            "revision": revision,
            "notification_rows": 0,
            "payment_rows": 1,
            "event": records[-1]["event"],
            "error": records[-1]["error"],
            "notification_version": records[-1]["version"],
            "downgrade_restored_status": True,
        }
    finally:
        base.run("down", "--volumes", "--remove-orphans", check=False)


def producer_first(base_path: Path) -> dict:
    base = Stack(root=base_path, version="v1")
    try:
        base.run("up", "-d", "--wait", "--wait-timeout", "120", timeout=300)
        order_id = base.seed_order()
        base.publish(order_id, "currency")
        records = wait_for(lambda: base.logs("payment", order_id, "event_rejected"))
        assert records[-1]["error"] == "unknown Protobuf fields: 4"
        assert records[-1]["version"] == "v1"
        wait_for(lambda: base.count("notifications", order_id) == 1)
        assert base.count("payments", order_id) == 0
        return {
            "payment_rows": 0,
            "notification_rows": 1,
            "event": records[-1]["event"],
            "error": records[-1]["error"],
            "payment_version": records[-1]["version"],
        }
    finally:
        base.run("down", "--volumes", "--remove-orphans", check=False)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base_checkout", type=Path)
    args = parser.parse_args()
    base = args.base_checkout.resolve()
    assert (base / "openapi/order-service.yaml").read_bytes() == (
        ROOT / "openapi/order-service.yaml"
    ).read_bytes()
    print(
        json.dumps(
            {
                "openapi_byte_equal": True,
                "NR-1": schema_first(base),
                "NR-2": producer_first(base),
            },
            indent=2,
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
