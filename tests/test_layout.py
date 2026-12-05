from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_public_artifacts_and_service_build_contexts():
    expected = [
        "README.md",
        "docker-compose.yml",
        ".env.example",
        ".gitignore",
        ".gitattributes",
        "alembic.ini",
        "migrations/env.py",
        "proto/events/order_created.proto",
        "openapi/order-service.yaml",
        "scripts/gen_proto.sh",
        "scripts/wait_for_stack.sh",
        "tests/e2e",
        "docs/GROUND_TRUTH.md",
    ]
    for name in ("order", "payment", "notification"):
        expected.extend(
            f"services/{name}/{path}"
            for path in ("app/main.py", "tests", "Dockerfile", "pyproject.toml", "uv.lock")
        )
    for path in expected:
        assert (ROOT / path).exists(), path
    compose = (ROOT / "docker-compose.yml").read_text()
    for name in ("order", "payment", "notification"):
        assert f"\n  {name}:\n" in compose
        assert f"context: ./services/{name}" in compose
    assert "container_name:" not in compose
    assert "retention.ms=604800000" in compose
    for entry in (ROOT / "services").glob("*/app/*.py"):
        assert "alembic" not in entry.read_text(), str(entry)
