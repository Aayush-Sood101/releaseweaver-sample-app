# ReleaseWeaver reference application

This private, pre-filing repository is a test subject for ReleaseWeaver. Order creates PostgreSQL rows and publishes Protobuf events to Redpanda. Payment and Notification process those events in separate consumer groups.

## Run the sample app

Use Docker Compose v2 with BuildKit and enough Docker Desktop memory for PostgreSQL, Redpanda, and three Python services. Allow at least 4 GiB for a single development stack. The default HTTP ports are allocated on loopback. Use a separate Compose project name per stack.

```sh
cp .env.example .env
docker compose -p rw-sample config -q
docker compose -p rw-sample up -d --build --wait
docker compose -p rw-sample port order 8000
```

Use the reported address to call the Order API, or run the Compose-backed tests below. To remove this test project's containers and its development data, run `docker compose -p rw-sample down --volumes`. Alembic migrations run through the one-shot `migrate` job. Run only one migration job per database at a time. Postgres and Redpanda use internal network addresses.

## Test

Install Python 3.12 and uv. Each service has its own environment and lockfile.

```sh
./scripts/gen_proto.sh
for service in order payment notification; do
  uv sync --project "services/$service" --locked
  (cd "services/$service" && uv run pytest -m 'not docker')
done
uv run --project services/order ruff check .
uv run --project services/order ruff format --check .
uv run --project services/order pytest tests/e2e -m docker
```

## Immutable releases

- `v1` is the base release.
- `v2-rename-column` is the proposed release with the atomic rename and the new message field.

Both tags are annotated. Keep their references fixed and give future changes new tags. The [ground-truth registry](docs/GROUND_TRUTH.md) explains the deliberate compatibility behavior and contains the verification commands.
