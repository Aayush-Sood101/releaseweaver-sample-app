FROM python:3.12.12-slim-bookworm AS build
COPY --from=ghcr.io/astral-sh/uv:0.10.2 /uv /bin/uv
WORKDIR /srv/app
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev
COPY --from=proto events/order_created.proto /proto/order_created.proto
COPY app ./app
RUN mkdir -p app/generated && .venv/bin/python -m grpc_tools.protoc \
    -I /proto --python_out=app/generated /proto/order_created.proto

FROM python:3.12.12-slim-bookworm
ARG VERSION=local
ENV VERSION=${VERSION} PATH="/srv/app/.venv/bin:$PATH" PYTHONDONTWRITEBYTECODE=1
WORKDIR /srv/app
COPY --from=build /srv/app /srv/app
USER 10001:10001
EXPOSE 8000
CMD ["python", "-m", "app.server"]
