#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
root=$PWD
for service in order payment notification; do
    project="$root/services/$service"
    output="$project/app/generated"
    mkdir -p "$output"
    uv sync --project "$project" --locked
    uv run --project "$project" --locked python -m grpc_tools.protoc \
        -I "$root/proto/events" --python_out="$output" "$root/proto/events/order_created.proto"
done
