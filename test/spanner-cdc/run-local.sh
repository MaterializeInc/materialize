#!/usr/bin/env bash

# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.
#
# run-local.sh: run the Spanner source tests with native Materialize and
# testdrive, and the Cloud Spanner emulator in Docker.
#
# Start Materialize first, with all features and the connector gate on, in
# another terminal. The gate must be a startup default, because testdrive
# resets system variables at the start of every file:
#
#   CARGO_TARGET_DIR=~/work/code/materialize/target \
#   bin/environmentd --optimized --reset \
#     --postgres=postgres://root@localhost:26257/source_sdk \
#     -- --all-features --unsafe-mode \
#     --system-parameter-default=enabled_source_connectors=spanner
#
# and build testdrive:
#
#   CARGO_TARGET_DIR=~/work/code/materialize/target \
#   cargo build --profile optimized --bin testdrive
#
# Usage: test/spanner-cdc/run-local.sh [FILE.td ...]
#
# Without arguments it runs every top-level .td file, each after
# setup/setup.td, as the cdc workflow of mzcompose.py does. The restart
# workflows need mzcompose.
#
# Environment:
#   TESTDRIVE                      testdrive binary
#                                  (default: $CARGO_TARGET_DIR/optimized/testdrive)
#   SPANNER_GRPC_PORT              host port of the emulator's gRPC API (9010)
#   SPANNER_REST_PORT              host port of its REST gateway (9020)
#   PARTITION_TOKEN_ALIVE_SECONDS  retire partitions every N to 2N seconds
#                                  instead of 20 to 40
#   CLUSTER_REPLICA_SIZES          replica size map for testdrive
#                                  (default: computed with bin/pyactivate)
#   KEEP_EMULATOR=1                leave the emulator running afterwards

set -euo pipefail

cd "$(dirname "$0")"
root=$(cd ../.. && pwd)

grpc_port=${SPANNER_GRPC_PORT:-9010}
rest_port=${SPANNER_REST_PORT:-9020}
testdrive=${TESTDRIVE:-${CARGO_TARGET_DIR:-$root/target}/optimized/testdrive}
container=mz-spanner-cdc-emulator

# The image pin lives in the mzcompose service, so both runs use the same one.
image=$(sed -n 's/.*image: str = "\(gcr\.io\/cloud-spanner-emulator[^"]*\)".*/\1/p' \
    "$root/misc/python/materialize/mzcompose/services/spanner_emulator.py")
if [ -z "$image" ]; then
    echo "error: no emulator image found in spanner_emulator.py" >&2
    exit 1
fi

if [ ! -x "$testdrive" ]; then
    echo "error: no testdrive binary at $testdrive; build it or set TESTDRIVE" >&2
    exit 1
fi

if [ $# -gt 0 ]; then
    files=("$@")
else
    files=([0-9]*.td)
fi

if [ -z "${CLUSTER_REPLICA_SIZES:-}" ]; then
    CLUSTER_REPLICA_SIZES=$("$root/bin/pyactivate" -c \
        'import json; from materialize.mzcompose import cluster_replica_size_map; print(json.dumps(cluster_replica_size_map()))')
    export CLUSTER_REPLICA_SIZES
fi

emulator_args=()
if [ -n "${PARTITION_TOKEN_ALIVE_SECONDS:-}" ]; then
    emulator_args=("--override_change_stream_partition_token_alive_seconds=$PARTITION_TOKEN_ALIVE_SECONDS")
fi

cleanup() {
    if [ "${KEEP_EMULATOR:-}" = 1 ]; then
        echo "--- leaving $container running"
    else
        docker rm -f "$container" > /dev/null 2>&1 || true
    fi
}
trap cleanup EXIT

echo "--- starting $image"
docker rm -f "$container" > /dev/null 2>&1 || true
# ${arr[@]+"${arr[@]}"} expands an empty array without tripping set -u on
# bash 3.2.
docker run -d --name "$container" \
    -p "127.0.0.1:$grpc_port:9010" -p "127.0.0.1:$rest_port:9020" \
    "$image" ./gateway_main --hostname 0.0.0.0 \
    ${emulator_args[@]+"${emulator_args[@]}"} > /dev/null

for _ in $(seq 60); do
    if curl -sf "http://localhost:$rest_port/v1/projects/test-project/instances" > /dev/null; then
        break
    fi
    sleep 1
done

failed=()
for file in "${files[@]}"; do
    echo "--- $file"
    if ! "$testdrive" \
        --default-timeout=120s \
        --max-errors=1 \
        --spanner-emulator-host="localhost:$grpc_port" \
        --spanner-emulator-rest-host="localhost:$rest_port" \
        setup/setup.td "$file"; then
        failed+=("$file")
    fi
done

if [ ${#failed[@]} -gt 0 ]; then
    echo "--- failed: ${failed[*]}"
    exit 1
fi
echo "--- all ${#files[@]} files passed"
