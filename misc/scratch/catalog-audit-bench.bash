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
# Runs bench_catalog_init_audit_log on a scratch instance against S3 and a
# local Postgres. Usage: misc/scratch/catalog-audit-bench.bash BUCKET

set -euo pipefail

bucket=$1

sudo apt-get update -q
sudo apt-get install -yq build-essential cmake postgresql-client libclang-dev lld
if ! command -v cargo >/dev/null; then
    curl -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain 1.98.1
fi
# shellcheck disable=SC1091
. "$HOME/.cargo/env"

docker rm -f catalog-bench-pg 2>/dev/null || true
docker run -d --name catalog-bench-pg -p 5432:5432 \
    -e POSTGRES_HOST_AUTH_METHOD=trust postgres:16
until pg_isready -h localhost -p 5432 -q; do sleep 1; done

export MZ_SOFT_ASSERTIONS=0
export MZ_AUDIT_BENCH_N=${MZ_AUDIT_BENCH_N:-9705233}
export MZ_AUDIT_BENCH_PART_BYTES=${MZ_AUDIT_BENCH_PART_BYTES:-134217728}
export MZ_AUDIT_BENCH_KEEP_EVERY=${MZ_AUDIT_BENCH_KEEP_EVERY:-870}
export MZ_AUDIT_BENCH_NAME_PAD=${MZ_AUDIT_BENCH_NAME_PAD:-89}
export MZ_AUDIT_BENCH_BLOB_URI="s3://$bucket/run-$(date +%s)?region=us-east-1"
export MZ_AUDIT_BENCH_CONSENSUS_URI="postgres://postgres@localhost:5432/postgres"

cargo test --profile optimized -p mz-catalog --lib bench_catalog_init_audit_log \
    -- --ignored --nocapture 2>&1 | tee "catalog-audit-bench-$(date +%s).log"
