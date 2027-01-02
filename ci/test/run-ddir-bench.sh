#!/usr/bin/env bash
# Copyright Materialize, Inc. and contributors. All rights reserved.
# Use of this software is governed by the Business Source License included in
# the LICENSE file. On the Change Date that license changes to Apache 2.0.
set -euo pipefail

# Both implementations are built into the same optimized test binary.
# Buildkite can publish the raw measurements even if the run fails partway.
cargo test --locked --profile optimized -p mz-compute --lib --no-run --message-format=json-render-diagnostics > ddir-build.jsonl
bin=$(python3 -c 'import json,sys; print(next(x["executable"] for x in map(json.loads, sys.stdin) if x.get("reason")=="compiler-artifact" and x.get("target",{}).get("name")=="mz_compute" and x.get("profile",{}).get("test") and x.get("executable")))' < ddir-build.jsonl)
"$bin" renderer_equivalence --nocapture --test-threads=1
python3 src/compute/benches/ddir_compare.py "$bin" | tee ddir-results.jsonl
