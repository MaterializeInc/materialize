# DDIR renderer comparison

This is a compute-local benchmark of actual `RenderPlan` execution, not a packed-row proxy. The legacy arm calls `Context::render_plan` with Materialize's default dynamic configuration (including its selected linear join). The DDIR arm requires successful preparation of the very same plan; refusal stops the test. Both ingest the same `Row` stream, use the same worker, timestamp and checked difference type, and maintain an actual Materialize row arrangement as the output (including the DDIR egress conversion). No storage service or SQL optimizer is included in the timed region. This does not compare alternative native index-export layouts.

Workloads: a non-fallible filter (`v != 0`) and a projection to `(id, v)`, optionally followed by a physical two-input linear equijoin with a static one-to-one lookup table. Hydration inserts N rows per source. Each epoch retracts one old value and inserts one new value per replacement. Output trace compaction is requested after closing each epoch; pending physical merge work is not forced to completion. The final materialized multiset is checked against an independent closed-form oracle. An ordinary unit test exercises the same fixture and validates the entire result after each epoch, including the zero-to-nonzero filter transition. The workload is deliberately simple and contains no source/evaluation errors; error-bearing plan tests are separate.

The DDIR renderer is compiled in without a Cargo feature. Production dataflow selection is controlled by the default-off `enable_compute_ddir_renderer` runtime flag; the comparison harness explicitly selects each renderer.

On a supported Materialize development host (matching CI's native dependencies):

```sh
cargo test --profile optimized -p mz-compute --lib renderer_equivalence -- --nocapture
# Build both arms into the same binary, then get the path of the test binary.
cargo test --profile optimized -p mz-compute --lib --no-run --message-format=json > /tmp/ddir-build.jsonl
BIN=$(python3 -c 'import json,sys; print(next(x["executable"] for x in map(json.loads, sys.stdin) if x.get("reason")=="compiler-artifact" and x.get("target",{}).get("name")=="mz_compute" and x.get("profile",{}).get("test") and x.get("executable")))' < /tmp/ddir-build.jsonl)
python3 src/compute/benches/ddir_compare.py "$BIN" > /tmp/ddir-results.jsonl
```

Comparison matrix: 100k rows, widths 2 and 16, MFP and join, 0/1/10/100 replacements per epoch, 1,000 epochs; four serial repetitions per backend (balanced order). Each invocation is a new test process. The script refuses to accept a missing benchmark line, a nonzero exit or an inconsistent backend/case. It emits raw JSON records, including hydration and incremental wall milliseconds, p50/p95 epoch microseconds, and Linux RSS/HWM in KiB. RSS is absolute process memory, not trace bytes. The epoch timer includes input generation, progress and compaction request but excludes final trace validation; hydration includes input generation but not plan preparation. Neither implementation includes Persist IO, and the output is packed at the same boundary. Report medians and distributions, not unsupported extrapolations to deployed SQL dataflows. On a non-Linux host RSS is reported as zero (unavailable).
