# Kafka I/O pod prototype

Experimental, opt-in, for an isolated Linux Kubernetes development environment.
No SQL, catalog, billing, or operator changes. The default reader remains native.
This is not a production sandbox or a multi-tenant service.

## Boundary

```
environmentd -----------> Kafka (purification, validation; future work)
     |
clusterd / storage workers
     | [versioned TCP RPC: open, assign, poll, watermarks, commit]
     v
kafkad pod  ------------> Kafka (native librdkafka)
```

Each remote reader connection owns a native consumer and its partition queues.
The metadata fetcher uses a separate remote session. The service does not
coordinate partitions, reclock, decode rows, persist records, or store a
checkpoint. Those responsibilities stay in Materialize. Records retain the
topic, partition, offset, timestamp, key, value and ordered nullable headers.
Positions are returned in the same reply as the records, and applied only after
the records have been emitted into the existing dataflow.

Kafka commits still report progress, not determine recovery. Losing a session
invalidates the consumer; the storage operator reports halting health and holds
capabilities while normal source restart machinery recreates the ingestion from
its durable frontier. No reconnect from the last in-memory poll position. Test
this end-to-end before relying on it.

The protocol is pull-based, uses one outstanding RPC per session, and batches
up to 4096 records or a target of 1 MiB (one record can exceed the target).
A 64 MiB serialized frame limit, 256 concurrent sessions and RPC timeouts are
prototype bounds, not production defaults. An oversized response fails the
session rather than silently dropping a record. This is not zero-copy.

## Test with Materialize's Kind/cloudtest harness

Use a normal Linux development machine with Docker (including buildx), Kind,
kubectl, the repository's Python environment, and a valid `MZ_CI_LICENSE_KEY`.
Use the repo's existing test harness rather than bootstrapping a separate
self-managed installation.

```sh
test/cloudtest/setup
test/cloudtest/pytest --kafka-io-pod -k test_kafka_io_pod -s
```

The fixture builds/acquires and loads the branch's fingerprinted `persistd`
image into Kind alongside the normal images. The executable is the Kafka I/O
worker, not a persist service. The name is temporary, to reuse an already
provisioned image repository. Never use or overwrite an existing released tag.
The test uses cloudtest's plaintext broker (`redpanda:9092`), which must be
reachable by both the worker and environmentd for purification. It deploys one
worker with the lab security context and NetworkPolicy, selects the remote path
in generated replica pods, verifies distinct records before and after a worker
outage, and checks source health during the outage.

For a manual run of the same fingerprinted image:

```sh
bin/mzimage acquire persistd
bin/mzimage spec persistd
```

The first command acquires/builds locally; the second shows the exact image
reference. The cloudtest fixture handles loading it into Kind. CI's ordinary
image build discovers the new mzbuild context. Its public-registry check
requires the image repository to be public in both Docker Hub and GHCR.
A dedicated PR-only ARM64 CI step runs this explicit cloudtest command,
separately from the default test suite.

Kind is useful for functionality, recovery, and scheduling. A stock Kind CNI
may not enforce NetworkPolicy, so this is not proof of network isolation.
For deployment and sizing below, use the actual ARM64 target and a CNI that
enforces policy.

## Run on Graviton

In an ordinary Materialize build environment on an ARM64 Linux machine:
```sh
cargo build --locked --release -p mz-kafka-util --bin persistd
# Build the modified clusterd (and compatible environmentd) via your normal
# Materialize development build/deployment workflow.
ctx=$(mktemp -d)
install -m 0555 target/release/persistd "$ctx/persistd"
# Ensure all runtime dynamic libraries from ldd are available in the image.
ldd "$ctx/persistd"
docker build -f misc/kafka-io-prototype/Dockerfile -t YOUR_REGISTRY/persistd:prototype-arm64 "$ctx"
docker push YOUR_REGISTRY/persistd:prototype-arm64
```

1. Use a dedicated development namespace with a plaintext Kafka deployment.
2. Edit `kubernetes.yaml`: image, broker list, Kafka and clusterd pod selectors,
   DNS labels/ports and ports of all advertised brokers. The broker list must
   exactly match the connection's comma-separated bootstrap list.
3. Verify the CNI enforces NetworkPolicy (including egress), and that no other
   policies grant broad access. Deploy with `kubectl -n LAB apply -f
   misc/kafka-io-prototype/kubernetes.yaml`.
4. In the modified test replica's **clusterd** process environment, set
   `MZ_KAFKA_IO_ENDPOINT=kafkad:19747`. Set the same variable on patched environmentd so the Kubernetes
   orchestrator copies it into newly generated clusterd pod templates. Existing
   replicas may need reconciliation/recreation. Direct edits to generated
   StatefulSets may be overwritten. Not a production configuration knob. Both reader and metadata
   fetcher take the new path. If the endpoint fails, there is no native fallback.
5. Run `source.td` with the usual testdrive harness, the same Kafka address,
   and the modified replica in cluster `quickstart` (or edit the cluster name).
   SQL is unchanged; environmentd still needs network access to Kafka for
   purification and validation.

Local alternative: run the worker with
```sh
MZ_KAFKA_IO_BROKERS=127.0.0.1:29092 cargo run --locked -p mz-kafka-util --bin persistd
# Use MZ_KAFKA_IO_ENDPOINT=127.0.0.1:19747 in the clusterd process.
```

Run the standalone integration test with a dedicated Kafka broker:
```sh
MZ_KAFKA_IO_TEST_BROKERS=127.0.0.1:29092 \
  cargo test --locked -p mz-kafka-util --test kafka_io -- --ignored --nocapture
```
This test creates a unique topic and group, exercises two partitions, headers,
null values, watermarks, Kafka offset commits, worker termination and reopening
from caller-provided durable offsets. It does not run Materialize dataflows.

## Evaluate sizing and recovery

Begin with 1 vCPU and 1 GiB of memory for one service pod. These are initial
experiment settings, not a recommendation. Compare the same source and Kafka
workload against native ingestion on each Graviton generation. Sweep 0.5, 1, 2,
and 4 vCPU; 0.5, 1, 2, and 4 GiB; 1, 8, and 64 partitions; and 1, 4, and 16
sources. Increase load progressively instead of running a full Cartesian sweep.
Include small (~100 B), typical (1 KiB), and large (100 KiB) payloads,
both compressible and incompressible, and live ingestion vs backfill.

Measure steady-state records/s and bytes/s, end-to-end p50/p99 visibility lag,
combined CPU-seconds/GiB (clusterd plus kafkad), RSS/working set, throttling,
cross-pod bytes, batch size, Kafka lag, and catch-up duration. Keep Kafka,
Materialize replica size and placement, and workload fixed. Compare same-node
and cross-node placement separately. A 1 GiB worker can be too small even for
a modest partition count because native consumers have independent prefetch
queues; do not estimate memory from RPC batch size alone. Also compare
aggregate resources, not just clusterd CPU.

While producing unique monotonically numbered records, delete the kafkad pod
and check the Materialize source recovers with exactly the expected row set
and no missing or duplicate sequence numbers. Repeat for network blackholes,
OOM/restart, a slow or stalled downstream, compaction/transactional offset gaps,
partition expansion, and worker restart during active backfill. Exercise both
a single and multiple worker replica. Compare source health/frontiers, Kafka
commit offsets, and resource metrics before and after. Stop if a frontier
advances past records that did not reach the dataflow.

## Isolation and remaining work

Only PLAINTEXT, direct connections, no custom librdkafka options, no SSH or
PrivateLink, no TLS/SASL, no external-address enforcement. The worker restricts
bootstrap and the options it will accept. It must run in a private test
namespace; the RPC is unauthenticated and unencrypted. NetworkPolicy is
necessary but does not itself establish caller identity, validate broker
advertisements, or guarantee isolation from the node or cloud metadata
service. Verify those paths independently. No K8s API token, host mounts,
cloud credentials, or database state in the worker. Use a separate runtime
class (e.g., gVisor if supported in the target ARM64 environment) as an
additional experiment, not a prerequisite.

Production work: authenticated, authorized and versioned RPC; safer bounded
decoding and resource accounting; per-connection credentials and lifecycle;
tunnel and DNS policy parity (including advertised addresses); real metrics and
backpressure; failure/restart tests; pod lifecycle and sizing model; removal of
native Kafka traffic from storage when all Kafka consumers/producers are moved.
A compromised worker can still lie about records and offsets. This prototype
limits the native execution boundary, not integrity against a Byzantine worker.

**Separate follow-up: environmentd.** Source purification in
`src/sql/src/pure.rs` uses Kafka to check topic existence, validate offsets,
and discover timestamp-to-offset mappings. Other connection validation and admin
paths also use librdkafka. Extend the worker with narrowly typed, bounded
metadata/purification operations, not a general librdkafka command API. Route
environmentd's Kafka connections through them, including all error and timeout
semantics, and only then remove its direct access to untrusted Kafka. This
prototype deliberately leaves that control-plane path and Kafka sinks native;
both still expose native code to external systems.
