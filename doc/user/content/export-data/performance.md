---
title: "Sink performance"
description: "Measured throughput, scaling, and latency of Materialize sinks, with cluster sizing guidance."
menu:
  main:
    parent: sink
    name: "Performance"
    identifier: sink-performance
    weight: 75
---

This page lists measured performance for Materialize sinks. Use it to choose a
cluster size for a sink. Real workloads have wider rows, bursts, updates, and
deletes, so treat these figures as a starting point, not a guarantee.

## Iceberg sinks

A single [Iceberg sink](/export-data/iceberg/) on a `1600cc` cluster kept up
with **1.81 million rows per second (163.5 MB/s)**. From `200cc` up,
throughput scales with the CPUs of the sink's cluster, at about 5 to 7 MB/s per
CPU.
For the full methodology and results, see the [Iceberg sink performance
whitepaper](https://materialize.com/whitepapers/iceberg-sink-performance/).

### Maximum throughput by cluster size

The highest steady rate a single sink kept up with on each [cluster
size](/sql/create-cluster/#available-sizes). A sink keeps up when it finishes
each commit before the next commit interval ends. A sink that falls behind
loses no data, but its lag and memory use grow until the load drops.

![Bar chart of the highest write rate one Iceberg sink kept up with, by sink cluster size. Throughput rises from 2.1 MB/s on 25cc to 163.5 MB/s (1.81M rows per second) on 1600cc. Dashed outlines show the rate at which each size fell behind.](/images/export-data/iceberg-sink-throughput.svg)

| Sink cluster | CPUs | Rows per second kept up | MB/s | MB/s per CPU | Fell behind at |
|--------------|------|-------------------------|------|--------------|----------------|
| `25cc`       | 0.5  | 38,600 [^1]             | 2.1  | 4.2          | Not reached    |
| `50cc`       | 1    | 28,200 [^1] [^2]        | 1.6  | 1.6          | 55,600 rows/s  |
| `100cc`      | 2    | 84,100                  | 7.2  | 3.6          | 112,000 rows/s |
| `200cc`      | 4    | 224,000                 | 19.5 | 4.9          | 333,000 rows/s |
| `300cc`      | 6    | 334,000                 | 28.9 | 4.8          | 446,000 rows/s |
| `400cc`      | 8    | 447,000                 | 38.9 | 4.9          | 673,000 rows/s |
| `600cc`      | 12   | 899,000                 | 83.0 | 6.9          | 1.14M rows/s   |
| `800cc`      | 16   | 1.12M                   | 98.5 | 6.2          | 1.37M rows/s   |
| `1600cc`     | 31   | 1.81M                   | 163.5 | 5.3         | Not reached    |

Rows are about 90 bytes as committed to Iceberg. Each size's true limit lies
between the rate it kept up with and the rate at which it fell behind.


### Size a cluster for an Iceberg sink

- **Plan on about 5 MB/s per CPU** of sink cluster from `200cc` up. CPU cost
  per row is constant at every load, so divide your required write rate by
  5 MB/s to estimate the CPUs you need.
- **Size for your peak write rate**, not your average. A sink that falls
  behind holds its backlog in memory. In testing, an `800cc` sink used 8.8 GB
  while keeping up at 1.12M rows per second, and 32 GB while falling behind at
  1.37M.
- **Use `25cc` or `50cc` for small rates.** These sizes run a single worker and
  carry about 2 to 4 MB/s. They fall behind when commits slow down, before
  their CPU runs out.
- **Run the sink on its own cluster.** These figures are for a cluster that
  runs only the sink. Sources or views on the same cluster leave less CPU for the sink.
- **Keep the commit interval well above the commit time.** A sink whose
  commits take close to the full interval is close to falling behind. To
  track a running sink, see [Understand the lifecycle of a
  sink](/export-data/lifecycle-of-a-sink/).

### Latency and commit interval

With a 60 second `COMMIT INTERVAL`, a row written upstream became queryable in
Databricks in a median of 33 to 35 seconds on nearly every step. Latency is about half the commit
interval plus a few seconds, as long as each commit finishes within the
interval.

At about 2,000 rows per second, writing from AWS `us-east-1` to a Databricks
workspace on Azure, shorter intervals gave these latencies:

| Commit interval | Median latency | Maximum latency |
|-----------------|----------------|-----------------|
| `5s`            | 6.6 s          | 9.9 s           |
| `10s`           | 9.0 s          | 14.8 s          |
| `30s`           | 18.4 s         | 33.5 s          |

A `3s` interval fell behind, because each commit took about 3.4 seconds. All
throughput figures on this page were measured at a 60 second interval. For
production, use a commit interval of at least `1m`. See [Commit interval
tradeoffs](/sql/create-sink/iceberg/#commit-interval-tradeoffs).

### Test setup

| Setting           | Value |
|-------------------|-------|
| Materialize       | v26.43, Self-Managed on Amazon EKS |
| Destination       | Databricks Unity Catalog through its Iceberg REST catalog |
| Region            | AWS `us-east-2`, with the Databricks workspace and its S3 storage in the same region |
| Sink              | One Iceberg sink in append mode, `COMMIT INTERVAL = '60s'` |
| Upstream          | PostgreSQL 18 on Amazon RDS, through a [PostgreSQL source](/ingest-data/postgres/) |
| Load              | Upstream PostgreSQL supplied about 28,000 rows per second. To go higher, a materialized view emitted 1 to 64 copies of each row, each made distinct with a 32-character salt. The smallest sizes used plain rows with no copies. |
| Sink cluster      | Ran only the sink. The source and the copying view ran on separate clusters. |
| Duration per step | 10 minutes at a steady rate |

A sink "kept up" if the lag it added on top of its input grew by no more than
0.05 seconds per second over the step. Databricks was not the bottleneck in any
test: at 1.81M rows per second, each 60 second commit carried about 9.8 GB and
finished in a median of 27.5 seconds.

A second set of runs wrote from AWS `us-east-1` to a Databricks workspace on
Azure. CPU cost per row was the same, and throughput per CPU was similar, at
4.3 to 6.1 MB/s per CPU where measured to the limit. Commits took longer: at a
similar rate, `800cc` commits took a median of 40 seconds on Azure against 7
seconds on AWS. The two setups also differed in Materialize region and network
path.

[^1]: Measured with rows of about 55 bytes.

[^2]: Tested at only two rates, so this is a lower bound.
