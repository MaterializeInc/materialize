---
title: "Query serving performance"
description: "Throughput and latency of indexed lookups in Materialize, and how they scale with environmentd CPUs."
menu:
  main:
    parent: "serve-results"
    weight: 80
    name: "Performance"
---

Materialize answers a query on an [indexed](/concepts/indexes/) view from
memory. For these queries, the CPU allocated to `environmentd` sets the ceiling
on queries per second (QPS): every query passes through `environmentd`, which
plans it and sends it to the cluster that holds the index. See [Understand the
query lifecycle](/serve-results/query-lifecycle/).

This page summarizes a benchmark of indexed point lookups. Use it to estimate
how many `environmentd` CPUs and connections your workload needs.

## Benchmark setup

| Setting | Value |
|---|---|
| Version | v26.53 (pre-release build, December 4, 2026) |
| Deployment | A Materialize Cloud staging environment in AWS us-east-1, with the client in the same region |
| Query | `SELECT * FROM v WHERE x = 5`, a single-row point lookup on an index on `v (x)` |
| Client | pgbench with prepared statements, closed loop: each connection waits for a reply before it sends the next query |
| Connections | 1 to 512, doubling at each step |
| `environmentd` CPUs | 1, 2, 4, 8, 16, 32 |
| Clusters | `50cc`, one per connection up to 32 |
| [Statement logging](/self-managed-deployments/query-history/) | Off, and sampling 99% of statements |
| Duration | 20 seconds per point, after a 5 second warmup |

All 120 points completed with zero errors. The clusters and the client stayed
below 20% CPU, so `environmentd` was the only component under strain.

## Throughput

Peak throughput roughly doubles with each doubling of `environmentd` CPUs.

| `environmentd` CPUs | Peak QPS, statement logging off | Peak QPS, statement logging on |
|--:|--:|--:|
| 1 | 1,321 | 1,267 |
| 2 | 2,881 | 2,752 |
| 4 | 5,936 | 5,630 |
| 8 | 11,334 | 10,700 |
| 16 | 23,256 | 21,622 |
| 32 | 37,419 | 36,105 |

Statement logging reduced peak throughput by 3.5% to 7%.

## Latency

With one connection, the median latency was 2.2 to 3.6 ms and the p99 was 2.6
to 5.4 ms, at every CPU count.

Latency stays at this floor while there are about two connections or fewer per
`environmentd` CPU. At two connections per CPU, the p99 was 3.8 to 6.6 ms at
every CPU count. For example, 32 CPUs served 21,683 QPS at 64 connections with a
p99 of 4.0 ms, with statement logging on.

Past the throughput ceiling, extra connections only queue. With 1 CPU and
statement logging on, the p99 grew from 4.7 ms at 2 connections to 766 ms at
512, while throughput stayed between 1,100 and 1,300 QPS from 8 connections
on. With 32 CPUs, throughput peaked at 128 connections and dropped by 10% to
13% at 256.

## Sizing guidance

- **Throughput:** plan on about 1,100 to 1,400 indexed lookups per second per
  `environmentd` CPU at peak, with statement logging on.
- **Latency:** for a p99 under about 5 ms, cap in-flight queries at about two
  per `environmentd` CPU. A [connection pool](/serve-results/connection-pooling/)
  is the simplest way to set the cap.
- **Scaling:** to raise the throughput ceiling, give `environmentd` more CPU. In
  Self-Managed deployments, set `environmentdResourceRequirements` in the
  Materialize custom resource. See [Check
  `environmentd`](/serve-results/troubleshooting/slow-queries/#check-environmentd).

These figures are a ceiling for simple lookups. Queries that compute joins or
aggregations at query time, return many rows, or cross a longer network path
take longer. To check how your queries run, see [Troubleshoot slow
queries](/serve-results/troubleshooting/slow-queries/).
