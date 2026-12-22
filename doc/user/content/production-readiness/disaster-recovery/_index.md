---
title: "Disaster recovery"
description: "Choose a disaster recovery (DR) strategy for Materialize, recover faster, and test your plan, on Materialize Cloud or self-managed deployments."
disable_list: true
menu:
  main:
    name: "Disaster recovery"
    parent: "production-readiness"
    weight: 40
    identifier: "disaster-recovery"
aliases:
  - /manage/disaster-recovery/
  - /materialize-cloud/disaster-recovery/
---

The following outlines various disaster recovery (DR) strategies for
Materialize. The strategies apply to both Materialize Cloud and self-managed
deployments. What differs is who recovers the platform underneath. See [Platform
recovery by deployment](#platform-recovery-by-deployment).

## Level 1: Basic configuration (Intra-Region Recovery)

Because Materialize is deterministic and its infrastructure runs on Kubernetes,
basic Materialize configuration provides intra-region disaster recovery **as long
as**:

- Materialize can spin up a new pod somewhere in the region, and

- Object storage and the metadata database are available.

In such cases, your mean time to recovery is the **same as your compute
cluster's rehydration time**.

{{< annotation type="💡 Recommendation" >}}

When running with the basic configuration, we recommend that you track
your rehydration time to ensure that it is within an acceptable range for your
business' risk tolerance. To shorten it, see [Scale up to recover
faster](#scale-up-to-recover-faster).
{{</ annotation >}}

## Level 2:  Multi-replica clusters (High availability across AZs)

{{< note >}}
The hybrid strategy is available if your deployment uses a [three-tier or a
two-tier architecture](/clusters/operational-guidelines/).
{{</ note >}}

Materialize supports multi-replica clusters, allowing for distribution across
Availability Zones (AZs).

On **Materialize Cloud**:

{{% include-headless "/headless/multi-replica-az" %}}

On **self-managed deployments**, Materialize spreads a cluster's replicas across
the availability zones where suitable nodes are available, if:

- The operator's `operator.cloudProvider.type` Helm value is `aws`, `gcp`,
  `azure`, or `generic`. The Materialize Terraform modules set this for you. If
  you install with Helm directly, set it yourself, because the default, `local`,
  turns off zone spreading.

- Your node pools span at least two zones, and the nodes have the
  `topology.kubernetes.io/zone` label.

- The cluster size runs a single process per replica. In the default sizes, this
  is every size up to and including `3200cc`.

Multi-replica **compute clusters** and multi-replica **serving clusters**
(excluding sink clusters) with replicas distributed across AZs provide DR
resilience against: machine-level failures; rack and building-level outages; and
AZ level failures for those clusters:

- With multi-replica **compute clusters**, each replica performs the same work.

- With multi-replica **serving clusters** (excluding sink clusters), each
  replica processes the same queries.

As such, your compute and serving clusters will continue to serve up-to-date
data uninterrupted in the case of a replica failure.

{{< annotation type="💡 Cost and work capacity" >}}

{{% include-headless "/headless/cluster-replica-cost-capacity-notes" %}}

{{</ annotation >}}

If you require resilience beyond a single region, consider the Level 3 strategy.

## Level 3: A duplicate Materialize environment (Inter-region resilience)

{{< note >}}

{{% include-headless "/headless/regional-dr-infrastructure-as-code" %}}

{{</ note >}}

For region-level fault tolerance, you can choose to have a second Materialize
environment in another region. With this strategy:

- You avoid complicated cross-regional communication.

- You avoid state dependency checks and verifications.

- And, because Materialize is deterministic, as long as your upstream sources
can also be accessed from the second region, the two Materialize environments
can guarantee the same results.

{{< annotation type="💡 No strict transactional consistency between environments" >}}

This approach does <red>**not**</red> offer strict transactional consistency
across regions. However, as long as both regions are caught up, the results
should be within about a second of each other.

{{</ annotation >}}

The duplicate Materialize environment setup can be adapted into a more
cost-effective setup if your deployment uses a [three-tier or a two-tier
architecture](/clusters/operational-guidelines/). For details, see the [hybrid
variation](#hybrid-variation).

### Hybrid variation

{{< note >}}

- The hybrid strategy is available if your deployment uses a [three-tier or a
two-tier architecture](/clusters/operational-guidelines/).

- {{< include-md file="content/headless/regional-dr-infrastructure-as-code.md" >}}
{{</ note >}}

For a more cost-effective variation to the duplicate Materialize environment in
another region, you can choose a hybrid strategy where:

- Only the sources clusters are running in the second Materialize environment.

- The compute clusters are  provisioned **only** in the event of an incident.

When combined with a [multi-replica
approach](#level-2--multi-replica-clusters-high-availability-across-azs), you
have:

- Immediate failover during an AZ failure.

- Downtime equal to hydration time during intra-region failover.

## Scale up to recover faster

When recovery requires rebuilding state, a larger cluster can shorten it. What
to scale, and what limits you, depends on the failure:

| Failure | What takes time | What to scale |
|---------|-----------------|---------------|
| Replica, machine, or AZ failure | [Hydration](/fundamentals/concepts/hydration/) | The affected cluster, automatically with a burst replica or manually |
| Definite source error | [Snapshotting](/fundamentals/concepts/snapshotting/), then hydration of dependent objects | The source cluster manually, then the clusters that host dependent objects |

### Recover from a replica, machine, or AZ failure

After this type of failure, the replacement replica must hydrate its objects
before it can serve results. Hydration reads from Materialize's durable storage,
so scaling up a compute or serving cluster adds no load to your upstream
systems.

#### With burst hydration

If the cluster has an [autoscaling strategy](/clusters/autoscaling/),
Materialize automatically provisions a larger burst replica when the cluster has
un-hydrated objects, and removes it once a steady-size replica catches up.
Configure the strategy ahead of time so that recovery doesn't wait on an
operator:

```mzsql
ALTER CLUSTER serving SET (
    AUTO SCALING STRATEGY = (
        ON HYDRATION (HYDRATION SIZE = '800cc')
    )
);
```

Choose a `HYDRATION SIZE` that hydrates the cluster within your recovery time
objective (RTO).

#### Without burst hydration

If the cluster has no autoscaling strategy, scale it up manually:

```mzsql
ALTER CLUSTER serving SET (SIZE = '800cc');
```

Materialize provisions the larger replica alongside the existing one and retires
the existing one after the larger replica catches up. Once the cluster has
recovered, set `SIZE` back to its original value. See [Resizing
process](/sql/alter-cluster/#resizing-process).

#### When the burst replica isn't fast enough

If you need to recover faster than your burst replica allows, manually resize
the cluster to a size larger than its `HYDRATION SIZE`. The burst replica keeps
running during the resize.

The larger replica starts hydrating from the beginning, so resize early in the
recovery. If the burst replica is already close to finished, resizing might not
save time.

### Recover from a definite source error

A [definite error](/serve-results/source-stalls/#stalls-and-errors) means that a
source or table can't resume and must be recreated. For example, restoring a
PostgreSQL database to a point in time puts the entire source into this state.
Recreating the source takes a new snapshot of the upstream data, so the snapshot
becomes part of your recovery time.

Restarts and brief network interruptions don't normally require a new snapshot.
Some definite errors affect only individual tables. In that case, recreate only
those tables to limit the snapshot to their data.

#### Scale the source cluster for the snapshot

Set the size of the source cluster before you recreate the source. Burst
hydration doesn't speed up PostgreSQL, MySQL, or SQL Server snapshots.

A larger cluster has more workers. How that affects the snapshot depends on the
source:

| Source | Effect of a larger cluster | Upstream connections during the snapshot |
|--------|----------------------------|------------------------------------------|
| PostgreSQL | More workers read in parallel | About one per worker, plus a small number for coordination |
| MySQL | More workers read in parallel | Up to two per worker plus one during setup, then about one per worker |
| SQL Server | No added parallelism. A single worker reads all tables | Doesn't grow with cluster size |

For PostgreSQL and MySQL, more connections can pull data faster, but they also
put more load on the upstream database at once. The best size is the largest one
your upstream database can comfortably support, which might not be the largest
one available. An upstream database that is itself recovering from an incident
might have less capacity than usual.

For which tables can be split across workers, see [Snapshot
parallelism](/fundamentals/concepts/snapshotting/#parallelism).

#### Go directly to a size you have tested

Resizing the source cluster or running out of memory restarts the snapshot from
the beginning. Increasing the size one step at a time can therefore take longer
than the snapshot itself.

Start with a size that you have [tested](#test-your-recovery-plan). If you
haven't tested one, choose a size with substantially more memory than you expect
to need, within the limits of your upstream database. Scale back down after the
snapshot commits and the source catches up.

If you manage cluster sizes with Terraform or another tool, make the change there
too, or pause automated applies. Otherwise, an unrelated apply can revert the
size and restart the snapshot.

#### Check that the snapshot is progressing

A source can report `running` while its snapshot repeatedly fails and restarts.
During recovery, watch for:

- **Replica restarts** with the reason `oom-killed` in
  [`mz_internal.mz_cluster_replica_status_history`](/sql/system-catalog/mz_internal/#mz_cluster_replica_status_history).

- **Snapshot progress that resets or stops increasing.** See [Monitoring the
  snapshotting
  progress](/ingest-data/monitoring-data-ingestion/#monitoring-the-snapshotting-progress).

If the replica runs out of memory, don't wait for another attempt. Move to a size
with substantially more memory.

#### Scale the clusters for dependent objects

After you recreate the objects that depend on the source, they must hydrate. To
speed up this stage, use [burst hydration](#with-burst-hydration) or [scale up
manually](#without-burst-hydration).

### Test your recovery plan

Find the right sizes before you need them. For each source you might have to
recreate:

1. Decide how many concurrent snapshot connections your upstream database can
   support alongside its normal workload. Account for its connection limit, CPU,
   read throughput, and network capacity. If several sources share the database,
   count the connections of all sources that might snapshot at the same time.

1. Create a test source on clusters of different sizes, using a representative
   volume of data. Run the tests against an upstream database that is comparable
   to production, or during off-peak hours.

1. For each size, record the snapshot duration, the peak number of upstream
   connections, and the upstream load. For the metrics to watch, see [Is the
   upstream database
   overloaded?](/ingest-data/troubleshooting/#is-the-upstream-database-overloaded)

1. Choose the size that best balances snapshot duration against upstream load.

1. Measure how long the dependent objects take to hydrate at your burst size or
   manual recovery size. Add this to the snapshot duration, and compare the total
   to your RTO.

1. Record the source cluster size, the burst size, and the manual recovery size
   in your runbook.

## Platform recovery by deployment

The strategies above recover your clusters and sources. The platform underneath
includes Kubernetes, the metadata database, and object storage. Who recovers it
depends on your deployment.

### Materialize Cloud

Materialize operates and recovers the platform, and backs up core system state
and ingested data. You are responsible for your upstream systems, for redundant
network paths to Materialize, and for choosing a strategy that meets your
recovery objectives. See the [customer responsibility
model](/materialize-cloud/customer-responsibilities/).

### Self-managed deployments

You operate and recover the platform. In addition to choosing a strategy:

- **Back up Materialize's state.** Back up the metadata database, and turn on
  object versioning for the storage bucket before Materialize first starts. See
  [Backup and restore](/self-managed-deployments/backup-and-restore/).

- **Define recovery sizes ahead of time.** If you use [custom cluster
  sizes](/self-managed-deployments/appendix/appendix-cluster-sizes/#custom-cluster-sizes),
  you are responsible for testing that each one has enough CPU, memory, and swap
  for both hydration and steady state. Adding a size means changing your Helm
  configuration and rolling out your instance, so don't leave it for an incident.

- **Reserve capacity for recovery.** Burst replicas and larger sizes need nodes to
  run on. Confirm that your node pools, autoscaler limits, and cloud provider
  quotas can fit your recovery sizes alongside your running replicas, and that
  Kubernetes can schedule them.

- **Plan for the loss of a region.** A [duplicate
  environment](#level-3-a-duplicate-materialize-environment-inter-region-resilience)
  needs its own Kubernetes cluster, metadata database, and storage bucket in the
  second region.

- **Practice the full recovery.** Restore a backup and recover your largest
  clusters in a staging environment, so that your team has done it before an
  incident.

See the [customer responsibility
model](/self-managed-deployments/customer-responsibilities/) and [Operating
self-managed deployments](/production-readiness/self-managed-operations/).

## See also

- [Recovery characteristics (RPO and
  RTO)](/production-readiness/disaster-recovery/recovery-characteristics/)
