# MZ.next Milestone 1: Durable Read Holds

There is an ongoing effort to determine the future architecture of Materialize.
Different names are used, but I will use _mz.next_ here. Details are still
open, but there is consensus on the broad direction which I would currently
summarize as:

> We make Materialize simpler to understand, simpler to operate, and more
> scalable along multiple dimensions by replacing coupling and direct
> communication protocols between components with more _durable configuration
> state_. While keeping ad-hoc protocols when required for performance.

The goal of this note is to propose a concrete first milestone, situate it
within current ongoing engineering/product efforts, and describe how it will
move us towards both the mz.next goals and improved zero-downtime upgrades.

The goal is _not_ to argue more broadly for the merit of the mz.next approach,
explain it, or lay out more milestones beyond an immediate next step that
moves us towards the desired long-term goals.

[TODO: insert link to broader mz.next design doc/proposal, we might not have
this yet, Frank is working on a doc, and we'll link here when that's ready]

## Current durable configuration state

Materialize stores the durable state of an environment in persist. For our
purposes here, we distinguish between user data and durable configuration
state. When a user is creating a table, the fact that the table exists, its
schema, what persist shard is backing it, these are durable configuration
state. The contents of the table itself are user data.

Today, we store durable configuration state in the catalog, which is itself a persist shard. But not all configuration state is durable right now.

An interesting distinction is that the since frontier of a collection is not
stored in the catalog, and neither are read holds[^read-holds]. Instead, the
catalog knows about dependencies between objects, which has implications for
required read holds, and the persist shard itself maintains a since frontier.
The adapter maintains in-memory data structure for deriving read holds and uses
that to drive forward the persist since.


[^read-holds]: A hold on the since of a collection. The overall since of a collection is the minimum across the holds.

## In-memory read holds and how we drive forward persist sinces

An `environmentd` has in-memory data structures for read holds that it
initializes on bootstrap and then maintains. It knows about dependencies
between objects, their write frontiers, how to derive read holds on
dependencies, and what read holds are required for keeping collections
queryable by users. From that, `environmentd` derives a "global" since for each
collection and then continually talks to persist to downgrade the since it
keeps to that.

This structure is re-derived on every bootstrap of `environmentd`, and has some
implications:

- The since in persist can trail the since that is required by the read holds,
  which is fine.
- When an `environmentd` bootstraps and re-derives the since for a collection,
  it could find that the persist since is already further ahead. In such cases
  we wouldn't know who messed up because we don't know what was derived as read
  holds by the previous `environmentd` in memory. And can't easily navigate out
  of that situation.

## Context: zero-downtime upgrades

In [zero-downtime
upgrades](20251219_zero_downtime_upgrades_physical_isolation_high_availability.md)
we explain both the current procedure and a future desired "true" zero-downtime
procedure.

The fact in there that is relevant here is that we bring up an `environmentd`
of the new version in read-only mode, alongside the currently running version.
That new-version `environmentd` has to re-derive read holds and sinces, and
then acquire a hold at persist as well. The way it currently does that is by
taking leased read handles, while the leader `environmentd` is responsible
for the one critical since handle per shard.


This again has some implications:

- The read-only `environmentd` re-derives read holds, which hopefully match up
  with what the leader `environmentd` does.
- Using leased read handles is fine-ish, but then there needs to be a protocol
  of handing over the critical handles when promoting the new version to be the
  leader. We currently do this by re-booting the new-version `environmentd` in
  read/write mode. Which caused on the order of 10s of seconds of downtime.
- The actual derived requirements in terms of read holds, for both
  `environmentd`s are not easily visible in durable configuration state.

## MZ.next Milestone 1: Durable read holds

Looking at this through the mz.next lens, we propose this solution: we record
durably, in the catalog shard, what different _participants_ (think adapters or
`environmentd`s for now) require as read holds.

The durably recorded read holds are the source of truth. From these we derive
an overall since of a collection and use it to drive forward the one critical
since handle in persist. A restarting `environmentd` of the same version can
pick up where the previous incarnation left off. And a new-version deployment
can record its read-hold requirements in durable state as well and we have a
global view of what is happening. So we move towards more decoupling by
removing direct communication between components about read holds they require.
Participants record read holds as data in the catalog, and each participant can
independently observe change to them and act on them.

We will still have coupling related to read holds between `environmentd` and
`clusterd`. Right now, the adapter in `environmentd` acquires read hold and
then downgrade them based on "exhaust" (frontier updates) from the cluster. As
future milestones, we will also remove this coupling, building on the basis
of making read holds durable and visible in the catalog.


This gives us a concrete, somewhat contained reason to finish building out the
catalog implications and subscription framework, which I believe is central to
achieving the decoupling we're after with mz.next. And it will enable us to
implement "true" zero-downtime upgrades.

I will expand on these in the following sections.

Linear: [Coordinate read holds across adapter instances](https://linear.app/materializeinc/project/adapter-multiple-adapter-instances-must-coordinate-in-maintaining-read-917b6f45a5e7)
([Horizontally Scalable Adapter](https://linear.app/materializeinc/initiative/horizontally-scalable-adapter-aka-true-zero-downtime-upgrades-77102c2d4b7f)).

## Prerequisite: Enable concurrent catalog writers and subscribers

Currently, the adapter sequences durable catalog changes like this (simplified):

```
fn sequence_ddl(ddl) -> Result {
  let catalog_changes = prepare_durable_txn(ddl)
  let in_memory_changes = prepare_in_memory_changes(ddl)
  let controller_changes = prepare_controller_changes(ddl)

  // Will error on concurrent change to the catalog!
  durable_catalog.commit(catalog_changes)?

  in_memory_catalog.update(in_memory_changes)
  controllers.apply_changes(controller_changes)
}
```

This assumes that there is only one active writer of catalog state (the
leader), and the `commit` fails when it notices any unexpected catalog changes
(the persist upper moved). This comes from the assumption (that we baked in
early in Materialize's lifetime) that there is only one active writer of
catalog state. When bootstrapping, `environmentd` will read a snapshot of the
catalog into memory, parse, and build up in-memory representations of it.
Sequencing DDL then means applying changes to the catalog and then updating the
in-memory data structures and messaging the controllers to effect changes when
needed.

Here, we're proposing that read holds be the first thing that we allow multiple
`environmentd` instances to update concurrently, but in order to do that simple
first step, we need to build out the generic machinery that will allow
concurrent writers of catalog state.

Luckily, we have gotten started on implementing this quite a while ago but have
so far not finished it. The idea is that adapters stop minting changes to
in-memory state and controller commands as they are preparing durable catalog
changes. Instead, durable state comes first, and then the _catalog
implications_ are derived from that.

With this, the adapters sequence catalog changes like this (simplified):

```
fn sequence_ddl(ddl) -> Result {
  loop {
    let catalog_changes = prepare_durable_txn(ddl)
    let (committed_changes, concurrent_update) = durable_catalog.commit(catalog_changes)

    if concurrent_update {
      self.sync_to_catalog()
      continue
    }

    let in_memory_changes = derive_catalog_implications(committed_changes)
    let controller_changes = derive_controller_implications(committed_changes)

    in_memory_catalog.update(in_memory_changes)
    controllers.apply_changes(controller_changes)

    break
  }
}
```

This will make it so we can keep participants in sync with the durable catalog,
both when it itself is making those changes and when another writer applies
changes. Adapters subscribe to catalog changes and derive implications the same
way they derive them when writing down durable catalog changes.

Note that we already have quite a bit of durable configuration state today.
It's just that `environmentd` is the only component that knows how to interpret
it, and then tells other components what to do.

It's worth dwelling on this one! I think the catalog implications/subscriber
work is a central part of how we achieve the decoupling that we want to do as
part of mz.next.

Once we derive all implications from durable catalog changes, it doesn't matter
anymore who made those changes. And once we can subscribe to catalog changes it
doesn't matter anymore where we derive and enact those implications. We can do
it in the same process that made the changes, in another instance of the same
process, or in an entirely different component of the system.

In other words, we can start decoupling components while they still live
in the same process.

We have large parts of the catalog subscriber/[catalog implications](../guide-adapter.md#catalog-changes-and-their-implications) framework
work in place, but there remains a substantial bit of work to do (Linear):

- [Derive implications from catalog changes](https://linear.app/materializeinc/project/adapter-derive-implications-from-catalog-changes-4dad87428ac3)
- [Subscribe to catalog changes and act on them](https://linear.app/materializeinc/project/adapter-subscribe-to-catalog-changes-and-act-on-them-c9d3127b960d)
- [Allow concurrent writers of durable catalog state](https://linear.app/materializeinc/project/adapter-allow-concurrent-writers-of-durable-catalog-state-1f9c5d1bdcb3)

## Prerequisite: Forward/Backward compatibility for the catalog, AKA allow different versions to work with the catalog

Currently, when a new-version `environmentd` takes over writing to the catalog,
as the leader, it writes a version update fence to the catalog and potentially
applies migrations that change the schema in ways that older versions cannot
read. The solution we have in mind for this is to separate catalog version from
writer version, and to delay schema changes/migrations until all participants
in the catalog are of a sufficient version. The details of this are in
[Catalog Version Gating](20251219_zero_downtime_upgrades_physical_isolation_high_availability.md#catalog-version-gating).
[Also TODO, maybe copy over text from there or massage before].

Linear: [Allow multiple versions to interact with the catalog](https://linear.app/materializeinc/project/adapter-allow-multiple-versions-to-interact-with-the-catalog-7e7af8db119d).

## User-facing outcome: "True" zero-downtime upgrades

With the prerequisites and durable read-holds in place, it will be possible,
with a bit of elbow grease, to implement "true" zero-downtime upgrades, where
we don't have to restart a new-version `environmentd` when it takes over as
leader.

A sketch of it is that the new version subscribes to catalog changes and
applies the implications, _and_ participates actively, as a writer, for
acquiring read holds. It delays migrations while the old version is still
running and active in the catalog. And at an opportune time, orchestration can
cut traffic over to the new version without downtime, then eventually retire
the old version, and then we apply any required migrations and version bumps to
the catalog.

## Future Milestones

After the proposed changes, we can branch out to more Milestones towards the
full mz.next idea.

Keeping in mind one of the goals of mz.next is to decouple components by
removing direct protocols in between them and instead using more durable state
where possible. The catalog implications/catalog subscriber work enables a next
milestone where we decouple `environmentd` from clusters by replacing the
direct compute/storage protocols with durable state.

With the catalog implications work fully in place, the "control loop" for
driving around clusters looks like this (simplified):

```
fn sequence_ddl(ddl) -> Result {
  let catalog_changes = prepare_durable_txn(ddl)

  // leaving out the whole concurrent changes machinery ...
  let committed_changes= durable_catalog.commit(catalog_changes)
  let controller_changes = derive_controller_implications(committed_changes)

  controllers.apply_changes(controller_changes)
}

```

Where the current controllers are a component that sits in `environmentd` and
has a protocol for talking to `clusterd`.

Instead, the work in the adapter should look like this:

```
fn sequence_ddl(ddl) -> Result {
  let catalog_changes = prepare_durable_txn(ddl)
  durable_catalog.commit(catalog_changes)
}

```

While `clusterd` itself runs a loop that looks like this:

```
fn worker_loop() -> Result {
  loop {
    ...

    let catalog_changes = sync_to_catalog_changes()
    let changes = derive_implications(catalog_changes);
    worker.apply_implications(changes)

    ...
  }
}
```

This removes a number of complex moments in the stateful protocol between
adapters (via controllers) and clusters. Each component is responsible for its
"side" of the contract. Adapters write down desired state, clusters enact it.
But also clusters can actively participate, for example, by downgrading read
holds that they require for their computation.

As a for instance, the `AllowCompaction` commands that we send to clusters
today are derived from read holds (and other state). With durable read holds we
have made (part of) the state from which we derive these commands durable.

## Open Questions

Should we make "true" zero-downtime upgrades the first milestone or only the
durable read holds change? All the prerequisites and the durable read holds
changes are internal architectural changes, not visible to users. So we might
want to aim higher and make "true" zero-downtime upgrades the first milestone.
