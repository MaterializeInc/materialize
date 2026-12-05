# S&S error semantics

<!--
Status: DRAFT. Sections marked TODO still need input.
-->

I propose that we move forward with a set of changes to error handling and
semantics in S&S.

1. Surface errors in sinks via an additional error topic.
2. Change the handling of errors in sources.
3. Update and refresh the healthcheck operator to behave in a more intuitive
   and sane manner.
4. Clarify whether Materialize will allow users to opt in to querying and/or
   continuing to progress MVs on errored collections.

## The Problem

Problems with the current error model:

- The healthcheck operator (which controls restarting/retrying of sources) is
  not very smart. Many things retry that shouldn't, things retry forever with
  no backoff, and naming is unintuitive.
- Sinks do not surface errors to their downstream targets at all. Users must
  log into Materialize and query the sink status to check. Nothing flags that
  data may be wrong, and at most the signal is that the sink stops updating.
- Emitting "definite-ish" errors at a reasonable timestamp that is consistent
  across replicas is hard.

In code, these show up as follows:

- The Kafka and Iceberg sinks ignore the error collection that `render_sink`
  hands them (`_err_collection` in `src/storage/src/sink/kafka.rs`). Errors
  raised by the sink's own operators only reach `mz_sink_status_history`.
  Upstream errors never move a sink into a bad state, so they do not show up
  in sink statuses either.
- The health operator (`src/storage/src/healthcheck.rs`) restarts a dataflow
  after a fixed `storage_suspend_and_restart_delay` (5s) whenever a worker
  reports a halting status. A restart stalls every table on the source for
  about five to seven seconds, which hurts freshness.

## Glossary

- **definite** (today): you can ascribe a timestamp in Materialize time
  deterministically. Two servers could come to the same conclusion.
- **transient** (today): not definite.
- **operational error**: anything that affects the operation of the dataflow,
  but not the data. This includes our new transient definition, but is
  broader.
  - **transient** (future/ideal): an error that likely should recover
    naturally, i.e. a network blip, or an upstream server we're reaching up to
    is temporarily overloaded.
  - **fatal**: an error that permanently makes the source/sink stalled. It
    cannot be fixed, you must recreate.
  - **"action required"**: an error that will not resolve on its own, but can
    be fixed with some intervention from a user, e.g. rotate certificates.
- **data errors**: errors associated with the data itself.
  - schema mismatch
  - decoding error
- **terminal errors**: errors that brick the source/sink. No recovery
  possible.
- **error scope**: blast radius of the error and what gets disabled by the
  error.
  - entire connection
  - whole source
  - single source table
  - individual row(s)
- **state collection**: a collection that makes definite-ish errors into
  definite errors.
- **stalled**: from a black box perspective, the source stops making any
  progress, regardless of what's happening internally.
- **error**: this is too philosophical to define.

NOTE: for the purposes of this doc, transient will mean "indefinite", as in it
cannot be associated with a specific timestamp.

TODO: "transient" is associated with whether a thing is temporary (how long it
can exist), not whether or not it is fixed. Consider renaming it to
"indeterminate" before the error enums are renamed.

## Success Criteria

1. Errors should be surfaced to their stakeholders, particularly when action
   is required.
2. Retrying should be as minimal as possible, only when there is a realistic
   chance that it will fix the issue.
3. Downstream objects should know about errors when necessary.
4. The blast radius of any given error should be as small as possible.
5. Errors should be visible during data access when the error is relevant to
   the data.

## Out of Scope

- **Querying errored collections.** We should add a setting Materialize-wide
  to allow users to opt into querying errored collections. This obviously
  requires wider buy-in and cooperation, but it seems like the desire is
  there. I don't see it as necessarily part of this proposal, but I do feel
  pretty strongly that we should do it. This design should account for it if
  it happens. See [Related work](#related-work).
- **Eventual give-up.** This probably isn't worth it. Continuing to retry has
  value even after very long outages, and sending the "give up" message isn't
  that important. Cloud provider outages have lasted 15 and 28 hours, and
  permanently failing every affected object would make recovery painful.
  Well-categorized failures that are known to be permanent are fatal and give
  up immediately.
- **Per-export retries.** This is not really possible within the bounds of
  the healthcheck operator, and would have to be solved in the source
  rendering itself, most likely. It is probably not necessary anyways, as
  anything that only affects one table/export is probably not retryable.
- **Stable error strings.** Errors must currently be byte-for-byte compatible
  across releases so they can be retracted. In this vision that only applies
  to non-fatal definite errors, but it is still kind of annoying. Error codes
  with a shared formatter would fix it, but are not planned here.
- **A state collection.** See
  [A world without state collection](#a-world-without-state-collection).
- **Including raw data in row-level errors.** That would need changes to the
  sources of errors across Materialize. Errors are emitted as they appear in
  collections today.

## Taxonomy of errors

| Error | Location | Definite/Transient | Recoverable | Scope |
|---|---|---|---|---|
| decoding error | sources | definite, has a transaction | yes | no |
| connection loss | source/sink | transient | yes | yes |
| schema error | source | definite (ish) | no | yes |
| schema error | sink | definite, kinda? | no | yes |
| fencing error (something else updated the target table/topic) | sink | transient | no (maybe?) | yes |
| encoding error | sink | definite | yes | no |
| input compacted beyond resume upper | source/sink | definite ish | no | yes |

Each source defines its own `TransientError` and `DefiniteError` enums. For
example, the Postgres source's `TransientError` includes
`MissingReplicationSlot`, `OvercompactedReplicationSlot`, `ReplicationEOF`,
and catch-all `SQLClient`, `PostgresError`, and `Generic` variants. Its
`DefiniteError` includes `TableTruncated`, `TableDropped`,
`PublicationDropped`, `InvalidReplicationSlot`, `InvalidTimelineId`,
`IncompatibleSchema`, and `CastError`. SQL Server has a much smaller set. The
catch-all variants hide very different failures (an auth failure and a
network blip both land in `SQLClient`), so categorizing them means looking
inside.

## Solution Proposal

### Part 1: Error categorization

1. Go through all source (and sink) errors.
2. Categorize each one.
3. Ensure that the corresponding handling behavior is set up for each error
   type.
4. Design so that expansion and adaptation of this system is simple.

The priority is a clear contract on what kind of error it is and what the
user must do.

One way to make expansion simple is to have each error enum implement a
classification trait with exhaustive `match` statements, so that adding a
variant fails to compile until someone categorizes it, and to derive the
handling behavior from the category in one place:

```rust
pub enum Persistence {
    Transient,
    ActionRequired,
    Fatal,
}

pub enum ErrorScope {
    Connection,
    Object,
    Export(GlobalId),
    Row,
}

pub trait ClassifiedError: std::error::Error {
    fn is_definite(&self) -> bool;
    fn persistence(&self) -> Persistence;
    fn scope(&self) -> ErrorScope;
    fn hint(&self) -> Option<String>;
}
```

### Part 2: Source errors

There are three main options that a source has when encountering an error:

1. Stall, and make no progress.
2. Emit an error into the dataflow, and continue to make "progress".
3. Emit an error into the dataflow, seal the export, and exit.

Which of these three choices is the best generally depends on the type of
error encountered, and there is an argument for using all three at different
times. Option 2 comes with a considerable challenge of assigning consistent,
coherent timestamps to the errors in cases where the error is not associated
with a specific timestamp in the upstream system.

With that in mind, we propose a system in which we lean on option 1 for any
ephemeral transient errors that can be expected to self-resolve relatively
quickly, use option 3 for any definite, fatal errors, as well as fatal
"transient" errors, and use option 2 only for non-fatal definite errors.
Non-fatal definite errors already have timestamps, so we avoid having to
solve the problem of definitizing non-fatal errors.

| Error | Behavior |
|---|---|
| Transient ephemeral | Stall |
| Transient actionable/long-lived | Stall |
| Transient fatal | Emit, seal the export, and exit |
| Definite fatal | Emit, seal the export, and exit |
| Definite non-fatal | Emit and continue |

#### Transient ephemeral errors

These are the short lived, non-data related errors that are likely to resolve
on their own within a reasonably short amount of time (i.e., seconds, not
minutes or hours). To handle these errors, it seems reasonable to stall and
make no progress until it can be resolved.

#### Transient actionable/long-lived errors

For indefinite errors that will not resolve without intervention, or that may
be expected to last a long time, we're faced with a product decision. If we
consider the state collection/definitizing option technically untenable
(which I do), then our options are either bricking the source and sealing the
export, meaning that recovery is impossible, or stalling indefinitely, so that
the source makes no progress until fixed, which will hold up progress of all
downstream objects.

Product's answer is to stall, since the user can fix the issue and the source
picks back up. If they'd rather give up, they can always drop it themselves,
but we can't undo a brick for them.

#### Transient and definite fatal errors

In the case of these errors, the source is bricked, and will never recover.
The clear choice here is to emit an error and seal the export. For definite
errors, this is trivial.

For transient errors, we will use a pattern that assumes that each replica
running the source will eventually encounter the error, which, although not
necessarily true for everything, is likely good enough.

The proposed plan is to attempt to emit an error to the dataflow when
encountering the error, and regardless of whether or not the commit succeeds,
the replica should attempt to seal the export and exit. Even if it loses the
"race" to commit or seal the export, eventually one replica, possibly the last
one standing, will be able to emit the error and seal the dataflow
successfully.

There isn't any restart for fatal errors. The replica tries to send out the
error and seal the export, then exits the dataflow for that export. There
shouldn't be any suspend or restart command coming from the healthcheck
operator, so the rest of the source keeps humming along. For example, if a
user drops one of five upstream tables of a Postgres source, we emit the error
and seal the export for that one table, and the other four keep replicating.
This matches what the source does for dropped tables today.

The error should not be emitted at the empty frontier, as any downstreams that
join on the source will never reach that error, making it invisible.

The main drawback here is that it is not guaranteed to write the error if only
one replica sees it, e.g. in the case of rapid `DROP ...; CREATE ...;`
statements. A duplicated error is probably acceptable, and much better than
missing the error.

TODO: decide whether a source should release upstream resources (replication
slots, for example) once all of its exports are sealed.

#### Definite non-fatal errors

For definite errors that are not completely fatal to the source's ability to
function, we can maintain the status quo of emitting an error to the dataflow,
and continuing to progress and read data as usual. This comes with the
downside that any downstreams cannot actually query the data within
Materialize, which should be addressed with a wider feature: some form of
`ignore_errors` setting on queries.

### Part 3: Healthcheck refactoring

Update and refresh the healthcheck operator to behave in a more intuitive and
sane manner:

1. **Metrics.** Implementing thorough Prometheus metrics for the healthcheck
   operator is a good option for alerting that requires minimal extra work to
   implement. The healthcheck operator could act as the overseer that receives
   all errors and records them as metrics. Customers would define alert
   criteria, with default recommendations from Materialize. Some alerting is
   needed on all errors, with the sink carrying only a small subset.
2. **Backoff.** Some sort of backoff makes sense. Today, some errors cause a
   "halting" `HealthStatusUpdate` that causes the healthcheck operator to
   restart the source/sink after 5s, going indefinitely if the error recurs.
   Retry with backoff, expose stall metrics, and give up at once only for
   truly permanent failures.
3. **Better naming.** `halting`, `Ceased`, and friends do not describe what
   happens. database-issues#7687 already tracks redesigning `Ceased`.
4. **More statuses.** Some errors are not "retryable", as in, they will not
   fix themselves, but the source/sink could still be recovered with some
   intervention (i.e. a permission failure or secret rotation in the
   upstream). These deserve a status that says so, and perhaps there should be
   some way to manually restart an errored object.
5. **The whole `should_halt` thing makes little sense.** The `halting_id`
   special case and the `should_halt` bit threaded through the operator go
   away. The existing TODO in `health_operator` already suggests giving an
   internal command sender directly to the places where the halt originates.

TODO: handling for definite errors that could be retracted?

TODO: investigate how a customer would want to wire up alerting for a stalled
source or sink, with field engineering.

### Part 4: Sink error interface

Sink errors should be visible in the downstream system being sunk to. Our
favored option is to create a separate error table/topic that we can write
errors to. This should be an option when creating a sink, to allow customers
to opt in or out.

#### Error criteria

Which errors should be surfaced in this way?

- all definite errors, fatal and non-fatal, such as divide by zero
- terminal transient errors

Errors that are read from the collection we're sinking should also be sunk.
That's presumably a slightly more straightforward process, albeit a fair
amount of work as it amounts to a separate dataflow.

Ephemeral transient errors are not emitted into the sink. It gets noisy, for
example Iceberg retries inside a long commit interval. Alerting and metrics
cover these instead. Some errors, like connection, DNS, and auth failures,
could not be written to the sink anyway.

#### Semantics

Append-only is probably the place to start. There are scenarios where we would
want to retract errors, but it does add complication. We could just make it
behave like append-only sinks in general, where negative diffs are just
written out as negative rather than as deletions, which is what we do for
Kafka sinks normally. That is somewhat appealing because it allows us to write
out ephemeral errors just as a signal that something is wrong, and then easily
retract them when the situation clears up.

#### Sink rendering

- The current sink rendering pipeline does not include errors in the
  `SinkBatchStream`. This may be somewhat tricky to fix.
- The healthcheck operator needs to be updated.
  - Many errors result in restart/retry or kill the dataflow immediately.
  - This would need to be changed so it waits for the error to be written to
    the sink before dying.
  - Errors can occur anywhere in sink rendering, but need to be placed into a
    "data stream".
  - Errors are not necessarily definite, and don't really have timestamps, so
    you can't necessarily make it a timely input.
- Do we just need to implement the "definite-ish" state collection for sinks,
  too? Or can we just write errors to the error table whenever we want, with
  no concern for timeliness? Sinks are assumed to be run on one replica, so
  arguably we can just have replicas send out the error and not worry too much
  about coordination.

#### Syntax

TODO: settle the option name. A possible shape:

```sql
CREATE SINK s FROM v
INTO KAFKA CONNECTION k (TOPIC 'data', ERROR TOPIC 'data-errors')
FORMAT JSON ENVELOPE DEBEZIUM;
```

Should there be a default for the option, or should we force a decision for
each sink?

#### Kafka

Schema:

- key: `mz-sink-<sink_global_id>` (same as progress topic)
- value: `(timestamp, error_message, error_type)`

Should the sink name be added to the value? Hold off until we have a strong
use case for it.

Overview:

- Create a new error topic.
  - Easy to do on existing sinks.
- Can be shared by all sinks, similar to the progress topic.
  - But, if we create individual error topics for each sink, it's easier to
    scan through for your relevant error.
  - There probably shouldn't be enough errors for that to be important.
- Can be written to in the same transaction as the main data write.
  TODO: confirm this.

Change to the progress topic (proposal, deferred):

- We could update the progress topic to include in the value an indicator that
  this unit of "progress" contains an error.
- This builds in an implicit caveat: "your sink's progress is tainted somehow,
  go check the error topic for details".
- But the progress topic contents are currently private (though some customers
  rely on them, see SS-580), and it's unclear this adds any value to users.
  Hold off until someone needs it.

#### Iceberg

Schema: `(sink_id, sink_name, sink_schema, timestamp, error_type,
error_message)`. `sink_schema` is only needed if we choose to have only one
error table.

- Create an error table in the Iceberg catalog.
- Options:
  - Create just one for the whole catalog.
    - We would create a `materialize` schema and put it there, likely.
    - This requires the `CREATE SCHEMA` permission in the catalog, which is
      not currently required per our docs.
  - Or create one per table.
    - Lives in the same schema as the table.
    - `<iceberg_sink_table_name>_errors`.
    - Slightly easier to join?
- Include some sort of tag in snapshot metadata: `sink_error: True`?
- Creating a view that joins the tables is possible depending on the Iceberg
  client the customer uses to access the Iceberg catalog.

Concerns:

- Iceberg does not have multi-table transactions, so there is no guarantee
  whatsoever that the error is there at read time. Some REST catalogs offer an
  optional multi-table commit endpoint, which may help.

#### Postgres

- Should look nearly identical to Iceberg.
- We can guarantee the writes happen in the same transaction.
- We can auto-create a view that joins the data table with the error table.

#### Alternatives considered

- **Mandatory error field.** Make all sinks have an error message field. All
  columns would have to be nullable, it complicates upsert, and it is nearly
  impossible to update existing sinks.
- **Errors in the progress topic/table/snapshot.** Semantically makes some
  sense, as errors are a form of "progress" update, but it requires different
  handling for each sink type and is tricky to upgrade.
- **A separate error target, but only for fatal errors.** A subset of the
  chosen option.
- **Don't emit errors to the customer system.** Rely on alerting, which the
  docs already recommend. Part 3 delivers this regardless.

## Alternatives

### State collection

A state collection is a way to definitize errors that we do not have a certain
timestamp for, but we feel should be definite, and should be emitted into the
dataflow.

When a source is running on multiple replicas, and an error is not associated
with a specific timestamp in the `FromTime` scope, you aren't able to
guarantee that the replicas will detect it at the same "tick", and thus it's
possible that it gets missed entirely due to the persist "race" between
replicas.

### A world without state collection

State collections aim to solve the problem of making indefinite errors
definite, and emitting them into the dataflow so that they are visible from
downstream objects when queried, including sinks.

However, they would introduce significant complexity, including another
continual feedback loop of sorts, similar to the upsert operator, that would
inevitably become tech debt.

**A. Persist `attempt_commit` API**

Create a new persist API that returns an `Error` when a replica tries to
commit, but has lost the "race" to commit that timestamp.

Attempt to simply assign a timestamp to these indefinite errors, and try to
commit it using this new persist API. If the commit fails, it should get an
error, causing that dataflow to exit. Given an arbitrary number of replicas,
assuming the indefinite error is one that should (eventually) occur in each
replica, we are guaranteed to eventually commit the error successfully, after
which we can gracefully exit, ideally causing all other replicas to exit as
well, to avoid duplicating the error. If the error does not occur in some
replica, then that replica can continue along happily, and the others will
restart.

This also requires the ability to have only specific replicas halt and restart
sources, TBD if that exists today.

**B. Avoid emitting the error into the dataflow**

Do all of these errors need to actually be definitized? Can we get away with
not publishing them via the dataflow?

Currently transient (and definite) errors are published via healthcheck and
the `mz_source_status_history` catalog collection. We could establish some
canonical location for these errors, and have some awareness in the
downstreams.

Setting up the infrastructure for downstreams to be aware of this error
collection is probably too hard, and would require significant buy-in from
other teams.

**C. Attempt to commit the error, seal the export, and exit** (chosen)

Similar to A, in this case, attempt to commit the error. It does not matter
whether or not the commit succeeds. Seal the export and exit afterward. Either
the commit/seal succeeds, and the error is published and the collection
closed, which is a success, or the dataflow exits on that replica without
writing anything, allowing other replicas to find the error and write it as
well.

The main drawback here is that it is not guaranteed to write the error if only
one replica sees it, e.g. in the case of rapid `DROP ...; CREATE ...;`
statements.

## Related work

We should add a setting Materialize-wide to allow users to opt into querying
errored collections, and/or continuing to progress MVs on them. This obviously
requires wider buy-in and cooperation, but it seems like the desire is there.
If it lands, definite non-fatal source errors become far less disruptive.

## Project breakdown

The three workstreams below are mostly independent, but error categorization
drives both the healthcheck actions and the sink error criteria. The
healthcheck work can start first, since its metrics and backoff are useful
with today's error types. The source behavior changes from Part 2 land as
part of categorization. The sink error interface depends on categorization to
know which errors to write, so it lands last.

### 1. Healthcheck refactoring

1. **Metrics**
   - Add per-object Prometheus metrics in the healthcheck operator, labeled by
     object ID and object type (source or sink): current status, time since
     last `Running`, restart count, current backoff delay, and error count by
     category.
   - Expose them through the existing customer-facing metrics endpoint.
   - Document recommended alert rules, for example a source stalled with an
     "action required" error for more than N minutes.
   - TODO: check with field engineering how customers want to wire up
     alerting for a stalled source or sink.
2. **Backoff**
   - Replace the fixed `storage_suspend_and_restart_delay` with exponential
     backoff with jitter.
   - Add dyncfgs for the initial delay and the maximum delay.
   - Reset the backoff once the object has been `Running` for a configurable
     interval.
   - Retry forever. Only errors categorized as fatal stop retrying.
3. **Better naming**
   - Rename the `HealthStatusUpdate` constructors and `StallAction` variants
     to say what happens to the dataflow (`halting` is really a restart
     request).
   - Redesign or remove `Ceased` as part of database-issues#7687.
4. **More statuses**
   - Distinguish "stalled, retrying" from "stalled, action required" from
     "failed, must recreate" in `mz_source_statuses` and `mz_sink_statuses`.
   - Make hints state the user action for action-required errors.
   - Decide whether users need a way to manually restart an errored object
     after fixing the cause, or whether backoff retries are enough.
   - Make upstream errors in a sink's input visible in the sink's status.
5. **The whole `should_halt` thing makes little sense**
   - Remove the `halting_id` special case and the halt flag threaded through
     the operator.
   - Derive the action (stall, restart, or nothing) from the error's
     category, not from the constructor the call site picked.
   - Give an internal command sender directly to the places where restarts
     originate, as the existing TODO in `health_operator` suggests.
6. **Testing**
   - Extend the `health_operator` unit tests to cover backoff and reset.
   - Add testdrive coverage for the new statuses.

### 2. Error categorization

1. **Go through all source (and sink) errors**
   - Inventory every error variant in the Postgres, MySQL, SQL Server, Kafka,
     load generator, and webhook sources, and the Kafka and Iceberg sinks.
   - Break down the catch-all variants (`Generic`, `SQLClient`,
     `PostgresError`, `SqlServer`, and similar) into the failures they
     actually carry, for example by SQLSTATE code for auth and permission
     failures.
2. **Categorize each one**
   - Assign definiteness, persistence (transient, action required, fatal),
     and scope (connection, source, export, row).
   - Review the inventory with product before any behavior changes.
3. **Ensure that the corresponding handling behavior is set up for each error
   type**
   - Transient errors stall and retry with backoff.
   - Definite non-fatal errors are emitted into the dataflow, as today.
   - Fatal errors are emitted, the affected exports are sealed, and the
     dataflow exits for those exports with no restart. Export-scoped fatal
     errors leave the other exports running.
   - Fatal errors are emitted at the current write timestamp, never at the
     empty frontier.
   - Decide whether a source releases upstream resources (replication slots,
     for example) once all of its exports are sealed.
   - Add tests for each source that inject a fatal error on multiple replicas
     and check that the error is written and the export is sealed.
4. **Design so that expansion and adaptation of this system is simple**
   - Introduce a shared classification trait that every source and sink error
     type implements with exhaustive matches, so a new variant fails to
     compile until it is categorized.
   - Compute the handling behavior from the category in one place.
   - Settle the "transient" versus "indeterminate" naming before renaming the
     error enums.

### 3. Sink error interface

1. **Write errors out to error topic/table**
   - Kafka: create the error topic, and write error records in the same
     transaction as the data at the same timestamp. Confirm that the
     transactional producer can write to the extra topic without changes to
     fencing.
   - Iceberg: create one error table per sink table in the same schema, and
     tag data snapshots that produced errors in their metadata. Commit the
     error snapshot before the data snapshot it describes.
   - Write records append-only, with negative diffs for retracted errors.
   - Write all definite errors and terminal transient errors. Do not write
     ephemeral transient errors.
2. **Add option in `CREATE SINK`**
   - Add the error topic or table option to Kafka and Iceberg sinks, behind a
     feature flag. TODO: ask product which default the flag should have.
   - Decide whether the option has a default or must be chosen for each sink.
   - Decide whether `ALTER SINK` can add an error target to an existing sink.
   - Record the error target in the catalog and surface it in
     `mz_kafka_sinks` and `mz_iceberg_sinks`.
   - Document the error target schema and how to join it with the data.
3. **Add capability to pipe errors in sink rendering into the dataflow**
   - Stop dropping the input's error collection in the Kafka and Iceberg
     `render_sink` implementations, and encode it alongside the data batches.
   - Route errors raised in the sink's own operators into a stream the error
     writer consumes, not only into health updates.
   - On a fatal error, write and commit the error record before reporting to
     the healthcheck operator and stopping.
4. **Testing**
   - Testdrive coverage for a sink over a view that divides by zero, checking
     both the error record and its retraction.
   - Platform checks that a sink with an error target survives restarts and
     upgrades.
