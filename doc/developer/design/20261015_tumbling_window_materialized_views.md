# Tumbling-window materialized views

- Associated:
  - Continual tasks, removed in #35967 (design history in 9d0a7c3c6f^)
  - Recorders design, #36909 (closed), and `CHANGES` table function, #36869 (closed)
  - `doc/developer/design/20210426_temporal_filters.md`
  - `doc/developer/design/20231027_refresh_mvs.md`

We propose a way to define a materialized view over fixed time windows whose
results become final when a window is over. A new table function,
`TUMBLE ... PER PANE`, assigns the rows of an input to windows and evaluates a
query once per window. The view keeps the result of an open window up to date.
When the window closes, the result is frozen: it never changes again, costs no
memory, and is not recomputed on restart.

The feature needs no new operator. It lowers onto a temporal filter, a lateral
join, and one filter in the materialized view sink.

## The Problem

Users want to bucket a stream into fixed, non-overlapping time windows on an
event-time column and compute a transformation per window. Once a window is
over, its result should be final.

Usage-based billing is a typical case. Usage is priced per hour against the
account's plan and the price book. Customers want to see the current hour's
charge as it accrues. Once the hour is over, its invoice line must not move
when prices change, plans change, or accounts are deleted.

Materialize can approximate this today with the "periodically emit results"
pattern in `doc/user/content/transform-data/patterns/temporal-filters.md`,
which bins rows with `date_bin` and gates them with `mz_now()` predicates. The
pattern falls short in three ways, and all three have the same cause: a
materialized view is a function of the _current_ contents of its inputs.

1. **Closed windows are recomputed.** On every rehydration, the sink recomputes
   the full contents of the view and compares them against the output shard.
   That includes every window that closed long ago.
2. **Input history must be retained.** Because closed windows must stay
   recomputable, the inputs must keep the data for every window ever emitted,
   and the temporal filter must keep admitting it.
3. **Closed windows are not final.** A late CDC update or delete for a past
   window revises that window's result.

## Success Criteria

- A user can define a materialized view over a tumbling window on an
  event-time column, with an arbitrary SQL transformation applied per window.
- The result for an open window updates eagerly as inputs change, including
  updates and retractions.
- When a window closes, its result is frozen. Later input changes do not affect
  it.
- When a window closes, the dataflow releases all internal state for it.
- On restart, closed windows are not recomputed, and the input history backing
  them does not need to be retained.
- On creation, the view computes all past windows from the inputs' current
  contents.
- Users can tolerate ingestion lag by delaying when windows close.
- The output is a deterministic function of the input's history and the view's
  definition, so that replicas agree and read-only (0dt) environments hydrate
  without coordination.

## Out of Scope

- **Late data beyond the close delay.** A row that arrives after its window
  closed is dropped. We do not add side outputs or metrics for dropped rows.
- **Output retention.** Closed windows accumulate in the output indefinitely.
- **Other window types.** Hopping windows are likely a straightforward
  extension, and should follow `date_bin_hopping` and Flink's `HOP` for naming
  and argument order. Session windows close on data, not on time, and are not
  addressed.
- **Calendar windows.** `SIZE` is a fixed duration. Months, years, and
  DST-aware days are not supported, matching `date_bin`.
- **User DML on the output.** The output is owned by the view's sink.
- **Windowed objects other than materialized views.** Frozen results must be
  durable, so the construct is only valid in `CREATE MATERIALIZED VIEW`.

## Background

### The self-correcting sink

A materialized view's dataflow ends in a sink that writes to a persist shard.
The sink is _self-correcting_. It holds two collections: _desired_, the
contents the dataflow computes, and _persist_, the contents it reads back from
the shard. It continually writes the difference between the two, the
_correction_, so that the shard converges to desired
(`src/compute/src/sink/materialized_view.rs`).

When a dataflow restarts, desired is recomputed in full from the inputs at the
dataflow's as-of. This is why a materialized view can only ever show a
function of its inputs' current contents, and why the three problems above
exist.

### Temporal filters

A predicate of the form `mz_now() < expr` is a _temporal filter_. It gives a
row an upper bound in time: the dataflow emits the row when it arrives and
retracts it at the bound. A row that arrives at or after its bound is never
emitted. Downstream operators see the retraction and drop the row's state.

### The initial as-of

Every materialized view records the time its output starts at, its _initial
as-of_, as the `AS OF` in its `create_sql`. The value never changes for the
lifetime of the view and survives restarts.

### Replacement materialized views

A [replacement materialized view](20251111_replacement_materialized_views.md)
stages a new definition for an existing view. It hydrates in read-only mode
and, when applied, takes over writing to the target's shard.

### Earlier efforts

Two earlier efforts attacked the broader problem of writing results down and
never recomputing them.

- _Continual tasks_ ran a SQL body whenever an input changed and wrote its
  output once. They were removed after stalling on consistency problems caused
  by reading inputs at `T-1` and references at `T`.
- _Recorders_ proposed recording non-deterministic decisions into a
  user-writable table. They depended on an OCC commit path through txn-wal
  that was never built.

Both targeted a more general problem than this one. The recorders design
lists tumbling-window finalization as a use case.

## Terminology

We use these terms and symbols throughout.

| Term | Meaning |
|------|---------|
| _pane_ | One window of the tumbling window, and the input rows that fall in it. |
| `s_p`, `e_p` | The inclusive start and exclusive end of pane `p`, in event time. |
| `C_p` | The _close time_ of pane `p`: `e_p` plus the close delay, as an `mz_timestamp`. |
| _open_, _closed_ | A pane is open at time `t` if `t < C_p`, and closed otherwise. |
| _frozen_ | A row is frozen once the sink no longer changes it. |
| `I` | The view's initial as-of. |
| `A` | The as-of of a dataflow, which differs from `I` after a restart. |
| `U` | The upper of the output shard. |

## Overview

Every output row carries the start of its pane in its first column. From that
column alone, anyone holding the row can compute when its pane closes:

```
close time = pane start + SIZE + CLOSE DELAY
```

The whole design is one rule built on that close time.

> A row exists in the dataflow until its pane closes. After that the dataflow
> forgets the row, and the sink leaves the copy in the shard alone.

We call this rule the _freeze predicate_. It is applied in three places.

1. **In the dataflow.** The rule is a temporal filter on the view's output.
   When a pane closes, the filter retracts the pane's rows, and the dataflow
   drops the pane's state.
2. **In the sink's read-back.** The sink applies the same filter to the rows
   it reads back from the shard. When a pane closes, the read-back retracts
   the pane too. Desired and persist now agree that the pane is gone, so the
   sink has nothing to correct and writes nothing. The rows stay in the shard.
3. **In the sink's writes.** The sink never writes an update for a pane that
   has already closed.

The result is that the dataflow forgets a closed pane while the shard keeps
it. Readers of the view see no change when a pane closes.

The remaining sections describe the SQL surface, the semantics, and then each
piece of the mechanism in detail.

## SQL surface

The surface is a polymorphic table function (PTF), the construct that
SQL:2016 added to ISO/IEC 9075-2. A PTF takes table arguments (`TABLE t`),
descriptor arguments (`DESCRIPTOR(...)`), and scalar arguments. Flink's
windowing table-valued functions follow this form.

We extend the form with a `PER PANE` body: a query that is evaluated once per
pane, over that pane's rows. Standard PTFs have no inline body, so `PER PANE`
is a Materialize extension.

```sql
CREATE MATERIALIZED VIEW hourly_invoice_lines AS
SELECT hour_start, closes_at, account_id, plan, credits, charge
FROM TUMBLE(
  TABLE usage_events AS u,
  DESCRIPTOR(occurred_at),
  SIZE => INTERVAL '1 hour',
  CLOSE DELAY => INTERVAL '5 minutes'
) AS w
PER PANE (
  SELECT
    w.start AS hour_start,
    w.close AS closes_at,
    u.account_id,
    a.plan,
    sum(u.credits) AS credits,
    sum(u.credits) * p.price_per_credit AS charge
  FROM u
  LEFT JOIN accounts a ON a.id = u.account_id
  LEFT JOIN price_book p ON p.plan = a.plan
  GROUP BY u.account_id, a.plan, p.price_per_credit
);
```

### Arguments

- `TABLE <relation> [AS <alias>]`: the windowed input.
- `DESCRIPTOR(<column>)`: the event-time column, of type `timestamp` or
  `timestamptz`. A descriptor names a column of the table argument. A plain
  column reference would not work, because the columns of `usage_events` are
  not in scope in the argument list that introduces it.
- `SIZE`: the pane length.
- `OFFSET` (optional, default zero): shifts pane boundaries away from the Unix
  epoch, so that daily panes can align to a fixed UTC offset.
- `CLOSE DELAY` (optional, default zero): delays each pane's close, so that
  rows arriving shortly after the pane's end are still included.

`SIZE`, `OFFSET`, and `CLOSE DELAY` are fixed durations of a whole number of
milliseconds.

`=>` named arguments, `TABLE` arguments, and `DESCRIPTOR` are new grammar for
Materialize. PostgreSQL implements none of the standard's PTF syntax. Users
coming from Flink will recognize the `TUMBLE(TABLE t, DESCRIPTOR(ts), ...)`
shape. `CLOSE DELAY` is a two-keyword argument name, so `TUMBLE`'s argument
names are parsed as keywords, not identifiers.

### Names in scope

The construct introduces two names. Both are visible only inside the
`PER PANE` body.

**The pane**, here `u`, is the alias of the table argument. It names the rows
of the input that fall in exactly one pane.

- The body never sees rows of other panes. Per-pane evaluation is a scoping
  rule, not something the optimizer has to infer from a
  `GROUP BY window_start`.
- Without an alias, the pane takes the input's name. `TABLE usage_events`
  binds the pane as `usage_events` inside the body.
- The pane shadows catalog objects of the same name, the way a CTE name does.
  A schema-qualified reference reaches the catalog object, which means reading
  the whole input, not the pane.

**The window**, here `w`, is the alias of the `TUMBLE` call. It is a one-row
binding with three fields:

- `start`, the pane's inclusive lower bound,
- `end`, its exclusive upper bound,
- `close`, which is `end + CLOSE DELAY`, the time the pane freezes.

`start` and `end` have the type of the event-time column. Without an alias,
the window takes the function's name, `tumble`, following PostgreSQL's naming
of unaliased table functions.

The window's fields live in their own namespace, so they cannot collide with
columns of the input. The body reads the pane's bounds without recomputing
`date_bin` and risking a mismatch with the pane assignment. Inside the body,
`w` is an outer reference that is constant for one pane's evaluation. A
grouped body therefore uses `w.start` without listing it in `GROUP BY`, like
any correlated column in a `LATERAL` subquery.

The table function adds no columns of its own. Pane bounds enter the output
only where the body projects them.

### The pane column

The sink has to know which pane every output row belongs to, both for rows it
computes and for rows it reads back from the shard. We therefore require:

> The body's first output column must be the window's start, `w.start`, under
> any name the user chooses.

That column is the view's _pane column_. The sink derives each row's close
time from it. Putting it first also clusters the shard by pane, which the
read-back exploits, see [Restart](#restart).

The planner checks the planned body, not its text. The first column must be
the window's `start` passed through unchanged. Two things that look right but
are not get rejected:

- A relation in the body that is named like the window shadows `w.start`.
- An expression over `w.start`, such as a cast, is a different value.

The check follows the column through non-recursive CTEs in the body. Each
branch of a set operation in the body must start with the window's start.

### Restrictions on the enclosing query

The query around `TUMBLE ... PER PANE` may only project and filter row by row,
and must keep the pane column unchanged as its first output column. It may
rename columns and compute new ones from a row. Joins, aggregates, `DISTINCT`,
`LIMIT`, and window functions belong inside the body.

Anything else would combine rows of different panes, or move another value
into the first column. A view contains at most one `TUMBLE`.

## Semantics

Pane boundaries are at `k * SIZE + OFFSET` for integer `k`. Pane `p` covers
the half-open event-time interval `[s_p, e_p)`. `timestamp` values are
interpreted as UTC, consistent with existing `mz_now()` comparisons.

The close time of pane `p` is

```
C_p = (e_p + CLOSE DELAY) as mz_timestamp
```

Because `SIZE`, `OFFSET`, and `CLOSE DELAY` are whole milliseconds, `C_p` is
exact. Pane membership uses the full microsecond precision of the event time,
so a row at `e_p - 1µs` belongs to `p`.

Panes close on `mz_now()`, the time at which Materialize ingested the data.
They do not close on a watermark derived from event times. The close delay
covers the gap between event time and ingestion time.

Let `f` be the per-pane transformation. The contents of the view at time `t`
are the union over all panes of:

- `f(rows of p in input AS OF t)` if `t < C_p`, the pane is open.
- `f(rows of p in input AS OF C_p - 1)` if `t >= C_p`, the pane is closed.

The view is a function of the input's _history_, not of its current contents.
A plain query over the same inputs will not match the view for closed panes.
This departure from ordinary materialized views is what requires closed panes
to live in persist.

### What users need to know

- **Changes after close are dropped, including halves of moves.** If an upsert
  moves a row from a closed pane to an open one, the insertion into the open
  pane is counted and the retraction from the closed pane is dropped.
- **Panes exist only while they have rows.** A pane without rows produces no
  output. `PER PANE (SELECT count(*) FROM u)` yields no row for an hour
  without events, where standard SQL would yield `0`.

### Lifecycle

**Create.** All panes that closed before `I` are computed from `input AS OF I`
and written at `I`. Backfilled panes are not a replay of history. They include
rows that would have been late, use references as of `I`, and omit rows
deleted before `I`. Rows with a `NULL` event time belong to no pane and are
dropped.

**Replace.** Replacements apply going forward. Closed panes keep the results
produced by the body that was live when they closed. Open panes are corrected
to the replacement's body when it is applied. We reject a replacement that
changes `SIZE`, `OFFSET`, `CLOSE DELAY`, the windowed input, or the event-time
column, and one that adds or removes freezing.

**Drop and recreate.** The output is the only copy of closed panes once input
history compacts. Dropping the view loses it. Recreating backfills from the
inputs' current contents, which can differ from the dropped view's closed
panes. Users who need durable history should sink final panes elsewhere.

## The freeze predicate

### The rule

A row of pane `p` is visible while

```
mz_now() < C_p
```

Take the hourly example with a five minute close delay. The pane that starts
at 10:00 ends at 11:00 and closes at 11:05.

| Time | Dataflow | Shard |
|------|----------|-------|
| 10:20, a usage event arrives | The row for the 10:00 pane appears. | The sink writes the row. |
| 10:40, another event arrives | The row is updated. | The sink writes the update. |
| 11:05, the pane closes | The row is retracted. The pane's state is dropped. | Nothing is written. The row stays as it was just before the close. |
| 11:30, a late event arrives | The event is past its pane's close, so it is ignored. | Nothing is written. |

### Panes that closed before the view was created

The rule above has a gap. A pane that closed before the view's initial as-of
`I` is never visible, so the dataflow would never produce it and the sink
would never write it. A new view would start without any history.

We close the gap by giving such a pane exactly one instant, `I`, at which it
is visible. The sink writes it at `I`, and it is frozen right after. This is
the backfill.

Both cases fit in one expression, which we call the row's _freeze time_:

```
freeze time = greatest(C_p, I + 1)
```

| Pane | Freeze time | Visible |
|------|-------------|---------|
| Closes after `I` | `C_p` | From when its first row arrives until it closes. |
| Closed at or before `I` | `I + 1` | At `I` only. |

The freeze predicate in full is `mz_now() < freeze time`.

### Properties

The rest of the design relies on three properties of the predicate.

- **It is an ordinary temporal filter.** The optimizer, the renderer, and
  persist filter pushdown handle it without changes.
- **It is computed from the row alone.** The dataflow and the sink evaluate
  the same expression on the same output row, so they always agree on when a
  row freezes. If they disagreed, the sink would see the dataflow retract a
  row before the read-back does, and delete it from the shard.
- **It never changes.** It depends only on `I` and the view's definition. In
  particular it does not depend on the as-of a dataflow happens to be rendered
  at, which the controller moves forward for reconnecting and newly added
  replicas. A predicate that read the render as-of would reopen panes on
  those replicas.

## The dataflow

### Lowering the body

Several panes can be open at once, for example panes still inside their close
delay, or panes for future-dated events. We lower the body as a lateral join
over the distinct open panes. The pane binding is planned like a CTE.

Let `filtered` be the input with each row's pane start, without rows whose
event time is `NULL`. The construct lowers to:

```sql
(SELECT DISTINCT
   window_start AS start,
   window_end AS "end",
   window_end + <close delay> AS close
 FROM filtered) AS w,
LATERAL (
  <body>
  WITH <alias> AS (
    SELECT <input columns> FROM filtered WHERE window_start = w.start
  )
)
```

The window binding is the left side of the `LATERAL` join, so `w.start`,
`w.end`, and `w.close` in the body are correlated references to the values
the pane was assigned.

Decorrelation lifts the pane key through the body. A grouped body plans to a
single `Reduce` keyed by the pane start, identical to a hand-written
`GROUP BY date_bin(...)`. Two body shapes keep a join back to the distinct
panes, see the [productionization backlog](#productionization-backlog).

### The input-side filter

The materialized view optimizer filters the lowered output by the freeze
predicate before local optimization. Local optimization pushes the filter to
the inputs, below any `Reduce` and into the source read.

The filter emits each input row when it arrives and retracts it at its freeze
time. The retraction flows through the body, and arrangements drop the pane's
state once their frontier passes `C_p`.

This filter is what releases a closed pane's state. Correctness does not
depend on it: the sink alone drops every change to a closed pane.

## The sink

Left unchanged, the self-correcting sink would see the retraction of pane `p`
at `C_p` and delete the pane from the output. The sink does two things to
prevent that.

1. **Filter the read-back.** The sink applies the freeze predicate to the rows
   it reads back from the shard, before they enter the correction buffer.
   Desired already satisfies the predicate, because the optimizer filters the
   view's output by it. At `C_p` both sides retract pane `p`, so the correction
   between them is empty.
2. **Filter the writes.** When writing a batch, the sink drops every update at
   or beyond its row's freeze time.

### Why the write filter is needed

Step 1 alone keeps a row only if the row reached persist _before_ its freeze
time. Consider a row that is inserted and frozen within one batch:

```
time      desired           persist (read-back)    correction
I         +row              (nothing yet)          +row
I + 1     -row              (nothing yet)          -row
```

The row has no persisted counterpart yet, so the correction contains both the
insertion and the freeze-time retraction. Without step 2 the sink writes both,
and the row is gone.

- The backfill always hits this, because its rows appear at `I` and freeze at
  `I + 1`.
- A lagging sink hits it for live panes.

Step 2 drops the retraction. Once the insertion is persisted, the read-back
synthesizes the same retraction through the freeze predicate, which cancels
the dropped update in the correction buffer:

```
time      desired           persist (read-back)    correction    written
I         +row              +row                   (empty)       +row
I + 1     -row              -row                   (empty)       (nothing)
```

Updates for a pane that closed while the sink was catching up are advanced to
a batch lower at or beyond the close, and are dropped the same way. This is
correct, because the pane is frozen at whatever was persisted before its
close.

### What the sink carries

`MaterializedViewSinkConnection` gains a `freeze: Option<FreezeSpec>`. A
`FreezeSpec` holds the time from pane start to close, `SIZE + CLOSE DELAY`,
and `I`. It is the single definition of the freeze time and the freeze
predicate, shared by the optimizer's filter, the read-back filter, and the
write filter.

Both sink implementations use it the same way. The correction buffers need no
changes.

## Timestamp selection

### Choosing `I`

An ordinary materialized view takes the inputs' least valid read as its
initial as-of. That time can lag the latest writes.

For a frozen view this would lose data. A row of a closed pane that commits
after `I` arrives at or after `I + 1`, which is its freeze time, and is
dropped as late. A backfill at the least valid read misses writes that
committed just before creation.

Frozen views therefore take `I` as the time the statement runs: the timestamp
oracle's read timestamp. This is the timestamp a strict serializable `SELECT`
reads at, so the backfill includes every write that was acknowledged before
`CREATE MATERIALIZED VIEW`. The dataflow starts exactly there.

If the inputs are not readable that early, `I` is advanced to their least
valid read. `REFRESH` materialized views resolve `mz_now()` in their options
the same way, and the two share one function.

An input whose upper is behind `I` delays the backfill until it catches up,
as it would delay a `SELECT` at that timestamp. For a source, `I` covers what
the source has ingested by then.

### When `I` is chosen

The input-side filter needs `I` as a literal in the optimized plan. An
ordinary view's as-of is selected only after the plan is optimized.

Frozen views therefore select `I` during purification, under read holds that
the sequencer reuses, and record it as the statement's `AS OF`. The planner
reads `I` from there. On bootstrap, `I` comes from the `AS OF` in
`create_sql`, like every materialized view's initial as-of.

### Replacements

A replacement shares the target's shard and corrects it from the first batch
it writes after it is applied. The freeze predicate decides, on both desired
and the read-back, which rows are frozen at each time. The replacement must
therefore evaluate the same predicate as the target, which includes the same
`I`.

To see why, suppose the replacement chose a fresh `I_r > I`.

1. Every pane that closed before `I_r` is visible at `I_r` on both sides, and
   frozen at `I_r + 1`.
2. At `I_r`, the correction between the two sides holds the new body's result
   for those panes.
3. If the first batch the replacement writes has lower `I_r`, the write filter
   passes that correction, and the closed panes are rewritten. This happens
   when the target's upper is at `I_r` at the moment writes are allowed.
4. A later lower cancels the correction instead.

Correctness must not depend on that timing. We therefore do the following.

- Purification gives a replacement the target's `I` as its `AS OF`.
- The sequencer starts the replacement's dataflow at the inputs' least valid
  read joined with `I + 1`, which keeps it out of the backfill instant.
- Purification takes a read hold on the target's shard, because the sink
  reads it back at the dataflow's as-of.

With the inherited `I`, the replacement never computes a closed pane. At its
as-of `A > I`, the predicate excludes every pane with `C_p <= A` on both
sides. A pane that closes while the replacement hydrates in read-only mode
retracts on both sides and cancels in the correction buffer. Applying the
replacement corrects open panes only.

The replacement records `I` as its initial as-of. Applying the replacement
carries its `create_sql` and initial as-of over to the target, so later
restarts keep `I`. The storage layer ignores the since of a collection that
has a `primary`, so registering the replacement at `I` does not move the
shard's since.

The planner rejects a replacement whose window differs from the target's, by
replanning the target's `create_sql` and comparing. A different `SIZE` or
`CLOSE DELAY` would make the replacement's sink compute a different close
time for the target's persisted rows. It would retract them on the read-back
side at a different time than the body does, and write them again.

### Restart

On restart, as-of selection picks `A = U - 1`, which is already a hard bound
for a materialized view. After the first write `A >= I`, so the `I` term of
the freeze predicate is inert.

- **Closed panes** are excluded from both desired and the read-back. They are
  never compared and never rewritten.
- **Open panes** are rebuilt from `input AS OF A`. Persist filter pushdown on
  the event-time column can skip input parts that belong to closed panes.
- **A pane whose close time is exactly `A + 1`** is present in desired and in
  the persisted output at `A`, so the correction is empty.
- **A restart before the first write** gets `A = I` and recomputes the
  backfill identically.

The inputs only need `since <= A`. The compute controller holds the inputs of
a write-only collection at `write_frontier - 1`, which drives the inputs'
durable since. No state carries across panes, so input history for closed
panes can compact freely.

Because the pane column leads the output row, compacted parts of the output
shard are clustered by pane. The read-back's pushdown skips the parts whose
newest pane closed before the shard's since, using their statistics on the
pane column.

## Determinism, replicas, and read-only mode

The output is a deterministic function of the input's history, the view's
definition, and `I`. Replicas produce identical corrections, including
replicas that join after creation.

A read-only environment hydrates the open panes and writes nothing. Once it
is promoted, it corrects from the shard's upper.

## State and memory

Steady-state memory is proportional to the rows of open panes, with these
multipliers:

- Each open-pane row carries a pending retraction at `C_p` in arrangements and
  batchers. Both sides of the correction buffer hold the matching future
  retraction for each open-pane output row.
- Bodies that outer-join from a reference, use set operations against a
  reference, or contain uncorrelated subqueries decorrelate to a product of
  open panes and that reference.
- At creation, every historical pane is open at `I`, so initial hydration
  scales with the input's full history.

The pending retractions are what temporal bucketing is for. Lowering already
guards every arrangement downstream of a temporal filter with a temporal
bucketing operator, and the freeze predicate is such a filter. Frozen views
therefore get temporal bucketing wherever `enable_compute_temporal_bucketing`
is on, with no change specific to this design.

## User-facing errors

We reject the following at planning time.

Where the construct may appear:

- `TUMBLE ... PER PANE` outside `CREATE MATERIALIZED VIEW`, including in
  `SELECT`, `CREATE VIEW`, and `SUBSCRIBE`.
- `TUMBLE` without `PER PANE`, which is a parse error.
- More than one `TUMBLE` in a view.

Arguments:

- A `TUMBLE` input that is not a catalog object, such as a CTE.
- An event-time column that is not `timestamp` or `timestamptz`.
- A `SIZE`, `OFFSET`, or `CLOSE DELAY` that is not a fixed, non-negative whole
  number of milliseconds, including `INTERVAL '1 month'`, and a `SIZE` of
  zero.

The shape of the query:

- A body whose first output column is not the window's start, including a
  `w.start` that a relation in the body shadows.
- An enclosing query that joins, aggregates, uses `DISTINCT`, `LIMIT`, or a
  window function, or does not keep the pane column unchanged as its first
  output column.
- `mz_now()` anywhere in the view's query. The freeze predicate already bounds
  every row by `mz_now()`. A second temporal filter such as
  `mz_now() >= closes_at` would leave every pane that is open at creation with
  no time at which it is visible.

Interactions with other features:

- `REFRESH EVERY` or `REFRESH AT`. Refresh rounding would fold a pane's
  insertion and its close retraction into the same refresh time, so panes that
  open and close within one refresh interval would never be written.
  `REFRESH ON COMMIT`, the default, is allowed.
- A replacement that changes the window definition, or that freezes when the
  target does not, or does not freeze when the target does.

## EXPLAIN and feature flag

The input-side filter appears in the MIR plan, with `I` inlined. The sink's
freeze does not, because sink connection fields are not rendered. The
materialized view dataflow `EXPLAIN` should gain a `freeze:` line, which is
not built yet.

The feature is gated by the feature flag `enable_tumble_windows`,
which defaults to off. CI varies it through `get_variable_system_parameters`.

## File map

- `src/sql-parser/src/parser.rs`, `src/sql-parser/src/ast/defs/query.rs`:
  the `TUMBLE ... PER PANE` grammar and AST.
- `src/sql/src/names.rs`: binds the pane as a CTE-like local id.
- `src/sql/src/plan/query.rs`:
  - `plan_tumble` builds the `LATERAL` form directly in HIR.
  - `is_outer_column` checks the body's first column.
  - `is_tumble_passthrough` checks the enclosing query.
- `src/sql/src/plan/statement/ddl.rs`:
  - `plan_tumble_freeze` derives the freeze from the query's shape.
  - `plan_frozen_definition_of_item` replans a replacement target's
    `create_sql` to compare windows.
- `src/compute-types/src/sinks.rs`: `FreezeSpec`, with `freeze_time` and
  `predicate`. `FreezeSpec::new` rejects a first column that is not a
  `timestamp` or `timestamptz`.
- `src/adapter/src/coord/command_handler.rs`:
  `resolve_initial_as_of_for_frozen_materialized_view` chooses `I` during
  purification, from `creation_timestamp_for_materialized_view`.
- `src/adapter/src/coord/sequencer/inner/create_materialized_view.rs`:
  `select_timestamps` starts a new view at `I` (`FrozenAsOf::Backfill`) and a
  replacement after it (`FrozenAsOf::Inherited`).
- `src/adapter/src/optimize/materialized_view.rs`: inserts the input-side
  filter.
- `src/catalog/src/memory/objects.rs`: `apply_replacement` carries
  `create_sql` and the initial as-of over to the target.
- `src/compute/src/sink/materialized_view.rs`: `SinkFreeze` holds the
  predicate and the freeze time. The sink passes the predicate to the
  read-back `persist_source` and evaluates the freeze time per update when
  writing a batch (`unfrozen`).
- `src/compute/src/sink/materialized_view_v2.rs`: the sync sink evaluates the
  write filter in the blocking closure that consolidates the correction buffer
  for a batch.

## Productionization backlog

These are shortcuts taken in the prototype that we need to resolve before the
feature is enabled by default. Open design questions live under
[Open questions](#open-questions), not here.

### Correctness and operations

- **Replacement coverage is the healthy path only.** The testdrive applies a
  replacement while the target is caught up, where even a fresh `I_r` cancels
  in the correction buffer. The rewrite that the inherited `I` prevents needs
  the target's upper to sit at `I_r` when writes are allowed, which a
  testdrive cannot arrange. A `clusterd-test-driver` script could: write the
  old body's rows to a shard, render the replacement sink read-only at an
  as-of equal to the shard's upper, allow writes, and read the shard back.
- **Applying a replacement while the target lags.** The sink reports the
  shard's upper as its write frontier in read-only mode, so
  `ALTER ... APPLY REPLACEMENT` waits only until the target's upper reaches
  the replacement's as-of. A target whose cluster has no replicas never gets
  there. A replacement rendered at an as-of beyond the target's upper cannot
  read the shard back until the target advances. Both are shared with ordinary
  replacements.
- **A view whose inputs are not readable at `I` fails.** If the inputs are
  not readable at `I` when the dataflow is installed, the statement fails with
  an internal error. The purification read holds should prevent that.

### Performance

- **The write filter evaluates the freeze time per update.** Its cost on large
  batches is unmeasured. An evaluation error writes the update and
  soft-panics, because the dataflow's freeze filter routes such a row to the
  error stream before it reaches the sink.
- **Bodies that project `w.end` or `w.close` keep an extra pane join.** The
  window binding carries `end` and `close` as columns. The optimizer cannot
  see that they are functions of `start`, so it joins the distinct
  `(start, close)` pairs back to the input instead of eliminating the pane
  relation. Results are correct. Rewriting `w.end` and `w.close` in the body
  as expressions of `w.start` before decorrelation should remove the join.
- **Bodies with an aggregate and no `GROUP BY` keep a pane join.** The body
  decorrelates as a scalar aggregate, which yields a row for every pane even
  when the pane has no rows. The plan therefore joins the distinct panes back
  to the aggregate and unions in a `NULL` row for panes the aggregate missed.
  A pane exists only while it has rows, so that branch never produces output,
  but the optimizer cannot see it. A body with `GROUP BY` plans to a single
  `Reduce`.

### Surface and tooling

- **mz-deploy does not see `TUMBLE` inputs.** Its dependency and alias
  analysis (`src/mz-deploy/src/project/analysis/deps.rs`,
  `src/mz-deploy/src/project/compiler/cache/build_artifact.rs`) visits only
  `TableFactor::Table`, so a view over `TUMBLE` misses its input as a
  dependency.
- **The pretty printer prints `TUMBLE` on one line**, through its display
  fallback.
- **`EXPLAIN` inlines `I` and omits the sink's freeze.** `I` makes the plan
  text differ per view, which matters for plan snapshot tests. The sink's
  freeze needs its own line.
- **Test coverage is partial.** Not covered yet: a restart, state release, a
  sink that lags past several closes, a replica added after creation, a
  platform check across restarts and upgrades, the 0dt suite, and
  parallel-workload coverage of DDL churn.

## Alternatives

### Earlier efforts

**Continual tasks.** Write-once, first-writer-wins appends are a good fit for
frozen panes. But continual tasks read inputs at `T-1` and references at `T`,
which produced inconsistent joins. They also emitted output only when inputs
changed, so they could not close a window on time alone. This design reads
everything at the same time and closes panes on the frontier.

**Recorders.** Recorders capture non-deterministic decisions into a
user-writable table, which forces commits through txn-wal and an OCC loop
that does not exist. Pane results are deterministic and the output is not
user-writable, so the view can own its shard and use the existing sink.

### The shape of the construct

**Flink-style windowing TVF with `GROUP BY window_start, window_end`.** The
optimizer would have to prove which outputs are final. That works for
aggregates but not for arbitrary transformations, and it leaves finality
implicit. Scoping the body to a single pane makes finality syntactic.

**A materialized view option, `WITH (WINDOW = TUMBLE(...))`.** This is simpler
to parse, but ambiguous about which input is windowed once the body joins
several relations.

**A native windowing operator.** A dedicated operator would buffer rows per
pane and run the body when a pane closes. Timely dataflow cannot invoke a
subplan per pane, so the body would have to be restricted. The lowering above
reuses the optimizer and renderer unchanged.

**A `START AT` argument to `TUMBLE`.** The backfill covers the input's whole
history, so the first hydration of a view over a long history scales with
that history. A `START AT` argument would skip the panes that end before a
given event time.

A static filter on the event time does the same with existing SQL, for
example `WHERE u.occurred_at >= '2026-01-01'` in the body, or a view over the
input with that filter passed as the `TABLE` argument. Filtering through a
view keeps the predicate directly over the source, where persist filter
pushdown can skip parts that hold only earlier events. Unlike `START AT`, a
filter that falls inside a pane leaves that pane partial, which the user
avoids by filtering on a pane boundary.

### Naming the pane and its bounds

**Attaching `window_start` and `window_end` to the output automatically.**
This is what Flink's windowing functions do. Fixed column names can shadow
real columns of the input or the body, and they force two columns onto every
view whether or not the user wants them. Requiring the body to project
`w.start` lets the user name the column.

**Context functions for the pane bounds, `mz_window_start()` and
`mz_window_end()`.** They avoid shadowing. But they are valid in one context
only, they live in the global function namespace, and nothing ties them to a
particular window if the construct ever takes more than one. Niladic keywords
in the style of `CURRENT_TIMESTAMP` have the same problems and would need new
reserved words.

**Bounds as columns of the pane binding, such as `u.window_start`.** These
are per-row values, so every grouped body would have to repeat them in
`GROUP BY`, and the names can still collide with input columns. A separate
window binding is constant per pane and has its own namespace.

**Naming the bounds with a descriptor,
`BOUNDS => DESCRIPTOR(hour_start, hour_end)`.** Standard PTFs use descriptors
to name output columns. But this injects columns into the body's scope, where
they can collide with input columns, and loses the handle on the window.

**Naming the window with a named argument or in the body clause**, such as
`WINDOW => w` or `PER PANE (u, w) AS (...)`. An argument whose value is a new
name has no precedent, and binding names in the body clause separates `u`
from its table. Aliasing the call is ordinary SQL aliasing of a table
function.

**Binding the pane's rows to the call alias,
`TUMBLE(...) AS u PER PANE (... FROM u)`.** This leaves no name for the
window. An alias that means the input's rows, on a function that produces
windows, is also misleading. The call alias names the window, and the table
argument's alias names the rows.

**A fixed name for the pane, such as `pane`.** It collides with any catalog
object of the same name and cannot be changed by the user.

**A hidden pane column in the output shard.** The sink could persist the pane
as a column that is not part of the view's relation description. That frees
the body from projecting it. But every reader of the shard would need to
project it away, and the shard schema would diverge from the view's schema.

**Other keywords for the body.**

| Keyword | Why not |
|---------|---------|
| `PROCESS` | Borrowed from Flink's `ProcessTableFunction` class name. It has no SQL precedent. |
| `APPLY`, `LATERAL` | `APPLY` follows SQL Server's `CROSS APPLY`, and `LATERAL` matches the lowering. Both read as ordinary correlated joins and hide that `u` means one pane's rows. |
| `COMPUTE`, `DERIVE`, `YIELD`, `EVALUATE` | Neutral, but they say nothing about the scope. |
| `EMIT` | The streaming idiom, but ksqlDB uses it for output modes (`EMIT CHANGES`, `EMIT FINAL`). |
| `FOR EACH PANE` | Clear but long. |

`PER PANE` names the scope in the design's own vocabulary.

### The freezing mechanism

**Filtering both sides of the sink, without the write filter.** Applying the
freeze predicate to desired and to the read-back makes the two retract a pane
at the same time. But it keeps a row only if the row reached persist before
its freeze time. The prototype lost every backfilled pane this way. See
[Why the write filter is needed](#why-the-write-filter-is-needed).

**A freeze predicate keyed on the render frontier.** An earlier form of this
design used the output's write frontier and the render as-of as constants.
Those values are not known when the plan is optimized, differ between
replicas once command history is compacted, and produce a disjunction that
`MfpPlan` does not accept as a temporal filter.

**Append-only output with a one-instant pulse.** Each pane's rows pass a
`mz_now() >= C_p AND mz_now() < C_p + 1` filter, and the sink integrates the
pulse into an append-only output. This writes each pane exactly once, but it
gives up eager updates for open panes.

## Open questions

### Errors

Errors carry no pane column, so the freeze predicate cannot apply to them.

- An error from the body, such as a division by zero, sits in the error stream
  and retracts with the pane's rows at `C_p`. The closed pane is then frozen
  without the rows that caused it, and the view shows no error.
- An event time that cannot be converted to `mz_timestamp`, such as a value
  before the Unix epoch or `infinity`, makes the view error until the row is
  deleted.
- A `NULL` event time is silently dropped.

Candidate behaviors are to freeze errors with the pane they came from, to
reject such rows at the input with a dropped-row count, or to keep today's
error semantics and document them.
