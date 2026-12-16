# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""Generated views, each compared against a recomputation of itself.

The other scenarios assert a domain invariant through a handful of fixed
queries, nearly all of them sums and counts. This one has no domain. A seeded
generator builds views out of joins, aggregates, TopK, window functions, set
operations, subqueries, recursion and temporal filters, over two tables whose
rows are inserted, updated and deleted and whose values are the awkward ones:
NULL keys, negative zero, NaN, the infinities, padded and empty strings,
nested and empty lists, arrays, maps, ranges and JSON, duplicate rows, and
rows that make an expression fail until they are deleted again.

The oracle is the view itself. At one explicit timestamp the same relation is
read through every path that maintains or computes it, and all of them must
return the same rows or the same error:

* the definition recomputed from the tables in one shot, on each cluster
* the materialized view
* an index on the same definition, asked of each replica separately
* the changes of the view, folded from an earlier timestamp

Where a plan decides whether a failing expression is evaluated for a row that
does not reach the result, the paths may differ in failing. There the check is
that none of them fails without a row to fail on, see FALLIBLE.

That holds at every timestamp and for every outcome of every write, so it can
be asked during a disruption. A replica the disruptor killed computes its
answer from a compacted snapshot while its peer has maintained its own
incrementally since the start, so their agreement is checked too.

The views vary over the run as well as the rows. `ZooViewChurn` replaces
views, so most of them take their first snapshot from tables that are being
written and from replicas that may be down. `ZooReplace` changes the
definition of a materialized view in place, after which it is compared with
the definition it has at the timestamp read. `ViewTail` follows the changes of
a view as they are reported and compares the state at timestamps reported
complete, which a fold up to a timestamp chosen afterwards cannot tell from
changes that were reported late.
"""

import itertools
import random
import threading
import time
from collections import Counter
from dataclasses import dataclass, field, replace

from materialize.invariants.checkers import SubscribeChecker
from materialize.invariants.framework import (
    CONVERGE_TIMEOUT,
    SEED_RANGE,
    Action,
    Checker,
    InvariantViolation,
    Outcome,
    Scenario,
    ScenarioContext,
    TransientError,
    WorkerBundle,
    wait_until,
)
from materialize.invariants.mz import MzClient, UnexpectedQueryError

TABLES = ("zoo_a", "zoo_b")
# Covers the timestamps the checker probes, which are deliberately in the past,
# and no more: a replica that restarts replays the retained history of every
# input through every join, which at 600s kept both replicas of a run busy
# rehydrating for over five minutes after one kill each.
RETAIN = "RETAIN HISTORY = FOR '60s'"

# A delete removes every row of one key, so a table settles where inserts and
# deletes balance: (KEYS + 1) * rows per insert * P(insert) / P(delete), about
# 150 rows. Small on purpose, a round recomputes every view from scratch.
KEYS = 32
SEED_ROWS = 150
# A generated view larger than this over the seed rows is discarded: a join on
# a column with few distinct values multiplies, and joins nest.
MAX_ROWS = 5_000
# The limit of a recursive view. A change to an edge is carried through every
# iteration: a closure of 1,249 rows over a window function's running count
# moved 13,000 records per write where the median view moves 25, and both
# replicas fell behind for the rest of the run. The 42 other closures measured
# had at most 256 rows and moved at most 650.
MAX_CLOSURE_ROWS = 300
# One reader that cannot answer must not stall the round for the others, nor
# hold it until the timestamp it compares at is no longer retained.
READ_TIMEOUT = 10.0

# What a column can be compared with. OPAQUE with nothing.
INT, FLOAT, NUM, TEXT, CHAR = "int", "float", "num", "text", "char"
BOOL, OPAQUE, DATE = "bool", "opaque", "date"
# Kinds that only have predicates and scalar expressions of their own.
JSON, LIST, RANGE, INTERVAL = "json", "list", "range", "interval"
UINT, BYTES, ARRAY, MAP = "uint", "bytes", "array", "map"
# Kinds whose equal values are indistinguishable, so ordering by all selected
# columns leaves ties only between identical rows and the result of a LIMIT or
# a window function is one multiset. Not floats: 0 and -0 compare equal and
# print differently, so which of the two a LIMIT keeps or a max returns is
# unspecified.
ORDERABLE = {INT, NUM, TEXT, CHAR, BOOL, DATE}
COMPARABLE = ORDERABLE | {FLOAT}

# The columns a view can read, with their type and kind.
COLUMNS = {
    "k": ("int", INT),
    "g": ("int", INT),
    "v": ("bigint", INT),
    "f": ("double precision", FLOAT),
    "n": ("numeric", NUM),
    "s": ("text", TEXT),
    "c": ("char(3)", CHAR),
    "d": ("date", DATE),
    "j": ("jsonb", JSON),
    "l": ("int list", LIST),
    "r": ("int4range", RANGE),
    "i": ("interval", INTERVAL),
    "u": ("uint2", UINT),
    "b": ("bytea", BYTES),
    "a": ("int[]", ARRAY),
    "m": ("map[text=>int]", MAP),
}
BASE_COLS = {col: kind for col, (_, kind) in COLUMNS.items()}
BASE_SELECT = f"SELECT {', '.join(COLUMNS)} FROM"

# Column values, as SQL literals. Every column but `k`, in table order.
VALUES = {
    "g": ["NULL", *map(str, range(8))],
    "v": ["NULL", *map(str, range(-3, 4))],
    "f": ["NULL", "'0'", "'-0'", "'NaN'", "'Infinity'", "'-Infinity'", "0.5", "-1.5"],
    "n": ["NULL", "0", "1", "1.0", "1.50", "-1.5", "0.001", "100"],
    "s": ["NULL", "''", "'a'", "'A'", "'a '", "'b'", "'ä'"],
    "c": ["NULL", "''", "'a'", "'ab'", "'abc'"],
    "d": ["NULL", "'1970-01-01'", "'2000-02-29'", "'0001-01-01'", "'9999-12-31'"],
    "j": [
        "NULL",
        "'null'",
        "'1'",
        "'1.0'",
        "'1e2'",
        "'-0'",
        "'\"a\"'",
        "'[]'",
        "'[1, null]'",
        "'{}'",
        '\'{"a": {"b": [1.50]}}\'',
    ],
    "l": ["NULL", "'{}'", "'{1}'", "'{1,NULL}'", "'{NULL}'", "'{2,1}'"],
    "r": ["NULL", "'empty'", "'[1,3)'", "'[1,1]'", "'(,)'", "'(,5]'", "'[3,)'"],
    "i": ["NULL", "'0'", "'1 month'", "'30 days'", "'720 hours'", "'-1 day 1 hour'"],
    "u": ["NULL", "0", "1", "65535"],
    "b": ["NULL", "'\\x'", "'\\x00'", "'\\xff00'", "'abc'"],
    "a": ["NULL", "'{}'", "'{1}'", "'{1,NULL}'", "'{{1,2},{3,4}}'"],
    "m": ["NULL", "'{}'", "'{a=>1}'", "'{a=>1,b=>NULL}'"],
}

# Total predicates per kind. `{c}` is the column, `{i}` a small integer.
ATOMS = {
    INT: [
        "{c} > {i}",
        "{c} = {i}",
        "{c} % 3 = 0",
        "{c} IS NULL",
        "{c} IN (0, 1, {i})",
        "coalesce({c}, 0) <= {i}",
    ],
    FLOAT: [
        "{c} > 0",
        "{c} = 0",
        "{c} = 'NaN'::float8",
        "{c} < 'Infinity'::float8",
        "{c} IS NULL",
        "{c} >= -1.5",
    ],
    NUM: ["{c} = 1", "{c} > 0.001", "{c}::text = '1.5'", "{c} IS NOT NULL"],
    TEXT: [
        "{c} = 'a'",
        "{c} LIKE 'a%'",
        "{c} < 'b'",
        "{c} IS NULL",
        "{c} = ''",
        "lower({c}) = 'a'",
    ],
    CHAR: ["{c} = 'a'", "{c}::text = 'ab'", "length({c}) > 1", "{c} IS NULL"],
    BOOL: ["{c}", "NOT {c}", "{c} IS NULL"],
    DATE: ["{c} > '1999-12-31'", "{c} = '1970-01-01'", "{c} IS NULL"],
    JSON: [
        "{c} @> '1'::jsonb",
        "{c} ? 'a'",
        "jsonb_typeof({c}) = 'number'",
        "{c} IS NULL",
    ],
    LIST: ["list_length({c}) > 1", "1 = ANY ({c})", "{c} IS NULL"],
    RANGE: ["isempty({c})", "{c} @> 1", "{c} && '[0,2)'::int4range", "{c} IS NULL"],
    INTERVAL: ["{c} > '0'::interval", "{c} = '1 month'::interval", "{c} IS NULL"],
    UINT: ["{c} > 1", "{c} = 65535", "{c} IS NULL"],
    BYTES: ["length({c}) > 1", "{c} = '\\x00'", "{c} IS NULL"],
    ARRAY: ["array_length({c}, 1) > 1", "1 = ANY ({c})", "{c} IS NULL"],
    MAP: ["{c} ? 'a'", "map_length({c}) > 1", "{c} IS NULL"],
}

# Total scalar expressions per kind, with the kind of the result.
EXPRS = {
    INT: [
        ("{c} + 1", INT),
        ("abs({c})", INT),
        ("{c} % 3", INT),
        ("coalesce({c}, -1)", INT),
        ("nullif({c}, 0)", INT),
        ("{c} > 0", BOOL),
    ],
    FLOAT: [
        ("-{c}", FLOAT),
        ("abs({c})", FLOAT),
        ("coalesce({c}, 0)", FLOAT),
        ("{c}::text", TEXT),
        ("{c} = 0", BOOL),
    ],
    NUM: [("{c} * 2", NUM), ("round({c})", NUM), ("{c}::text", TEXT)],
    TEXT: [
        ("upper({c})", TEXT),
        ("{c} || 'x'", TEXT),
        ("length({c})", INT),
        ("coalesce({c}, 'z')", TEXT),
    ],
    CHAR: [("{c}::text", TEXT), ("length({c})", INT), ("{c} || 'x'", TEXT)],
    BOOL: [("NOT {c}", BOOL)],
    DATE: [("{c}::text", TEXT), ("extract(year FROM {c})", NUM)],
    JSON: [
        ("{c} -> 'a'", JSON),
        ("{c} -> 0", JSON),
        ("{c} ->> 'a'", TEXT),
        ("jsonb_typeof({c})", TEXT),
        ("{c}::text", TEXT),
    ],
    LIST: [
        ("list_length({c})", INT),
        ("{c}[1]", INT),
        ("{c} || {c}", LIST),
        ("{c}::text", TEXT),
    ],
    RANGE: [
        ("lower({c})", INT),
        ("upper({c})", INT),
        ("{c} * '[0,5)'::int4range", RANGE),
        ("{c}::text", TEXT),
    ],
    INTERVAL: [
        ("{c}::text", TEXT),
        ("extract(epoch FROM {c})", NUM),
        ("-{c}", INTERVAL),
    ],
    UINT: [("{c}::int", INT), ("{c}::text", TEXT)],
    BYTES: [("length({c})", INT), ("encode({c}, 'hex')", TEXT), ("sha256({c})", BYTES)],
    ARRAY: [("array_length({c}, 1)", INT), ("{c}[1]", INT), ("{c}::text", TEXT)],
    MAP: [("map_length({c})", INT), ("{c} -> 'a'", INT), ("{c}::text", TEXT)],
}

TEMPORAL = [
    "mz_now() <= at + INTERVAL '{a} seconds'",
    "mz_now() > at + INTERVAL '{a} seconds'",
    "mz_now() > at + INTERVAL '{a} seconds'"
    " AND mz_now() <= at + INTERVAL '{b} seconds'",
]

# The only way a view can fail: `den` is 0 in a few rows, until a delete
# removes them. An EXACT view evaluates its division for exactly the rows of
# its result, so every path fails at the same timestamps. In an EAGER view the
# plan decides whether the division also runs for rows that a filter or
# another join input keeps out of the result. Its paths may disagree about
# failing, but none may fail without a `den = 0` row to fail on.
EXACT, EAGER = "exact", "eager"
FALLIBLE = [
    ("SELECT k AS c0, v / den AS c1 FROM {a}", EXACT),
    ("SELECT g AS c0, sum(v / den) AS c1, count(*) AS c2 FROM {a} GROUP BY g", EXACT),
    ("SELECT x.k AS c0, x.v / y.den AS c1 FROM {a} x JOIN {b} y ON x.k = y.k", EXACT),
    ("SELECT k AS c0, v / den AS c1 FROM {a} WHERE g > 2", EAGER),
]
# TODO: Reenable when SQL-795 is fixed. Both views keep failing with division
# by zero after the last `den = 0` row is deleted, as a materialized view and
# as an index on either replica, so they would end every run within minutes.
#
# The first is a join of three inputs on one key. The second is a temporal
# filter with two upper bounds, the later one fallible, whose row is deleted
# after the first bound has passed. Deleted before that, it leaves no error.
FALLIBLE_DISABLED = [
    (
        "SELECT x.k AS c0, x.v / z.den AS c1 FROM {a} x JOIN {b} y ON x.k = y.k"
        " JOIN {a} z ON y.k = z.k",
        EAGER,
    ),
    (
        "SELECT k AS c0, v AS c1 FROM {a} WHERE mz_now() <= at + INTERVAL '4 seconds'"
        " AND mz_now() <= at + INTERVAL '1 hour' * (v / den)",
        EAGER,
    ),
]
DIVISION_BY_ZERO = "division by zero"


def random_row(rng: random.Random, den_zero: float) -> str:
    key = rng.choice(["NULL", *map(str, range(KEYS))])
    values = ", ".join(rng.choice(pool) for pool in VALUES.values())
    den = 0 if rng.random() < den_zero else rng.choice([1, 2, -1])
    return f"({key}, {values}, {den}, now())"


def key_predicate(rng: random.Random) -> str:
    """Selects all rows of one key. NULL is a key like any other, or rows
    with a NULL key would never be deleted."""
    key = rng.randrange(-1, KEYS)
    return "k IS NULL" if key < 0 else f"k = {key}"


@dataclass(frozen=True)
class Rel:
    """A query and the kind of each of its output columns."""

    sql: str
    cols: dict[str, str]

    def of(self, kinds: set[str]) -> list[str]:
        return [col for col, kind in self.cols.items() if kind in kinds]


class ViewGenerator:
    """Builds view definitions whose result is one multiset.

    Everything generated is deterministic and total: no ordering that leaves
    distinguishable rows tied, no arithmetic over floats whose result depends
    on the order of accumulation, nothing that can raise. Otherwise two paths
    could disagree without either being wrong.
    """

    def __init__(self, rng: random.Random) -> None:
        self.rng = rng
        self.joins = 0

    def view(self) -> tuple[Rel, str | None]:
        """A definition, and how it can fail, see FALLIBLE."""
        if self.rng.random() < 0.15:
            a, b = self.rng.choice(TABLES), self.rng.choice(TABLES)
            sql, errors = self.rng.choice(FALLIBLE)
            # Without columns, so `ZooReplace` leaves it alone.
            return Rel(sql.format(a=a, b=b), {}), errors
        self.joins = 0
        if self.rng.random() < 0.08:
            return self.recursive(), None
        return self.shape(2), None

    def shape(self, depth: int) -> Rel:
        shapes = [
            self.filter,
            self.project,
            self.aggregate,
            self.distinct,
            self.topk,
            self.window,
            self.setop,
        ]
        # Joins multiply rows and nest, so a view gets at most two.
        if self.joins < 2:
            shapes += [self.join, self.join, self.subquery]
        return self.rng.choice(shapes)(depth)

    def source(self, depth: int) -> Rel:
        if depth > 0 and self.rng.random() < 0.4:
            return self.shape(depth)
        table = self.rng.choice(TABLES)
        if self.rng.random() < 0.15:
            a = self.rng.randint(1, 5)
            bound = self.rng.choice(TEMPORAL).format(a=a, b=a + self.rng.randint(1, 20))
            return Rel(f"{BASE_SELECT} {table} WHERE {bound}", dict(BASE_COLS))
        return Rel(f"{BASE_SELECT} {table}", dict(BASE_COLS))

    def select(
        self, items: list[tuple[str, str]], tail: str, head: str = "SELECT"
    ) -> Rel:
        exprs = ", ".join(f"{expr} AS c{i}" for i, (expr, _) in enumerate(items))
        cols = {f"c{i}": kind for i, (_, kind) in enumerate(items)}
        return Rel(f"{head} {exprs} {tail}", cols)

    def atom(self, rel: Rel, alias: str) -> str:
        col = self.rng.choice(rel.of(set(ATOMS)) or list(rel.cols))
        atoms = ATOMS.get(rel.cols[col], ["{c} IS NULL"])
        return self.rng.choice(atoms).format(
            c=f"{alias}.{col}", i=self.rng.randint(-3, 3)
        )

    def predicate(self, rel: Rel, alias: str) -> str:
        p = self.atom(rel, alias)
        if self.rng.random() < 0.35:
            p = f"({p}) {self.rng.choice(['AND', 'OR'])} ({self.atom(rel, alias)})"
        if self.rng.random() < 0.15:
            p = f"NOT ({p})"
        return p

    def expr(self, rel: Rel, alias: str) -> tuple[str, str]:
        col = self.rng.choice(list(rel.cols))
        kind = rel.cols[col]
        if kind == OPAQUE or self.rng.random() < 0.5:
            return f"{alias}.{col}", kind
        template, result = self.rng.choice(EXPRS[kind])
        return template.format(c=f"{alias}.{col}"), result

    def pair(self, left: Rel, x: str, right: Rel, y: str) -> tuple[str, str, str]:
        """One column of each side that can be compared, as expressions, and
        their kind."""
        # Not floats: a join on one may return either of 0 and -0 for both
        # sides, depending on the plan.
        kinds = sorted(ORDERABLE & set(left.cols.values()) & set(right.cols.values()))
        if not kinds:
            # No kind in common: compare the text forms.
            return (
                f"{x}.{self.rng.choice(list(left.cols))}::text",
                f"{y}.{self.rng.choice(list(right.cols))}::text",
                TEXT,
            )
        kind = self.rng.choice(kinds)
        return (
            f"{x}.{self.rng.choice(left.of({kind}))}",
            f"{y}.{self.rng.choice(right.of({kind}))}",
            kind,
        )

    def filter(self, depth: int) -> Rel:
        rel = self.source(depth - 1)
        return Rel(
            f"SELECT * FROM ({rel.sql}) x WHERE {self.predicate(rel, 'x')}", rel.cols
        )

    def project(self, depth: int) -> Rel:
        rel = self.source(depth - 1)
        items = [self.expr(rel, "x") for _ in range(self.rng.randint(1, 4))]
        return self.select(items, f"FROM ({rel.sql}) x")

    def join(self, depth: int) -> Rel:
        # Three inputs on one key is what plans as a delta join, and a chain
        # of LEFT JOINs is what the variadic left join lowering applies to.
        aliases = ["x", "y", "z"][: self.rng.choice([2, 2, 3])]
        self.joins += len(aliases) - 1
        rels = [self.source(depth - 1) for _ in aliases]
        tail = f"FROM ({rels[0].sql}) x"
        for i in range(1, len(rels)):
            j = self.rng.randrange(i)
            left, right, kind = self.pair(rels[j], aliases[j], rels[i], aliases[i])
            op = self.rng.choice(
                ["JOIN", "JOIN", "LEFT JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"]
            )
            roll = self.rng.random()
            ints = [rel.of({INT}) for rel in rels[: i + 1]]
            if i == 2 and roll < 0.35 and all(ints):
                # An equality over an expression of two inputs cannot be a
                # lookup key, so some join orders check it after the lookup.
                a, b, c = (self.rng.choice(cols) for cols in ints)
                cond = f"x.{a} + y.{b} = z.{c}"
            elif roll < 0.5 and kind == INT:
                cond = f"coalesce({left}, -9) = coalesce({right}, -9)"
            elif roll < 0.6:
                cond = f"{left} IS NOT DISTINCT FROM {right}"
            else:
                cond = f"{left} = {right}"
            if self.rng.random() < 0.25:
                also = self.pair(rels[j], aliases[j], rels[i], aliases[i])
                cond += f" AND {also[0]} = {also[1]}"
            if self.rng.random() < 0.2:
                cond += f" AND {self.atom(rels[i], aliases[i])}"
            tail += f" {op} ({rels[i].sql}) {aliases[i]} ON {cond}"
        items = [
            (f"{alias}.{col}", rel.cols[col])
            for alias, rel in zip(aliases, rels)
            for col in self.rng.sample(list(rel.cols), min(2, len(rel.cols)))
        ]
        return self.select(items, tail)

    def agg(self, rel: Rel, alias: str) -> tuple[str, str]:
        col = self.rng.choice(list(rel.cols))
        kind, c = rel.cols[col], f"{alias}.{col}"
        aggs = [("count(*)", INT), (f"count({c})", INT)]
        if kind in COMPARABLE:
            aggs += [
                (f"count(DISTINCT {c})", INT),
                (f"bool_or({self.atom(rel, alias)})", BOOL),
            ]
        if kind in ORDERABLE:
            aggs += [(f"min({c})", kind), (f"max({c})", kind)]
        if kind in (INT, NUM):
            aggs += [(f"sum({c})", NUM)] * 2
        if kind in (INT, TEXT, CHAR):
            aggs.append((f"string_agg({c}::text, ',' ORDER BY {c})", TEXT))
        if kind in (INT, TEXT):
            aggs.append((f"array_agg({c} ORDER BY {c})", OPAQUE))
        expr, result = self.rng.choice(aggs)
        if self.rng.random() < 0.25:
            expr += f" FILTER (WHERE {self.atom(rel, alias)})"
        return expr, result

    def aggregate(self, depth: int) -> Rel:
        rel = self.source(depth - 1)
        candidates = rel.of(COMPARABLE)
        keys = self.rng.sample(candidates, min(len(candidates), self.rng.randint(0, 2)))
        items = [(f"x.{key}", rel.cols[key]) for key in keys]
        items += [self.agg(rel, "x") for _ in range(self.rng.randint(1, 3))]
        tail = f"FROM ({rel.sql}) x"
        if keys:
            tail += " GROUP BY " + ", ".join(f"x.{key}" for key in keys)
        if self.rng.random() < 0.25:
            op = self.rng.choice([">", "<=", "="])
            tail += f" HAVING count(*) {op} {self.rng.randint(1, 4)}"
        return self.select(items, tail)

    def distinct(self, depth: int) -> Rel:
        rel = self.source(depth - 1)
        cols = self.rng.sample(
            list(rel.cols), min(len(rel.cols), self.rng.randint(1, 3))
        )
        items = [(f"x.{col}", rel.cols[col]) for col in cols]
        return self.select(items, f"FROM ({rel.sql}) x", head="SELECT DISTINCT")

    def ordered(self, rel: Rel) -> list[str]:
        """Columns to select and order by, see ORDERABLE."""
        candidates = rel.of(ORDERABLE)
        return self.rng.sample(candidates, min(len(candidates), self.rng.randint(1, 3)))

    def order_by(self, cols: list[str], alias: str) -> str:
        directions = ["", " DESC", " NULLS FIRST", " DESC NULLS LAST"]
        return ", ".join(f"{alias}.{col}{self.rng.choice(directions)}" for col in cols)

    def topk(self, depth: int) -> Rel:
        rel = self.source(depth - 1)
        cols = self.ordered(rel)
        if not cols:
            return self.distinct(depth)
        items = [(f"x.{col}", rel.cols[col]) for col in cols]
        limit = self.rng.randint(1, 5)
        roll = self.rng.random()
        if roll < 0.35:
            tail = (
                f"FROM ({rel.sql}) x ORDER BY {self.order_by(cols, 'x')} LIMIT {limit}"
            )
            if self.rng.random() < 0.3:
                tail += f" OFFSET {self.rng.randint(1, 3)}"
            return self.select(items, tail)
        if roll < 0.7:
            return self.select(
                items,
                f"FROM ({rel.sql}) x ORDER BY {self.order_by(cols, 'x')}",
                head=f"SELECT DISTINCT ON (x.{cols[0]})",
            )
        # The first `limit` rows of every group.
        key = cols[0]
        inner = self.select(
            items,
            f"FROM ({rel.sql}) x WHERE x.{key} = g.key"
            f" ORDER BY {self.order_by(cols, 'x')} LIMIT {limit}",
        )
        return Rel(
            f"SELECT t.* FROM (SELECT DISTINCT {key} AS key FROM ({rel.sql}) d) g,"
            f" LATERAL ({inner.sql}) t",
            inner.cols,
        )

    def window(self, depth: int) -> Rel:
        rel = self.source(depth - 1)
        cols = self.ordered(rel)
        if not cols:
            return self.distinct(depth)
        arg = self.rng.choice(cols)
        kind, a = rel.cols[arg], f"x.{arg}"
        ranking = [
            ("row_number()", INT),
            ("rank()", INT),
            ("dense_rank()", INT),
            (f"lag({a})", kind),
            (f"lead({a})", kind),
        ]
        framed = [
            ("count(*)", INT),
            (f"first_value({a})", kind),
            (f"last_value({a})", kind),
            (f"max({a})", kind),
        ]
        if kind == INT:
            framed += [(f"sum({a})", NUM)] * 2
        function, result = self.rng.choice(ranking + framed)
        # An unpartitioned window is recomputed whole on every change.
        partition = f"PARTITION BY x.{cols[0]} " if self.rng.random() < 0.8 else ""
        frame = ""
        if (function, result) in framed and self.rng.random() < 0.4:
            frame = " ROWS BETWEEN 1 PRECEDING AND CURRENT ROW"
        over = f"OVER ({partition}ORDER BY {self.order_by(cols, 'x')}{frame})"
        items = [(f"x.{col}", rel.cols[col]) for col in cols]
        return self.select(
            [*items, (f"{function} {over}", result)], f"FROM ({rel.sql}) x"
        )

    def setop(self, depth: int) -> Rel:
        left, right = self.source(depth - 1), self.source(depth - 1)
        pairs = [
            self.pair(left, "x", right, "y") for _ in range(self.rng.randint(1, 3))
        ]
        op = self.rng.choice(
            ["UNION", "UNION ALL", "EXCEPT", "EXCEPT ALL", "INTERSECT", "INTERSECT ALL"]
        )
        lhs = self.select([(l, kind) for l, _, kind in pairs], f"FROM ({left.sql}) x")
        rhs = self.select([(r, kind) for _, r, kind in pairs], f"FROM ({right.sql}) y")
        return Rel(f"({lhs.sql}) {op} ({rhs.sql})", lhs.cols)

    def recursive(self) -> Rel:
        """The transitive closure of two integer columns read as edges.

        UNION, so the iteration converges, and it only composes edges that
        exist, so the closure is bounded by the values in the two columns.
        """
        rel = self.source(1)
        ints = rel.of({INT})
        if len(ints) < 2:
            return self.distinct(1)
        a, b = self.rng.sample(ints, 2)
        return Rel(
            "WITH MUTUALLY RECURSIVE e (a bigint, b bigint) AS ("
            f"SELECT x.{a}::bigint, x.{b}::bigint FROM ({rel.sql}) x"
            f" WHERE x.{a} IS NOT NULL AND x.{b} IS NOT NULL),"
            " r (a bigint, b bigint) AS (SELECT a, b FROM e UNION"
            " SELECT r.a, e.b FROM r JOIN e ON r.b = e.a)"
            " SELECT a AS c0, b AS c1 FROM r",
            {"c0": INT, "c1": INT},
        )

    def subquery(self, depth: int) -> Rel:
        self.joins += 1
        left, right = self.source(depth - 1), self.source(depth - 1)
        outer, inner, _ = self.pair(left, "x", right, "y")
        sub = f"FROM ({right.sql}) y"
        correlated = f"{sub} WHERE {inner} = {outer}"
        if self.rng.random() < 0.3:
            correlated += f" AND {self.atom(right, 'y')}"
        negate = self.rng.choice(["", "NOT "])
        roll = self.rng.random()
        if roll < 0.4:
            where = f"{negate}EXISTS (SELECT 1 {correlated})"
        elif roll < 0.7:
            where = f"{outer} {negate}IN (SELECT {inner} {sub})"
        else:
            # An aggregate, so the subquery returns exactly one row.
            items = [(f"x.{col}", kind) for col, kind in left.cols.items()]
            items.append((f"(SELECT count(*) {correlated})", INT))
            return self.select(items, f"FROM ({left.sql}) x")
        return Rel(f"SELECT * FROM ({left.sql}) x WHERE {where}", left.cols)


def max_rows(sql: str) -> int:
    return MAX_CLOSURE_ROWS if "MUTUALLY RECURSIVE" in sql else MAX_ROWS


def canonical(rows: list[tuple]) -> Counter:
    """Rows as a multiset that tells apart everything a client can.

    `repr`, not the values: NaN is unequal to itself, so two identical NaN
    rows would count as different, and -0.0 equals 0.0, so two different rows
    would count as one.
    """
    return Counter(tuple(map(repr, row)) for row in rows)


@dataclass(frozen=True)
class MvDef:
    """The definition of `<name>_mv`, which `ZooReplace` changes in place.

    One immutable value, since checkers read it while it is replaced.
    """

    sql: str
    # The definition before the replacement, None if there was none.
    old: str | None = None
    # The view's write frontier before `APPLY REPLACEMENT` was sent, and a
    # timestamp read after it was acknowledged, None until then.
    frontier: int = 0
    applied: int | None = None

    def at(self, ts: int) -> list[str]:
        """The definitions the view may have at `ts`."""
        if self.old is None:
            return [self.sql]
        if ts < self.frontier:
            return [self.old]
        # TODO: Reenable `[self.sql]` for `ts > self.applied` when SQL-733 is
        # fixed. After APPLY REPLACEMENT returned, the view still has the old
        # definition's rows at some timestamps, for as long as a replica runs
        # the old dataflow. A replica the controller cannot reach does so
        # until it reconnects, see repro-replacement-zombie.
        return [self.old, self.sql]


@dataclass
class View:
    """A generated definition, maintained as `<name>_mv` and `<name>_idx`."""

    name: str
    # The definition of `<name>_idx` and, until it is replaced, of `<name>_mv`.
    sql: str
    # How it can fail, see FALLIBLE.
    errors: str | None
    # The kind of each column, empty if unknown.
    cols: dict[str, str]
    mv: MvDef = field(init=False)
    # While `ZooReplace` works on it, `ZooViewChurn` leaves it alone.
    busy: bool = False
    # Rounds of the checker that compared this view, and how many of them saw
    # rows or an error.
    compared: int = 0
    nonempty: int = 0
    errored: int = 0
    # Set once `ZooViewChurn` has put another view in its place.
    dropped: bool = False

    def __post_init__(self) -> None:
        self.mv = MvDef(self.sql)

    def ddl(self) -> list[str]:
        return [
            f"CREATE MATERIALIZED VIEW {self.name}_mv IN CLUSTER compute"
            f" WITH ({RETAIN}) AS {self.sql}",
            f"CREATE VIEW {self.name}_idx AS {self.sql}",
            f"CREATE DEFAULT INDEX IN CLUSTER compute ON {self.name}_idx"
            f" WITH ({RETAIN})",
        ]

    def readers(
        self, ts: int, rng: random.Random
    ) -> list[tuple[str, str, str | None, str, bool]]:
        """Every path to this view's contents at `ts`, as (label, cluster,
        replica, statement, whether it reads the materialized view)."""
        recompute = f"SELECT * FROM ({self.sql}) q AS OF {ts}"
        indexed = f"SELECT * FROM {self.name}_idx AS OF {ts}"
        readers = [
            ("recomputed on quickstart", "quickstart", None, recompute, False),
            (
                "materialized view",
                rng.choice(["quickstart", "compute"]),
                None,
                f"SELECT * FROM {self.name}_mv AS OF {ts}",
                True,
            ),
            ("index on r1", "compute", "r1", indexed, False),
            ("index on r2", "compute", "r2", indexed, False),
        ]
        if not self.errors:
            # TODO: Reenable for fallible views when CPU-363 is fixed. A peek
            # against an index evaluates the query on rows that are absent at
            # its timestamp, so with an index on `t`, `SELECT v / den FROM t`
            # fails for a `den = 0` row that has already been deleted.
            readers.append(("recomputed on compute", "compute", None, recompute, False))
            # A change stream ends at its first error, so it cannot be folded
            # past one to a later state.
            suffix = rng.choice(["mv", "idx"])
            readers.append(
                (
                    f"changes of {self.name}_{suffix} folded",
                    "compute",
                    None,
                    f"SUBSCRIBE (SELECT * FROM {self.name}_{suffix})"
                    f" AS OF {ts - rng.randint(1, 5_000)} UP TO {ts + 1}",
                    suffix == "mv",
                )
            )
        return readers

    def culprits(self, client: MzClient, ts: int) -> int:
        """How many of the rows this view reads had `den = 0` at `ts`."""
        counts = " + ".join(
            f"(SELECT count(*) FROM {table} WHERE den = 0)"
            for table in TABLES
            if table in self.sql
        )
        client.query("SET cluster = quickstart")
        client.query("RESET cluster_replica")
        try:
            return int(client.query(f"SELECT {counts} AS OF {ts}")[0][0])
        except UnexpectedQueryError as e:
            if "could not find a valid timestamp" in str(e):
                raise TransientError(f"{self.name}: {ts} not readable") from None
            raise

    def compare(
        self, client: MzClient, ts: int, rng: random.Random, strict: bool = False
    ) -> Counter | str:
        """Read the view at `ts` through every path, require agreement, and
        return what they agree on, or the error if any of them failed.

        A path that cannot answer is left out, unless `strict`. That is the
        contract of every checker here: correct data or nothing.
        """
        answers: dict[str, Counter | str] = {}
        of_mv = set()
        for label, cluster, replica, sql, mv in self.readers(ts, rng):
            if mv:
                of_mv.add(label)
            try:
                client.query(f"SET cluster = {cluster}")
                client.query(
                    f"SET cluster_replica = {replica}"
                    if replica
                    else "RESET cluster_replica"
                )
                rows = client.query(sql, timeout=READ_TIMEOUT)
            except TransientError:
                if strict:
                    raise
                continue
            except UnexpectedQueryError as e:
                if "could not find a valid timestamp" in str(e):
                    if strict:
                        raise TransientError(f"{label}: {ts} not readable") from None
                    continue
                if not self.errors or DIVISION_BY_ZERO not in str(e):
                    raise
                answers[label] = DIVISION_BY_ZERO
                continue
            if sql.startswith("SUBSCRIBE"):
                folded: Counter = Counter()
                for _, diff, *data in rows:
                    folded[tuple(map(repr, data))] += int(diff)
                # A negative count is kept, it is a disagreement.
                answers[label] = Counter({row: n for row, n in folded.items() if n})
            else:
                answers[label] = canonical(rows)
        # Looked up after the reads: a replacement that one of them saw the
        # rows of was recorded before it was applied.
        defs = self.mv.at(ts)
        if defs != [self.sql]:
            replaced = {label: answers.pop(label) for label in of_mv & set(answers)}
            self.compare_replaced(client, ts, defs, replaced, strict)
        if len(answers) < 2:
            raise TransientError(f"{self.name}: fewer than two paths answered")
        failed = [label for label, a in answers.items() if a == DIVISION_BY_ZERO]
        if failed and self.errors == EAGER:
            if not self.culprits(client, ts):
                raise InvariantViolation(
                    f"{self.name} at {ts}: {failed} fail with {DIVISION_BY_ZERO},"
                    f" and no row it reads has den = 0. Definition: {self.sql}"
                )
            answers = {
                label: a for label, a in answers.items() if a != DIVISION_BY_ZERO
            }
            if not answers:
                return DIVISION_BY_ZERO
        (first, expected), *others = answers.items()
        for label, answer in others:
            if answer != expected:
                raise InvariantViolation(
                    f"{self.name} at {ts}: {first} and {label} disagree."
                    f" {first}: {describe(expected, answer)}."
                    f" {label}: {describe(answer, expected)}."
                    f" Definition: {self.sql}"
                )
        return DIVISION_BY_ZERO if failed else expected

    def compare_replaced(
        self,
        client: MzClient,
        ts: int,
        defs: list[str],
        answers: dict[str, Counter | str],
        strict: bool,
    ) -> None:
        """Require that what `<name>_mv` returned at `ts` is the recomputation
        of one of the definitions it may have there."""
        if not answers:
            return
        client.query("SET cluster = quickstart")
        client.query("RESET cluster_replica")
        recomputed: list[Counter | str] = []
        for sql in defs:
            try:
                rows = client.query(
                    f"SELECT * FROM ({sql}) q AS OF {ts}", timeout=READ_TIMEOUT
                )
            except TransientError:
                if strict:
                    raise
                return
            except UnexpectedQueryError as e:
                if "could not find a valid timestamp" not in str(e):
                    raise
                if strict:
                    raise TransientError(f"{self.name}: {ts} not readable") from None
                return
            recomputed.append(canonical(rows))
        for label, answer in answers.items():
            if answer not in recomputed:
                raise InvariantViolation(
                    f"{self.name} at {ts}: {label} is none of the {len(defs)}"
                    f" definitions it may have there."
                    f" {label}: {describe(answer, recomputed[-1])}."
                    f" Recomputed: {describe(recomputed[-1], answer)}."
                    f" Definitions: {defs}. Replaced from {self.mv.frontier},"
                    f" acknowledged by {self.mv.applied}"
                )


def read_timestamp(client: MzClient) -> int:
    # The last read may have left the session pinned to a replica.
    client.query("RESET cluster_replica")
    return int(client.query("SELECT mz_now()::text")[0][0])


def describe(answer: Counter | str, other: Counter | str) -> str:
    if isinstance(answer, str):
        return f"error {answer!r}"
    extra = answer - other if isinstance(other, Counter) else answer
    rows = [f"{n}x ({', '.join(row)})" for row, n in sorted(extra.items())[:5]]
    return f"{sum(answer.values())} rows, not in the other: {rows}"


class ZooChurn(Action):
    """Insert, update and delete rows of the tables the views read.

    Nothing is remembered: the oracle compares the views with each other, so
    it holds whichever of these applied.
    """

    name = "zoo-churn"

    def __init__(self, rng: random.Random, client: MzClient) -> None:
        super().__init__(rng)
        self.client = client

    def run(self) -> Outcome | None:
        table = self.rng.choice(TABLES)
        roll = self.rng.random()
        if roll < 0.45:
            rows = [random_row(self.rng, 0.01) for _ in range(self.rng.randint(1, 4))]
            if self.rng.random() < 0.2:
                # The same row twice, so multiplicities above one exist.
                rows.append(rows[0])
            sql = f"INSERT INTO {table} VALUES {', '.join(rows)}"
        elif roll < 0.7:
            sql = f"DELETE FROM {table} WHERE {key_predicate(self.rng)}"
        elif roll < 0.95:
            col = self.rng.choice([*VALUES, "at"])
            value = "now()" if col == "at" else self.rng.choice(VALUES[col])
            sql = f"UPDATE {table} SET {col} = {value} WHERE {key_predicate(self.rng)}"
        else:
            # Ends the error state of every view that divides by `den`.
            sql = f"DELETE FROM {table} WHERE den = 0"
        return self.client.write(sql)

    def close(self) -> None:
        self.client.reset()


class Zoo:
    """The views under comparison, shared by the workers and the checkers.

    A slot is replaced by assigning to it, and a reader takes the view out of
    its slot once per round, so neither needs the lock.
    """

    def __init__(self) -> None:
        self.views: list[View] = []
        self.names = itertools.count()
        self.replaced = 0
        # Held by the one worker that is changing the views.
        self.churning = threading.Lock()
        self.next_churn = 0.0
        # Names whose objects may still exist.
        self.garbage: list[str] = []
        self.next_replace = 0.0
        self.replacement: Replacement | None = None
        self.replacements = 0

    def fresh_name(self) -> str:
        return f"zoo_{next(self.names)}"


class ZooViewChurn(Action):
    """Replace one view by a newly generated one.

    The views of `setup` are created over tables at rest and with every
    replica up. One created here takes its first snapshot from tables that are
    being written and from replicas that may be down or cut off.
    """

    name = "zoo-view-churn"

    def __init__(self, rng: random.Random, client: MzClient, zoo: Zoo) -> None:
        super().__init__(rng)
        self.client = client
        self.zoo = zoo
        self.generator = ViewGenerator(rng)

    def run(self) -> Outcome | None:
        zoo = self.zoo
        if time.monotonic() < zoo.next_churn or not zoo.churning.acquire(False):
            return None
        try:
            zoo.next_churn = time.monotonic() + self.rng.uniform(2.0, 6.0)
            return self.replace()
        finally:
            zoo.churning.release()

    def replace(self) -> Outcome | None:
        zoo = self.zoo
        zoo.garbage = [name for name in zoo.garbage if not self.drop(name)]
        # A view leaves only after it was compared, so none is created and
        # dropped unchecked.
        slots = [
            i
            for i, view in enumerate(zoo.views)
            if view.compared >= 2 and not view.busy
        ]
        if not slots:
            return None
        rel, errors = self.generator.view()
        sql = rel.sql
        try:
            count = int(
                self.client.query(
                    f"SELECT count(*) FROM ({sql}) q", timeout=READ_TIMEOUT
                )[0][0]
            )
        except UnexpectedQueryError as e:
            if DIVISION_BY_ZERO in str(e):
                return None
            raise
        if not 0 < count <= max_rows(sql):
            return None
        view = View(zoo.fresh_name(), sql, errors, rel.cols)
        for ddl in view.ddl():
            outcome = self.client.write(ddl, timeout=120)
            if outcome != Outcome.COMMITTED:
                zoo.garbage.append(view.name)
                return outcome
        self.client.ctx.log.log("view", f"{view.name}: {sql}", echo=False)
        slot = self.rng.choice(slots)
        old = zoo.views[slot]
        zoo.views[slot] = view
        old.dropped = True
        zoo.replaced += 1
        zoo.garbage.append(old.name)
        return Outcome.COMMITTED

    def drop(self, name: str) -> bool:
        return all(
            self.client.write(sql, timeout=120) == Outcome.COMMITTED
            for sql in [
                f"DROP MATERIALIZED VIEW IF EXISTS {name}_mv CASCADE",
                f"DROP VIEW IF EXISTS {name}_idx CASCADE",
            ]
        )

    def close(self) -> None:
        self.client.reset()


# Why a replacement is rejected for a view it cannot be checked on. Its schema
# includes nullability and keys, which the filter of `ZooReplace` can change,
# and a view whose plan is a constant has a sealed shard.
NOT_REPLACEABLE = [
    "replacement schema differs from target schema",
    "is sealed and thus cannot be replaced",
]


@dataclass
class Replacement:
    """One replacement of `ZooReplace`, from its creation to its outcome."""

    view: View
    name: str
    sql: str
    created: float
    # created, then opened once `view.mv` allows for it, then applied.
    state: str = "created"
    # `APPLY REPLACEMENT` was sent and not answered.
    maybe_applied: bool = False
    # It may exist and is to be dropped unapplied.
    abandoned: bool = False


class ZooReplace(Action):
    """Change the definition of one materialized view in place.

    `CREATE REPLACEMENT MATERIALIZED VIEW` computes the new definition next
    to the old one, and `APPLY REPLACEMENT` makes the view continue with it.
    The new definition keeps some of the old one's rows, so the contents
    change at the cutover, and at every timestamp the view's readers have to
    see all of one definition's rows and none of the other's.
    """

    name = "zoo-replace"

    def __init__(self, rng: random.Random, client: MzClient, zoo: Zoo) -> None:
        super().__init__(rng)
        self.client = client
        self.zoo = zoo
        self.generator = ViewGenerator(rng)

    def run(self) -> Outcome | None:
        zoo = self.zoo
        if time.monotonic() < zoo.next_replace or not zoo.churning.acquire(False):
            return None
        try:
            zoo.next_replace = time.monotonic() + self.rng.uniform(1.0, 4.0)
            r = zoo.replacement
            if r is None:
                return self.create()
            if r.abandoned:
                outcome = self.client.write(
                    f"DROP MATERIALIZED VIEW IF EXISTS {r.name}", timeout=120
                )
                if outcome == Outcome.COMMITTED:
                    self.done(r)
                return outcome
            return self.apply(r)
        finally:
            zoo.churning.release()

    def done(self, r: Replacement) -> None:
        r.view.busy = False
        self.zoo.replacement = None

    def create(self) -> Outcome | None:
        zoo = self.zoo
        views = [
            view
            for view in zoo.views
            # One replacement per view, which is all `MvDef` describes.
            if view.cols and view.compared and view.mv.old is None
        ]
        if not views:
            return None
        view = self.rng.choice(views)
        atom = self.generator.atom(Rel(view.sql, view.cols), "q")
        # IS NOT TRUE keeps the columns the predicate reads nullable.
        sql = f"SELECT * FROM ({view.sql}) q WHERE ({atom}) IS NOT TRUE"
        r = Replacement(view, f"{view.name}_r{next(zoo.names)}", sql, time.monotonic())
        view.busy = True
        zoo.replacement = r
        try:
            outcome = self.client.write(
                f"CREATE REPLACEMENT MATERIALIZED VIEW {r.name} FOR {view.name}_mv"
                f" IN CLUSTER compute WITH ({RETAIN}) AS {sql}",
                timeout=120,
            )
        except UnexpectedQueryError as e:
            if not any(reason in str(e) for reason in NOT_REPLACEABLE):
                raise
            self.done(r)
            return Outcome.FAILED
        if outcome != Outcome.COMMITTED:
            # The view cannot get another replacement while this one exists.
            r.abandoned = True
        return outcome

    def apply(self, r: Replacement) -> Outcome | None:
        view = r.view
        if r.state == "created":
            # The documented order, and without it after a while: a
            # replacement that cannot hydrate must not hold up the others.
            if time.monotonic() - r.created < 20 and not self.hydrated(r.name):
                return None
            frontier = self.frontier(view)
            if frontier is None:
                return None
            # Before APPLY is sent, so that no reader gets the new
            # definition's rows while this still names the old one alone.
            view.mv = MvDef(r.sql, view.mv.sql, frontier)
            r.state = "opened"
            self.log(f"{r.name}: applying, {view.name}_mv is written up to {frontier}")
        if r.state == "opened":
            if r.maybe_applied and not self.exists(r.name):
                outcome = Outcome.COMMITTED
            else:
                outcome = self.client.write(
                    f"ALTER MATERIALIZED VIEW {view.name}_mv APPLY REPLACEMENT"
                    f" {r.name}",
                    timeout=60,
                )
            if outcome != Outcome.COMMITTED:
                r.maybe_applied = True
                return outcome
            r.state = "applied"
        view.mv = replace(view.mv, applied=read_timestamp(self.client))
        self.log(f"{r.name}: applied by {view.mv.applied}: {r.sql}")
        self.zoo.replacements += 1
        self.done(r)
        return Outcome.COMMITTED

    def log(self, message: str) -> None:
        self.client.ctx.log.log("replace", message, echo=False)

    def hydrated(self, name: str) -> bool:
        rows = self.client.query(
            "SELECT bool_and(h.hydrated) FROM mz_internal.mz_hydration_statuses h"
            " JOIN mz_catalog.mz_materialized_views v ON h.object_id = v.id"
            f" WHERE v.name = '{name}'"
        )
        return bool(rows and rows[0][0])

    def exists(self, name: str) -> bool:
        rows = self.client.query(
            f"SELECT count(*) FROM mz_catalog.mz_materialized_views"
            f" WHERE name = '{name}'"
        )
        return int(rows[0][0]) > 0

    def frontier(self, view: View) -> int | None:
        rows = self.client.query(
            "SELECT f.write_frontier::text FROM mz_internal.mz_frontiers f"
            " JOIN mz_catalog.mz_materialized_views v ON f.object_id = v.id"
            f" WHERE v.name = '{view.name}_mv'"
        )
        return int(rows[0][0]) if rows and rows[0][0] is not None else None

    def close(self) -> None:
        self.client.reset()


class ViewDiffPeek(Checker):
    """Compares one view per round, at a timestamp in the past.

    In the past so that it is already readable instead of something every
    path has to wait for, and by a varying amount, up to where the retained
    history ends, so that compacted history is read as well as the newest
    state.
    """

    pause = (0.0, 0.2)

    def __init__(
        self, rng: random.Random, ctx: ScenarioContext, zoo: Zoo, index: int
    ) -> None:
        super().__init__(rng)
        self.name = f"view-diff-{index}"
        self.ctx = ctx
        self.views = zoo.views
        self.client = MzClient(ctx, self.name)
        # Spread over the views, so two checkers do not visit them in step.
        self.next = index * 7

    def check_once(self) -> None:
        # Advances on a skipped round too, so one view that cannot be read
        # does not keep the others from being compared.
        view = self.views[self.next % len(self.views)]
        self.next += 1
        back = 59_000 if self.rng.random() < 0.2 else 10_000
        ts = read_timestamp(self.client) - self.rng.randint(1_000, back)
        try:
            answer = view.compare(self.client, ts, self.rng)
        except InvariantViolation:
            dump_tables(self.ctx, self.client, ts)
            raise
        view.compared += 1
        if answer == DIVISION_BY_ZERO:
            view.errored += 1
        elif answer:
            view.nonempty += 1
        self.validations += 1

    def close(self) -> None:
        self.client.reset()


def dump_tables(ctx: ScenarioContext, client: MzClient, ts: int) -> None:
    """Log the rows the views read at `ts`, which a reproduction outside the
    run needs and which are no longer readable a minute later."""
    try:
        client.query("SET cluster = quickstart")
        client.query("RESET cluster_replica")
        for table in TABLES:
            # As text, which is what a reproduction inserts.
            rows = client.query(
                f"SELECT {', '.join(f'{col}::text' for col in COLUMNS)}, den,"
                f" at::text FROM {table} AS OF {ts}"
            )
            ctx.log.log("diag", f"{table} at {ts}: {rows}", echo=False)
    except Exception as e:
        # Best effort, the violation itself must be what the run reports.
        ctx.log.log("diag", f"table dump at {ts} failed: {e}", echo=False)


class ViewTail(SubscribeChecker):
    """Follows the changes of one relation as the two-replica cluster reports
    them, and compares the state at timestamps it reports complete with a
    recomputation.

    `ViewDiffPeek` folds the changes up to a timestamp of its own choosing,
    after the fact. A change that is reported after its timestamp was reported
    complete is in that fold and missing here.
    """

    pause = (0.0, 0.1)

    def __init__(
        self, rng: random.Random, ctx: ScenarioContext, zoo: Zoo, index: int
    ) -> None:
        super().__init__(
            rng,
            ctx,
            f"view-tail-{index}",
            "",
            cluster="compute",
            # One of them resumes after a lost connection from where it was,
            # without a snapshot, and the others start over.
            durable=index == 0,
        )
        self.views = zoo.views
        self.reference = MzClient(ctx, f"{self.name}-reference")
        self.view: View | None = None
        # Whether it follows the materialized view of `view`.
        self.of_mv = False
        self.sql = ""
        self.retarget_at = 0.0
        self.validate_until = 0.0

    def check_once(self) -> None:
        if (self.view and self.view.dropped) or time.monotonic() >= self.retarget_at:
            self.retarget()
        super().check_once()

    def _process(self, rows: list[tuple]) -> None:
        self.validate_until = time.monotonic() + 0.6
        # Folded by `repr`, see `canonical`.
        super()._process([(*row[:3], *map(repr, row[3:])) for row in rows])

    def retarget(self) -> None:
        """Follow another relation, from a snapshot taken during the writes."""
        # A change stream ends at its first error.
        views = [view for view in self.views if not view.errors]
        if views and self.rng.random() < 0.8:
            self.view = self.rng.choice(views)
            self.of_mv = self.rng.random() < 0.5
            relation = f"{self.view.name}_{'mv' if self.of_mv else 'idx'}"
            self.sql = self.view.sql
        else:
            self.view = None
            self.of_mv = False
            relation = self.rng.choice(TABLES)
            self.sql = f"SELECT * FROM {relation}"
        self.inner_query = f"SELECT * FROM {relation}"
        self.retarget_at = time.monotonic() + self.rng.uniform(20.0, 90.0)
        self.recycle()

    def _validate_snapshot(self, ts: int) -> None:
        # The tables change at many timestamps per second, and a recomputation
        # of each would leave the stream behind until its timestamps are no
        # longer retained. So a few of every fetch, chosen at random.
        if time.monotonic() < self.validate_until and self.rng.random() < 0.3:
            super()._validate_snapshot(ts)

    def validate_state(self, state: dict[tuple, int], ts: int) -> None:
        got = Counter(state)
        # Looked up after the changes arrived, see `View.compare`.
        defs = self.view.mv.at(ts) if self.view and self.of_mv else [self.sql]
        expected: Counter = Counter()
        for sql in defs:
            try:
                self.reference.query("SET cluster = quickstart")
                rows = self.reference.query(
                    f"SELECT * FROM ({sql}) q AS OF {ts}", timeout=READ_TIMEOUT
                )
            except (TransientError, UnexpectedQueryError) as e:
                unreadable = "could not find a valid timestamp" in str(e)
                if isinstance(e, UnexpectedQueryError) and not unreadable:
                    raise
                # The round ends here and the rest of what it fetched is lost,
                # so the stream cannot be continued.
                self.recycle()
                raise TransientError(
                    f"{self.name}: no reference at {ts}: {e}"
                ) from None
            expected = canonical(rows)
            if got == expected:
                return
        dump_tables(self.ctx, self.reference, ts)
        raise InvariantViolation(
            f"{self.inner_query} at {ts}: its changes and its recomputation"
            f" disagree. Changes: {describe(got, expected)}."
            f" Recomputed: {describe(expected, got)}. Definitions: {defs}"
        )

    def close(self) -> None:
        super().close()
        self.reference.reset()


class ViewZoo(Scenario):
    name = "view-zoo"
    services: list[str] = []
    legs = [
        "metadata",
        "blob",
        "clusterd-compute",
        "clusterd-compute2",
        "pubsub-compute",
        "pubsub-compute2",
    ]

    def __init__(self, ctx: ScenarioContext) -> None:
        super().__init__(ctx)
        self.zoo = Zoo()

    def setup(self) -> None:
        client = MzClient(self.ctx, "setup")
        rng = random.Random(self.ctx.rng.randrange(SEED_RANGE))
        columns = ", ".join(f"{col} {type}" for col, (type, _) in COLUMNS.items())
        for table in TABLES:
            rows = ", ".join(random_row(rng, 0.0) for _ in range(SEED_ROWS))
            for sql in [
                f"CREATE TABLE {table} ({columns}, den int, at timestamptz)"
                f" WITH ({RETAIN})",
                f"INSERT INTO {table} VALUES {rows}",
                # Recomputing on the compute cluster reads the tables through
                # these, and on quickstart from persist, with filters pushed
                # down. Two more paths that have to agree.
                f"CREATE INDEX IN CLUSTER compute ON {table} (k) WITH ({RETAIN})",
                f"CREATE INDEX IN CLUSTER compute ON {table} (g) WITH ({RETAIN})",
            ]:
                client.query(sql, timeout=120)
        generator = ViewGenerator(rng)
        # Scaled like the writers, since every write updates every view.
        views = self.zoo.views
        while len(views) < 2 * self.ctx.complexity.workers:
            rel, errors = generator.view()
            sql = rel.sql
            # Over the seed rows, so the accepted views depend on the seed
            # alone. An empty view would pass every comparison vacuously.
            count = int(client.query(f"SELECT count(*) FROM ({sql}) q")[0][0])
            if not 0 < count <= max_rows(sql):
                continue
            view = View(self.zoo.fresh_name(), sql, errors, rel.cols)
            for ddl in view.ddl():
                client.query(ddl, timeout=120)
            self.ctx.log.log("view", f"{view.name}: {sql}", echo=False)
            views.append(view)
        client.reset()

    def make_worker(self, index: int, rng: random.Random) -> WorkerBundle:
        client = MzClient(self.ctx, f"worker-{index}")
        return WorkerBundle(
            actions=[
                ZooChurn(rng, client),
                ZooViewChurn(rng, client, self.zoo),
                ZooReplace(rng, client, self.zoo),
            ],
            # The other two pace themselves, see `Zoo`.
            weights=[8, 1, 1],
        )

    def checkers(self) -> list[Checker]:
        def rng() -> random.Random:
            return random.Random(self.ctx.rng.randrange(SEED_RANGE))

        return [
            *(ViewDiffPeek(rng(), self.ctx, self.zoo, i) for i in range(2)),
            *(ViewTail(rng(), self.ctx, self.zoo, i) for i in range(3)),
        ]

    def converge(self) -> None:
        client = MzClient(self.ctx, "converge")
        rng = random.Random(self.ctx.rng.randrange(SEED_RANGE))

        def agree() -> bool:
            ts = read_timestamp(client) - 1_000
            for view in self.zoo.views:
                view.compare(client, ts, rng, strict=True)
            return True

        wait_until(agree, CONVERGE_TIMEOUT, "every view answering through every path")
        for view in self.zoo.views:
            view.compared += 1
        client.reset()

    def final_check(self) -> None:
        self.ctx.log.log(
            "stats",
            f"views replaced: {self.zoo.replaced}, definitions replaced:"
            f" {self.zoo.replacements}",
        )
        for view in self.zoo.views:
            self.ctx.log.log(
                "stats",
                f"{view.name}: compared {view.compared} times, {view.nonempty}"
                f" with rows, {view.errored} with an error",
                echo=False,
            )
            if view.compared == 0:
                raise InvariantViolation(
                    f"vacuous run: {view.name} was never compared: {view.sql}"
                )
