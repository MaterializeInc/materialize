# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

# Source definitions
# ------------------

# Define t0 source
define
DefSource name=t0
  - c0: bigint
  - c1: bigint
----
Source defined as t0


## Support for wrap- variants
## --------------------------


# Rewrite possible, one column
apply pipeline=FlatMapElimination
FlatMap wrap1(42)
  Get t0
----
Map (42)
  Get t0

# Rewrite possible, two columns
apply pipeline=FlatMapElimination
FlatMap wrap2(0, 7)
  Get t0
----
Map (0, 7)
  Get t0

# Rewrite possible, three columns
apply pipeline=FlatMapElimination
FlatMap wrap3(17, 42, 15)
  Get t0
----
Map (17, 42, 15)
  Get t0

# Rewrite possible, bigger wrap width than input
apply pipeline=FlatMapElimination
FlatMap wrap3(17, 42)
  Get t0
----
Map (17, 42)
  Get t0

# Produces more than one row, must not rewrite these
apply pipeline=FlatMapElimination
FlatMap wrap1(0, 1, 2)
  Get t0
----
FlatMap wrap1(0, 1, 2)
  Get t0

# Produces more than one row, must not rewrite these
apply pipeline=FlatMapElimination
FlatMap wrap2(0, 1, 2, 3)
  Get t0
----
FlatMap wrap2(0, 1, 2, 3)
  Get t0

# Produces more than one row, must not rewrite these
apply pipeline=FlatMapElimination
FlatMap wrap3(0, 1, 2, 3)
  Get t0
----
FlatMap wrap3(0, 1, 2, 3)
  Get t0


## Support for unnest_~ calls
## --------------------------

# Rewrite possible for `unnest_array`
# Example SQL: select unnest(array[f1]) from t1 where f1 = 5;
apply pipeline=FlatMapElimination
FlatMap unnest_array({5})
  Get t0
----
Map (5)
  Get t0

# Rewrite possible for `unnest_list`
# Example SQL: select unnest(list[f1]) from t1 where f1 = 5;
apply pipeline=FlatMapElimination
FlatMap unnest_list([5])
  Get t0
----
Map (5)
  Get t0

# Rewrite not possible: unnest_array(-) argument is not reduced to a literal
apply pipeline=FlatMapElimination
FlatMap unnest_array(array[5])
  Get t0
----
FlatMap unnest_array(array[5])
  Get t0

# Rewrite not possible: unnest_list(-) argument is not reduced to a literal
apply pipeline=FlatMapElimination
FlatMap unnest_list(list[5])
  Get t0
----
FlatMap unnest_list(list[5])
  Get t0

# Rewrite not possible: unnest_array(-) argument is not a singleton
apply pipeline=FlatMapElimination
FlatMap unnest_array({5, 6})
  Get t0
----
FlatMap unnest_array({5, 6})
  Get t0

# Rewrite not possible: unnest_list(-) argument is not a singleton
apply pipeline=FlatMapElimination
FlatMap unnest_list([5, 6])
  Get t0
----
FlatMap unnest_list([5, 6])
  Get t0

# generate_series can produce 0, 1, or more rows, based on its arguments
apply pipeline=FlatMapElimination
FlatMap generate_series(5, 2, 1)
  Get t0
----
Constant <empty>

apply pipeline=FlatMapElimination
FlatMap generate_series(5, 5, 1)
  Get t0
----
Map (5)
  Get t0

apply pipeline=FlatMapElimination
FlatMap generate_series(5, 6, 1)
  Get t0
----
FlatMap generate_series(5, 6, 1)
  Get t0


## Equality filters on table functions with literal arguments
## -----------------------------------------------------------

# Example SQL: select * from t0 where c0 = any(array[1, 2, 3]);
# Without the feature flag the FlatMap stays.
apply pipeline=FlatMapElimination
Filter (#0 = #2)
  FlatMap unnest_array({1, 2, 3})
    Get t0
----
Filter (#0 = #2)
  FlatMap unnest_array({1, 2, 3})
    Get t0

# Elements without duplicates become a filter on the input.
apply pipeline=FlatMapElimination enable_flat_map_equality_rewrite=true
Filter (#0 = #2)
  FlatMap unnest_array({1, 2, 3})
    Get t0
----
Map (case when (#0 = 1) then 1 else case when (#0 = 2) then 2 else 3 end end)
  Filter ((#0 = 1) OR (#0 = 2) OR (#0 = 3))
    Get t0

# The equality may be written either way round, and other predicates stay.
apply pipeline=FlatMapElimination enable_flat_map_equality_rewrite=true
Filter (#2 = (#0 + #1)) AND (#1 > 5)
  FlatMap wrap1(1, 2)
    Get t0
----
Filter (#1 > 5)
  Map (case when ((#0 + #1) = 1) then 1 else 2 end)
    Filter (((#0 + #1) = 1) OR ((#0 + #1) = 2))
      Get t0

# NULL elements match nothing.
apply pipeline=FlatMapElimination enable_flat_map_equality_rewrite=true
Filter (#0 = #2)
  FlatMap wrap1(1, null::bigint, 3, null::bigint)
    Get t0
----
Map (case when (#0 = 1) then 1 else 3 end)
  Filter ((#0 = 1) OR (#0 = 3))
    Get t0

apply pipeline=FlatMapElimination enable_flat_map_equality_rewrite=true
Filter (#0 = #2)
  FlatMap wrap1(null::bigint, null::bigint)
    Get t0
----
Map (null)
  Filter false
    Get t0

# A filter would lose the multiplicity of the repeated element.
apply pipeline=FlatMapElimination enable_flat_map_equality_rewrite=true
Filter (#0 = #2)
  FlatMap wrap1(1, 3, 3)
    Get t0
----
Filter (#0 = #2)
  CrossJoin
    Get t0
    FlatMap wrap1(1, 3, 3)
      Constant
        - ()

# PredicatePushdown turns the filter over the cross join into a join on the equality.
apply pipeline=(FlatMapElimination,PredicatePushdown) enable_flat_map_equality_rewrite=true
Filter (#0 = #2)
  FlatMap wrap1(1, 3, 3)
    Get t0
----
Join on=(#0 = #2)
  Filter true
    Get t0
  Filter (#0) IS NOT NULL
    FlatMap wrap1(1, 3, 3)
      Constant
        - ()

# Too many elements for a filter.
apply pipeline=FlatMapElimination enable_flat_map_equality_rewrite=true
Filter (#0 = #2)
  FlatMap generate_series(1, 1000000, 1)
    Get t0
----
Filter (#0 = #2)
  CrossJoin
    Get t0
    FlatMap generate_series(1, 1000000, 1)
      Constant
        - ()

# Not rewritten: no equality with the output of the table function.
apply pipeline=FlatMapElimination enable_flat_map_equality_rewrite=true
Filter (#0 < #2)
  FlatMap wrap1(1, 2, 3)
    Get t0
----
Filter (#0 < #2)
  FlatMap wrap1(1, 2, 3)
    Get t0

# Not rewritten: the other side of the equality reads no input column.
apply pipeline=FlatMapElimination enable_flat_map_equality_rewrite=true
Filter (#2 = 2)
  FlatMap wrap1(1, 2, 3)
    Get t0
----
Filter (#2 = 2)
  FlatMap wrap1(1, 2, 3)
    Get t0

# Not rewritten: the other side of the equality reads the output of the table function.
apply pipeline=FlatMapElimination enable_flat_map_equality_rewrite=true
Filter (#2 = (#0 + #2))
  FlatMap wrap1(1, 2, 3)
    Get t0
----
Filter (#2 = (#0 + #2))
  FlatMap wrap1(1, 2, 3)
    Get t0

# Not rewritten: an argument is not a literal.
apply pipeline=FlatMapElimination enable_flat_map_equality_rewrite=true
Filter (#0 = #2)
  FlatMap wrap1(1, #1)
    Get t0
----
Filter (#0 = #2)
  FlatMap wrap1(1, #1)
    Get t0

# Not rewritten: the table function has several output columns.
apply pipeline=FlatMapElimination enable_flat_map_equality_rewrite=true
Filter (#0 = #2)
  FlatMap wrap2(1, 2, 3, 4)
    Get t0
----
Filter (#0 = #2)
  FlatMap wrap2(1, 2, 3, 4)
    Get t0
