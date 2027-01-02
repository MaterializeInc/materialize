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

# Define x source
define
DefSource name=x
  - c0: bigint
  - c1: bigint
----
Source defined as t0

# Define y source
define
DefSource name=y keys=[[#0]]
  - c0: bigint
  - c1: bigint
----
Source defined as t1


# ProvInfo inference (basic cases)
# --------------------------------

# Simple get.
# [ProvInfo {
#   id: t0,
#   dereferenced_projection: [#0, #1],
#   exact: true
# }]
apply pipeline=RedundantJoin
Get x
----
Get x

# Chain of projections.
# [ProvInfo {
#   id: t0,
#   dereferenced_projection: [#1, #1, #0],
#   exact: true
# }]
apply pipeline=RedundantJoin
Project (#0, #0, #1)
  Project (#1, #0)
    Get x
----
Project (#0, #0, #1)
  Project (#1, #0)
    Get x

# Map.
# [ProvInfo {
#   id: t0,
#   dereferenced_projection: [#1, #0, _, #1 > #0]
#   exact: true
# }]
apply pipeline=RedundantJoin
Map (5, #0 > #1)
  Project (#1, #0)
    Get x
----
Map (5, (#0 > #1))
  Project (#1, #0)
    Get x

# Filter.
# [ProvInfo {
#   id: t0,
#   dereferenced_projection: [#0, #1]
#   exact: false
# }]
apply pipeline=RedundantJoin
Filter #0 > 5
  Get x
----
Filter (#0 > 5)
  Get x

# Map + Project With Let/Get bindings.
# [ProvInfo {
#   id: t0,
#   dereferenced_projection: [_, #1, #0, #1, #0 > #1],
#   exact: true
#  },
#  ProvInfo {
#   id: l0,
#   dereferenced_projection: [#2, #1, #0, #1, #0 > #1],
#   exact: true
# }]
apply pipeline=RedundantJoin
Return
  Map (#1, (#2 > #1))
    Project (#2, #1, #0)
      Get l0
With
  cte l0 =
    Map (3)
      Get x
----
With
  cte l0 =
    Map (3)
      Get x
Return
  Map (#1, (#2 > #1))
    Project (#2, #1, #0)
      Get l0



# Redundant join elimination
# --------------------------

# 2-way join, rhs
apply pipeline=RedundantJoin
Join on=(#0 = #2)
  Get x
  Distinct project=[#0]
    Get x
----
Project (#0..=#2)
  Map (#0)
    CrossJoin
      Get x

# 2-way join, rhs references a local binding with the same properties as above.
apply pipeline=RedundantJoin
Return
  Join on=(#0 = #2)
    Get x
    Get l0
With
  cte l0 =
    Distinct project=[#0]
      Get x
----
With
  cte l0 =
    Distinct project=[#0]
      Get x
Return
  Project (#0..=#2)
    Map (#0)
      CrossJoin
        Get x


# Distinct handling.
#
# This is sensitive to skipping empty projections the `is_trivial` method
# when pruning `ProvInfo` instances.
apply pipeline=RedundantJoin
Project (#1, #2, #0)
  Map (123, 0)
    Join on=(0 = #0)
      Distinct
        Get x
      Filter (#0) IS NOT NULL
        Get x
----
Project (#1, #2, #0)
  Map (123, 0)
    Project (#0, #1)
      Join on=(#0 = 0)
        Filter (#0) IS NOT NULL
          Get x


## LetRec cases
## ------------


# Project around a LetRec (1)
apply pipeline=RedundantJoin
Return
  Get l0
With Mutually Recursive
  cte l0 = // { types: "(bigint, bigint, bigint)" }
    Distinct project=[#0, #1, #2]
      Union
        Get l0
        Join on=(#2 = (#0 % 2))
          Get x
          Distinct project=[(#0 % 2)]
            Project (#0)
              Get x
----
With Mutually Recursive
  cte l0 =
    Distinct project=[#0..=#2]
      Union
        Get l0
        Project (#0..=#2)
          Map ((#0 % 2))
            CrossJoin
              Get x
Return
  Get l0


# Ensure that we're not double-counting in `remove_uses`.
apply pipeline=RedundantJoin
Return
  Get l1
With Mutually Recursive
  cte l1 = // { types: "(bigint)" }
    Return
      Threshold
        Union
          Get l1
          Negate
            Get l0
    With Mutually Recursive
      cte l0 = // { types: "(bigint)" }
        Union
          Get l1
          Get l0
----
With Mutually Recursive
  cte l1 =
    With Mutually Recursive
      cte l0 =
        Union
          Get l1
          Get l0
    Return
      Threshold
        Union
          Get l1
          Negate
            Get l0
Return
  Get l1


## Filters on the redundant input
## ------------------------------

# Example SQL: select * from x where c0 = any(array[1, 3]);
# Without the feature flag a filter makes the input not redundant.
apply pipeline=RedundantJoin
Join on=(#0 = #2)
  Get x
  Distinct project=[#0]
    Filter (#0 = 1) OR (#0 = 3)
      Get x
----
Join on=(#0 = #2)
  Get x
  Distinct project=[#0]
    Filter ((#0 = 1) OR (#0 = 3))
      Get x

# A filter that reads only the join key replaces the join.
apply pipeline=RedundantJoin enable_redundant_join_through_filters=true
Join on=(#0 = #2)
  Get x
  Distinct project=[#0]
    Filter (#0 = 1) OR (#0 = 3)
      Get x
----
Project (#0..=#2)
  Map (#0)
    Filter ((#0 = 1) OR (#0 = 3))
      CrossJoin
        Get x

# The filters may sit anywhere below the distinct, and read expressions of the key.
apply pipeline=RedundantJoin enable_redundant_join_through_filters=true
Join on=(#0 = #2)
  Filter (#1 = 7)
    Get x
  Distinct project=[#0]
    Filter (#1 > 5)
      Map ((#0 + 1))
        Filter (#0 < 9)
          Project (#0)
            Get x
----
Project (#0..=#2)
  Map (#0)
    Filter (#0 < 9) AND ((#0 + 1) > 5)
      CrossJoin
        Filter (#1 = 7)
          Get x

# The join key is both columns, so the filter may read both.
apply pipeline=RedundantJoin enable_redundant_join_through_filters=true
Join on=(#0 = #2 AND #1 = #3)
  Get x
  Distinct project=[#0, #1]
    Filter (#0 > #1)
      Get x
----
Project (#0..=#3)
  Map (#0, #1)
    Filter (#0 > #1)
      CrossJoin
        Get x

# Not redundant: rows of `x` with equal `#0` can differ in whether they pass a filter on `#1`.
apply pipeline=RedundantJoin enable_redundant_join_through_filters=true
Join on=(#0 = #2)
  Get x
  Distinct project=[#0]
    Filter (#1 > 5)
      Get x
----
Join on=(#0 = #2)
  Get x
  Distinct project=[#0]
    Filter (#1 > 5)
      Get x

# Not redundant: the branches of the union keep different rows.
apply pipeline=RedundantJoin enable_redundant_join_through_filters=true
Join on=(#0 = #2)
  Get x
  Distinct project=[#0]
    Union
      Filter (#0 > 5)
        Project (#0)
          Get x
      Filter (#0 < 2)
        Project (#0)
          Get x
----
Join on=(#0 = #2)
  Get x
  Distinct project=[#0]
    Union
      Filter (#0 > 5)
        Project (#0)
          Get x
      Filter (#0 < 2)
        Project (#0)
          Get x

# Branches with the same filter keep the same rows.
apply pipeline=RedundantJoin enable_redundant_join_through_filters=true
Join on=(#0 = #2)
  Get x
  Distinct project=[#0]
    Union
      Filter (#0 > 5)
        Project (#0)
          Get x
      Filter (#0 > 5)
        Project (#0)
          Get x
----
Project (#0..=#2)
  Map (#0)
    Filter (#0 > 5)
      CrossJoin
        Get x
