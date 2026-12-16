// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The LIR variants that the corpus need not reach.
//!
//! An exemption gives up checking that stored plans of that shape replay
//! correctly, so the optimizer team reviews every change here (see CODEOWNERS).
//! A variant that SQL can reach but no corpus query does yet carries a `TODO`
//! naming a Linear issue.

/// Enums whose variants the corpus need not reach. These are vocabularies
/// carried inside plans, not plan structure.
pub const EXEMPT_ENUMS: &[(&str, &str)] = &[
    (
        "AggregateFunc",
        "functions, recorded by the builtin registry",
    ),
    ("BinaryFunc", "functions, recorded by the builtin registry"),
    ("TableFunc", "functions, recorded by the builtin registry"),
    ("UnaryFunc", "functions, recorded by the builtin registry"),
    (
        "VariadicFunc",
        "functions, recorded by the builtin registry",
    ),
    ("DateTimeField", "a function payload"),
    ("DateTimeFormatNode", "a function payload"),
    ("DateTimeUnits", "a function payload"),
    ("LagLeadType", "a function payload"),
    ("MatcherImpl", "a function payload"),
    ("OrdinalMode", "a function payload"),
    ("Timezone", "a function payload"),
    ("WindowFrameBound", "a function payload"),
    ("WindowFrameUnits", "a function payload"),
    ("ReprScalarType", "column types"),
    ("SqlScalarType", "column types"),
    ("CatalogItemId", "the namespaces of ids"),
    ("GlobalId", "the namespaces of ids"),
];

/// Variants the corpus cannot reach, of enums it must otherwise cover.
pub const EXEMPT_VARIANTS: &[(&str, &str, &str)] = &[
    (
        "BasicPlan",
        "Multiple",
        "`ReduceReduction` (in `fixpoint_logical_02`) gives each basic aggregate a reduce of \
         its own",
    ),
    (
        "PinnedSinkKind",
        "MetricSink",
        "the coordinator pins no metric sink yet, so this exemption goes when it does",
    ),
];
