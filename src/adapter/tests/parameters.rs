// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

#![recursion_limit = "256"]

use mz_adapter::catalog::Catalog;
use mz_ore::collections::CollectionExt;
use mz_repr::SqlScalarType;
use mz_sql::plan::PlanContext;

#[mz_ore::test(tokio::test)]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `TLS_client_method` on OS `linux`
async fn test_parameter_type_inference() {
    let test_cases = vec![
        (
            "SELECT $1, $2, $3",
            vec![
                SqlScalarType::String,
                SqlScalarType::String,
                SqlScalarType::String,
            ],
        ),
        (
            "VALUES($1, $2, $3)",
            vec![
                SqlScalarType::String,
                SqlScalarType::String,
                SqlScalarType::String,
            ],
        ),
        (
            "SELECT 1 GROUP BY $1, $2, $3",
            vec![
                SqlScalarType::String,
                SqlScalarType::String,
                SqlScalarType::String,
            ],
        ),
        (
            "SELECT 1 ORDER BY $1, $2, $3",
            vec![
                SqlScalarType::String,
                SqlScalarType::String,
                SqlScalarType::String,
            ],
        ),
        (
            "SELECT ($1), (((($2))))",
            vec![SqlScalarType::String, SqlScalarType::String],
        ),
        ("SELECT $1::pg_catalog.int4", vec![SqlScalarType::Int32]),
        ("SELECT 1 WHERE $1", vec![SqlScalarType::Bool]),
        ("SELECT 1 HAVING $1", vec![SqlScalarType::Bool]),
        (
            "SELECT 1 FROM (VALUES (1)) a JOIN (VALUES (1)) b ON $1",
            vec![SqlScalarType::Bool],
        ),
        (
            "SELECT CASE WHEN $1 THEN 1 ELSE 0 END",
            vec![SqlScalarType::Bool],
        ),
        (
            "SELECT CASE WHEN true THEN $1 ELSE $2 END",
            vec![SqlScalarType::String, SqlScalarType::String],
        ),
        (
            "SELECT CASE WHEN true THEN $1 ELSE 1 END",
            vec![SqlScalarType::Int32],
        ),
        ("SELECT pg_catalog.abs($1)", vec![SqlScalarType::Float64]),
        ("SELECT pg_catalog.ascii($1)", vec![SqlScalarType::String]),
        (
            "SELECT coalesce($1, $2, $3)",
            vec![
                SqlScalarType::String,
                SqlScalarType::String,
                SqlScalarType::String,
            ],
        ),
        ("SELECT coalesce($1, 1)", vec![SqlScalarType::Int32]),
        (
            "SELECT pg_catalog.substr($1, $2)",
            vec![SqlScalarType::String, SqlScalarType::Int32],
        ),
        (
            "SELECT pg_catalog.substring($1, $2)",
            vec![SqlScalarType::String, SqlScalarType::Int32],
        ),
        (
            "SELECT $1 LIKE $2",
            vec![SqlScalarType::String, SqlScalarType::String],
        ),
        ("SELECT NOT $1", vec![SqlScalarType::Bool]),
        (
            "SELECT $1 AND $2",
            vec![SqlScalarType::Bool, SqlScalarType::Bool],
        ),
        (
            "SELECT $1 OR $2",
            vec![SqlScalarType::Bool, SqlScalarType::Bool],
        ),
        ("SELECT +$1", vec![SqlScalarType::Float64]),
        ("SELECT $1 < 1", vec![SqlScalarType::Int32]),
        (
            "SELECT $1 < $2",
            vec![SqlScalarType::String, SqlScalarType::String],
        ),
        ("SELECT $1 + 1", vec![SqlScalarType::Int32]),
        (
            "SELECT $1 + 1.0",
            vec![SqlScalarType::Numeric { max_scale: None }],
        ),
        (
            "SELECT '1970-01-01 00:00:00'::pg_catalog.timestamp + $1",
            vec![SqlScalarType::Interval],
        ),
        (
            "SELECT $1 + '1970-01-01 00:00:00'::pg_catalog.timestamp",
            vec![SqlScalarType::Interval],
        ),
        (
            "SELECT $1::pg_catalog.int4, $1 + $2",
            vec![SqlScalarType::Int32, SqlScalarType::Int32],
        ),
        (
            "SELECT '[0, 1, 2]'::pg_catalog.jsonb - $1",
            vec![SqlScalarType::String],
        ),
    ];

    Catalog::with_debug(|catalog| async move {
        let conn_catalog = catalog.for_system_session();
        for (sql, types) in test_cases {
            let stmt = mz_sql::parse::parse(sql).unwrap().into_element().ast;
            let (stmt, resolved_ids) = mz_sql::names::resolve(&conn_catalog, stmt).unwrap();
            let desc = mz_sql::plan::describe(
                &PlanContext::zero(),
                &conn_catalog,
                stmt,
                &[],
                &resolved_ids,
            )
            .unwrap();
            assert_eq!(desc.param_types, types);
        }
        catalog.expire().await;
    })
    .await
}
