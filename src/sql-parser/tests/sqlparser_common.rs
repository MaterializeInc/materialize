// Copyright 2018 sqlparser-rs contributors. All rights reserved.
// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// This file is derived from the sqlparser-rs project, available at
// https://github.com/andygrove/sqlparser-rs. It was incorporated
// directly into Materialize on December 21, 2019.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License in the LICENSE file at the
// root of this repository, or online at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::error::Error;
use std::iter;

use datadriven::walk;
use itertools::Itertools;
use mz_ore::assert_ok;
use mz_sql_parser::ast::display::AstDisplay;
use mz_sql_parser::ast::visit::Visit;
use mz_sql_parser::ast::visit_mut::{self, VisitMut};
use mz_sql_parser::ast::{AstInfo, Expr, Ident, Raw, RawDataType, RawItemName};
use mz_sql_parser::datadriven_testcase;
use mz_sql_parser::parser::{
    self, MAX_STATEMENT_BATCH_SIZE, parse_statements, parse_statements_with_limit,
};

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn datadriven() {
    walk("tests/testdata", |f| {
        f.run(|tc| -> String { datadriven_testcase(tc) })
    });
}

#[mz_ore::test]
fn query_policy_syntax() {
    use mz_sql_parser::ast::{QueryPolicyOption, Statement, Value};

    let sql = "CREATE QUERY POLICY guarded (MODE = 'enforce', RULES (no_slow (action = 'reject', metric = 'query_plan_includes', value = 'temporary_dataflow'), no_persist (action = 'reject', metric = 'query_plan_includes', value = 'storage_read')))";
    let ast = parse_statements(sql).unwrap().remove(0).ast;
    let Statement::CreateQueryPolicy(policy) = &ast else {
        panic!("expected CREATE QUERY POLICY");
    };
    assert_eq!(policy.name.as_str(), "guarded");
    assert_eq!(
        policy.options[0],
        QueryPolicyOption::Mode(Value::String("enforce".into()))
    );
    let QueryPolicyOption::Rules(rules) = &policy.options[1] else {
        panic!("expected RULES");
    };
    assert_eq!(rules.len(), 2);
    assert_eq!(rules[0].name.as_str(), "no_slow");
    assert_eq!(rules[1].name.as_str(), "no_persist");

    for sql in [
        sql,
        "CREATE QUERY POLICY \"guarded name\" (RULES ())",
        "ALTER QUERY POLICY guarded SET (MODE = 'warn')",
        "ALTER QUERY POLICY guarded SET (RULES ())",
        "ALTER QUERY POLICY guarded OWNER TO policy_admin",
        "DROP QUERY POLICY IF EXISTS guarded, other",
        "DROP QUERY POLICY guarded RESTRICT",
        "DROP QUERY POLICY guarded CASCADE",
        "GRANT USAGE ON QUERY POLICY guarded TO analyst",
        "REVOKE USAGE ON QUERY POLICY guarded FROM analyst",
        "GRANT USAGE ON ALL QUERY POLICIES TO analyst",
        "SHOW DEFAULT PRIVILEGES ON QUERY POLICIES FOR analyst",
        "ALTER CLUSTER c SET (QUERY POLICY = guarded)",
        "ALTER CLUSTER c RESET (QUERY POLICY)",
    ] {
        let ast = parse_statements(sql).unwrap().remove(0).ast;
        for displayed in [ast.to_ast_string_simple(), ast.to_ast_string_stable()] {
            let reparsed = parse_statements(&displayed).unwrap().remove(0).ast;
            assert_eq!(
                ast, reparsed,
                "query policy round trip: {sql} -> {displayed}"
            );
        }
    }

    for (suffix, cascade) in [("", false), (" RESTRICT", false), (" CASCADE", true)] {
        let sql = format!("DROP QUERY POLICY guarded{suffix}");
        let ast = parse_statements(&sql).unwrap().remove(0).ast;
        let Statement::DropObjects(drop) = ast else {
            panic!("expected DROP QUERY POLICY");
        };
        assert_eq!(drop.cascade, cascade, "{sql}");
    }

    for sql in [
        "CREATE QUERY POLICY schema.guarded (RULES ())",
        "ALTER QUERY POLICY schema.guarded SET (MODE = 'warn')",
        "DROP QUERY POLICY schema.guarded",
        "DROP QUERY POLICY guarded CASCADE RESTRICT",
        "CREATE QUERY POLICY guarded (RULES (r (duration = 10)))",
        "CREATE QUERY POLICY guarded (RULES (r (heap = 10)))",
    ] {
        assert!(
            parse_statements(sql).is_err(),
            "unexpectedly accepted {sql}"
        );
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn op_precedence() -> Result<(), Box<dyn Error>> {
    struct RemoveParens;

    impl<'a> VisitMut<'a, Raw> for RemoveParens {
        fn visit_expr_mut(&mut self, expr: &'a mut Expr<Raw>) {
            if let Expr::Nested(e) = expr {
                *expr = (**e).clone();
            }
            visit_mut::visit_expr_mut(self, expr);
        }
    }

    for (actual, expected) in &[
        ("a + b + c", "(a + b) + c"),
        ("a - b + c", "(a - b) + c"),
        ("a + b * c", "a + (b * c)"),
        ("true = 'foo' like 'foo'", "true = ('foo' like 'foo')"),
        ("a->b = c->d", "(a->b) = (c->d)"),
        ("a @> b = c @> d", "(a @> b) = (c @> d)"),
        ("a = b is null", "(a = b) is null"),
        ("a and b or c and d", "(a and b) or (c and d)"),
        ("+ a / b", "(+ a) / b"),
        ("NOT true OR true", "(NOT true) OR true"),
        ("NOT a IS NULL", "NOT (a IS NULL)"),
        ("NOT 1 NOT BETWEEN 1 AND 2", "NOT (1 NOT BETWEEN 1 AND 2)"),
        ("NOT a NOT LIKE b", "NOT (a NOT LIKE b)"),
        ("NOT a NOT IN ('a')", "NOT (a NOT IN ('a'))"),
        ("+ a / b COLLATE coll", "(+a) / (b COLLATE coll)"),
        ("- ts AT TIME ZONE 'tz'", "(-ts) AT TIME ZONE 'tz'"),
        ("a[b].c::d", "((a[b]).c)::d"),
        ("2 OPERATOR(*) 2 + 2", "2 OPERATOR(*) (2 + 2)"),
    ] {
        let left = parser::parse_expr(actual)?;
        let mut right = parser::parse_expr(expected)?;
        RemoveParens.visit_expr_mut(&mut right);

        assert_eq!(left, right);
    }
    Ok(())
}

#[mz_ore::test]
fn format_ident() {
    let cases = vec![
        ("foo", "foo", "\"foo\""),
        ("_foo", "_foo", "\"_foo\""),
        ("foo_bar", "foo_bar", "\"foo_bar\""),
        ("foo1", "foo1", "\"foo1\""),
        // Contains disallowed character.
        ("Foo", "\"Foo\"", "\"Foo\""),
        ("a b", "\"a b\"", "\"a b\""),
        ("\"", "\"\"\"\"", "\"\"\"\""),
        ("foo\"bar", "\"foo\"\"bar\"", "\"foo\"\"bar\""),
        ("foo$bar", "\"foo$bar\"", "\"foo$bar\""),
        // Digit at the beginning.
        ("1foo", "\"1foo\"", "\"1foo\""),
        // Non-reserved keyword.
        ("floor", "floor", "\"floor\""),
        // Reserved keyword.
        ("order", "\"order\"", "\"order\""),
        // Query-body-starting keywords must be quoted as identifiers, or a
        // parenthesized `(table & x)` re-parses as a `TABLE`-query. Regression
        // for the parse_expr_roundtrip cargo-fuzz finding.
        ("table", "\"table\"", "\"table\""),
        ("values", "\"values\"", "\"values\""),
        ("show", "\"show\"", "\"show\""),
        // Empty string allowed by Materialize but not PG.
        // TODO(justin): disallow this!
        ("", "\"\"", "\"\""),
    ];
    for (name, formatted, forced_quotation) in cases {
        assert_eq!(formatted, format!("{}", Ident::new(name).unwrap()));
        assert_eq!(
            forced_quotation,
            Ident::new(name).unwrap().to_ast_string_stable()
        );
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_basic_visitor() -> Result<(), Box<dyn Error>> {
    struct Visitor<'a> {
        seen_idents: Vec<&'a str>,
    }

    impl<'a> Visit<'a, Raw> for Visitor<'a> {
        fn visit_ident(&mut self, ident: &'a Ident) {
            self.seen_idents.push(ident.as_str());
        }
        fn visit_item_name(&mut self, item_name: &'a <Raw as AstInfo>::ItemName) {
            if let RawItemName::Name(name) = item_name {
                for ident in &name.0 {
                    self.seen_idents.push(ident.as_str());
                }
            }
        }
        fn visit_data_type(&mut self, data_type: &'a <Raw as AstInfo>::DataType) {
            if let RawDataType::Other { name, .. } = data_type {
                self.visit_item_name(name)
            }
        }
    }

    let stmts = parser::parse_statements(
        r#"
        WITH a01 AS (SELECT 1)
            SELECT *, a02.*, a03 AS a04
            FROM (SELECT * FROM a05) a06 (a07)
            JOIN a08 ON a09.a10 = a11.a12
            WHERE a13
            GROUP BY a14
            HAVING a15
        UNION ALL
            SELECT a16 IS NULL
                AND a17 IS NOT NULL
                AND a18 IN (a19)
                AND a20 IN (SELECT * FROM a21)
                AND CAST(a22 AS int)
                AND (a23)
                AND NOT a24
                AND a25(a26)
                AND CASE a27 WHEN a28 THEN a29 ELSE a30 END
                AND a31 BETWEEN a32 AND a33
                AND a34 COLLATE a35 = a36
                AND DATE_PART('YEAR', a37)
                AND (SELECT a38)
                AND EXISTS (SELECT a39)
            FROM a40(a41) AS a42
            LEFT JOIN a43 ON false
            RIGHT JOIN a44 ON false
            FULL JOIN a45 ON false
            JOIN a46 (a47) USING (a48)
            NATURAL JOIN (a49 NATURAL JOIN a50)
        EXCEPT
            (SELECT a51(a52) OVER (PARTITION BY a53 ORDER BY a54 ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING))
        ORDER BY a55
        LIMIT 1;
        UPDATE b01 SET b02 = b03 WHERE b04;
        INSERT INTO c01 (c02) VALUES (c03);
        INSERT INTO c04 SELECT * FROM c05;
        DELETE FROM d01 WHERE d02;
        CREATE TABLE e01 (
            e02 INT PRIMARY KEY DEFAULT e03 CHECK (e04),
            CHECK (e05)
        );
        CREATE VIEW f01 (f02) AS SELECT * FROM f03;
        DROP TABLE j01;
        DROP VIEW k01;
        COPY l01 (l02) FROM stdin;
        START TRANSACTION READ ONLY;
        SET TRANSACTION ISOLATION LEVEL READ COMMITTED;
        COMMIT;
        ROLLBACK;
"#,
    )?;

    #[rustfmt::skip]  // rustfmt loses the structure of the expected vector by wrapping all lines
    let expected = vec![
        "a01", "a02", "a03", "a04", "a05", "a06", "a07", "a08", "a09", "a10", "a11", "a12",
        "a13", "a14", "a15", "a16", "a17", "a18", "a19", "a20", "a21", "a22", "int4", "a23", "a24",
        "a25", "a26", "a27", "a28", "a29", "a30", "a31", "a32", "a33", "a34", "a35", "a36",
        "date_part",
        "a37", "a38", "a39", "a40", "a41", "a42", "a43", "a44", "a45", "a46", "a47", "a48",
        "a49", "a50", "a51", "a52", "a53", "a54", "a55",
        "b01", "b02", "b03", "b04",
        "c01", "c02", "c03", "c04", "c05",
        "d01", "d02",
        "e01", "e02", "int4", "e03", "e04", "e05",
        "f01", "f02", "f03",
        "j01",
        "k01",
        "l01", "l02",
    ];

    let mut visitor = Visitor {
        seen_idents: Vec::new(),
    };
    for stmt in &stmts {
        Visit::visit_statement(&mut visitor, &stmt.ast);
    }
    assert_eq!(visitor.seen_idents, expected);

    Ok(())
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // too slow
fn test_max_statement_batch_size() {
    let statement = "SELECT 1;";
    let size = statement.bytes().count();
    let max_statement_count = MAX_STATEMENT_BATCH_SIZE / size;
    let statements = iter::repeat(statement).take(max_statement_count).join("");

    assert_ok!(parse_statements_with_limit(&statements));
    let statements = format!("{statements}{statement}");
    let err = parse_statements_with_limit(&statements).expect_err("statements should be too big");
    assert!(err.contains("statement batch size cannot exceed "));
    assert_ok!(parse_statements(&statements));
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_nested_table_factor_recursion_limit() {
    // Deeply nested parens in table-factor position (`FROM ((((…`) recurse
    // through parse_table_factor -> parse_table_and_joins; they must hit the
    // parser's recursion limit and error out rather than overflow the stack or
    // balloon memory. Regression for the cargo-fuzz parse_display_roundtrip
    // stack-overflow and parse_expr_roundtrip OOM findings.
    let nested = format!("SELECT * FROM {}", "(".repeat(500));
    let err = parse_statements(&nested).expect_err("deeply nested table factor should error");
    assert!(
        err.to_string().contains("exceeds nested expression limit"),
        "unexpected error: {err}"
    );
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_expr_chain_recursion_limit() {
    // Left-associative operators (`a + a`) and field access on a non-identifier
    // receiver (`(a).f`) are parsed in a loop, so a long *flat* chain builds AST
    // depth one node per step. Unbounded, the resulting AST overflows the stack
    // when it is later displayed/dropped/visited recursively. The chain is
    // capped at `EXPR_CHAIN_LIMIT` (1024) — NOT the much smaller nesting
    // recursion limit: wide-but-flat chains are legitimate SQL (test/limits
    // runs 500-term sums and OR chains end-to-end), so the bound must sit
    // above them while still rejecting the unbounded fuzz inputs. Regression
    // for the parse_expr_roundtrip stack overflow (`a.ff.cX.*.G…`). (`a.f.f…`
    // on a bare identifier is a flat qualified name, not nesting, so it is
    // intentionally unaffected.)
    for chain in [
        format!("a{}", " + a".repeat(2000)),
        format!("a{}", " * a".repeat(2000)),
        format!("(a){}", ".f".repeat(2000)),
    ] {
        let err = parser::parse_expr(&chain).expect_err("deep expression chain should error");
        assert!(
            err.to_string().contains("exceeds nested expression limit"),
            "unexpected error for {:.20}…: {err}",
            chain
        );
    }
    // Widths real workloads use must keep parsing (cf. test/limits).
    for chain in [
        format!("a{}", " + a".repeat(500)),
        format!("a{}", " OR a".repeat(500)),
        format!("(a){}", ".f".repeat(500)),
    ] {
        parser::parse_expr(&chain).expect("500-link flat chain should parse");
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_show_query_body_display_roundtrip() {
    // A parenthesized SHOW carrying ORDER BY/LIMIT/OFFSET can't be unwrapped
    // into a top-level `Statement::Show` (which takes no modifiers), so it
    // survives as a `SelectStatement` whose query body is a bare `SHOW`.
    // Display must keep the parens, or reparsing the bare `SHOW … ORDER BY …`
    // fails. Regression for the parse_display_roundtrip fuzz finding.
    for sql in [
        "(SHOW foo ORDER BY bar)",
        "(SHOW foo LIMIT 1)",
        "(SHOW foo OFFSET 1)",
    ] {
        assert_display_roundtrips(sql);
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_prefix_operator_chain_not_overparenthesized() {
    // Prefix operators stack without parentheses (`+ + a`, `- - a`, `NOT NOT a`,
    // `~ ~ a`); parenthesizing each level is unnecessary and — on long chains —
    // doubles the nesting depth on reparse and overflows the stack. The display
    // of a unary-operator operand must stay bare. Regression for the deep-unary
    // parse_pretty/parse_expr/parse_display fuzz crashes.
    for (sql, want) in [
        ("SELECT + + + a", "SELECT + + + a"),
        ("SELECT - - - a", "SELECT - - - a"),
        ("SELECT NOT NOT NOT a", "SELECT NOT NOT NOT a"),
        ("SELECT ~ ~ ~ a", "SELECT ~ ~ ~ a"),
    ] {
        let ast = parse_statements(sql)
            .unwrap_or_else(|e| panic!("{sql:?} should parse: {e}"))
            .into_iter()
            .next()
            .unwrap()
            .ast;
        assert_eq!(
            ast.to_ast_string_simple(),
            want,
            "{sql:?} over-parenthesized"
        );
        assert_display_roundtrips(sql);
    }
    // ...but a non-prefix operand that would re-associate or fold still needs
    // parens: a cast over a numeric literal, and a binary operand.
    assert!(
        parse_statements("SELECT -CAST(2 AS int4)").unwrap()[0]
            .ast
            .to_ast_string_simple()
            .contains('('),
        "numeric cast under prefix op must stay parenthesized"
    );
}

#[mz_ore::test]
fn test_grant_revoke_all_policies_roundtrips() {
    // `GRANT/REVOKE ... ON ALL POLICIES` must redisplay as `ALL POLICIES`, the
    // plural keyword the parser accepts — not `ALL NETWORK POLICYS` (the naive
    // singular `NETWORK POLICY` + `S`), which fails to reparse. Regression for
    // the parse_display_roundtrip fuzz crash on `GRANT CREATE ON ALL POLICIES
    // TO j`.
    for sql in [
        "GRANT CREATE ON ALL POLICIES TO j",
        "REVOKE CREATE ON ALL POLICIES FROM j",
    ] {
        let displayed = parse_statements(sql)
            .unwrap_or_else(|e| panic!("{sql:?} should parse: {e}"))
            .into_iter()
            .next()
            .unwrap()
            .ast
            .to_ast_string_simple();
        assert!(
            displayed.contains("ALL POLICIES") && !displayed.contains("POLICYS"),
            "{sql:?} mis-pluralized network policies: {displayed:?}"
        );
        assert_display_roundtrips(sql);
    }
}

#[mz_ore::test]
fn test_alter_default_privileges_policies_roundtrips() {
    for sql in [
        "ALTER DEFAULT PRIVILEGES FOR ROLE owner GRANT USAGE ON POLICIES TO j",
        "ALTER DEFAULT PRIVILEGES FOR ROLE owner REVOKE USAGE ON POLICIES FROM j",
    ] {
        let displayed = parse_statements(sql)
            .unwrap_or_else(|e| panic!("{sql:?} should parse: {e}"))
            .into_iter()
            .next()
            .unwrap()
            .ast
            .to_ast_string_simple();
        assert!(
            displayed.contains("ON POLICIES") && !displayed.contains("POLICYS"),
            "{sql:?} mis-pluralized network policies: {displayed:?}"
        );
        assert_display_roundtrips(sql);
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_negated_cast_display_roundtrip() {
    // `- <number>` folds into a negative literal at parse time and the `::` cast
    // binds looser, so a unary minus applied to `CAST(<number> AS t)` must print
    // the cast parenthesized: otherwise `- 2::t` reparses as `(-2)::t`, migrating
    // the negation into the cast operand and changing the AST. Regression for
    // the parse_pretty_roundtrip / parse_display_roundtrip fuzz finding.
    for sql in [
        "SELECT -CAST(2 AS int4)",
        "SELECT -CAST(2 AS n)",
        "SELECT -CAST(2.5 AS double)",
        // Cast *chains* must parenthesize too: a unary minus over `3.14::int2::int2`
        // would otherwise display as `- 3.14::int2::int2` and reparse with the
        // negation folded into the innermost operand. (The `CAST(CAST(..))` form
        // builds the chain without the `-` folding at parse time.)
        "SELECT -CAST(CAST(3.14 AS int2) AS int2)",
        "SELECT -CAST(CAST(CAST(2 AS int4) AS int8) AS int8)",
        // A prefix op binds tighter than `COLLATE`, so a `CAST(x COLLATE c AS t)`
        // operand (parsed without a `Nested` wrapper) must parenthesize or
        // `- x COLLATE c::t` reparses as `(- x) COLLATE c::t`. The numeric variant
        // additionally folds the sign into the literal.
        r#"SELECT -CAST(1 COLLATE "c" AS int4)"#,
        r#"SELECT -CAST(x COLLATE "c" AS int4)"#,
    ] {
        assert_display_roundtrips(sql);
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_special_keyword_function_name_display_roundtrip() {
    // A keyword the parser dispatches to a special grammar — a `parse_prefix`
    // special form, or the `ANY`/`ALL`/`SOME` quantifier suffix of a comparison
    // operator — used as a *function name* must print quoted, or it reparses as
    // the special grammar instead of a function call. Check both a bare primary
    // position and an operator right-hand side (where the quantifiers bite).
    // Regression for the parse_pretty/parse_display fuzz findings.
    let special = [
        "array",
        "coalesce",
        "exists",
        "extract",
        "greatest",
        "least",
        "list",
        "map",
        "normalize",
        "nullif",
        "position",
        "row",
        "substring",
        "trim",
        "operator",
        "case",
        "any",
        "all",
        "some",
    ];
    for kw in special {
        assert_display_roundtrips(&format!(r#"SELECT "{kw}"(1)"#));
        assert_display_roundtrips(&format!(r#"SELECT 0 = "{kw}"(1)"#));
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_quantifier_keyword_bare_identifier_display_roundtrip() {
    // `ANY`/`ALL`/`SOME` after a comparison operator begin a quantified
    // comparison (`x op ANY (...)`), so a bare such identifier on the operator's
    // right-hand side — e.g. `0 # some` — reparses as the start of a quantifier
    // rather than as an identifier. `can_be_printed_bare` must force these quoted.
    // Regression for the parse_pretty_roundtrip finding
    // `SELECT * FROM (SELECT x ORDER BY (SELECT 0 # "some"))`.
    for kw in ["any", "all", "some"] {
        assert_display_roundtrips(&format!(r#"SELECT 0 # "{kw}""#));
        assert_display_roundtrips(&format!(r#"SELECT 0 = "{kw}""#));
        assert_display_roundtrips(&format!(
            r#"SELECT * FROM (SELECT x ORDER BY (SELECT 0 # "{kw}"))"#
        ));
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_select_quantifier_keyword_bare_identifier() {
    // `ALL`/`DISTINCT` right after `SELECT` are consumed as the projection
    // quantifier, so a bare `all` / `distinct` column reference would reparse to
    // a quantifier with an empty projection. `can_be_printed_bare` must force the
    // identifier quoted on display — but quoting must stay display-only: these
    // keywords are NOT reserved, so they still parse as ordinary identifiers in
    // expression positions. Marking them always-reserved would (incorrectly)
    // reject `WHERE all = 1` at parse time. Regression for the grammar fuzzing
    // finding and the always-reserved compatibility regression.
    for kw in ["all", "distinct"] {
        // Display quotes the bare identifier so it round-trips.
        assert_display_roundtrips(&format!(r#"SELECT "{kw}" FROM t"#));
        assert_display_roundtrips(&format!(r#"SELECT "{kw}" "{kw}" FROM t"#));
        // The keyword stays usable as a bare identifier in expression position.
        parse_statements(&format!("SELECT * FROM t WHERE {kw} = 1"))
            .unwrap_or_else(|e| panic!("bare `{kw}` should parse in WHERE: {e}"));
        parse_statements(&format!("SELECT * FROM t WHERE {kw} IS NOT NULL"))
            .unwrap_or_else(|e| panic!("bare `{kw}` should parse in WHERE: {e}"));
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_deallocate_keyword_name_display_roundtrip() {
    // `DEALLOCATE [PREPARE] <name>` accepts an optional `PREPARE` keyword before
    // the name, so a bare `prepare` name is consumed as that keyword on reparse
    // (`DEALLOCATE prepare` -> `DEALLOCATE` + the optional keyword + a missing
    // name). `can_be_printed_bare` must force `prepare` quoted. Regression for
    // the parse_display_roundtrip finding `DEALLOCATE PREPARE PREPARE`.
    assert_display_roundtrips("DEALLOCATE PREPARE PREPARE");
    assert_display_roundtrips("DEALLOCATE foo");
    assert_display_roundtrips("DEALLOCATE ALL");
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_create_index_keyword_name_display_roundtrip() {
    // `CREATE INDEX [<name>] [IN CLUSTER c] ON …` — a bare `in` index name
    // re-lexes as the start of the optional `IN CLUSTER` clause (so
    // `CREATE INDEX in ON t (a)` fails with "Expected ON, found IN"), so it must
    // be quoted. Regression for the grammar_roundtrip finding.
    assert_display_roundtrips(r#"CREATE INDEX "in" ON t (a)"#);
    assert_display_roundtrips("CREATE INDEX foo ON t (a)");
    assert_display_roundtrips("CREATE INDEX ON t (a)");
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_case_when_operand_display_roundtrip() {
    // `CASE` treats a leading `WHEN` as the first arm of a searched `CASE` (no
    // operand), so a bare `when` identifier used as the `CASE` operand —
    // `CASE when WHEN ...` — reparses as `CASE WHEN ...` and then chokes
    // ("Expected an expression, found ..."). `can_be_printed_bare` must force
    // `when` quoted. Regression for the parse_expr_roundtrip finding
    // `CASE CAST(When.a AS jsonb) WHEN ...`.
    assert_display_roundtrips(r#"SELECT CASE "when" WHEN 1 THEN 2 END"#);
    assert_display_roundtrips(r#"SELECT CASE "when".a WHEN 1 THEN 2 END"#);
    assert_display_roundtrips("SELECT CASE x WHEN 1 THEN 2 END");
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_cast_over_low_precedence_display_roundtrip() {
    // `CAST(X AS t)` prints as the Postgres `X::t` form, so a low-precedence `X`
    // (a comparison, a quantified comparison) must be parenthesized or the `::`
    // re-associates. Crucially, a `CAST`/`COLLATE` wrapping such an `X` (parsed
    // as `Cast(inner)`) is itself unsafe to print before a `::`, so the parser
    // must wrap recursively — `CAST(a = ANY (...)::t AS u)` parses to
    // `Cast(Cast(AnySubquery))` and, unwrapped, would lose the grouping when it
    // appears as a `BETWEEN` bound. Regression for the grammar_roundtrip finding.
    for sql in [
        "SELECT CAST(a = b AS int4)",
        "SELECT CAST(a = ANY (VALUES (1)) AS int4[])",
        "SELECT CAST(a = ANY (VALUES (1))::int4[] AS int4[])",
        "SELECT x BETWEEN y AND CAST(a = ANY (VALUES (1))::int4[] AS int4[])",
        "SELECT CAST(CAST(a = b AS int4) AS int8)",
    ] {
        assert_display_roundtrips(sql);
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_role_password_display_roundtrip() {
    // `RoleAttribute::Password` redacts the secret in `AstDisplay` (in every
    // mode), but the output must stay parseable: a bare `PASSWORD` fails to
    // reparse because the grammar requires `NULL` or a string literal after it.
    // `PASSWORD NULL` carries no secret and prints verbatim; a set password
    // prints a redacted placeholder string. Regression for the
    // parse_display_roundtrip finding `ALTER ROLE x PASSWORD NULL`.
    for sql in [
        "ALTER ROLE r PASSWORD NULL",
        "ALTER ROLE r PASSWORD 'secret'",
        "CREATE ROLE r PASSWORD 'secret'",
        "CREATE ROLE r PASSWORD NULL",
    ] {
        assert_display_roundtrips(sql);
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_comment_body_redacted() {
    // `COMMENT ON ... IS '<text>'` carries arbitrary user free text that flows
    // into `redacted_sql` and trace spans, so the redacted rendering must not
    // leak the body. `NULL` carries no data and prints verbatim.
    let ast = parse_statements("COMMENT ON TABLE customers IS 'ssn 123-45-6789'")
        .expect("should parse")
        .into_iter()
        .next()
        .expect("one statement")
        .ast;
    let redacted = ast.to_ast_string_redacted();
    assert!(
        redacted.contains("<REDACTED>"),
        "comment body should be redacted, got {redacted:?}"
    );
    assert!(
        !redacted.contains("ssn 123-45-6789"),
        "comment body leaked into redacted output {redacted:?}"
    );
    assert!(
        ast.to_ast_string_simple().contains("ssn 123-45-6789"),
        "comment body should be preserved in non-redacted output"
    );

    let null_ast = parse_statements("COMMENT ON TABLE customers IS NULL")
        .expect("should parse")
        .into_iter()
        .next()
        .expect("one statement")
        .ast;
    assert!(
        null_ast.to_ast_string_redacted().ends_with("IS NULL"),
        "NULL comment should print verbatim when redacted"
    );
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_partition_by_value_redacted() {
    // A `PARTITION BY` value can be an arbitrary user literal. It flows into
    // redacted_sql / trace spans, so it must not render verbatim in redacted
    // mode. A column-list `PARTITION BY (a, b)` carries only identifiers, which
    // stay verbatim (they are schema, not data).
    for sql in [
        "CREATE TABLE t (a int4) WITH (PARTITION BY = 'sensitive_literal')",
        "CREATE MATERIALIZED VIEW mv WITH (PARTITION BY = 'sensitive_literal') AS SELECT 1",
    ] {
        let ast = parse_statements(sql)
            .unwrap_or_else(|e| panic!("{sql:?} should parse: {e}"))
            .into_iter()
            .next()
            .expect("one statement")
            .ast;
        let redacted = ast.to_ast_string_redacted();
        assert!(
            redacted.contains("<REDACTED>") && !redacted.contains("sensitive_literal"),
            "PARTITION BY literal leaked into redacted output {redacted:?}"
        );
        assert!(
            ast.to_ast_string_simple().contains("sensitive_literal"),
            "PARTITION BY literal should be preserved in non-redacted output"
        );
    }

    // Column-list partitioning must not be over-redacted: the identifiers are
    // part of the schema and appear verbatim elsewhere in the statement.
    let cols =
        parse_statements("CREATE MATERIALIZED VIEW mv WITH (PARTITION BY (a, b)) AS SELECT a, b")
            .expect("should parse")
            .into_iter()
            .next()
            .expect("one statement")
            .ast;
    let redacted = cols.to_ast_string_redacted();
    assert!(
        redacted.contains("(a, b)") && !redacted.contains("<REDACTED>"),
        "PARTITION BY column list should stay verbatim when redacted, got {redacted:?}"
    );
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_connection_option_redaction() {
    // Credential-bearing connection options must not leak an inline credential
    // literal (AWS keys/session tokens, SASL usernames, SSL material, Iceberg
    // credentials) onto the redacted-telemetry channel (`mz_sql_text_redacted`,
    // catalog `create_sql` redacted round-trips, trace attributes). A `SECRET`
    // reference is a catalog name rather than a credential, so it stays visible,
    // as do other non-sensitive options, keeping redacted SQL diagnostic.
    struct Case {
        sql: &'static str,
        // Substrings that must be gone from the redacted output.
        redacted_absent: &'static [&'static str],
        // Substrings that must survive redaction: non-sensitive values,
        // redacted-literal placeholders, and secret-name references.
        redacted_present: &'static [&'static str],
    }

    let cases = [
        Case {
            sql: "CREATE CONNECTION c TO AWS (ACCESS KEY ID = 'akid_leak', ENDPOINT = 'endpoint_ok', REGION = 'region_ok', SECRET ACCESS KEY = 'sak_leak', SESSION TOKEN = 'token_leak')",
            redacted_absent: &["akid_leak", "sak_leak", "token_leak"],
            redacted_present: &[
                "ACCESS KEY ID = '<REDACTED>'",
                "SESSION TOKEN = '<REDACTED>'",
                "ENDPOINT = 'endpoint_ok'",
                "REGION = 'region_ok'",
            ],
        },
        Case {
            sql: "CREATE CONNECTION c TO AWS (ACCESS KEY ID = AKIAEXAMPLE, REGION = region_ok, SECRET ACCESS KEY = sak_leak, SESSION TOKEN = token_leak)",
            redacted_absent: &["akiaexample", "sak_leak", "token_leak"],
            redacted_present: &[
                "ACCESS KEY ID = '<REDACTED>'",
                "SECRET ACCESS KEY = '<REDACTED>'",
                "SESSION TOKEN = '<REDACTED>'",
                "REGION = region_ok",
            ],
        },
        Case {
            sql: "CREATE CONNECTION c TO POSTGRES (HOST = pghost, PORT = 1234, DATABASE = 'db_ok', SSL MODE = 'mode_ok', SSL CERTIFICATE AUTHORITY = 'ca_leak', PASSWORD = 'pw_leak', SSL CERTIFICATE = 'cert_leak', SSL KEY = 'key_leak', USER = 'user_leak')",
            redacted_absent: &["ca_leak", "pw_leak", "cert_leak", "key_leak", "user_leak"],
            redacted_present: &[
                "PASSWORD = '<REDACTED>'",
                "USER = '<REDACTED>'",
                "HOST = pghost",
                "PORT = 1234",
                "DATABASE = 'db_ok'",
                "SSL MODE = 'mode_ok'",
            ],
        },
        Case {
            sql: "CREATE CONNECTION c TO POSTGRES (HOST = pghost, PORT = 1234, DATABASE = db_ok, SSL MODE = mode_ok, SSL CERTIFICATE AUTHORITY = ca_leak, PASSWORD = secretpw123, SSL CERTIFICATE = cert_leak, SSL KEY = key_leak, USER = myuser)",
            redacted_absent: &["ca_leak", "secretpw123", "cert_leak", "key_leak", "myuser"],
            redacted_present: &[
                "SSL CERTIFICATE AUTHORITY = '<REDACTED>'",
                "PASSWORD = '<REDACTED>'",
                "SSL CERTIFICATE = '<REDACTED>'",
                "SSL KEY = '<REDACTED>'",
                "USER = '<REDACTED>'",
                "HOST = pghost",
                "PORT = 1234",
                "DATABASE = db_ok",
                "SSL MODE = mode_ok",
            ],
        },
        Case {
            // `SASL USERNAME` carries an inline literal (redacted); `SASL
            // PASSWORD` is a secret reference whose catalog name stays visible.
            sql: "CREATE CONNECTION c TO KAFKA (BROKER = 'broker_ok:9092', SASL MECHANISMS = 'mech_ok', SASL USERNAME = 'sasluser_leak', SASL PASSWORD = SECRET saslpw_ref, SECURITY PROTOCOL = 'proto_ok')",
            redacted_absent: &["sasluser_leak"],
            redacted_present: &[
                "SASL USERNAME = '<REDACTED>'",
                "SASL PASSWORD = SECRET saslpw_ref",
                "BROKER = 'broker_ok:9092'",
                "SASL MECHANISMS = 'mech_ok'",
                "SECURITY PROTOCOL = 'proto_ok'",
            ],
        },
        Case {
            sql: "CREATE CONNECTION c TO KAFKA (BROKER = 'broker_ok:9092', SASL MECHANISMS = mech_ok, SASL USERNAME = svcacct, SASL PASSWORD = saslpw_leak, SECURITY PROTOCOL = proto_ok)",
            redacted_absent: &["svcacct", "saslpw_leak"],
            redacted_present: &[
                "SASL USERNAME = '<REDACTED>'",
                "SASL PASSWORD = '<REDACTED>'",
                "BROKER = 'broker_ok:9092'",
                "SASL MECHANISMS = mech_ok",
                "SECURITY PROTOCOL = proto_ok",
            ],
        },
        Case {
            // A secret-only option carrying just a reference: nothing to redact,
            // the catalog name shows.
            sql: "CREATE CONNECTION c TO GCP (SERVICE ACCOUNT KEY = SECRET gcpkey_ref)",
            redacted_absent: &[],
            redacted_present: &["SERVICE ACCOUNT KEY = SECRET gcpkey_ref"],
        },
        Case {
            // A `StringOrSecret` option pointing at a secret keeps the name too.
            sql: "CREATE CONNECTION c TO AWS (ACCESS KEY ID = SECRET akid_ref, REGION = 'region_ok')",
            redacted_absent: &[],
            redacted_present: &["ACCESS KEY ID = SECRET akid_ref", "REGION = 'region_ok'"],
        },
        Case {
            sql: "CREATE CONNECTION c TO ICEBERG CATALOG (CATALOG TYPE = 'type_ok', CREDENTIAL = 'cred_leak', WAREHOUSE = 'wh_ok')",
            redacted_absent: &["cred_leak"],
            redacted_present: &[
                "CREDENTIAL = '<REDACTED>'",
                "CATALOG TYPE = 'type_ok'",
                "WAREHOUSE = 'wh_ok'",
            ],
        },
        Case {
            sql: "CREATE CONNECTION c TO ICEBERG CATALOG (CATALOG TYPE = type_ok, CREDENTIAL = cred_leak, WAREHOUSE = wh_ok)",
            redacted_absent: &["cred_leak"],
            redacted_present: &[
                "CREDENTIAL = '<REDACTED>'",
                "CATALOG TYPE = type_ok",
                "WAREHOUSE = wh_ok",
            ],
        },
        Case {
            // The parser cannot see a source connector's option specs, so every literal is
            // redacted, and references keep their catalog names.
            sql: "CREATE CONNECTION c TO spanner (PROJECT = 'project_leak', PORT = 4321, KEYS = ['k_leak', SECRET key_ref], CREDENTIALS = SECRET creds_ref, GCP CONNECTION = CONNECTION gcp_ref)",
            redacted_absent: &["project_leak", "4321", "k_leak"],
            redacted_present: &[
                "PROJECT = '<REDACTED>'",
                "PORT = '<REDACTED>'",
                "KEYS = ('<REDACTED>', SECRET key_ref)",
                "CREDENTIALS = SECRET creds_ref",
                "GCP CONNECTION = CONNECTION gcp_ref",
            ],
        },
        Case {
            sql: "CREATE SOURCE s FROM spanner CONNECTION conn_ref (CHANGE STREAM = 'stream_leak')",
            redacted_absent: &["stream_leak"],
            redacted_present: &["FROM spanner CONNECTION conn_ref (CHANGE STREAM = '<REDACTED>')"],
        },
        Case {
            sql: "ALTER CONNECTION c SET (EMULATOR HOST = 'host_leak'), DROP (EMULATOR HOST)",
            redacted_absent: &["host_leak"],
            redacted_present: &["SET (EMULATOR HOST = '<REDACTED>')", "DROP (EMULATOR HOST)"],
        },
    ];

    for case in cases {
        let ast = parse_statements(case.sql)
            .unwrap_or_else(|e| panic!("{:?} should parse: {e}", case.sql))
            .into_iter()
            .next()
            .expect("one statement")
            .ast;

        let redacted = ast.to_ast_string_redacted();
        let simple = ast.to_ast_string_simple();
        for needle in case.redacted_absent {
            assert!(
                !redacted.contains(needle),
                "redacted output leaked {needle:?}:\n{redacted}"
            );
            // The value must still render in the non-redacted form, proving we
            // only changed the redacted path.
            assert!(
                simple.contains(needle),
                "non-redacted output unexpectedly missing {needle:?}:\n{simple}"
            );
        }
        for needle in case.redacted_present {
            assert!(
                redacted.contains(needle),
                "redacted output missing expected {needle:?}:\n{redacted}"
            );
        }
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_collate_low_precedence_display_roundtrip() {
    // `COLLATE` binds very tightly (`PostfixCollateAt`), so a low-precedence
    // operand must print parenthesized — `(a + b) COLLATE c` would otherwise
    // reparse as `a + (b COLLATE c)`. The round-trip oracle strips the user's
    // parens before reprinting (`Expr::Nested` is semantic noise), so the printer
    // has to re-add them. Regression for the grammar_roundtrip finding.
    for sql in [
        r#"SELECT (a + b) COLLATE "en""#,
        r#"SELECT (a = b) COLLATE "en""#,
        r#"SELECT a COLLATE "en""#,
        r#"SELECT (a COLLATE "en") = b"#,
    ] {
        assert_display_roundtrips(sql);
    }
}

/// Asserts `parse -> AstDisplay (simple) -> parse` is stable for a single
/// statement (the `parse_display_roundtrip` cargo-fuzz invariant).
fn assert_display_roundtrips(sql: &str) {
    let ast = parse_statements(sql)
        .unwrap_or_else(|e| panic!("{sql:?} should parse: {e}"))
        .into_iter()
        .next()
        .expect("one statement")
        .ast;
    let displayed = ast.to_ast_string_simple();
    let reparsed = parse_statements(&displayed)
        .unwrap_or_else(|e| panic!("display {displayed:?} should reparse: {e}"))
        .into_iter()
        .next()
        .expect("one statement")
        .ast;
    assert_eq!(
        ast.to_ast_string_stable(),
        reparsed.to_ast_string_stable(),
        "display round trip drifted for {sql:?} (displayed {displayed:?})"
    );
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_special_form_function_with_modifiers_display_roundtrip() {
    // The `position(a IN b)` / `extract(f FROM src)` special grammars have no
    // syntax for `DISTINCT`, a within-group `ORDER BY`, a `FILTER`, or an `OVER`
    // window. A call literally named `"position"`/`"extract"` that carries any
    // of those modifiers (reachable only via the quoted name) must fall back to
    // the plain quoted-call form, or the printer's special form silently drops
    // the modifier. Regression for the grammar_roundtrip fuzz finding.
    for sql in [
        r#"SELECT "position"(a, b ORDER BY c)"#,
        r#"SELECT "position"(a, b) FILTER (WHERE d)"#,
        r#"SELECT "position"(a, b) OVER (ORDER BY e)"#,
        r#"SELECT "position"(DISTINCT a, b)"#,
        r#"SELECT "position"(a, b ORDER BY c) FILTER (WHERE d) OVER (ORDER BY e)"#,
        r#"SELECT "extract"('x', y ORDER BY z)"#,
        // No modifiers: the special form is still used and round-trips.
        r#"SELECT "position"(a, b)"#,
    ] {
        assert_display_roundtrips(sql);
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_list_keyword_bare_identifier_subscript_display_roundtrip() {
    // `list[1]` is a valid one-element `LIST` literal, so a bare `list`
    // identifier that gets subscripted re-lexes as a list literal rather than a
    // subscript — `can_be_printed_bare` must quote it. Regression for the
    // grammar_roundtrip fuzz finding `"list"['%':0]`.
    for sql in [
        r#"SELECT "list"[1]"#,
        r#"SELECT "list"[1:2]"#,
        r#"SELECT "list"['a':0]"#,
        r#"SELECT "list""#,
    ] {
        assert_display_roundtrips(sql);
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_map_keyword_bare_identifier_option_value_display_roundtrip() {
    // A `MAP` that no `[` follows is the item name `map`, which is how a quoted
    // `"map"` prints. `parse_option_map` used to commit on the keyword alone, so
    // the printed form failed to reparse in every generic option-value position.
    // Regression for the sql_roundtrip fuzz finding `(TOPIC = "map")`.
    for sql in [
        r#"CREATE SINK s FROM t INTO KAFKA CONNECTION c (TOPIC = "map") FORMAT BYTES ENVELOPE DEBEZIUM"#,
        r#"CREATE SOURCE s FROM KAFKA CONNECTION c (TOPIC = "map") FORMAT BYTES"#,
        r#"CREATE MATERIALIZED VIEW v WITH (PARTITION BY = "map") AS SELECT 1"#,
        // A real map-literal option value still takes the map branch.
        r#"CREATE SINK s FROM t INTO KAFKA CONNECTION c (TOPIC = 't', TOPIC CONFIG = MAP['a' => 'b']) FORMAT BYTES ENVELOPE DEBEZIUM"#,
        // Expression position needs no quoting: a subscripted receiver prints as
        // `(map)[1]`, which is why `can_be_printed_bare` has no `MAP` clause.
        r#"SELECT "map""#,
        r#"SELECT "map"[1]"#,
        r#"SELECT map['a' => 1]"#,
    ] {
        assert_display_roundtrips(sql);
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_table_function_special_name_display_roundtrip() {
    // `extract`/`position` carry a special `extract(a FROM b)` / `position(a IN
    // b)` display that only reparses in scalar-expression position. As table
    // functions they must fall back to the plain (quoted) comma form.
    // Regression for the parse_pretty_roundtrip fuzz finding.
    for sql in [
        "SELECT a FROM extract(b, c)",
        "SELECT a FROM position(b, c)",
    ] {
        assert_display_roundtrips(sql);
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_quoted_special_grammar_function_name_display_roundtrip() {
    // A special-grammar keyword (`list`/`array`/`map`/…) quoted as a function
    // name parses to a plain `Function`, so display must keep it quoted or the
    // bare name dispatches to the keyword's special grammar on reparse
    // (`list(x)` -> a LIST expr). Regression for the parse_display_roundtrip
    // `"list"(c4)` finding.
    for sql in [
        "SELECT \"list\"(c4)",
        "SELECT \"array\"(c2)",
        "SELECT \"true\", \"array\"(c2), \"array\"(c2), \"list\"(c4) s",
    ] {
        assert_display_roundtrips(sql);
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_bracketed_name_empty_id_rejected() {
    for sql in [
        "SHOW SINKS IN CLUSTER[\"\"]",
        "COMMENT ON NETWORK POLICY [\"\"] IS 'x'",
        "SELECT * FROM [\"\" AS foo.bar]",
    ] {
        assert!(parse_statements(sql).is_err(), "accepted empty id: {sql}");
    }
    assert_display_roundtrips("SHOW SINKS IN CLUSTER[u1]");
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_bracketed_name_numeric_id_rejected() {
    for id in [
        "1".to_owned(),
        "1.5".to_owned(),
        "1e2".to_owned(),
        "1".repeat(300),
        format!("1.{}", "1".repeat(300)),
    ] {
        for sql in [
            format!("CREATE INDEX i IN CLUSTER [{id}] ON t (a)"),
            format!("COMMENT ON NETWORK POLICY [{id}] IS 'x'"),
            format!("SELECT * FROM [{id} AS foo.bar]"),
        ] {
            assert!(
                parse_statements(&sql).is_err(),
                "accepted numeric id: {sql}"
            );
        }
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_extract_generic_call_display_roundtrip() {
    // `extract` renders via the special `extract(field FROM src)` form only
    // when the field is a string literal (what EXTRACT's grammar produces). A
    // generic `"extract"(ident/number, x)` call must round-trip through the
    // plain (quoted) form instead. Regression for the parse_expr_roundtrip
    // finding (`"extract"(a, b)` drifted to `extract(a FROM b)`).
    for sql in [
        "SELECT \"extract\"(a, b)",
        "SELECT \"extract\"(1, b)",
        "SELECT extract('yr' FROM b)",
    ] {
        assert_display_roundtrips(sql);
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_as_keyword_as_identifier_display_roundtrip() {
    // A bare `as` at the start of a SELECT item is consumed as the `AS OF`
    // timestamp keyword, so an `as` identifier / function name must stay quoted
    // on display. Regression for the parse_display_roundtrip `"as"(…)` finding.
    for sql in ["SELECT \"as\"", "SELECT \"as\"(1)"] {
        assert_display_roundtrips(sql);
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_fetch_forward_cursor_display_roundtrip() {
    // `FETCH` consumes an optional leading `FORWARD`, so a cursor named
    // `forward` must stay quoted on display. Regression for the
    // parse_display_roundtrip `FETCH forward` finding.
    assert_display_roundtrips("FETCH \"forward\"");
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_resolved_item_name_id_display_roundtrip() {
    // The `[<id> AS <name>]` id is parsed from an identifier token, so an id
    // with spaces/keywords must be requoted on display. Regression for the
    // parse_pretty_roundtrip `[<quoted id> AS …]` finding.
    assert_display_roundtrips("SELECT * FROM [\"a b\" AS foo.bar]");
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn test_set_operation_leading_show_display_roundtrip() {
    // A set operation whose leftmost operand is a `SHOW` must be parenthesized
    // on display: a bare leading `SHOW` is dispatched as a SHOW statement and
    // rejects the following set operator. Regression for the
    // parse_pretty_roundtrip `(SHOW … EXCEPT SELECT …)` finding.
    assert_display_roundtrips("(SHOW foo EXCEPT SELECT 1)");
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn cast_operand_reparenthesized_after_nested_stripped() {
    use mz_sql_parser::ast::display::AstDisplay;
    use mz_sql_parser::ast::visit_mut::{self, VisitMut};
    use mz_sql_parser::ast::{AstInfo, Expr};

    // Strips `Expr::Nested`, mimicking an AST transform (or the fuzz oracle's
    // `normalize`) that drops the parser's protective parentheses.
    struct StripNested;
    impl<'a, T: AstInfo> VisitMut<'a, T> for StripNested {
        fn visit_expr_mut(&mut self, e: &'a mut Expr<T>) {
            visit_mut::visit_expr_mut(self, e);
            if let Expr::Nested(inner) = e {
                *e = (**inner).clone();
            }
        }
    }

    // `CAST(-0 AS int4)` parses to `Cast(Nested(- 0))`. The unary minus is not
    // self-delimiting, so the printer must re-add parens once the `Nested` is
    // gone. Otherwise it prints `- 0::int4`, which reparses as `- (0::int4)`
    // (a structurally different, semantically different expression).
    let mut ast = mz_sql_parser::parser::parse_statements("SELECT CAST(-0 AS int4) + a")
        .unwrap()
        .remove(0)
        .ast;
    StripNested.visit_statement_mut(&mut ast);
    let displayed = ast.to_ast_string_simple();
    let mut reparsed = mz_sql_parser::parser::parse_statements(&displayed)
        .unwrap()
        .remove(0)
        .ast;
    StripNested.visit_statement_mut(&mut reparsed);
    assert_eq!(
        ast, reparsed,
        "Cast display did not round-trip after Nested was stripped; displayed = {displayed:?}"
    );
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn between_bound_reparenthesized_after_nested_stripped() {
    use mz_sql_parser::ast::display::AstDisplay;
    use mz_sql_parser::ast::visit_mut::{self, VisitMut};
    use mz_sql_parser::ast::{AstInfo, Expr};

    struct StripNested;
    impl<'a, T: AstInfo> VisitMut<'a, T> for StripNested {
        fn visit_expr_mut(&mut self, e: &'a mut Expr<T>) {
            visit_mut::visit_expr_mut(self, e);
            if let Expr::Nested(inner) = e {
                *e = (**inner).clone();
            }
        }
    }

    // A `BETWEEN` bound parses with `parse_subexpr(Precedence::Like)`, so a bound
    // whose left spine binds at or below `Like` is wrapped in `Expr::Nested` by
    // the parser. Once the `Nested` is stripped, the printer must re-add the
    // parens, or the bound's leading operator re-associates out of the `BETWEEN`
    // (`... AND 0 = a` reparses as `(... BETWEEN ... AND 0) = a`, and
    // `... 1 IS NULL AND ...` makes the parser expect `AND` but find `IS`). The
    // right-closing forms (`IS NULL`, `= ANY (…)`, `IN (…)`) are the interesting
    // cases: their looseness is on the *left* spine, so the decision must use the
    // left edge, not the right edge (which closes at `ATOM`).
    for sql in [
        "SELECT false BETWEEN x AND (0 = a)",
        "SELECT y BETWEEN (1 IS NULL) AND z",
        "SELECT y BETWEEN x AND (1 IS NULL)",
        "SELECT y BETWEEN (a = ANY (ARRAY[b])) AND z",
        "SELECT y BETWEEN (a IN (SELECT c FROM t)) AND z",
        "SELECT y BETWEEN (a OR b) AND z",
        // The left-spine operator is buried under a tighter top (`IN`, `Like`).
        "SELECT y BETWEEN (a = ANY (ARRAY[b]) IN (SELECT c FROM t)) AND z",
    ] {
        let mut ast = mz_sql_parser::parser::parse_statements(sql)
            .unwrap()
            .remove(0)
            .ast;
        StripNested.visit_statement_mut(&mut ast);
        let displayed = ast.to_ast_string_simple();
        let mut reparsed = mz_sql_parser::parser::parse_statements(&displayed)
            .unwrap()
            .remove(0)
            .ast;
        StripNested.visit_statement_mut(&mut reparsed);
        assert_eq!(
            ast, reparsed,
            "BETWEEN bound display did not round-trip after Nested was stripped: {sql:?} -> {displayed:?}"
        );
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn binary_op_operand_reparenthesized_after_nested_stripped() {
    use mz_sql_parser::ast::display::AstDisplay;
    use mz_sql_parser::ast::visit_mut::{self, VisitMut};
    use mz_sql_parser::ast::{AstInfo, Expr};

    struct StripNested;
    impl<'a, T: AstInfo> VisitMut<'a, T> for StripNested {
        fn visit_expr_mut(&mut self, e: &'a mut Expr<T>) {
            visit_mut::visit_expr_mut(self, e);
            if let Expr::Nested(inner) = e {
                *e = (**inner).clone();
            }
        }
    }

    // A binary operator must parenthesize an operand that re-associates on
    // reparse once the parser's protective `Expr::Nested` is stripped. The left
    // operand is decided by its *right* edge (the operator reaches into its right
    // spine), the right operand by its *left* edge. An operand's top operator
    // is not enough, because a left-/right-nested chain can bury a looser operator
    // down the spine. `(a + b) * c` -> `Op(*, Op(+), c)` must still print
    // `(a + b) * c`, not `a + b * c`.
    for sql in [
        "SELECT (a + b) * c",
        "SELECT (a OR b) AND c",
        "SELECT (NOT a IS DISTINCT FROM b) + c",
        "SELECT (a OR b) IN (SELECT c FROM bar)",
        "SELECT x LIKE (b IN (SELECT c FROM bar))",
        // Prefix `~` binds looser than `+`/`*`, so it needs parens as their operand.
        "SELECT (~ a) + b",
        "SELECT (~ a) * b",
        // A prefix op is right-transparent: the quantified `= ANY` would bind into
        // the `NOT` unless the whole left is parenthesized.
        "SELECT (- NOT a IN (b)) = ANY (SELECT c FROM t)",
        // The right operand's *top* operator (`IN`, binds tighter than `<>`) hides
        // a looser `= ANY` (`Cmp`, equal to `<>`) on its left spine. Without
        // parens the `<>` would re-associate into that `= ANY`'s left, so the
        // right operand must be parenthesized by its left edge, not its top.
        "SELECT a <> (b = ANY (ARRAY[c]) IN (SELECT d FROM t))",
        // The quantified `<op>` is an ordinary binary infix and can bind *tighter*
        // than its left's right spine: `*` (`MultiplyDivide`) over a `+`
        // (`PlusMinus`) left must keep the parens, or `(a + b) * ANY (...)` prints
        // `a + b * ANY (...)` and reparses as `a + (b * ANY (...))`. Decided by the
        // left's right edge vs `<op>`'s own precedence, not a fixed `Like` cutoff.
        "SELECT (a + b) * ANY (ARRAY[c])",
        "SELECT (a + b) * ANY (SELECT c FROM t)",
        "SELECT (a - b) / ALL (ARRAY[c])",
        "SELECT (a - b) % ALL (SELECT c FROM t)",
        // Prefix `~` binds at `Other`, looser than `*`, so it is right-transparent
        // for a tighter quantified `*`: `~ a * ANY (...)` would bind the `* ANY`
        // into the `~`'s operand without the parens.
        "SELECT (~ a) * ANY (ARRAY[c])",
        // An `Other`-level prefix operand needs parens exactly when its left
        // spine exposes `Other` or looser, and not for tighter operators.
        "SELECT ~ (a || b)",
        "SELECT ~ (a < b)",
        "SELECT ~ (a + b)",
        "SELECT OPERATOR(pg_catalog.-) (a || b)",
        "SELECT OPERATOR(pg_catalog.-) (a IS NULL)",
        "SELECT OPERATOR(pg_catalog.-) (a OPERATOR(pg_catalog.+) b)",
        "SELECT OPERATOR(pg_catalog.-) (a + b)",
    ] {
        let mut ast = mz_sql_parser::parser::parse_statements(sql)
            .unwrap()
            .remove(0)
            .ast;
        StripNested.visit_statement_mut(&mut ast);
        let displayed = ast.to_ast_string_simple();
        let mut reparsed = mz_sql_parser::parser::parse_statements(&displayed)
            .unwrap()
            .remove(0)
            .ast;
        StripNested.visit_statement_mut(&mut reparsed);
        assert_eq!(
            ast, reparsed,
            "binary-op display did not round-trip after Nested was stripped: {sql:?} -> {displayed:?}"
        );
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn quantified_left_minimal_parens_after_nested_stripped() {
    use mz_sql_parser::ast::display::AstDisplay;
    use mz_sql_parser::ast::visit_mut::{self, VisitMut};
    use mz_sql_parser::ast::{AstInfo, Expr};

    struct StripNested;
    impl<'a, T: AstInfo> VisitMut<'a, T> for StripNested {
        fn visit_expr_mut(&mut self, e: &'a mut Expr<T>) {
            visit_mut::visit_expr_mut(self, e);
            if let Expr::Nested(inner) = e {
                *e = (**inner).clone();
            }
        }
    }

    // The quantified `<op>` binds at its own precedence, so a left whose right
    // edge is *equal to or tighter than* `<op>` needs no parens. The old fixed
    // `Like` threshold wrapped every `Cmp`/`Like`-edged left. Assert the minimal
    // form now prints bare (and still round-trips). The `(left)` in each input is
    // the parser's protective `Nested`, which we strip so `write_quantified_left`
    // alone decides the parens.
    for (sql, expected) in [
        // Equal precedence on the left's right edge: the left's own `=` (`Cmp`)
        // closes before the quantified `=` (`Cmp`), left-associatively.
        (
            "SELECT (a = b) = ANY (ARRAY[c])",
            "SELECT a = b = ANY (ARRAY[c])",
        ),
        // Tighter left edge (`Like` > `Cmp`) under a looser quantified `=`.
        (
            "SELECT (a LIKE b) = ANY (ARRAY[c])",
            "SELECT a LIKE b = ANY (ARRAY[c])",
        ),
        // Much tighter arithmetic left under a looser quantified `=`.
        (
            "SELECT (a + b) = ANY (ARRAY[c])",
            "SELECT a + b = ANY (ARRAY[c])",
        ),
    ] {
        let mut ast = mz_sql_parser::parser::parse_statements(sql)
            .unwrap()
            .remove(0)
            .ast;
        StripNested.visit_statement_mut(&mut ast);
        let displayed = ast.to_ast_string_simple();
        assert_eq!(
            displayed, expected,
            "quantified-left over-parenthesized after Nested was stripped: {sql:?}"
        );
        // The bare form must still reparse to the same AST.
        let mut reparsed = mz_sql_parser::parser::parse_statements(&displayed)
            .unwrap()
            .remove(0)
            .ast;
        StripNested.visit_statement_mut(&mut reparsed);
        assert_eq!(
            ast, reparsed,
            "minimal quantified-left did not round-trip: {sql:?}"
        );
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn is_distinct_from_rhs_reparenthesized_after_nested_stripped() {
    use mz_sql_parser::ast::display::AstDisplay;
    use mz_sql_parser::ast::visit_mut::{self, VisitMut};
    use mz_sql_parser::ast::{AstInfo, Expr};

    struct StripNested;
    impl<'a, T: AstInfo> VisitMut<'a, T> for StripNested {
        fn visit_expr_mut(&mut self, e: &'a mut Expr<T>) {
            visit_mut::visit_expr_mut(self, e);
            if let Expr::Nested(inner) = e {
                *e = (**inner).clone();
            }
        }
    }

    // `IS DISTINCT FROM` parses its right-hand side at the `IS` precedence (see
    // `Parser::parse_is`), so a RHS whose left spine binds at or below `IS`
    // (`OR`/`AND`/`IS`) is wrapped in `Expr::Nested`. Once stripped, the printer
    // must re-add the parens. Otherwise `a IS DISTINCT FROM b OR c` reparses as
    // `(a IS DISTINCT FROM b) OR c`. This drift is invisible to a stable-string
    // round trip (both ASTs print to the same string), so it is checked
    // structurally here.
    for sql in [
        "SELECT a IS DISTINCT FROM (b OR c)",
        "SELECT a IS DISTINCT FROM (b AND c)",
        "SELECT a IS DISTINCT FROM (b IS DISTINCT FROM c)",
        "SELECT a IS DISTINCT FROM (b IS NULL)",
        // A comparison RHS binds tighter than `IS`, so it stays bare.
        "SELECT a IS DISTINCT FROM b = c",
    ] {
        let mut ast = mz_sql_parser::parser::parse_statements(sql)
            .unwrap()
            .remove(0)
            .ast;
        StripNested.visit_statement_mut(&mut ast);
        let displayed = ast.to_ast_string_simple();
        let mut reparsed = mz_sql_parser::parser::parse_statements(&displayed)
            .unwrap()
            .remove(0)
            .ast;
        StripNested.visit_statement_mut(&mut reparsed);
        assert_eq!(
            ast, reparsed,
            "IS DISTINCT FROM RHS display did not round-trip after Nested was stripped: {sql:?} -> {displayed:?}"
        );
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn like_pattern_reparenthesized_after_nested_stripped() {
    use mz_sql_parser::ast::display::AstDisplay;
    use mz_sql_parser::ast::visit_mut::{self, VisitMut};
    use mz_sql_parser::ast::{AstInfo, Expr};

    struct StripNested;
    impl<'a, T: AstInfo> VisitMut<'a, T> for StripNested {
        fn visit_expr_mut(&mut self, e: &'a mut Expr<T>) {
            visit_mut::visit_expr_mut(self, e);
            if let Expr::Nested(inner) = e {
                *e = (**inner).clone();
            }
        }
    }

    // A `[I]LIKE` pattern parses at `Like` precedence. When an `ESCAPE` follows,
    // the pattern is immediately left of the `ESCAPE` keyword, so a `[I]LIKE`
    // exposed on the pattern's *right* spine steals the `ESCAPE` as its own:
    // `x LIKE NOT (a LIKE b) ESCAPE c`, printed bare as
    // `x LIKE NOT a LIKE b ESCAPE c`, binds the escape to the inner `a LIKE b`.
    // The drift is structural and produces colliding stable strings, so it is
    // checked structurally.
    for sql in [
        "SELECT x LIKE (NOT (a LIKE b)) ESCAPE c",
        "SELECT x LIKE (a LIKE b) ESCAPE c",
        "SELECT x ILIKE (a ILIKE b) ESCAPE c",
        // Left-spine cases (covered with or without escape).
        "SELECT x LIKE (a IN (SELECT b FROM t))",
        // No escape: a right-spine LIKE is harmless, so this stays bare.
        "SELECT x LIKE NOT (a LIKE b)",
    ] {
        let mut ast = mz_sql_parser::parser::parse_statements(sql)
            .unwrap()
            .remove(0)
            .ast;
        StripNested.visit_statement_mut(&mut ast);
        let displayed = ast.to_ast_string_simple();
        let mut reparsed = mz_sql_parser::parser::parse_statements(&displayed)
            .unwrap()
            .remove(0)
            .ast;
        StripNested.visit_statement_mut(&mut reparsed);
        assert_eq!(
            ast, reparsed,
            "LIKE pattern display did not round-trip after Nested was stripped: {sql:?} -> {displayed:?}"
        );
    }
}

#[mz_ore::test]
#[cfg_attr(miri, ignore)] // unsupported operation: can't call foreign function `rust_psm_stack_pointer` on OS `linux`
fn postfix_access_receiver_reparenthesized_after_nested_stripped() {
    use mz_sql_parser::ast::display::AstDisplay;
    use mz_sql_parser::ast::visit_mut::{self, VisitMut};
    use mz_sql_parser::ast::{AstInfo, Expr};

    struct StripNested;
    impl<'a, T: AstInfo> VisitMut<'a, T> for StripNested {
        fn visit_expr_mut(&mut self, e: &'a mut Expr<T>) {
            visit_mut::visit_expr_mut(self, e);
            if let Expr::Nested(inner) = e {
                *e = (**inner).clone();
            }
        }
    }

    // The receivers of the postfix `.field`/`.*` and `[…]` operators must stay
    // self-delimiting once `Expr::Nested` is stripped, or the trailing token
    // re-binds. A bare-name `FieldAccess`/`WildcardAccess` receiver prints as a
    // dotted name and collides with a qualified identifier (`(a).b` -> `a.b` is
    // `Identifier([a, b])`). A `Cast` subscript receiver lets the type parser eat
    // the `[…]` as an array suffix (`(a::int4)[1]` -> `a::int4[1]` is `a::int4[]`).
    // A nested `Subscript` receiver flattens (`(a[1])[2]` -> `a[1][2]` is one
    // two-position subscript).
    for sql in [
        // dot receiver
        "SELECT (a).b",
        "SELECT (a).*",
        "SELECT ((a).b).c",
        "SELECT ((a).*).*",
        "SELECT (a).b[1]",
        // subscript receiver
        "SELECT (a::int4)[1]",
        "SELECT (CAST(a AS int4))[1]",
        "SELECT (a[1])[2]",
        "SELECT (a + b)[1]",
        // quantified-subquery dot receiver: the trailing `(query)` is a sub-part,
        // so `.x`/`.*` would bind to it rather than the whole quantified expr.
        "SELECT (a = ANY (SELECT b FROM t)).c",
        "SELECT (a = ANY (SELECT b FROM t)).*",
        "SELECT (a = ALL (SELECT b FROM t)).c",
        "SELECT x BETWEEN (0 = ANY (SELECT b FROM t)).c AND y",
        // these are parser-shaped and must remain stable (no spurious parens)
        "SELECT (x).a.b",
        "SELECT a.b[1]",
        "SELECT a[1][2]",
        "SELECT f(x)[1]",
        "SELECT (a + b).c",
    ] {
        let mut ast = mz_sql_parser::parser::parse_statements(sql)
            .unwrap()
            .remove(0)
            .ast;
        StripNested.visit_statement_mut(&mut ast);
        let displayed = ast.to_ast_string_simple();
        let mut reparsed = mz_sql_parser::parser::parse_statements(&displayed)
            .unwrap()
            .remove(0)
            .ast;
        StripNested.visit_statement_mut(&mut reparsed);
        assert_eq!(
            ast, reparsed,
            "postfix-access receiver display did not round-trip after Nested was stripped: {sql:?} -> {displayed:?}"
        );
    }
}

#[mz_ore::test]
fn create_query_policy_privilege() {
    use mz_sql_parser::ast::{Privilege, PrivilegeSpecification, Statement};

    for sql in [
        "GRANT CREATEQUERYPOLICY ON SYSTEM TO alice",
        "REVOKE CREATEQUERYPOLICY ON SYSTEM FROM alice",
    ] {
        let ast = mz_sql_parser::parser::parse_statements(sql)
            .unwrap()
            .remove(0)
            .ast;
        let privileges = match &ast {
            Statement::GrantPrivileges(stmt) => &stmt.privileges,
            Statement::RevokePrivileges(stmt) => &stmt.privileges,
            _ => panic!("expected a privilege statement"),
        };
        assert_eq!(
            privileges,
            &PrivilegeSpecification::Privileges(vec![Privilege::CREATEQUERYPOLICY])
        );
        assert_eq!(ast.to_ast_string_simple(), sql);
    }
}
