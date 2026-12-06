// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use mz_sql_parser::ast::display::AstDisplay;
use mz_sql_parser::ast::{
    ConnectionOption, ConnectionOptionName, CreateConnectionType, Statement, Value, WithOptionValue,
};

use crate::durable::upgrade::MigrationAction;
use crate::durable::upgrade::json_compatible::JsonCompatible;
use crate::durable::upgrade::objects_v96 as v96;
use crate::durable::upgrade::objects_v97 as v97;

crate::json_compatible!(v96::Item with v97::Item);

/// Pins `SSL MODE = 'disable'` on Postgres connections that have no `SSL MODE`
/// option. Planning now reads a missing `SSL MODE` as `require`, so without the
/// pin these connections would start demanding TLS from servers that may not
/// offer it.
pub fn upgrade(
    snapshot: Vec<v96::StateUpdateKind>,
) -> Vec<MigrationAction<v96::StateUpdateKind, v97::StateUpdateKind>> {
    let mut migrations = Vec::new();
    for update in snapshot {
        let v96::StateUpdateKind::Item(old) = update else {
            continue;
        };
        let v96::CatalogItem::V1(def) = &old.value.definition;
        let Some(create_sql) = pin_ssl_mode_disable(&def.create_sql) else {
            continue;
        };
        let mut new = old.clone();
        new.value.definition = v96::CatalogItem::V1(v96::CatalogItemV1 { create_sql });
        migrations.push(MigrationAction::Update(
            v96::StateUpdateKind::Item(old),
            v97::StateUpdateKind::Item(JsonCompatible::convert(&new)),
        ));
    }
    migrations
}

/// Returns the rewritten `create_sql` if it is a Postgres connection without
/// an `SSL MODE` option, and `None` for everything else.
fn pin_ssl_mode_disable(create_sql: &str) -> Option<String> {
    // Skipping an unparseable item would leave it unpinned for good, since this
    // upgrade never runs again. Item loading parses every stored `create_sql`
    // with this same parser on each boot, so a failure here is not a new one.
    let mut stmts = mz_sql_parser::parser::parse_statements(create_sql)
        .unwrap_or_else(|e| panic!("invalid create_sql persisted to catalog: {e}"));
    let Some(Statement::CreateConnection(mut stmt)) = stmts.pop().map(|s| s.ast) else {
        return None;
    };
    if stmt.connection_type != CreateConnectionType::Postgres
        || stmt
            .values
            .iter()
            .any(|o| o.name == ConnectionOptionName::SslMode)
    {
        return None;
    }
    stmt.values.push(ConnectionOption {
        name: ConnectionOptionName::SslMode,
        value: Some(WithOptionValue::Value(Value::String("disable".into()))),
    });
    Some(stmt.to_ast_string_stable())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(create_sql: &str) -> v96::StateUpdateKind {
        v96::StateUpdateKind::Item(v96::Item {
            key: v96::ItemKey {
                gid: v96::CatalogItemId::User(1),
            },
            value: v96::ItemValue {
                schema_id: v96::SchemaId::User(3),
                name: "conn".to_string(),
                definition: v96::CatalogItem::V1(v96::CatalogItemV1 {
                    create_sql: create_sql.to_string(),
                }),
                owner_id: v96::RoleId::User(1),
                privileges: Vec::new(),
                oid: 20_000,
                global_id: v96::GlobalId::User(1),
                extra_versions: Vec::new(),
                ephemeral_owner_session: None,
            },
        })
    }

    #[mz_ore::test]
    fn pins_postgres_connection_without_ssl_mode() {
        let old = item(
            "CREATE CONNECTION \"materialize\".\"public\".\"pg\" TO POSTGRES \
             (DATABASE = 'db', HOST = 'db.example.com', PASSWORD = SECRET [u1 AS \
             \"materialize\".\"public\".\"s\"], USER = 'postgres')",
        );
        let migrations = upgrade(vec![old.clone()]);
        let [MigrationAction::Update(retracted, v97::StateUpdateKind::Item(new))] = &migrations[..]
        else {
            panic!("expected one item update, got {migrations:?}");
        };
        assert_eq!(retracted, &old);
        let v97::CatalogItem::V1(def) = &new.value.definition;
        assert_eq!(
            def.create_sql,
            "CREATE CONNECTION \"materialize\".\"public\".\"pg\" TO POSTGRES \
             (DATABASE = 'db', HOST = 'db.example.com', PASSWORD = SECRET [u1 AS \
             \"materialize\".\"public\".\"s\"], USER = 'postgres', SSL MODE = 'disable')",
        );
    }

    #[mz_ore::test]
    fn leaves_other_items_untouched() {
        let migrations = upgrade(vec![
            item("CREATE CONNECTION pg TO POSTGRES (HOST = 'h', SSL MODE = 'require')"),
            item("CREATE CONNECTION pg TO POSTGRES (HOST = 'h', SSL MODE = 'disable')"),
            item("CREATE CONNECTION my TO MYSQL (HOST = 'h', USER = 'root')"),
            item("CREATE CONNECTION k TO KAFKA (BROKER = 'localhost:9092')"),
            // Mentions the keywords without being a Postgres connection.
            item("CREATE VIEW v AS SELECT 'CREATE CONNECTION c TO POSTGRES (HOST = ''h'')'"),
        ]);
        assert_eq!(migrations, Vec::new());
    }
}
