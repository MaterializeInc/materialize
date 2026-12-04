// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Session policy shared by the hosts that run connectors.
//!
//! A host opens a reader, drives it until it ends or fails, and then decides what the failure
//! means for the source. Materialize's storage adapter and the reference driver of the
//! conformance kit are the two hosts. Both decide here, so a connector meets the same policy in
//! the kit as in production. Connector authors need nothing from this module.

use crate::error::{ConnectorError, ErrorKind, ErrorScope};
use crate::offset::Offset;
use crate::reader::TableId;

/// What a host does about the error that ended a reader.
#[derive(Debug)]
pub enum Verdict {
    /// Retrying may succeed. The host opens a new reader later.
    Retry(ConnectorError),
    /// The connector has a bug. The host stalls the source and makes nothing durable.
    Bug(ConnectorError),
    /// The error is permanent for `tables`. The host ends them at the frontier the stream reached,
    /// and a new reader serves the others.
    Seal {
        tables: Vec<TableId>,
        error: ConnectorError,
    },
}

/// Classifies the error that ended a reader.
///
/// `tables` yields each table the reader served, with the offset the table's changes start at.
/// `reached` is the frontier below which the host has taken every change of the stream. For a
/// reader that failed before it streamed, that is the frontier it would have streamed from.
pub fn classify(
    error: ConnectorError,
    reached: Offset,
    tables: impl IntoIterator<Item = (TableId, Offset)>,
) -> Verdict {
    match error.kind() {
        ErrorKind::Transient => return Verdict::Retry(error),
        ErrorKind::Internal => return Verdict::Bug(error),
        ErrorKind::Definite => {}
    }
    let mut tables = tables.into_iter();
    let sealed = match error.scope() {
        // NOTE: The error says the stream cannot go on from `reached`. A table that starts later
        // has taken nothing from this reader, and the next reader starts later, where the error
        // need not hold: a start outside the upstream's retention is such an error. An error that
        // does hold there seals the table then.
        ErrorScope::Source => tables
            .filter(|(_, start)| *start <= reached)
            .map(|(table, _)| table)
            .collect(),
        ErrorScope::Table(id) if tables.any(|(table, _)| table == id) => vec![id],
        ErrorScope::Table(id) => {
            return Verdict::Bug(ConnectorError::internal(format!(
                "definite error for unknown {id:?}: {error}"
            )));
        }
    };
    Verdict::Seal {
        tables: sealed,
        error,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TABLES: [(TableId, Offset); 3] = [
        (TableId(0), Offset(10)),
        (TableId(1), Offset(50)),
        (TableId(2), Offset(100)),
    ];

    fn sealed(error: ConnectorError, reached: u64) -> Vec<TableId> {
        match classify(error, Offset(reached), TABLES) {
            Verdict::Seal { tables, .. } => tables,
            verdict => panic!("expected sealed tables, got {verdict:?}"),
        }
    }

    #[test] // allow(test-attribute)
    fn only_definite_errors_seal_tables() {
        let transient = ConnectorError::transient("network").for_table(TableId(0));
        assert!(matches!(
            classify(transient, Offset(50), TABLES),
            Verdict::Retry(_)
        ));
        let internal = ConnectorError::internal("unexpected record").for_table(TableId(0));
        assert!(matches!(
            classify(internal, Offset(50), TABLES),
            Verdict::Bug(_)
        ));
    }

    #[test] // allow(test-attribute)
    fn a_table_error_seals_that_table_wherever_it_starts() {
        let dropped = |table| ConnectorError::definite("table dropped").for_table(TableId(table));
        assert_eq!(sealed(dropped(0), 50), vec![TableId(0)]);
        assert_eq!(sealed(dropped(2), 50), vec![TableId(2)]);
    }

    #[test] // allow(test-attribute)
    fn a_table_error_for_a_table_the_reader_does_not_serve_is_a_bug() {
        let error = ConnectorError::definite("table dropped").for_table(TableId(9));
        match classify(error, Offset(50), TABLES) {
            Verdict::Bug(error) => {
                assert_eq!(error.kind(), ErrorKind::Internal);
                assert!(error.message().contains("TableId(9)"), "{error}");
            }
            verdict => panic!("expected a bug, got {verdict:?}"),
        }
    }

    #[test] // allow(test-attribute)
    fn a_source_error_spares_tables_that_start_past_the_reached_frontier() {
        let error = || ConnectorError::definite("the start is outside the retention");
        assert_eq!(sealed(error(), 10), vec![TableId(0)]);
        assert_eq!(sealed(error(), 50), vec![TableId(0), TableId(1)]);
        assert_eq!(sealed(error(), 99), vec![TableId(0), TableId(1)]);
        assert_eq!(
            sealed(error(), 100),
            vec![TableId(0), TableId(1), TableId(2)]
        );
    }
}
