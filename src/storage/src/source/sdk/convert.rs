// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Conversion of one table's connector rows into [`SourceMessage`]s.

use itertools::Itertools;
use mz_repr::{Datum, Row};
use mz_source_sdk::catalog::{ChangeShape, Column, TableRef};
use mz_source_sdk::types::{Row as SdkRow, Value};
use mz_source_sdk::validate::Projection;
use mz_source_sdk::{ConnectorError, TableId};
use mz_storage_types::errors::{DataflowError, DecodeError, DecodeErrorKind};
use mz_storage_types::sources::SdkSourceExportDetails;
use mz_storage_types::sources::sdk::type_mapping::{
    ConvertError, OutputColumn, ProjectionError, TableProjection,
};

use crate::source::types::SourceMessage;

/// Converts the rows of one table, in the schema the connector last declared, into the messages
/// the table's envelope expects.
///
/// `Upsert` tables produce messages for
/// [`UpsertStyle::FullRow`](mz_storage_types::sources::envelope::UpsertStyle::FullRow).
/// `Differential` tables produce the output row as the value, or a row error.
#[derive(Clone)]
pub(super) struct Converter {
    table: TableId,
    reference: TableRef,
    projection: TableProjection,
    /// The upstream columns the table ingests, in output order.
    ingested: Vec<Column>,
    declared: Projection,
    upsert: bool,
    scratch: Row,
    text: String,
    /// The converted value of each key column of an `Upsert` table, by output column, so that a
    /// key value is converted once for both the key and the full row.
    key_values: Vec<Option<Row>>,
}

impl Converter {
    /// A converter for rows in the table's discovered schema.
    pub fn new(table: TableId, details: &SdkSourceExportDetails) -> Result<Self, ProjectionError> {
        let projection = details.projection()?;
        let ingested: Vec<_> = projection
            .columns
            .iter()
            .map(|column| details.table.columns[column.upstream_index].clone())
            .collect();
        let declared = Projection::new(table, &ingested, &details.table.columns)
            .expect("the discovered columns include every ingested column");
        let upsert = matches!(details.table.shape, ChangeShape::Upsert { .. });
        let mut key_values = vec![];
        if upsert {
            key_values = vec![None; projection.columns.len()];
            for &index in projection.key.iter().flatten() {
                key_values[index] = Some(Row::default());
            }
        }
        Ok(Converter {
            table,
            reference: details.table.reference.clone(),
            projection,
            ingested,
            declared,
            upsert,
            scratch: Row::default(),
            text: String::new(),
            key_values,
        })
    }

    pub fn is_upsert(&self) -> bool {
        self.upsert
    }

    /// Switches to rows in the `declared` schema. Fails with the table's definite error when an
    /// ingested column is missing from it or has another type.
    pub fn declare(&mut self, declared: &[Column]) -> Result<(), ConnectorError> {
        self.declared = Projection::new(self.table, &self.ingested, declared)?;
        Ok(())
    }

    /// The message that replaces the row with `row`'s key by `row`.
    ///
    /// A row Materialize cannot represent becomes an error for its key. A key value it cannot
    /// represent is replaced by the value's debug form, so that a later change to the same
    /// upstream key still replaces or deletes the error.
    pub fn upsert(&mut self, row: &SdkRow) -> Result<SourceMessage, ConnectorError> {
        let Converter {
            reference,
            projection,
            declared,
            scratch,
            text,
            key_values,
            ..
        } = self;
        let converted = scratch.packer().push_list_with(|packer| {
            convert_values(
                reference,
                &projection.columns,
                declared,
                row,
                |index, column, value| match &mut key_values[index] {
                    Some(datum) => {
                        column.push_key_value(&mut datum.packer(), value, text)?;
                        packer.extend_by_row(datum);
                        Ok(())
                    }
                    None => column.push_value(packer, value, text),
                },
            )
        })?;
        let key_indices = projection
            .key
            .as_ref()
            .expect("upsert tables have a projected key");
        let (key, value) = match converted {
            Ok(()) => {
                let mut key = Row::default();
                let mut packer = key.packer();
                for &index in key_indices {
                    packer.extend_by_row(key_values[index].as_ref().expect("a key column"));
                }
                (key, scratch.clone())
            }
            Err(error) => {
                let values = key_indices.iter().map(|&i| declared.value(row, i));
                let (key, key_error) = pack_key(reference, projection, scratch, text, values)?;
                let error = key_error.unwrap_or(error);
                (key, Row::pack_slice(&[Datum::String(&error)]))
            }
        };
        Ok(SourceMessage {
            key,
            value,
            metadata: Row::default(),
        })
    }

    /// The message that deletes the row with key `key`, whose values follow the order of the
    /// table's key.
    pub fn delete(&mut self, key: &[Value]) -> Result<SourceMessage, ConnectorError> {
        let (key, _) = pack_key(
            &self.reference,
            &self.projection,
            &mut self.scratch,
            &mut self.text,
            key.iter(),
        )?;
        Ok(SourceMessage {
            key,
            value: Row::pack_slice(&[Datum::Null]),
            metadata: Row::default(),
        })
    }

    /// The message that inserts or retracts `row` in a `Differential` table, or the row's error.
    ///
    /// The error is a deterministic function of the row, so retracting the row retracts it.
    pub fn differential(
        &mut self,
        row: &SdkRow,
    ) -> Result<Result<SourceMessage, DataflowError>, ConnectorError> {
        Ok(match self.convert(row)? {
            Ok(value) => Ok(SourceMessage {
                key: Row::default(),
                value,
                metadata: Row::default(),
            }),
            Err(error) => Err(DataflowError::DecodeError(Box::new(DecodeError {
                kind: DecodeErrorKind::Text(error.into()),
                raw: vec![],
            }))),
        })
    }

    /// Converts a row in the declared schema into output order, returning a row error for a value
    /// Materialize cannot represent.
    fn convert(&mut self, row: &SdkRow) -> Result<Result<Row, String>, ConnectorError> {
        let mut packer = self.scratch.packer();
        let converted = convert_values(
            &self.reference,
            &self.projection.columns,
            &self.declared,
            row,
            |_, column, value| column.push_value(&mut packer, value, &mut self.text),
        )?;
        Ok(converted.map(|()| self.scratch.clone()))
    }
}

/// Converts the values of a row in the `declared` schema in output order with `push`, stopping
/// at the first value Materialize cannot represent with that value's row error.
fn convert_values(
    reference: &TableRef,
    columns: &[OutputColumn],
    declared: &Projection,
    row: &SdkRow,
    mut push: impl FnMut(usize, &OutputColumn, &Value) -> Result<(), ConvertError>,
) -> Result<Result<(), String>, ConnectorError> {
    for (index, column) in columns.iter().enumerate() {
        let value = declared.value(row, index);
        match push(index, column, value) {
            Ok(()) => {}
            Err(ConvertError::Invalid(error)) => {
                return Ok(Err(format!("column {}: {error}", column.name)));
            }
            Err(ConvertError::TypeMismatch) => return Err(mismatch(reference, column, value)),
        }
    }
    Ok(Ok(()))
}

/// Converts key values, in key order, into a key row and the first value error.
fn pack_key<'a>(
    reference: &TableRef,
    projection: &TableProjection,
    scratch: &mut Row,
    text: &mut String,
    values: impl Iterator<Item = &'a Value>,
) -> Result<(Row, Option<String>), ConnectorError> {
    let key_indices = projection
        .key
        .as_ref()
        .expect("upsert tables have a projected key");
    let mut key = Row::default();
    let mut packer = key.packer();
    let mut first_error = None;
    for (&index, value) in key_indices.iter().zip_eq(values) {
        let column = &projection.columns[index];
        match column.push_key_value(&mut scratch.packer(), value, text) {
            Ok(()) => packer.extend_by_row(scratch),
            Err(ConvertError::Invalid(error)) => {
                packer.push(Datum::String(&format!("{value:?}")));
                first_error.get_or_insert_with(|| format!("column {}: {error}", column.name));
            }
            Err(ConvertError::TypeMismatch) => {
                return Err(mismatch(reference, column, value));
            }
        }
    }
    Ok((key, first_error))
}

/// A value that the writer checks should have rejected, which only a contract violation explains.
fn mismatch(reference: &TableRef, column: &OutputColumn, value: &Value) -> ConnectorError {
    ConnectorError::internal(format!(
        "table {reference}, column {}: {value:?} is not a value of type {:?}",
        column.name, column.upstream_type
    ))
}

#[cfg(test)]
mod tests {
    use mz_source_sdk::Offset;
    use mz_source_sdk::catalog::{Details, TableDesc};
    use mz_source_sdk::types::{DataType, Timestamp};

    use super::*;

    fn numeric() -> DataType {
        DataType::Numeric {
            precision: None,
            scale: None,
        }
    }

    fn column(name: &str, ty: DataType, nullable: bool) -> Column {
        Column {
            name: name.into(),
            ty,
            nullable,
        }
    }

    fn details(shape: ChangeShape, exclude: &[&str]) -> SdkSourceExportDetails {
        SdkSourceExportDetails {
            table: TableDesc {
                reference: TableRef(vec!["t".into()]),
                columns: vec![
                    column("id", DataType::Int64, false),
                    column("n", numeric(), true),
                    column("s", DataType::Text, true),
                ],
                shape,
                details: Details::default(),
            },
            snapshot_frontier: Offset(5),
            text_columns: vec![],
            exclude_columns: exclude.iter().map(|c| c.to_string()).collect(),
            options: Default::default(),
        }
    }

    fn sdk_row(values: Vec<Value>) -> SdkRow {
        SdkRow(values)
    }

    #[mz_ore::test]
    fn upsert_messages() {
        let details = details(ChangeShape::Upsert { key: vec![0] }, &["s"]);
        let mut converter = Converter::new(TableId(0), &details).unwrap();
        assert!(converter.is_upsert());

        let message = converter
            .upsert(&sdk_row(vec![
                Value::Int64(7),
                Value::Numeric("1.5".into()),
                Value::Text("dropped".into()),
            ]))
            .unwrap();
        assert_eq!(message.key, Row::pack_slice(&[Datum::Int64(7)]));
        let Some(Datum::List(full)) = message.value.iter().next() else {
            panic!("expected the full row, got {:?}", message.value);
        };
        let full: Vec<_> = full.iter().collect();
        assert_eq!(full.len(), 2, "the excluded column is not ingested");
        assert_eq!(full[0], Datum::Int64(7));
        assert_eq!(full[1].unwrap_numeric().0.to_string(), "1.5");

        // A value error is keyed by the row's key.
        let message = converter
            .upsert(&sdk_row(vec![
                Value::Int64(7),
                Value::Numeric("1e100".into()),
                Value::Null,
            ]))
            .unwrap();
        assert_eq!(message.key, Row::pack_slice(&[Datum::Int64(7)]));
        let Some(Datum::String(error)) = message.value.iter().next() else {
            panic!("expected an error string, got {:?}", message.value);
        };
        assert!(error.starts_with("column n: "), "{error}");

        let message = converter.delete(&[Value::Int64(7)]).unwrap();
        assert_eq!(message.key, Row::pack_slice(&[Datum::Int64(7)]));
        assert_eq!(message.value, Row::pack_slice(&[Datum::Null]));
    }

    #[mz_ore::test]
    fn composite_keys() {
        let mut details = details(ChangeShape::Upsert { key: vec![2, 0] }, &[]);
        details.table.columns[2].nullable = false;
        let mut converter = Converter::new(TableId(0), &details).unwrap();
        let message = converter
            .upsert(&sdk_row(vec![
                Value::Int64(7),
                Value::Numeric("1.5".into()),
                Value::Text("k".into()),
            ]))
            .unwrap();
        let numeric = message.value.unpack_first().unwrap_list().iter().nth(1);
        let mut full = Row::default();
        full.packer().push_list([
            Datum::Int64(7),
            numeric.expect("three columns"),
            Datum::String("k"),
        ]);
        assert_eq!(message.value, full);
        assert_eq!(
            message.key,
            Row::pack_slice(&[Datum::String("k"), Datum::Int64(7)]),
            "the key follows key order"
        );
        let delete = converter
            .delete(&[Value::Text("k".into()), Value::Int64(7)])
            .unwrap();
        assert_eq!(delete.key, message.key);
    }

    #[mz_ore::test]
    fn unrepresentable_keys() {
        let mut details = details(ChangeShape::Upsert { key: vec![1] }, &[]);
        details.table.columns[1].nullable = false;
        let mut converter = Converter::new(TableId(0), &details).unwrap();
        let bad_key = Value::Numeric("1e100".into());
        let upsert = converter
            .upsert(&sdk_row(vec![
                Value::Int64(1),
                bad_key.clone(),
                Value::Null,
            ]))
            .unwrap();
        let delete = converter.delete(&[bad_key]).unwrap();
        assert_eq!(upsert.key, delete.key, "a delete reaches the errored key");
        let other = converter
            .upsert(&sdk_row(vec![
                Value::Int64(1),
                Value::Numeric("2e100".into()),
                Value::Null,
            ]))
            .unwrap();
        assert_ne!(
            upsert.key, other.key,
            "distinct upstream keys stay distinct"
        );
        assert!(matches!(upsert.value.iter().next(), Some(Datum::String(_))));
    }

    #[mz_ore::test]
    fn keys_finer_than_a_microsecond_stay_distinct() {
        let mut details = details(ChangeShape::Upsert { key: vec![0] }, &[]);
        details.table.columns[0].ty = DataType::Timestamp;
        let mut converter = Converter::new(TableId(0), &details).unwrap();
        let at = |nanos| Value::Timestamp(Timestamp { seconds: 1, nanos });
        let mut upsert = |key: Value| {
            converter
                .upsert(&sdk_row(vec![key, Value::Null, Value::Null]))
                .unwrap()
        };

        let exact = upsert(at(1_000));
        assert!(
            matches!(exact.value.iter().next(), Some(Datum::List(_))),
            "a key in whole microseconds converts: {:?}",
            exact.value
        );

        let (first, second) = (upsert(at(1_001)), upsert(at(1_002)));
        assert_ne!(
            first.key, second.key,
            "distinct upstream keys stay distinct"
        );
        assert_ne!(first.key, exact.key);
        let Some(Datum::String(error)) = first.value.iter().next() else {
            panic!("expected an error string, got {:?}", first.value);
        };
        assert!(error.starts_with("column id: "), "{error}");
        let delete = converter.delete(&[at(1_001)]).unwrap();
        assert_eq!(delete.key, first.key, "a delete reaches the errored key");
    }

    #[mz_ore::test]
    fn differential_messages() {
        let details = details(ChangeShape::Differential { key: None }, &[]);
        let mut converter = Converter::new(TableId(0), &details).unwrap();
        assert!(!converter.is_upsert());
        let ok = converter
            .differential(&sdk_row(vec![
                Value::Int64(1),
                Value::Null,
                Value::Text("a".into()),
            ]))
            .unwrap()
            .unwrap();
        assert_eq!(
            ok.value,
            Row::pack_slice(&[Datum::Int64(1), Datum::Null, Datum::String("a")])
        );
        let null_id = sdk_row(vec![Value::Null, Value::Null, Value::Null]);
        let err = converter.differential(&null_id).unwrap().unwrap_err();
        assert_eq!(
            err,
            converter.differential(&null_id).unwrap().unwrap_err(),
            "row errors are deterministic, so a retraction cancels them"
        );
        assert_eq!(
            err,
            DataflowError::DecodeError(Box::new(DecodeError {
                kind: DecodeErrorKind::Text(
                    "column id: null value in a non-nullable column".into()
                ),
                raw: vec![],
            }))
        );
    }

    #[mz_ore::test]
    fn schema_changes() {
        let details = details(ChangeShape::Differential { key: None }, &["s"]);
        let mut converter = Converter::new(TableId(0), &details).unwrap();

        // Reordered, with an extra column: matched by name.
        converter
            .declare(&[
                column("extra", DataType::Bool, true),
                column("n", numeric(), true),
                column("id", DataType::Int64, false),
            ])
            .unwrap();
        let ok = converter
            .differential(&sdk_row(vec![
                Value::Bool(true),
                Value::Null,
                Value::Int64(3),
            ]))
            .unwrap()
            .unwrap();
        assert_eq!(ok.value, Row::pack_slice(&[Datum::Int64(3), Datum::Null]));

        // The excluded column may disappear, an ingested one may not.
        converter
            .declare(&[
                column("id", DataType::Int64, false),
                column("n", numeric(), true),
            ])
            .unwrap();
        let dropped = converter
            .declare(&[column("id", DataType::Int64, false)])
            .unwrap_err();
        assert_eq!(dropped.kind(), mz_source_sdk::ErrorKind::Definite);
        let retyped = converter
            .declare(&[
                column("id", DataType::Int32, false),
                column("n", numeric(), true),
            ])
            .unwrap_err();
        assert_eq!(retyped.kind(), mz_source_sdk::ErrorKind::Definite);
    }

    #[mz_ore::test]
    fn type_mismatch_is_a_violation() {
        let details = details(ChangeShape::Differential { key: None }, &[]);
        let mut converter = Converter::new(TableId(0), &details).unwrap();
        let err = converter
            .differential(&sdk_row(vec![
                Value::Text("x".into()),
                Value::Null,
                Value::Null,
            ]))
            .unwrap_err();
        assert_eq!(err.kind(), mz_source_sdk::ErrorKind::Internal);
    }
}
