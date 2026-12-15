// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! The records of a change stream and their parsing.
//!
//! The `ChangeRecord` column of a GoogleSQL change stream query is an
//! `ARRAY<STRUCT<data_change_record ARRAY<..>, heartbeat_record ARRAY<..>,
//! child_partitions_record ARRAY<..>>>`. Spanner lays a struct out as a list
//! in field order. Fields are found by name, so Spanner can add fields
//! without breaking the parser.
//!
//! A [`Mod`] is one changed row. Each of its fields is the text of a JSON
//! object keyed by column name. [`DataChangeRecord::decode_mods`] requires
//! [`crate::cdc::REQUIRED_VALUE_CAPTURE_TYPE`]. With any other capture type an
//! update does not hold the full new row. `old_values` of an update holds only
//! the columns the statement set. The others kept the value `new_values`
//! reports. A row that does not decode reaches `emit` as the error. That error
//! is the one a snapshot of the same row produces, so the two cancel. Only a
//! record that is not well formed fails the call.
//!
//! Spanner reports no schema changes. The column types on each record are the
//! only signal that a table changed under the source.

use std::fmt;

use google_cloud_spanner::model::{StructType, Type, TypeCode};
use google_cloud_spanner::value::{List, Value};
use mz_repr::Row;

use crate::decode::{JsonObject, SpannerRowDecoder};
use crate::desc::SpannerTableDesc;
use crate::timestamp::CommitTimestamp;
use crate::types::SpannerType;
use crate::{SpannerDecodeError, SpannerError};

#[derive(Debug, Clone, PartialEq)]
pub enum ChangeRecord {
    Data(DataChangeRecord),
    /// Every change of the partition up to and including this timestamp has
    /// been returned.
    Heartbeat(CommitTimestamp),
    ChildPartitions(ChildPartitionsRecord),
}

/// The changes one transaction made to one table in one partition.
#[derive(Debug, Clone, PartialEq)]
pub struct DataChangeRecord {
    pub commit_timestamp: CommitTimestamp,
    /// Orders the records of a transaction, across all partitions.
    pub record_sequence: String,
    pub server_transaction_id: String,
    pub is_last_record_in_transaction_in_partition: bool,
    /// `schema.table` for a table in a named schema, else the bare name.
    pub table_name: String,
    pub column_types: Vec<RecordColumnType>,
    pub mods: Vec<Mod>,
    pub mod_type: ModType,
    pub value_capture_type: String,
    pub number_of_records_in_transaction: i64,
    pub number_of_partitions_in_transaction: i64,
    pub transaction_tag: String,
    pub is_system_transaction: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordColumnType {
    pub name: String,
    pub spanner_type: SpannerType,
    pub is_primary_key: bool,
    pub ordinal_position: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ModType {
    Insert,
    Update,
    Delete,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mod {
    pub keys: String,
    pub new_values: String,
    pub old_values: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildPartitionsRecord {
    /// The children return records with a commit timestamp at or after this.
    pub start_timestamp: CommitTimestamp,
    pub record_sequence: String,
    pub child_partitions: Vec<ChildPartition>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildPartition {
    pub token: String,
    /// More than one parent means the parents merged. Each of them reports
    /// this child.
    pub parent_partition_tokens: Vec<String>,
}

impl DataChangeRecord {
    /// Fails if the record does not carry every ingested column of `table`
    /// with the type `table` expects.
    pub fn check_columns(&self, table: &SpannerTableDesc) -> Result<(), String> {
        for column in table.columns.iter().filter(|c| !c.is_excluded()) {
            let Some(found) = self
                .column_types
                .iter()
                .find(|c| c.name == column.name.as_ref())
            else {
                return Err(format!("column {} is no longer in the stream", column.name));
            };
            let expected = column.spanner_type();
            if found.spanner_type != expected {
                return Err(format!(
                    "column {} changed type from {:?} to {:?}",
                    column.name, expected, found.spanner_type
                ));
            }
            if found.is_primary_key != column.primary_key_ordinal.is_some() {
                return Err(format!(
                    "column {} changed its primary key membership",
                    column.name
                ));
            }
        }
        Ok(())
    }

    /// Decodes the rows this record removes and adds, calling `emit` with
    /// each row and `-1` or `1`.
    pub fn decode_mods(
        &self,
        decoder: &SpannerRowDecoder,
        mut emit: impl FnMut(Result<&Row, SpannerDecodeError>, i64),
    ) -> Result<(), SpannerDecodeError> {
        let object = |text: &str| {
            serde_json::from_str::<JsonObject>(text)
                .map_err(|e| SpannerDecodeError::MalformedMod(e.to_string()))
        };
        let mut row = Row::default();
        let mut decode = |keys: &JsonObject, values: &[&JsonObject], diff| {
            let result = decoder.decode_objects(keys, values, &mut row);
            emit(result.map(|()| &row), diff)
        };
        for m in &self.mods {
            let keys = object(&m.keys)?;
            let new_values = object(&m.new_values)?;
            let old_values = object(&m.old_values)?;
            match self.mod_type {
                ModType::Insert => decode(&keys, &[&new_values], 1),
                ModType::Delete => decode(&keys, &[&old_values], -1),
                ModType::Update => {
                    // `old_values` is a partial row, see the module docs.
                    decode(&keys, &[&old_values, &new_values], -1);
                    decode(&keys, &[&new_values], 1);
                }
            }
        }
        Ok(())
    }
}

pub(crate) fn malformed(what: impl fmt::Display) -> SpannerError {
    SpannerError::ChangeStream(format!("malformed change record: {what}"))
}

fn field<'a>(
    st: &'a StructType,
    values: &'a List,
    name: &str,
) -> Result<(&'a Type, &'a Value), SpannerError> {
    let i = st
        .fields
        .iter()
        .position(|f| f.name == name)
        .ok_or_else(|| malformed(format!("no field {name}")))?;
    let ty = st.fields[i]
        .r#type
        .as_deref()
        .ok_or_else(|| malformed(format!("field {name} has no type")))?;
    let value = values
        .get(i)
        .ok_or_else(|| malformed(format!("field {name} has no value")))?;
    Ok((ty, value))
}

fn str_field<'a>(
    st: &'a StructType,
    values: &'a List,
    name: &str,
) -> Result<&'a str, SpannerError> {
    field(st, values, name)?
        .1
        .as_str()
        .ok_or_else(|| malformed(format!("field {name} is not a string")))
}

fn bool_field(st: &StructType, values: &List, name: &str) -> Result<bool, SpannerError> {
    field(st, values, name)?
        .1
        .as_bool()
        .ok_or_else(|| malformed(format!("field {name} is not a bool")))
}

fn i64_field(st: &StructType, values: &List, name: &str) -> Result<i64, SpannerError> {
    str_field(st, values, name)?
        .parse()
        .map_err(|_| malformed(format!("field {name} is not an int64")))
}

fn timestamp_field(
    st: &StructType,
    values: &List,
    name: &str,
) -> Result<CommitTimestamp, SpannerError> {
    CommitTimestamp::parse(str_field(st, values, name)?)
}

fn structs<'a>(
    ty: &'a Type,
    value: &'a Value,
    what: &str,
) -> Result<(&'a StructType, Vec<&'a List>), SpannerError> {
    let st = ty
        .array_element_type
        .as_deref()
        .filter(|_| ty.code == TypeCode::Array)
        .and_then(|element| element.struct_type.as_deref())
        .ok_or_else(|| malformed(format!("{what} is not an array of structs")))?;
    let elements = value
        .as_list()
        .ok_or_else(|| malformed(format!("{what} is not a list")))?
        .iter()
        .map(|element| {
            element
                .as_list()
                .ok_or_else(|| malformed(format!("{what} holds a non-struct")))
        })
        .collect::<Result<_, _>>()?;
    Ok((st, elements))
}

fn string_list(value: &Value, what: &str) -> Result<Vec<String>, SpannerError> {
    value
        .as_list()
        .ok_or_else(|| malformed(format!("{what} is not a list")))?
        .iter()
        .map(|v| {
            v.as_str()
                .map(str::to_string)
                .ok_or_else(|| malformed(format!("{what} holds a non-string")))
        })
        .collect()
}

/// Parses the `ChangeRecord` column of a change stream query.
pub fn parse_change_records(ty: &Type, value: &Value) -> Result<Vec<ChangeRecord>, SpannerError> {
    let mut records = Vec::new();
    let (record_st, record_values) = structs(ty, value, "ChangeRecord")?;
    for record in record_values {
        let (ty, value) = field(record_st, record, "data_change_record")?;
        let (st, elements) = structs(ty, value, "data_change_record")?;
        for values in elements {
            records.push(ChangeRecord::Data(parse_data_change_record(st, values)?));
        }

        let (ty, value) = field(record_st, record, "heartbeat_record")?;
        let (st, elements) = structs(ty, value, "heartbeat_record")?;
        for values in elements {
            records.push(ChangeRecord::Heartbeat(timestamp_field(
                st,
                values,
                "timestamp",
            )?));
        }

        let (ty, value) = field(record_st, record, "child_partitions_record")?;
        let (st, elements) = structs(ty, value, "child_partitions_record")?;
        for values in elements {
            let (ty, value) = field(st, values, "child_partitions")?;
            let (child_st, children) = structs(ty, value, "child_partitions")?;
            let child_partitions = children
                .into_iter()
                .map(|child| {
                    Ok(ChildPartition {
                        token: str_field(child_st, child, "token")?.to_string(),
                        parent_partition_tokens: string_list(
                            field(child_st, child, "parent_partition_tokens")?.1,
                            "parent_partition_tokens",
                        )?,
                    })
                })
                .collect::<Result<_, SpannerError>>()?;
            records.push(ChangeRecord::ChildPartitions(ChildPartitionsRecord {
                start_timestamp: timestamp_field(st, values, "start_timestamp")?,
                record_sequence: str_field(st, values, "record_sequence")?.to_string(),
                child_partitions,
            }));
        }
    }
    Ok(records)
}

fn parse_data_change_record(
    st: &StructType,
    values: &List,
) -> Result<DataChangeRecord, SpannerError> {
    let (ty, value) = field(st, values, "column_types")?;
    let (column_st, columns) = structs(ty, value, "column_types")?;
    let column_types = columns
        .into_iter()
        .map(|column| {
            let type_json = str_field(column_st, column, "type")?;
            Ok(RecordColumnType {
                name: str_field(column_st, column, "name")?.to_string(),
                spanner_type: SpannerType::parse_record_type(type_json)
                    .map_err(|e| malformed(format!("column type {type_json:?}: {e}")))?,
                is_primary_key: bool_field(column_st, column, "is_primary_key")?,
                ordinal_position: i64_field(column_st, column, "ordinal_position")?,
            })
        })
        .collect::<Result<_, SpannerError>>()?;

    let (ty, value) = field(st, values, "mods")?;
    let (mod_st, mods) = structs(ty, value, "mods")?;
    let mods = mods
        .into_iter()
        .map(|m| {
            Ok(Mod {
                keys: str_field(mod_st, m, "keys")?.to_string(),
                new_values: str_field(mod_st, m, "new_values")?.to_string(),
                old_values: str_field(mod_st, m, "old_values")?.to_string(),
            })
        })
        .collect::<Result<_, SpannerError>>()?;

    let mod_type = match str_field(st, values, "mod_type")? {
        "INSERT" => ModType::Insert,
        "UPDATE" => ModType::Update,
        "DELETE" => ModType::Delete,
        other => return Err(malformed(format!("unknown mod_type {other}"))),
    };

    Ok(DataChangeRecord {
        commit_timestamp: timestamp_field(st, values, "commit_timestamp")?,
        record_sequence: str_field(st, values, "record_sequence")?.to_string(),
        server_transaction_id: str_field(st, values, "server_transaction_id")?.to_string(),
        is_last_record_in_transaction_in_partition: bool_field(
            st,
            values,
            "is_last_record_in_transaction_in_partition",
        )?,
        table_name: str_field(st, values, "table_name")?.to_string(),
        column_types,
        mods,
        mod_type,
        value_capture_type: str_field(st, values, "value_capture_type")?.to_string(),
        number_of_records_in_transaction: i64_field(
            st,
            values,
            "number_of_records_in_transaction",
        )?,
        number_of_partitions_in_transaction: i64_field(
            st,
            values,
            "number_of_partitions_in_transaction",
        )?,
        transaction_tag: str_field(st, values, "transaction_tag")?.to_string(),
        is_system_transaction: bool_field(st, values, "is_system_transaction")?,
    })
}
