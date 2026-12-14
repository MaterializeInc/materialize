// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Descriptions of Spanner tables, as Materialize ingests them.
//!
//! A column is ingested as its native type, ingested as text, or excluded
//! from the source. Change streams carry a generated column only if it is
//! part of the primary key, so any other generated column is excluded.
//!
//! The primary key is only unique in Materialize if no key column is excluded
//! and none is ingested as a timestamp. Spanner keeps nanoseconds and
//! Materialize microseconds, so two upstream keys can become one.
//!
//! The default schema of a GoogleSQL database has no name in Spanner.
//! `DEFAULT` is a reserved word in GoogleSQL, so a real schema can only carry
//! the name [`DEFAULT_SCHEMA_REFERENCE`] if it is quoted in every statement.

use std::collections::BTreeSet;
use std::sync::Arc;

use mz_proto::{RustType, TryFromProtoError};
use mz_repr::{RelationDesc, SqlColumnType, SqlScalarType};
#[cfg(any(test, feature = "proptest"))]
use proptest_derive::Arbitrary;
use serde::{Deserialize, Serialize};

use crate::SpannerError;
use crate::decode::SpannerRowDecoder;
use crate::types::{SpannerType, UnsupportedDataType};

include!(concat!(env!("OUT_DIR"), "/mz_spanner_util.rs"));

/// The name Materialize uses for the default schema of a GoogleSQL database.
pub const DEFAULT_SCHEMA_REFERENCE: &str = "default";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(any(test, feature = "proptest"), derive(Arbitrary))]
pub struct SpannerTableDesc {
    /// Empty for a table in the default schema.
    pub schema_name: Arc<str>,
    pub name: Arc<str>,
    pub columns: Box<[SpannerColumnDesc]>,
}

impl SpannerTableDesc {
    pub fn new(raw: &SpannerTableRaw) -> Self {
        SpannerTableDesc {
            schema_name: Arc::clone(&raw.schema_name),
            name: Arc::clone(&raw.name),
            columns: raw.columns.iter().map(SpannerColumnDesc::new).collect(),
        }
    }

    pub fn qualified_name(&self) -> String {
        qualified_table_name(&self.schema_name, &self.name)
    }

    /// The schema name that references to this table use.
    pub fn reference_schema(&self) -> &str {
        if self.schema_name.is_empty() {
            DEFAULT_SCHEMA_REFERENCE
        } else {
            &self.schema_name
        }
    }

    pub fn apply_text_columns(&mut self, text_columns: &BTreeSet<&str>) {
        for column in &mut self.columns {
            if text_columns.contains(column.name.as_ref()) {
                column.represent_as_text();
            }
        }
    }

    pub fn apply_excl_columns(&mut self, excl_columns: &BTreeSet<&str>) {
        for column in &mut self.columns {
            if excl_columns.contains(column.name.as_ref()) {
                column.exclude();
            }
        }
    }

    /// The primary key columns, in key order, if they are unique in
    /// Materialize.
    pub fn primary_key(&self) -> Option<Vec<&SpannerColumnDesc>> {
        let mut key: Vec<_> = self
            .columns
            .iter()
            .filter(|c| c.primary_key_ordinal.is_some())
            .collect();
        let lossy = |c: &&SpannerColumnDesc| {
            c.is_excluded() || (!c.text && c.spanner_type() == SpannerType::Timestamp)
        };
        if key.iter().any(lossy) {
            return None;
        }
        key.sort_by_key(|c| c.primary_key_ordinal);
        Some(key)
    }

    pub fn decoder(&self, desc: &RelationDesc) -> Result<SpannerRowDecoder, SpannerError> {
        SpannerRowDecoder::try_new(self, desc)
    }
}

/// The name a change record carries for a table.
pub fn qualified_table_name(schema_name: &str, name: &str) -> String {
    if schema_name.is_empty() {
        name.to_string()
    } else {
        format!("{schema_name}.{name}")
    }
}

impl RustType<ProtoSpannerTableDesc> for SpannerTableDesc {
    fn into_proto(&self) -> ProtoSpannerTableDesc {
        ProtoSpannerTableDesc {
            schema_name: self.schema_name.to_string(),
            name: self.name.to_string(),
            columns: self.columns.iter().map(|c| c.into_proto()).collect(),
        }
    }

    fn from_proto(proto: ProtoSpannerTableDesc) -> Result<Self, TryFromProtoError> {
        Ok(SpannerTableDesc {
            schema_name: proto.schema_name.into(),
            name: proto.name.into(),
            columns: proto
                .columns
                .into_iter()
                .map(SpannerColumnDesc::from_proto)
                .collect::<Result<_, _>>()?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(any(test, feature = "proptest"), derive(Arbitrary))]
pub struct SpannerColumnDesc {
    pub name: Arc<str>,
    /// The type of the column in Materialize. `None` if the column is not part
    /// of the source.
    pub column_type: Option<SqlColumnType>,
    /// The type as `INFORMATION_SCHEMA.COLUMNS.SPANNER_TYPE` reports it.
    pub raw_type: Arc<str>,
    /// The position of the column in the primary key, from zero.
    pub primary_key_ordinal: Option<u32>,
    /// Whether the column is ingested as text.
    pub text: bool,
    /// Whether Spanner computes the column.
    pub generated: bool,
}

impl SpannerColumnDesc {
    pub fn new(raw: &SpannerColumnRaw) -> Self {
        let in_stream = !raw.is_generated || raw.primary_key_ordinal.is_some();
        let column_type = match SpannerType::parse(&raw.spanner_type).scalar_type() {
            Ok(scalar_type) if in_stream => Some(scalar_type.nullable(raw.is_nullable)),
            Ok(_) | Err(_) => None,
        };
        SpannerColumnDesc {
            name: Arc::clone(&raw.name),
            column_type,
            raw_type: Arc::clone(&raw.spanner_type),
            primary_key_ordinal: raw.primary_key_ordinal,
            text: false,
            generated: raw.is_generated,
        }
    }

    pub fn spanner_type(&self) -> SpannerType {
        SpannerType::parse(&self.raw_type)
    }

    /// Whether a change stream can carry this column.
    pub fn in_stream(&self) -> bool {
        !self.generated || self.primary_key_ordinal.is_some()
    }

    /// Why the column cannot be ingested as its native type, if it cannot.
    pub fn unsupported_reason(&self) -> Option<UnsupportedDataType> {
        self.spanner_type().scalar_type().err()
    }

    pub fn supports_text(&self) -> bool {
        self.in_stream() && self.spanner_type().supports_text()
    }

    /// Does nothing if the column cannot be text.
    pub fn represent_as_text(&mut self) {
        if !self.supports_text() {
            return;
        }
        let nullable = self.column_type.as_ref().map_or(true, |t| t.nullable);
        self.column_type = Some(SqlScalarType::String.nullable(nullable));
        self.text = true;
    }

    pub fn exclude(&mut self) {
        self.column_type = None;
        self.text = false;
    }

    pub fn is_excluded(&self) -> bool {
        self.column_type.is_none()
    }
}

impl RustType<ProtoSpannerColumnDesc> for SpannerColumnDesc {
    fn into_proto(&self) -> ProtoSpannerColumnDesc {
        ProtoSpannerColumnDesc {
            name: self.name.to_string(),
            raw_type: self.raw_type.to_string(),
            column_type: self.column_type.into_proto(),
            primary_key_ordinal: self.primary_key_ordinal,
            text: self.text,
            generated: self.generated,
        }
    }

    fn from_proto(proto: ProtoSpannerColumnDesc) -> Result<Self, TryFromProtoError> {
        use mz_proto::ProtoType;
        Ok(SpannerColumnDesc {
            name: proto.name.into(),
            raw_type: proto.raw_type.into(),
            column_type: proto.column_type.into_rust()?,
            primary_key_ordinal: proto.primary_key_ordinal,
            text: proto.text,
            generated: proto.generated,
        })
    }
}

/// A table as `INFORMATION_SCHEMA` describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpannerTableRaw {
    pub schema_name: Arc<str>,
    pub name: Arc<str>,
    /// In ordinal order.
    pub columns: Vec<SpannerColumnRaw>,
}

/// A column as `INFORMATION_SCHEMA` describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpannerColumnRaw {
    pub name: Arc<str>,
    pub spanner_type: Arc<str>,
    pub is_nullable: bool,
    pub is_generated: bool,
    pub primary_key_ordinal: Option<u32>,
}
