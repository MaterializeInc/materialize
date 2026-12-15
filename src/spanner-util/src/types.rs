// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Spanner column types and the Materialize types they map to.
//!
//! A type annotation marks a PostgreSQL-dialect type whose values are spelled
//! differently from the GoogleSQL type of that code, so an annotated type is
//! [`SpannerType::Unknown`].

use mz_repr::SqlScalarType;
use mz_repr::adt::numeric::NumericMaxScale;
use serde::Deserialize;

/// The scale of Spanner's GoogleSQL `NUMERIC`.
pub(crate) const NUMERIC_SCALE: u8 = 9;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsupportedDataType {
    pub spanner_type: String,
    pub reason: String,
}

impl std::fmt::Display for UnsupportedDataType {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}: {}", self.spanner_type, self.reason)
    }
}

/// A Spanner column type, without length limits.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SpannerType {
    Bool,
    Int64,
    Float32,
    Float64,
    Numeric,
    String,
    Bytes,
    Date,
    Timestamp,
    Json,
    Uuid,
    Interval,
    TokenList,
    Proto,
    Enum,
    Array(Box<SpannerType>),
    /// A type this crate does not know, under the name Spanner gave it.
    Unknown(String),
}

impl SpannerType {
    /// Parses a type as `INFORMATION_SCHEMA.COLUMNS.SPANNER_TYPE` spells it,
    /// for example `STRING(MAX)` or `ARRAY<FLOAT32>(vector_length=>8)`.
    pub fn parse(spanner_type: &str) -> SpannerType {
        let s = spanner_type.trim();
        if let Some(rest) = s.strip_prefix("ARRAY<") {
            // The element type cannot be an array, so the first `>` that
            // closes all open `<` ends it.
            let mut depth = 1;
            for (i, c) in rest.char_indices() {
                match c {
                    '<' => depth += 1,
                    '>' => depth -= 1,
                    _ => {}
                }
                if depth == 0 {
                    return SpannerType::Array(Box::new(SpannerType::parse(&rest[..i])));
                }
            }
            return SpannerType::Unknown(s.to_string());
        }
        let base = s.split(['(', '<']).next().unwrap_or(s);
        Self::from_code(base).unwrap_or_else(|| SpannerType::Unknown(s.to_string()))
    }

    /// Parses the `type` JSON of a change record's `column_types` entry, for
    /// example `{"code":"ARRAY","array_element_type":{"code":"INT64"}}`.
    pub fn parse_record_type(json: &str) -> Result<SpannerType, serde_json::Error> {
        #[derive(Deserialize)]
        struct RecordType {
            code: String,
            array_element_type: Option<Box<RecordType>>,
            type_annotation: Option<String>,
        }
        fn convert(ty: RecordType) -> SpannerType {
            match (ty.code.as_str(), ty.array_element_type, ty.type_annotation) {
                ("ARRAY", Some(element), _) => SpannerType::Array(Box::new(convert(*element))),
                (code, _, Some(annotation)) => SpannerType::Unknown(format!("{code}/{annotation}")),
                (code, _, None) => SpannerType::from_code(code)
                    .unwrap_or_else(|| SpannerType::Unknown(code.to_string())),
            }
        }
        Ok(convert(serde_json::from_str(json)?))
    }

    pub fn from_result_type(ty: &google_cloud_spanner::model::Type) -> SpannerType {
        let code = ty.code.name().unwrap_or("UNKNOWN");
        match (&ty.array_element_type, ty.type_annotation.value()) {
            (Some(element), _) if code == "ARRAY" => {
                SpannerType::Array(Box::new(SpannerType::from_result_type(element)))
            }
            (_, None | Some(0)) => {
                SpannerType::from_code(code).unwrap_or_else(|| SpannerType::Unknown(code.into()))
            }
            (_, Some(annotation)) => SpannerType::Unknown(format!("{code}/{annotation}")),
        }
    }

    fn from_code(code: &str) -> Option<SpannerType> {
        Some(match code {
            "BOOL" => SpannerType::Bool,
            "INT64" => SpannerType::Int64,
            "FLOAT32" => SpannerType::Float32,
            "FLOAT64" => SpannerType::Float64,
            "NUMERIC" => SpannerType::Numeric,
            "STRING" => SpannerType::String,
            "BYTES" => SpannerType::Bytes,
            "DATE" => SpannerType::Date,
            "TIMESTAMP" => SpannerType::Timestamp,
            "JSON" => SpannerType::Json,
            "UUID" => SpannerType::Uuid,
            "INTERVAL" => SpannerType::Interval,
            "TOKENLIST" => SpannerType::TokenList,
            "PROTO" => SpannerType::Proto,
            "ENUM" => SpannerType::Enum,
            _ => return None,
        })
    }

    pub fn scalar_type(&self) -> Result<SqlScalarType, UnsupportedDataType> {
        let unsupported = |reason: &str| UnsupportedDataType {
            spanner_type: format!("{self:?}"),
            reason: reason.to_string(),
        };
        Ok(match self {
            SpannerType::Bool => SqlScalarType::Bool,
            SpannerType::Int64 | SpannerType::Enum => SqlScalarType::Int64,
            SpannerType::Float32 => SqlScalarType::Float32,
            SpannerType::Float64 => SqlScalarType::Float64,
            SpannerType::Numeric => SqlScalarType::Numeric {
                max_scale: Some(
                    NumericMaxScale::try_from(i64::from(NUMERIC_SCALE)).expect("valid"),
                ),
            },
            SpannerType::String => SqlScalarType::String,
            SpannerType::Bytes | SpannerType::Proto => SqlScalarType::Bytes,
            SpannerType::Date => SqlScalarType::Date,
            SpannerType::Timestamp => SqlScalarType::TimestampTz { precision: None },
            SpannerType::Json => SqlScalarType::Jsonb,
            SpannerType::Uuid => SqlScalarType::Uuid,
            SpannerType::Array(element) => match element.as_ref() {
                SpannerType::Array(_) => return Err(unsupported("nested arrays")),
                element => SqlScalarType::Array(Box::new(element.scalar_type()?)),
            },
            SpannerType::Interval => return Err(unsupported("no matching interval type")),
            SpannerType::TokenList => return Err(unsupported("token lists cannot be read")),
            SpannerType::Unknown(_) => return Err(unsupported("unknown type")),
        })
    }

    /// Whether a value of this type travels as one scalar with a text form.
    pub(crate) fn supports_text(&self) -> bool {
        !matches!(self, SpannerType::Array(_) | SpannerType::TokenList)
    }
}
