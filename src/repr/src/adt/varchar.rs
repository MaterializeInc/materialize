// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::error::Error;
use std::fmt;

use anyhow::bail;
use mz_ore::cast::CastFrom;
use mz_proto::{RustType, TryFromProtoError};
#[cfg(any(test, feature = "proptest"))]
use proptest::arbitrary::Arbitrary;
#[cfg(any(test, feature = "proptest"))]
use proptest::strategy::{BoxedStrategy, Strategy};
use serde::{Deserialize, Serialize};

include!(concat!(env!("OUT_DIR"), "/mz_repr.adt.varchar.rs"));

// https://github.com/postgres/postgres/blob/REL_14_0/src/include/access/htup_details.h#L577-L584
pub const MAX_MAX_LENGTH: u32 = 10_485_760;

/// A marker type indicating that a Rust string should be interpreted as a
/// [`SqlScalarType::VarChar`].
///
/// [`SqlScalarType::VarChar`]: crate::SqlScalarType::VarChar
#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct VarChar<S: AsRef<str>>(pub S);

/// The `max_length` of a [`SqlScalarType::VarChar`].
///
/// This newtype wrapper ensures that the length is within the valid range.
///
/// [`SqlScalarType::VarChar`]: crate::SqlScalarType::VarChar
#[derive(
    Debug,
    Clone,
    Copy,
    Eq,
    PartialEq,
    Ord,
    PartialOrd,
    Hash,
    Serialize,
    Deserialize
)]
pub struct VarCharMaxLength(pub(crate) u32);

impl VarCharMaxLength {
    /// Consumes the newtype wrapper, returning the inner `u32`.
    pub fn into_u32(self) -> u32 {
        self.0
    }
}

impl TryFrom<i64> for VarCharMaxLength {
    type Error = InvalidVarCharMaxLengthError;

    fn try_from(max_length: i64) -> Result<Self, Self::Error> {
        match u32::try_from(max_length) {
            Ok(max_length) if max_length > 0 && max_length < MAX_MAX_LENGTH => {
                Ok(VarCharMaxLength(max_length))
            }
            _ => Err(InvalidVarCharMaxLengthError),
        }
    }
}

impl RustType<ProtoVarCharMaxLength> for VarCharMaxLength {
    fn into_proto(&self) -> ProtoVarCharMaxLength {
        ProtoVarCharMaxLength { value: self.0 }
    }

    // NOTE: `from_proto` is a trust boundary for durable and protocol state, so it
    // enforces the same domain as `TryFrom<i64>` rather than trusting the wire.
    fn from_proto(proto: ProtoVarCharMaxLength) -> Result<Self, TryFromProtoError> {
        VarCharMaxLength::try_from(i64::from(proto.value)).map_err(|e| {
            TryFromProtoError::InvalidFieldError(format!(
                "ProtoVarCharMaxLength::value {}: {e}",
                proto.value
            ))
        })
    }
}

#[cfg(any(test, feature = "proptest"))]
impl Arbitrary for VarCharMaxLength {
    type Parameters = ();
    type Strategy = BoxedStrategy<VarCharMaxLength>;

    fn arbitrary_with(_args: Self::Parameters) -> Self::Strategy {
        // We cap the maximum VarCharMaxLength to prevent generating massive
        // strings which can greatly slow down tests and are relatively
        // uninteresting. The lower bound is the type's own: a `varchar(0)` does
        // not exist, and `arb_datum_for_scalar` builds a string of up to
        // `max_length` chars from this.
        (1..300u32).prop_map(VarCharMaxLength).boxed()
    }
}

/// The error returned when constructing a [`VarCharMaxLength`] from an invalid
/// value.
#[derive(Debug, Clone)]
pub struct InvalidVarCharMaxLengthError;

impl fmt::Display for InvalidVarCharMaxLengthError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "length for type character varying must be between 1 and {}",
            MAX_MAX_LENGTH
        )
    }
}

impl Error for InvalidVarCharMaxLengthError {}

pub fn format_str(
    s: &str,
    length: Option<VarCharMaxLength>,
    fail_on_len: bool,
) -> Result<&str, anyhow::Error> {
    Ok(match length {
        // Note that length is 1-indexed, so finding `None` means the string's
        // characters don't exceed the length, while finding `Some` means it
        // does.
        Some(l) => {
            let l = usize::cast_from(l.into_u32());
            if s.len() <= l {
                return Ok(s);
            }
            match s.char_indices().nth(l) {
                None => s,
                Some((idx, _)) => {
                    if !fail_on_len || s[idx..].chars().all(|c| c.is_ascii_whitespace()) {
                        &s[..idx]
                    } else {
                        bail!("{} exceeds maximum length of {}", s, l)
                    }
                }
            }
        }
        None => s,
    })
}

#[cfg(test)]
mod tests {
    use mz_ore::{assert_err, assert_ok};
    use mz_proto::protobuf_roundtrip;
    use proptest::prelude::*;

    use super::*;

    #[mz_ore::test]
    fn varchar_length_counts_characters() {
        let length = Some(VarCharMaxLength(3));
        for (value, fail_on_len, expected) in [
            ("", true, ""),
            ("abc", true, "abc"),
            ("aé", true, "aé"),
            ("aé日", true, "aé日"),
            ("aé日 ", true, "aé日"),
            ("aé日x", false, "aé日"),
        ] {
            let actual = format_str(value, length, fail_on_len);
            assert_ok!(actual);
            assert_eq!(actual.unwrap(), expected);
        }
        assert_err!(format_str("aé日x", length, true));
    }

    proptest! {
        #[mz_ore::test]
        fn var_char_max_length_protobuf_roundtrip(expect in any::<VarCharMaxLength>()) {
            let actual = protobuf_roundtrip::<_, ProtoVarCharMaxLength>(&expect);
            assert_ok!(actual);
            assert_eq!(actual.unwrap(), expect);
        }
    }
}
