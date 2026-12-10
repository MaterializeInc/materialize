// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::fmt;

use itertools::Itertools;
use mz_expr_derive::sqlfunc;
use mz_repr::{Datum, DatumList, ExcludeNull, RowArena, SqlColumnType, SqlScalarType};
use serde::{Deserialize, Serialize};

use crate::scalar::func::{LazyUnaryFunc, stringify_datum};
use crate::{Eval, EvalError, MirScalarExpr};

#[derive(
    Ord,
    PartialOrd,
    Clone,
    Debug,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    Hash
)]
pub struct CastRecordToString {
    pub ty: SqlScalarType,
}

// TODO? if we moved typeconv into expr, we could evaluate the inverse of this cast
#[sqlfunc(
    CastRecordToString,
    sqlname = "recordtostr",
    preserves_uniqueness = super::text_preserves_uniqueness(&self.ty)
)]
fn cast_record_to_string<'a>(&self, a: ExcludeNull<Datum<'a>>) -> Result<String, EvalError> {
    let mut buf = String::new();
    stringify_datum(&mut buf, *a, &self.ty)?;
    Ok(buf)
}

/// Casts between two record types by casting each element of `a` ("record1") using
/// `cast_expr` and collecting the results into a new record ("record2").
#[derive(
    Ord,
    PartialOrd,
    Clone,
    Debug,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    Hash
)]
pub struct CastRecord1ToRecord2<E = MirScalarExpr> {
    pub return_ty: SqlScalarType,
    pub cast_exprs: Box<[E]>,
}

impl<E: Eval> LazyUnaryFunc for CastRecord1ToRecord2<E> {
    fn eval<'a>(
        &'a self,
        datums: &[Datum<'a>],
        temp_storage: &'a RowArena,
        a: &'a impl Eval,
    ) -> Result<Datum<'a>, EvalError> {
        let a = a.eval(datums, temp_storage)?;
        if a.is_null() {
            return Ok(Datum::Null);
        }
        let mut cast_datums = Vec::new();
        for (el, cast_expr) in a.unwrap_list().iter().zip_eq(&self.cast_exprs) {
            cast_datums.push(cast_expr.eval(&[el], temp_storage)?);
        }
        Ok(temp_storage.make_datum(|packer| packer.push_list(cast_datums)))
    }

    fn output_sql_type(&self, input_type: SqlColumnType) -> SqlColumnType {
        self.return_ty
            .without_modifiers()
            .nullable(input_type.nullable)
    }

    fn propagates_nulls(&self) -> bool {
        true
    }

    fn introduces_nulls(&self) -> bool {
        false
    }

    fn preserves_uniqueness(&self) -> bool {
        false
    }

    fn inverse(&self) -> Option<crate::UnaryFunc> {
        // TODO: we could determine Record1's type from `cast_exprs`
        None
    }

    fn is_monotone(&self) -> bool {
        // In theory this could be marked as monotone if we knew that all the expressions were
        // monotone in the same direction. (ie. all increasing or all decreasing.) We don't yet
        // track enough information to make that call, though!
        false
    }

    fn is_eliminable_cast(&self) -> bool {
        false
    }
}

impl<E> CastRecord1ToRecord2<E> {
    /// Rebuilds this function with the field cast expressions converted to
    /// `E2`. Reports the first failing field, not all of them. Callers treat
    /// any failure as a lowering bug.
    pub fn try_map_expr<'a, E2: TryFrom<&'a E>>(
        &'a self,
    ) -> Result<CastRecord1ToRecord2<E2>, E2::Error> {
        Ok(CastRecord1ToRecord2 {
            return_ty: self.return_ty.clone(),
            cast_exprs: self
                .cast_exprs
                .iter()
                .map(E2::try_from)
                .collect::<Result<Box<[E2]>, _>>()?,
        })
    }

    /// Rebuilds this function with the field cast expressions converted to
    /// `E2`.
    pub fn map_expr<'a, E2: From<&'a E>>(&'a self) -> CastRecord1ToRecord2<E2> {
        CastRecord1ToRecord2 {
            return_ty: self.return_ty.clone(),
            cast_exprs: self.cast_exprs.iter().map(E2::from).collect(),
        }
    }
}

impl<E> fmt::Display for CastRecord1ToRecord2<E> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("record1torecord2")
    }
}

/// Converts a record to JSON by evaluating `cast_expr` with the record as its
/// only column. A NULL record converts to NULL.
#[derive(
    Ord,
    PartialOrd,
    Clone,
    Debug,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    Hash
)]
pub struct CastRecordToJsonb<E = MirScalarExpr> {
    pub cast_expr: Box<E>,
}

impl<E: Eval> LazyUnaryFunc for CastRecordToJsonb<E> {
    fn eval<'a>(
        &'a self,
        datums: &[Datum<'a>],
        temp_storage: &'a RowArena,
        a: &'a impl Eval,
    ) -> Result<Datum<'a>, EvalError> {
        let a = a.eval(datums, temp_storage)?;
        if a.is_null() {
            return Ok(Datum::Null);
        }
        self.cast_expr.eval(&[a], temp_storage)
    }

    fn output_sql_type(&self, input_type: SqlColumnType) -> SqlColumnType {
        SqlScalarType::Jsonb.nullable(input_type.nullable)
    }

    fn propagates_nulls(&self) -> bool {
        true
    }

    fn introduces_nulls(&self) -> bool {
        false
    }

    fn preserves_uniqueness(&self) -> bool {
        // NOTE: `to_jsonb` maps distinct fields to the same JSONB value, for
        // example `time` fields through their text form, which rounds
        // nanoseconds away.
        false
    }

    fn inverse(&self) -> Option<crate::UnaryFunc> {
        None
    }

    fn is_monotone(&self) -> bool {
        false
    }

    fn is_eliminable_cast(&self) -> bool {
        false
    }
}

impl<E> CastRecordToJsonb<E> {
    /// Rebuilds this function with the cast expression converted to `E2`.
    pub fn try_map_expr<'a, E2: TryFrom<&'a E>>(
        &'a self,
    ) -> Result<CastRecordToJsonb<E2>, E2::Error> {
        Ok(CastRecordToJsonb {
            cast_expr: Box::new(E2::try_from(&*self.cast_expr)?),
        })
    }

    /// Rebuilds this function with the cast expression converted to `E2`.
    pub fn map_expr<'a, E2: From<&'a E>>(&'a self) -> CastRecordToJsonb<E2> {
        CastRecordToJsonb {
            cast_expr: Box::new(E2::from(&*self.cast_expr)),
        }
    }
}

impl<E> fmt::Display for CastRecordToJsonb<E> {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("recordtojsonb")
    }
}

#[derive(
    Ord,
    PartialOrd,
    Clone,
    Debug,
    Eq,
    PartialEq,
    Serialize,
    Deserialize,
    Hash
)]
pub struct RecordGet(pub usize);

// The unary tail ORs the input's nullability onto whatever the expression returns,
// so the expression hands back the field's own column type unchanged.
// The `Datum` output keeps `introduces_nulls` on, because a nullable field yields NULL for a
// record that is itself not NULL.
#[sqlfunc(
    RecordGet,
    skip_display = true,
    output_type_expr = match &input_type.scalar_type {
        SqlScalarType::Record { fields, .. } => fields[self.0].1.clone(),
        other => unreachable!("RecordGet on non-record input: {other:?}"),
    }
)]
fn record_get<'a>(&self, a: DatumList<'a>) -> Datum<'a> {
    a.iter().nth(self.0).unwrap()
}

impl fmt::Display for RecordGet {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "record_get[{}]", self.0)
    }
}
