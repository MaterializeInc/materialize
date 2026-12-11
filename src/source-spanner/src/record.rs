// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

//! Parsing change stream rows into records.
//!
//! GoogleSQL databases return each row as a protobuf
//! `ARRAY<STRUCT<data_change_record, heartbeat_record, child_partitions_record>>`,
//! read here by field position, and nest the JSON-typed fields (`keys`,
//! `new_values` and each column's `type`) as JSON text. PostgreSQL databases
//! return the same structure as one JSONB text with those fields inline.
//! Column values decode straight from the JSON text through [`ValueSeed`].

use std::borrow::Cow;
use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

use google_cloud_spanner::model;
use google_cloud_spanner::value::Value as SpannerValue;
use mz_source_sdk::Offset;
use mz_source_sdk::catalog::Column;
use mz_source_sdk::reader::ChangeKind;
use mz_source_sdk::types::{DataType, Key, Row, Value};
use serde::Deserialize;
use serde::de::value::MapAccessDeserializer;
use serde::de::{DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde_json::Value as JsonValue;
use serde_json::value::RawValue;

use crate::change_stream::{Context, DataRecord, Record};
use crate::client::Dialect;
use crate::error::Error;
use crate::types::{TableSchema, ValueSeed, column_type_from_record_type, parse_offset};

/// Parses the rows of one partition query.
pub(crate) struct RowParser {
    ctx: Arc<Context>,
    /// Field positions in GoogleSQL rows, from the first row's type.
    proto: Option<ProtoLayout>,
    /// Per table, how to decode its key columns from `keys`.
    keys: Vec<ObjectPlan>,
    /// Per table, the layout of the column list its last record listed,
    /// which later records of the table almost always repeat.
    layouts: Vec<Option<Layout>>,
    /// Decoded fields of the object being read, by plan slot.
    slots: Vec<Option<Result<Value, String>>>,
    /// Decoded fields of [`Layout::keys`], by plan slot.
    retyped: Vec<Option<Result<Value, String>>>,
}

impl RowParser {
    pub(crate) fn new(ctx: Arc<Context>) -> RowParser {
        let keys = ctx
            .tables
            .iter()
            .map(|t| ObjectPlan::new(t.key.iter().map(|&k| &t.columns[k])))
            .collect();
        let layouts = ctx.tables.iter().map(|_| None).collect();
        RowParser {
            ctx,
            proto: None,
            keys,
            layouts,
            slots: Vec::new(),
            retyped: Vec::new(),
        }
    }

    /// Parses one result row. GoogleSQL rows need the result's row type.
    pub(crate) fn parse(
        &mut self,
        values: &[SpannerValue],
        ty: Option<&model::Type>,
    ) -> Result<Vec<Record>, Error> {
        let value = values
            .first()
            .ok_or_else(|| Error::Protocol("empty change stream row".into()))?;
        match self.ctx.dialect {
            Dialect::GoogleSql => {
                let ty =
                    ty.ok_or_else(|| Error::Protocol("change stream row has no type".into()))?;
                self.parse_proto(value, ty)
            }
            Dialect::PostgreSql => {
                let text = value.as_str().ok_or_else(|| {
                    Error::Protocol("PostgreSQL change record is not text".into())
                })?;
                self.parse_json(text)
            }
        }
    }

    fn parse_proto(&mut self, row: &SpannerValue, ty: &model::Type) -> Result<Vec<Record>, Error> {
        let p = *self.proto.get_or_insert_with(|| ProtoLayout::new(ty));
        let mut out = Vec::new();
        for record in proto_items(Some(row), p.top) {
            for d in proto_items(proto_field(record, p.record[0]), p.record[0]) {
                let raw = RawData {
                    commit_timestamp: proto_str(d, p.data[0]),
                    server_transaction_id: proto_str(d, p.data[1]),
                    record_sequence: proto_u64(d, p.data[2]),
                    records_in_transaction: proto_u64(d, p.data[3]),
                    table_name: proto_str(d, p.data[4]),
                    value_capture_type: proto_str(d, p.data[5]),
                    mod_type: proto_str(d, p.data[6]),
                    column_types: Lists::Proto(proto_field(d, p.data[7]), p.data[7], p),
                    mods: Lists::Proto(proto_field(d, p.data[8]), p.data[8], p),
                };
                out.push(Record::Data(self.data_record(raw)?));
            }
            for h in proto_items(proto_field(record, p.record[1]), p.record[1]) {
                out.push(Record::Heartbeat(timestamp(
                    proto_str(h, p.heartbeat[0]),
                    "timestamp",
                )?));
            }
            for c in proto_items(proto_field(record, p.record[2]), p.record[2]) {
                let start = timestamp(proto_str(c, p.child[0]), "start_timestamp")?;
                let mut tokens = Vec::new();
                for child in proto_items(proto_field(c, p.child[1]), p.child[1]) {
                    tokens.push(Arc::from(string(
                        proto_str(child, p.partition[0]),
                        "token",
                    )?));
                }
                out.push(Record::ChildPartitions { start, tokens });
            }
        }
        Ok(out)
    }

    fn parse_json(&mut self, text: &str) -> Result<Vec<Record>, Error> {
        if let Ok(records) = serde_json::from_str(text) {
            return self.json_records(records);
        }
        // The typed pass rejects invalid JSON, repeated fields and list fields
        // that hold neither an array nor an object. A tree takes the last of
        // repeated fields and lets `normalize` empty the lists.
        let mut tree: JsonValue = serde_json::from_str(text).map_err(invalid_record)?;
        normalize(&mut tree);
        let text = tree.to_string();
        let records = serde_json::from_str(&text).map_err(invalid_record)?;
        self.json_records(records)
    }

    fn json_records(&mut self, records: List<JsonChangeRecord>) -> Result<Vec<Record>, Error> {
        let mut out = Vec::new();
        for record in records {
            for d in record.data_change_record.into_iter().flatten() {
                let raw = RawData {
                    commit_timestamp: d.commit_timestamp.0,
                    server_transaction_id: d.server_transaction_id.0,
                    record_sequence: json_u64(d.record_sequence),
                    records_in_transaction: json_u64(d.number_of_records_in_transaction),
                    table_name: d.table_name.0,
                    value_capture_type: d.value_capture_type.0,
                    mod_type: d.mod_type.0,
                    column_types: Lists::Json(d.column_types),
                    mods: Lists::Json(d.mods),
                };
                out.push(Record::Data(self.data_record(raw)?));
            }
            for h in record.heartbeat_record.into_iter().flatten() {
                out.push(Record::Heartbeat(timestamp(h.timestamp.0, "timestamp")?));
            }
            for c in record.child_partitions_record.into_iter().flatten() {
                let start = timestamp(c.start_timestamp.0, "start_timestamp")?;
                let mut tokens = Vec::new();
                for child in c.child_partitions.into_iter().flatten() {
                    tokens.push(Arc::from(string(child.token.0, "token")?));
                }
                out.push(Record::ChildPartitions { start, tokens });
            }
        }
        Ok(out)
    }

    fn data_record(&mut self, raw: RawData) -> Result<DataRecord, Error> {
        let mut record = DataRecord {
            commit_ts: timestamp(raw.commit_timestamp, "commit_timestamp")?,
            transaction_id: string(raw.server_transaction_id, "server_transaction_id")?
                .into_owned(),
            record_sequence: integer(raw.record_sequence, "record_sequence")?,
            records_in_transaction: integer(
                raw.records_in_transaction,
                "number_of_records_in_transaction",
            )?,
            table: None,
            columns: None,
            changes: Vec::new(),
        };
        let table_name = string(raw.table_name, "table_name")?;
        let RowParser {
            ctx,
            keys,
            layouts,
            slots,
            retyped,
            ..
        } = self;
        let Some(&table_idx) = ctx.by_name.get(&*table_name) else {
            return Ok(record);
        };
        let table = &ctx.tables[table_idx];
        record.table = Some(table_idx);

        let value_capture_type = string(raw.value_capture_type, "value_capture_type")?;
        if !matches!(&*value_capture_type, "NEW_ROW" | "NEW_ROW_AND_OLD_VALUES") {
            return Err(Error::InvalidChangeStream {
                stream: ctx.stream.clone(),
                problems: vec![format!(
                    "change stream {} now uses {value_capture_type}; Materialize requires NEW_ROW",
                    ctx.stream
                )],
                fixes: vec![
                    ctx.dialect
                        .alter_change_stream(&ctx.stream, "value_capture_type = 'NEW_ROW'"),
                ],
            });
        }
        let is_delete = match &*string(raw.mod_type, "mod_type")? {
            "DELETE" => true,
            "INSERT" | "UPDATE" => false,
            other => return Err(Error::Protocol(format!("unknown mod_type {other}"))),
        };
        let mut layout = if is_delete {
            None
        } else {
            let slot = &mut layouts[table_idx];
            let unchanged = match slot {
                Some(layout) => raw.column_types.with_columns(|c| layout.matches(c))?,
                None => false,
            };
            if !unchanged {
                let columns = raw
                    .column_types
                    .with_columns(|c| c.collect::<Result<Vec<_>, _>>())?;
                *slot = Some(Layout::new(table, &columns)?);
            }
            slot.as_mut()
        };

        let key_plan = &mut keys[table_idx];
        for m in raw.mods.mods()? {
            let keys_json = m.keys.ok_or_else(missing_json)?;
            decode_object(key_plan, &keys_json, slots)?;
            let mut key = Vec::with_capacity(table.key.len());
            for (slot, &k) in table.key.iter().enumerate() {
                key.push(take(slots, slot, table, &table.columns[k])?);
            }
            let kind = match &mut layout {
                None => ChangeKind::Delete(Key(key)),
                Some(layout) => {
                    let new_values = m.new_values.ok_or_else(missing_json)?;
                    decode_object(&mut layout.new_values, &new_values, slots)?;
                    if !layout.keys.names.is_empty() {
                        decode_object(&mut layout.keys, &keys_json, retyped)?;
                    }
                    let mut row = Vec::with_capacity(layout.sources.len());
                    for (i, source) in layout.sources.iter().enumerate() {
                        let column = &layout.columns[i];
                        row.push(match *source {
                            Source::Key(k) => key[k].clone(),
                            Source::NewValue(slot) => take(slots, slot, table, column)?,
                            Source::Keys(slot) => take(retyped, slot, table, column)?,
                        });
                    }
                    ChangeKind::Upsert(Row(row))
                }
            };
            record.changes.push((table_idx, kind));
        }
        if let Some(layout) = layout {
            record.columns = Some(Arc::clone(&layout.columns));
        }
        Ok(record)
    }
}

/// Takes the value decoded for `column` into `slot`.
fn take(
    slots: &mut [Option<Result<Value, String>>],
    slot: usize,
    table: &TableSchema,
    column: &Column,
) -> Result<Value, Error> {
    match slots[slot].take() {
        Some(Ok(value)) => Ok(value),
        Some(Err(detail)) => Err(Error::Decode {
            table: table.qualified_name(),
            column: column.name.clone(),
            detail,
        }),
        None => Err(no_value(table, column)),
    }
}

fn no_value(table: &TableSchema, column: &Column) -> Error {
    Error::Protocol(format!(
        "change record of {} has no value for column {}",
        table.qualified_name(),
        column.name
    ))
}

/// The fields of a data change record, read lazily where only ingested
/// tables need them.
struct RawData<'a> {
    commit_timestamp: Option<Cow<'a, str>>,
    server_transaction_id: Option<Cow<'a, str>>,
    record_sequence: Option<u64>,
    records_in_transaction: Option<u64>,
    table_name: Option<Cow<'a, str>>,
    value_capture_type: Option<Cow<'a, str>>,
    mod_type: Option<Cow<'a, str>>,
    column_types: Lists<'a, JsonColumn<'a>>,
    mods: Lists<'a, JsonMod<'a>>,
}

/// A list field of a data change record, not yet read.
enum Lists<'a, T> {
    Proto(Option<&'a SpannerValue>, Option<ProtoField>, ProtoLayout),
    Json(Option<List<T>>),
}

/// One entry of a record's `column_types`.
#[derive(Debug, PartialEq)]
struct RawColumn<'a> {
    name: Option<Cow<'a, str>>,
    ty: Option<JsonText<'a>>,
    position: Option<u64>,
    is_key: bool,
}

/// One entry of a record's `mods`.
struct RawMod<'a> {
    keys: Option<JsonText<'a>>,
    new_values: Option<JsonText<'a>>,
}

/// The listed columns, read one at a time.
type Columns<'s, 'a> = &'s mut dyn Iterator<Item = Result<RawColumn<'a>, Error>>;

impl<'a> Lists<'a, JsonColumn<'a>> {
    /// Calls `f` with the listed columns.
    fn with_columns<R>(&self, f: impl FnOnce(Columns<'_, 'a>) -> R) -> R {
        match self {
            Lists::Proto(value, field, p) => f(&mut proto_items(*value, *field).map(|c| {
                Ok(RawColumn {
                    name: proto_str(c, p.column[0]),
                    ty: proto_json(c, p.column[1]),
                    position: proto_u64(c, p.column[2]),
                    is_key: proto_field(c, p.column[3]).and_then(|k| k.as_bool()) == Some(true),
                })
            })),
            Lists::Json(list) => f(&mut list.iter().flat_map(|l| l.0.iter()).map(|c| {
                Ok(RawColumn {
                    name: c.name.0.clone(),
                    ty: c.ty.map(JsonText::from_raw).transpose()?,
                    position: json_u64(c.ordinal_position),
                    is_key: c.is_primary_key.is_some_and(|k| k.get() == "true"),
                })
            })),
        }
    }
}

impl<'a> Lists<'a, JsonMod<'a>> {
    fn mods(self) -> Result<Vec<RawMod<'a>>, Error> {
        match self {
            Lists::Proto(value, field, p) => Ok(proto_items(value, field)
                .map(|m| RawMod {
                    keys: proto_json(m, p.mods[0]),
                    new_values: proto_json(m, p.mods[1]),
                })
                .collect()),
            Lists::Json(list) => list
                .into_iter()
                .flatten()
                .map(|m| {
                    Ok(RawMod {
                        keys: m.keys.map(JsonText::from_raw).transpose()?,
                        new_values: m.new_values.map(JsonText::from_raw).transpose()?,
                    })
                })
                .collect(),
        }
    }
}

/// A JSON-typed field: JSON text, or a non-text value, which reads as JSON
/// with no fields.
#[derive(Clone, Debug, PartialEq)]
enum JsonText<'a> {
    Text(Cow<'a, str>),
    Other,
}

impl<'a> JsonText<'a> {
    /// GoogleSQL nests JSON as text in a string. PostgreSQL inlines it, but
    /// a JSON string holding JSON text is unwrapped the same way.
    fn from_raw(raw: &'a RawValue) -> Result<JsonText<'a>, Error> {
        if raw.get().starts_with('"') {
            let text: String = serde_json::from_str(raw.get()).map_err(invalid_json)?;
            Ok(JsonText::Text(Cow::Owned(text)))
        } else {
            Ok(JsonText::Text(Cow::Borrowed(raw.get())))
        }
    }

    fn text(&self) -> &str {
        match self {
            JsonText::Text(text) => text,
            JsonText::Other => "null",
        }
    }

    fn parse(&self) -> Result<JsonValue, Error> {
        serde_json::from_str(self.text()).map_err(invalid_json)
    }

    fn into_owned(self) -> JsonText<'static> {
        match self {
            JsonText::Text(text) => JsonText::Text(Cow::Owned(text.into_owned())),
            JsonText::Other => JsonText::Other,
        }
    }
}

/// How a table's rows decode, for one column list.
struct Layout {
    /// The column list this was built from.
    raw: Vec<RawColumn<'static>>,
    /// The row's columns: the listed ones that the table ingests and that
    /// have a supported type, by position.
    columns: Arc<[Column]>,
    /// Where each row column's value comes from.
    sources: Vec<Source>,
    new_values: ObjectPlan,
    keys: ObjectPlan,
}

#[derive(Clone, Copy, Debug)]
enum Source {
    /// The key value at this index, which has the column's name and type.
    Key(usize),
    /// This slot of `new_values`.
    NewValue(usize),
    /// This slot of `keys`, for a key column that differs from the table's.
    Keys(usize),
}

impl Layout {
    fn new(table: &TableSchema, raw: &[RawColumn]) -> Result<Layout, Error> {
        let mut listed = Vec::new();
        for c in raw {
            let name = string(c.name.clone(), "name")?;
            // The values of a column the table does not ingest are skipped
            // without decoding them. The key is always ingested.
            if !c.is_key && !table.columns.iter().any(|column| column.name == *name) {
                continue;
            }
            let ty = c.ty.as_ref().ok_or_else(missing_json)?.parse()?;
            // Columns of unsupported types are left out, as discovery does.
            let Some(ty) = column_type_from_record_type(&ty) else {
                continue;
            };
            let position = integer(c.position, "ordinal_position")?;
            let column = Column {
                name: name.into_owned(),
                ty,
                nullable: true,
            };
            listed.push((position, column, c.is_key));
        }
        listed.sort_by_key(|(position, _, _)| *position);

        let mut columns = Vec::with_capacity(listed.len());
        let mut sources = Vec::with_capacity(listed.len());
        let mut new_values = Vec::new();
        let mut keys = Vec::new();
        for (_, column, is_key) in listed {
            let source = if is_key {
                // A key column listed as discovered reuses the decoded key.
                let k = table.key.iter().position(|&k| {
                    let key = &table.columns[k];
                    key.name == column.name && key.ty == column.ty
                });
                k.map_or_else(
                    || {
                        keys.push(columns.len());
                        Source::Keys(keys.len() - 1)
                    },
                    Source::Key,
                )
            } else {
                new_values.push(columns.len());
                Source::NewValue(new_values.len() - 1)
            };
            columns.push(column);
            sources.push(source);
        }
        let new_values = ObjectPlan::new(new_values.iter().map(|&i| &columns[i]));
        let keys = ObjectPlan::new(keys.iter().map(|&i| &columns[i]));
        Ok(Layout {
            raw: raw
                .iter()
                .map(|c| RawColumn {
                    name: c.name.clone().map(|n| Cow::Owned(n.into_owned())),
                    ty: c.ty.clone().map(JsonText::into_owned),
                    position: c.position,
                    is_key: c.is_key,
                })
                .collect(),
            columns: columns.into(),
            sources,
            new_values,
            keys,
        })
    }

    /// Whether `columns` are the ones this was built from. Fails if a
    /// column up to the first difference fails to read.
    fn matches(&self, columns: Columns) -> Result<bool, Error> {
        let mut n = 0;
        for column in columns {
            if self.raw.get(n) != Some(&column?) {
                return Ok(false);
            }
            n += 1;
        }
        Ok(n == self.raw.len())
    }
}

/// How to decode the fields of a JSON object into numbered slots.
struct ObjectPlan {
    /// The field name of each slot.
    names: Vec<String>,
    /// The column type of each slot.
    types: Vec<DataType>,
    /// Slots by field name, sorted by name.
    sorted: Vec<(String, usize)>,
    /// The slot of each field of the last object read, in order. Objects of
    /// one table list their fields in the same order, so this usually finds
    /// a field's slot with one comparison.
    order: Vec<Option<usize>>,
}

impl ObjectPlan {
    fn new<'a>(columns: impl Iterator<Item = &'a Column>) -> ObjectPlan {
        let (names, types): (Vec<_>, Vec<_>) =
            columns.map(|c| (c.name.clone(), c.ty.clone())).unzip();
        let mut sorted: Vec<_> = names
            .iter()
            .cloned()
            .enumerate()
            .map(|(i, n)| (n, i))
            .collect();
        sorted.sort();
        ObjectPlan {
            names,
            types,
            sorted,
            order: Vec::new(),
        }
    }

    /// The slot of the `i`th field of an object, named `name`.
    fn find(&self, i: usize, name: &str) -> Option<usize> {
        if let Some(&Some(slot)) = self.order.get(i)
            && self.names[slot] == name
        {
            return Some(slot);
        }
        let found = self.sorted.binary_search_by(|(n, _)| n.as_str().cmp(name));
        found.ok().map(|k| self.sorted[k].1)
    }
}

/// Decodes the fields of JSON object `json` that `plan` names into `slots`,
/// which it resizes to the plan. Fields the plan does not name are skipped,
/// a repeated field keeps its last value, and JSON that is not an object
/// has no fields.
fn decode_object(
    plan: &mut ObjectPlan,
    json: &JsonText,
    slots: &mut Vec<Option<Result<Value, String>>>,
) -> Result<(), Error> {
    slots.clear();
    slots.resize_with(plan.names.len(), || None);
    let mut de = serde_json::Deserializer::from_str(json.text());
    de.deserialize_any(ObjectVisitor { plan, slots })
        .and_then(|()| de.end())
        .map_err(invalid_json)
}

struct ObjectVisitor<'a> {
    plan: &'a mut ObjectPlan,
    slots: &'a mut [Option<Result<Value, String>>],
}

impl<'de> Visitor<'de> for ObjectVisitor<'_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a JSON object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let mut i = 0;
        while let Some(slot) = map.next_key_seed(KeySeed { plan: self.plan, i })? {
            match slot {
                Some(slot) => {
                    let seed = ValueSeed::new(&self.plan.types[slot]);
                    self.slots[slot] = Some(map.next_value_seed(seed)?);
                }
                None => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
            match self.plan.order.get_mut(i) {
                Some(hint) => *hint = slot,
                None => self.plan.order.push(slot),
            }
            i += 1;
        }
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(())
    }

    fn visit_unit<E>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_bool<E>(self, _: bool) -> Result<(), E> {
        Ok(())
    }

    fn visit_i64<E>(self, _: i64) -> Result<(), E> {
        Ok(())
    }

    fn visit_u64<E>(self, _: u64) -> Result<(), E> {
        Ok(())
    }

    fn visit_f64<E>(self, _: f64) -> Result<(), E> {
        Ok(())
    }

    fn visit_str<E>(self, _: &str) -> Result<(), E> {
        Ok(())
    }
}

/// Reads an object key as the slot its plan gives it.
struct KeySeed<'a> {
    plan: &'a ObjectPlan,
    i: usize,
}

impl<'de> DeserializeSeed<'de> for KeySeed<'_> {
    type Value = Option<usize>;

    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<Option<usize>, D::Error> {
        d.deserialize_str(self)
    }
}

impl<'de> Visitor<'de> for KeySeed<'_> {
    type Value = Option<usize>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a field name")
    }

    fn visit_str<E>(self, name: &str) -> Result<Option<usize>, E> {
        Ok(self.plan.find(self.i, name))
    }
}

/// Where the fields this module reads sit in GoogleSQL rows, resolved by
/// name from the query's row type.
#[derive(Clone, Copy, Debug)]
struct ProtoLayout {
    /// How to read the row's value as a list of change records.
    top: Option<ProtoField>,
    /// `data_change_record`, `heartbeat_record`, `child_partitions_record`.
    record: [Option<ProtoField>; 3],
    /// See [`DATA_FIELDS`].
    data: [Option<ProtoField>; 9],
    /// `name`, `type`, `ordinal_position`, `is_primary_key`.
    column: [Option<ProtoField>; 4],
    /// `keys`, `new_values`.
    mods: [Option<ProtoField>; 2],
    /// `timestamp`.
    heartbeat: [Option<ProtoField>; 1],
    /// `start_timestamp`, `child_partitions`.
    child: [Option<ProtoField>; 2],
    /// `token`.
    partition: [Option<ProtoField>; 1],
}

const DATA_FIELDS: [&str; 9] = [
    "commit_timestamp",
    "server_transaction_id",
    "record_sequence",
    "number_of_records_in_transaction",
    "table_name",
    "value_capture_type",
    "mod_type",
    "column_types",
    "mods",
];

/// A field of a STRUCT value.
#[derive(Clone, Copy, Debug)]
struct ProtoField {
    position: usize,
    /// Whether the field is an ARRAY, whose elements are its items. A STRUCT
    /// is a single item.
    array: bool,
}

impl ProtoLayout {
    fn new(ty: &model::Type) -> ProtoLayout {
        let top = Some(ProtoField {
            position: 0,
            array: ty.code == model::TypeCode::Array,
        });
        let (record, [data, heartbeat, child]) = resolve(
            Some(ty),
            [
                "data_change_record",
                "heartbeat_record",
                "child_partitions_record",
            ],
        );
        let (data_fields, data_types) = resolve(data, DATA_FIELDS);
        let (column, _) = resolve(
            data_types[7],
            ["name", "type", "ordinal_position", "is_primary_key"],
        );
        let (mods, _) = resolve(data_types[8], ["keys", "new_values"]);
        let (heartbeat, _) = resolve(heartbeat, ["timestamp"]);
        let (child_fields, [_, partitions]) =
            resolve(child, ["start_timestamp", "child_partitions"]);
        let (partition, _) = resolve(partitions, ["token"]);
        ProtoLayout {
            top,
            record,
            data: data_fields,
            column,
            mods,
            heartbeat,
            child: child_fields,
            partition,
        }
    }
}

/// The fields named `names` of the STRUCT that `ty` is, or is an ARRAY of,
/// and their types. A repeated name resolves to its last field, and fields
/// without a type are skipped.
fn resolve<'t, const N: usize>(
    ty: Option<&'t model::Type>,
    names: [&str; N],
) -> ([Option<ProtoField>; N], [Option<&'t model::Type>; N]) {
    let element = match ty {
        Some(ty) if ty.code == model::TypeCode::Array => ty.array_element_type.as_deref(),
        ty => ty,
    };
    let fields = element
        .filter(|t| t.code == model::TypeCode::Struct)
        .and_then(|t| t.struct_type.as_deref())
        .map_or(&[][..], |st| &st.fields[..]);
    let mut positions = [None; N];
    let mut types = [None; N];
    for (n, name) in names.iter().enumerate() {
        let found = fields
            .iter()
            .enumerate()
            .rev()
            .find_map(|(i, f)| match &f.r#type {
                Some(ty) if f.name == *name => Some((i, &**ty)),
                _ => None,
            });
        if let Some((position, ty)) = found {
            positions[n] = Some(ProtoField {
                position,
                array: ty.code == model::TypeCode::Array,
            });
            types[n] = Some(ty);
        }
    }
    (positions, types)
}

/// Field `field` of STRUCT value `v`.
fn proto_field(v: &SpannerValue, field: Option<ProtoField>) -> Option<&SpannerValue> {
    v.as_list()?.get(field?.position)
}

/// The items of `v`, which was read through `field`.
fn proto_items(
    v: Option<&SpannerValue>,
    field: Option<ProtoField>,
) -> impl Iterator<Item = &SpannerValue> {
    let (list, single) = match (v, field) {
        (Some(v), Some(field)) if !v.is_null() => match field.array {
            true => (v.as_list(), None),
            false => (None, v.as_list().map(|_| v)),
        },
        _ => (None, None),
    };
    list.into_iter().flat_map(|l| l.iter()).chain(single)
}

fn proto_str(v: &SpannerValue, field: Option<ProtoField>) -> Option<Cow<'_, str>> {
    proto_field(v, field)?.as_str().map(Cow::Borrowed)
}

/// GoogleSQL encodes INT64 as a string.
fn proto_u64(v: &SpannerValue, field: Option<ProtoField>) -> Option<u64> {
    proto_field(v, field)?.as_str()?.parse().ok()
}

fn proto_json(v: &SpannerValue, field: Option<ProtoField>) -> Option<JsonText<'_>> {
    let v = proto_field(v, field)?;
    Some(match v.as_str() {
        Some(text) => JsonText::Text(Cow::Borrowed(text)),
        None => JsonText::Other,
    })
}

/// A list field: the elements of an array, or an object itself. Elements
/// that are not objects read as objects without fields. Other values fail
/// the parse, because under `serde_json`'s `arbitrary_precision`,
/// `deserialize_any` visits a number as a map.
struct List<T>(Vec<T>);

impl<'de, T: Deserialize<'de> + Default> Deserialize<'de> for List<T> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_struct("List", &[], ListVisitor(PhantomData))
    }
}

impl<T> IntoIterator for List<T> {
    type Item = T;
    type IntoIter = std::vec::IntoIter<T>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

struct ListVisitor<T>(PhantomData<T>);

impl<'de, T: Deserialize<'de> + Default> Visitor<'de> for ListVisitor<T> {
    type Value = List<T>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("an array or an object")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut items = Vec::with_capacity(seq.size_hint().unwrap_or(0));
        while let Some(Item(item)) = seq.next_element()? {
            items.push(item);
        }
        Ok(List(items))
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
        T::deserialize(MapAccessDeserializer::new(map)).map(|item| List(vec![item]))
    }
}

/// Empties the list fields of a change record tree that hold neither an
/// array nor an object, which [`List`] rejects and which have no items.
fn normalize(records: &mut JsonValue) {
    for record in list_items(Some(records)) {
        for d in list_items(record.get_mut("data_change_record")) {
            list_items(d.get_mut("column_types"));
            list_items(d.get_mut("mods"));
        }
        list_items(record.get_mut("heartbeat_record"));
        for c in list_items(record.get_mut("child_partitions_record")) {
            list_items(c.get_mut("child_partitions"));
        }
    }
}

/// Empties `list` if it is neither an array nor an object, and returns its
/// items.
fn list_items(list: Option<&mut JsonValue>) -> &mut [JsonValue] {
    let Some(list) = list else {
        return &mut [];
    };
    if !list.is_array() && !list.is_object() {
        *list = JsonValue::Array(Vec::new());
    }
    match list {
        JsonValue::Array(items) => items,
        object => std::slice::from_mut(object),
    }
}

/// An array element of a [`List`].
struct Item<T>(T);

impl<'de, T: Deserialize<'de> + Default> Deserialize<'de> for Item<T> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(ItemVisitor(PhantomData))
    }
}

struct ItemVisitor<T>(PhantomData<T>);

impl<'de, T: Deserialize<'de> + Default> Visitor<'de> for ItemVisitor<T> {
    type Value = Item<T>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a JSON value")
    }

    // Also numbers under `serde_json`'s `arbitrary_precision`, whose one
    // field `T` ignores.
    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
        T::deserialize(MapAccessDeserializer::new(map)).map(Item)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
        IgnoredAny.visit_seq(seq)?;
        Ok(Item(T::default()))
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(Item(T::default()))
    }

    fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
        Ok(Item(T::default()))
    }

    fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
        Ok(Item(T::default()))
    }

    fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
        Ok(Item(T::default()))
    }

    fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
        Ok(Item(T::default()))
    }

    fn visit_str<E>(self, _: &str) -> Result<Self::Value, E> {
        Ok(Item(T::default()))
    }
}

/// Reads a JSON-typed field. Unlike `Option`, keeps a null as the JSON text
/// `null`, which reads as an object without fields, where a missing field
/// is an error.
fn present<'de, D: Deserializer<'de>>(d: D) -> Result<Option<&'de RawValue>, D::Error> {
    <&RawValue>::deserialize(d).map(Some)
}

/// PostgreSQL encodes INT64 fields as numbers.
fn json_u64(raw: Option<&RawValue>) -> Option<u64> {
    let text = raw?.get();
    // Digits, or digits in a string, parse without a `serde_json::Value`.
    let digits = text
        .strip_prefix('"')
        .and_then(|t| t.strip_suffix('"'))
        .unwrap_or(text);
    if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
        return digits.parse().ok();
    }
    let v: JsonValue = serde_json::from_str(text).ok()?;
    v.as_u64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
}

#[derive(Default, Deserialize)]
struct JsonChangeRecord<'a> {
    #[serde(borrow)]
    data_change_record: Option<List<JsonDataRecord<'a>>>,
    #[serde(borrow)]
    heartbeat_record: Option<List<JsonHeartbeat<'a>>>,
    #[serde(borrow)]
    child_partitions_record: Option<List<JsonChildPartitions<'a>>>,
}

#[derive(Default, Deserialize)]
struct JsonDataRecord<'a> {
    #[serde(default, borrow)]
    commit_timestamp: JsonString<'a>,
    #[serde(default, borrow)]
    server_transaction_id: JsonString<'a>,
    #[serde(borrow)]
    record_sequence: Option<&'a RawValue>,
    #[serde(borrow)]
    number_of_records_in_transaction: Option<&'a RawValue>,
    #[serde(default, borrow)]
    table_name: JsonString<'a>,
    #[serde(default, borrow)]
    value_capture_type: JsonString<'a>,
    #[serde(default, borrow)]
    mod_type: JsonString<'a>,
    #[serde(borrow)]
    column_types: Option<List<JsonColumn<'a>>>,
    #[serde(borrow)]
    mods: Option<List<JsonMod<'a>>>,
}

#[derive(Default, Deserialize)]
struct JsonColumn<'a> {
    #[serde(default, borrow)]
    name: JsonString<'a>,
    #[serde(default, borrow, rename = "type", deserialize_with = "present")]
    ty: Option<&'a RawValue>,
    #[serde(borrow)]
    ordinal_position: Option<&'a RawValue>,
    #[serde(borrow)]
    is_primary_key: Option<&'a RawValue>,
}

#[derive(Default, Deserialize)]
struct JsonMod<'a> {
    #[serde(default, borrow, deserialize_with = "present")]
    keys: Option<&'a RawValue>,
    #[serde(default, borrow, deserialize_with = "present")]
    new_values: Option<&'a RawValue>,
}

#[derive(Default, Deserialize)]
struct JsonHeartbeat<'a> {
    #[serde(default, borrow)]
    timestamp: JsonString<'a>,
}

#[derive(Default, Deserialize)]
struct JsonChildPartitions<'a> {
    #[serde(default, borrow)]
    start_timestamp: JsonString<'a>,
    #[serde(borrow)]
    child_partitions: Option<List<JsonChildPartition<'a>>>,
}

#[derive(Default, Deserialize)]
struct JsonChildPartition<'a> {
    #[serde(default, borrow)]
    token: JsonString<'a>,
}

/// A string field, borrowed from the input unless it has escapes. Values of
/// other types read as a missing field.
#[derive(Default)]
struct JsonString<'a>(Option<Cow<'a, str>>);

impl<'de: 'a, 'a> Deserialize<'de> for JsonString<'a> {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        d.deserialize_any(StringVisitor).map(JsonString)
    }
}

struct StringVisitor;

impl<'de> Visitor<'de> for StringVisitor {
    type Value = Option<Cow<'de, str>>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_borrowed_str<E>(self, v: &'de str) -> Result<Self::Value, E> {
        Ok(Some(Cow::Borrowed(v)))
    }

    fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
        Ok(Some(Cow::Owned(v.to_owned())))
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_bool<E>(self, _: bool) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_i64<E>(self, _: i64) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_u64<E>(self, _: u64) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_f64<E>(self, _: f64) -> Result<Self::Value, E> {
        Ok(None)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, seq: A) -> Result<Self::Value, A::Error> {
        IgnoredAny.visit_seq(seq).map(|_| None)
    }

    // Also numbers under `serde_json`'s `arbitrary_precision`.
    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
        IgnoredAny.visit_map(map).map(|_| None)
    }
}

fn string<'a>(field: Option<Cow<'a, str>>, name: &str) -> Result<Cow<'a, str>, Error> {
    field.ok_or_else(|| Error::Protocol(format!("change record has no string field {name}")))
}

fn integer(field: Option<u64>, name: &str) -> Result<u64, Error> {
    field.ok_or_else(|| Error::Protocol(format!("change record has no integer field {name}")))
}

fn timestamp(field: Option<Cow<str>>, name: &str) -> Result<Offset, Error> {
    parse_offset(&string(field, name)?).map_err(Error::Protocol)
}

fn missing_json() -> Error {
    Error::Protocol("change record is missing a JSON field".into())
}

fn invalid_json(e: serde_json::Error) -> Error {
    Error::Protocol(format!("invalid JSON in change record: {e}"))
}

fn invalid_record(e: serde_json::Error) -> Error {
    Error::Protocol(format!("invalid change record JSON: {e}"))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::bench::change_record_type;

    fn column(name: &str, ty: DataType) -> Column {
        Column {
            name: name.into(),
            ty,
            nullable: true,
        }
    }

    fn parser(dialect: Dialect) -> RowParser {
        let table = TableSchema {
            reference: vec![String::new(), "t".into()],
            columns: vec![
                Column {
                    nullable: false,
                    ..column("id", DataType::Int64)
                },
                column("a", DataType::Text),
            ],
            key: vec![0],
        };
        RowParser::new(Arc::new(Context::new("cs", dialect, vec![table], 1000)))
    }

    /// Converts a change record row from JSON to the protobuf form GoogleSQL
    /// databases return, by the row type's field names.
    fn proto(v: &JsonValue, ty: &model::Type) -> SpannerValue {
        if v.is_null() {
            return SpannerValue::null();
        }
        let items: Vec<SpannerValue> = match ty.code {
            model::TypeCode::Array => {
                let element = ty.array_element_type.as_deref().expect("an element type");
                let items = v.as_array().expect("an array").iter();
                items.map(|e| proto(e, element)).collect()
            }
            model::TypeCode::Struct => {
                let fields = &ty.struct_type.as_deref().expect("fields").fields;
                fields
                    .iter()
                    .map(|f| {
                        let field = v.get(&f.name).unwrap_or(&JsonValue::Null);
                        proto(field, f.r#type.as_deref().expect("a field type"))
                    })
                    .collect()
            }
            _ => {
                return match v {
                    JsonValue::String(s) => SpannerValue::from(s.clone()),
                    JsonValue::Bool(b) => SpannerValue::from(*b),
                    other => panic!("not a GoogleSQL scalar: {other}"),
                };
            }
        };
        SpannerValue::from(items)
    }

    /// Parses one change record, given as the JSON object PostgreSQL rows
    /// hold, through `parser`'s dialect.
    fn parse(parser: &mut RowParser, record: &JsonValue) -> Result<Vec<Record>, Error> {
        match parser.ctx.dialect {
            Dialect::GoogleSql => {
                let ty = change_record_type();
                // GoogleSQL rows hold every record kind as an array.
                let mut full = json!({
                    "data_change_record": [],
                    "heartbeat_record": [],
                    "child_partitions_record": [],
                });
                for (kind, value) in record.as_object().expect("an object") {
                    full[kind] = json!([value]);
                }
                parser.parse(&[proto(&json!([full]), &ty)], Some(&ty))
            }
            Dialect::PostgreSql => parser.parse(&[SpannerValue::from(record.to_string())], None),
        }
    }

    fn data(records: Result<Vec<Record>, Error>) -> DataRecord {
        match records.expect("parses").pop() {
            Some(Record::Data(data)) => data,
            other => panic!("not a data record: {other:?}"),
        }
    }

    fn upsert(values: Vec<Value>) -> ChangeKind {
        ChangeKind::Upsert(Row(values))
    }

    #[test] // allow(test-attribute)
    fn parses_googlesql_and_postgres_records_alike() {
        // GoogleSQL nests JSON as text and encodes INT64 as strings.
        let google = json!({"data_change_record": {
            "commit_timestamp": "2026-12-03T05:41:14.841538Z",
            "record_sequence": "00000001",
            "server_transaction_id": "17",
            "table_name": "t",
            "column_types": [
                {"name": "a", "type": "{\"code\":\"STRING\"}", "is_primary_key": false, "ordinal_position": "2"},
                {"name": "id", "type": "{\"code\":\"INT64\"}", "is_primary_key": true, "ordinal_position": "1"}
            ],
            "mods": [{"keys": "{\"id\":\"1\"}", "new_values": "{\"a\":\"x\"}", "old_values": "{}"}],
            "mod_type": "UPDATE",
            "value_capture_type": "NEW_ROW",
            "number_of_records_in_transaction": "2"
        }});
        // PostgreSQL inlines JSON and encodes counts as numbers.
        let postgres = json!({"data_change_record": {
            "commit_timestamp": "2026-12-03T05:41:14.841538+00:00",
            "record_sequence": "00000001",
            "server_transaction_id": "17",
            "table_name": "t",
            "column_types": [
                {"name": "id", "type": {"code": "INT64"}, "is_primary_key": true, "ordinal_position": 1},
                {"name": "a", "type": {"code": "STRING"}, "is_primary_key": false, "ordinal_position": 2}
            ],
            "mods": [{"keys": {"id": "1"}, "new_values": {"a": "x"}, "old_values": {}}],
            "mod_type": "UPDATE",
            "value_capture_type": "NEW_ROW",
            "number_of_records_in_transaction": 2
        }});
        let row = upsert(vec![Value::Int64(1), Value::Text("x".into())]);
        let columns = [column("id", DataType::Int64), column("a", DataType::Text)];
        for (dialect, record) in [
            (Dialect::GoogleSql, &google),
            (Dialect::PostgreSql, &postgres),
        ] {
            // One parser reads every record, as one partition query does.
            let mut parser = parser(dialect);
            let r = data(parse(&mut parser, record));
            assert_eq!(
                r.commit_ts,
                parse_offset("2026-12-03T05:41:14.841538Z").unwrap()
            );
            assert_eq!(r.transaction_id, "17");
            assert_eq!(r.record_sequence, 1);
            assert_eq!(r.records_in_transaction, 2);
            assert_eq!(r.table, Some(0));
            assert_eq!(r.changes, vec![(0, row.clone())]);
            assert_eq!(r.columns.as_deref(), Some(&columns[..]));

            // A dropped column shows up as a record with fewer columns, and
            // the next record with the full list reads it again.
            let mut dropped = record.clone();
            let listed = dropped["data_change_record"]["column_types"]
                .as_array_mut()
                .unwrap();
            listed.retain(|c| c["name"] == "id");
            let r = data(parse(&mut parser, &dropped));
            assert_eq!(r.columns.as_deref(), Some(&columns[..1]));
            assert_eq!(r.changes[0].1, upsert(vec![Value::Int64(1)]));
            let r = data(parse(&mut parser, record));
            assert_eq!(r.changes[0].1, row);

            // A column the table does not ingest is left out of the row.
            let mut wider = record.clone();
            let change = &mut wider["data_change_record"];
            let (ty, position, new_values) = match dialect {
                Dialect::GoogleSql => (
                    json!("{\"code\":\"STRING\"}"),
                    json!("3"),
                    json!("{\"a\":\"x\",\"b\":\"skipped\"}"),
                ),
                Dialect::PostgreSql => (
                    json!({"code": "STRING"}),
                    json!(3),
                    json!({"a": "x", "b": "skipped"}),
                ),
            };
            change["column_types"].as_array_mut().unwrap().push(json!({
                "name": "b", "type": ty, "is_primary_key": false, "ordinal_position": position
            }));
            change["mods"][0]["new_values"] = new_values;
            let r = data(parse(&mut parser, &wider));
            assert_eq!(r.columns.as_deref(), Some(&columns[..]));
            assert_eq!(r.changes[0].1, row);

            // A key column listed with another type than discovered decodes
            // as listed.
            let mut retyped = record.clone();
            for c in retyped["data_change_record"]["column_types"]
                .as_array_mut()
                .unwrap()
            {
                if c["name"] == "id" {
                    c["type"] = match dialect {
                        Dialect::GoogleSql => json!("{\"code\":\"STRING\"}"),
                        Dialect::PostgreSql => json!({"code": "STRING"}),
                    };
                }
            }
            let r = data(parse(&mut parser, &retyped));
            assert_eq!(
                r.changes[0].1,
                upsert(vec![Value::Text("1".into()), Value::Text("x".into())])
            );

            let mut deleted = record.clone();
            deleted["data_change_record"]["mod_type"] = "DELETE".into();
            let r = data(parse(&mut parser, &deleted));
            assert_eq!(r.columns, None);
            let delete = ChangeKind::Delete(Key(vec![Value::Int64(1)]));
            assert_eq!(r.changes, vec![(0, delete)]);

            let mut untracked = record.clone();
            untracked["data_change_record"]["table_name"] = "other".into();
            let r = data(parse(&mut parser, &untracked));
            assert_eq!((r.table, r.records_in_transaction), (None, 2));

            let mut old_values = record.clone();
            old_values["data_change_record"]["value_capture_type"] = "OLD_AND_NEW_VALUES".into();
            assert!(matches!(
                parse(&mut parser, &old_values),
                Err(Error::InvalidChangeStream { .. })
            ));
        }
    }

    #[test] // allow(test-attribute)
    fn parses_heartbeats_and_child_partitions() {
        let heartbeat = json!({"heartbeat_record": {"timestamp": "2026-12-03T05:41:14.841538Z"}});
        let children = json!({"child_partitions_record": {
            "start_timestamp": "2026-12-03T05:41:15Z",
            "record_sequence": "00000001",
            "child_partitions": [
                {"token": "a", "parent_partition_tokens": []},
                {"token": "b", "parent_partition_tokens": ["p"]}
            ]
        }});
        for dialect in [Dialect::GoogleSql, Dialect::PostgreSql] {
            let mut parser = parser(dialect);
            let records = parse(&mut parser, &heartbeat).unwrap();
            let [Record::Heartbeat(ts)] = &records[..] else {
                panic!("not a heartbeat: {records:?}");
            };
            assert_eq!(*ts, parse_offset("2026-12-03T05:41:14.841538Z").unwrap());
            let records = parse(&mut parser, &children).unwrap();
            let [Record::ChildPartitions { start, tokens }] = &records[..] else {
                panic!("not child partitions: {records:?}");
            };
            assert_eq!(*start, parse_offset("2026-12-03T05:41:15Z").unwrap());
            assert_eq!(tokens, &[Arc::from("a"), Arc::from("b")]);
        }
    }

    #[test] // allow(test-attribute)
    fn postgres_records_read_as_a_json_tree_would() {
        const TS: &str = "2026-12-03T05:41:14Z";
        let ts = parse_offset(TS).unwrap();
        let mut parser = parser(Dialect::PostgreSql);
        let mut parse = |text: String| parser.parse(&[SpannerValue::from(text)], None);
        let repeated = format!(r#"{{"timestamp": "x", "timestamp": "{TS}"}}"#);
        let got = parse(format!(r#"{{"heartbeat_record": {repeated}}}"#)).unwrap();
        let [Record::Heartbeat(t)] = &got[..] else {
            panic!("not a heartbeat: {got:?}");
        };
        assert_eq!(*t, ts, "a repeated field keeps its last value");
        for list in ["5", "1.5", "\"x\"", "true", "null"] {
            assert!(parse(list.into()).unwrap().is_empty(), "{list}");
            let got = parse(format!(r#"{{"heartbeat_record": {list}}}"#));
            assert!(got.unwrap().is_empty(), "{list}");
            let children = format!(r#"{{"start_timestamp": "{TS}", "child_partitions": {list}}}"#);
            let got = parse(format!(r#"{{"child_partitions_record": {children}}}"#)).unwrap();
            let [Record::ChildPartitions { start, tokens }] = &got[..] else {
                panic!("not child partitions: {got:?}");
            };
            assert_eq!((*start, tokens.len()), (ts, 0), "a list holding {list}");
        }
        assert!(parse(r#"{"heartbeat_record": {"#.into()).is_err());
    }

    #[test] // allow(test-attribute)
    fn reads_objects_into_slots() {
        let columns = [column("b", DataType::Int64), column("a", DataType::Text)];
        let mut plan = ObjectPlan::new(columns.iter());
        let mut slots = Vec::new();
        let read = |plan: &mut ObjectPlan, slots: &mut Vec<_>, text: &str| {
            decode_object(plan, &JsonText::Text(Cow::Borrowed(text)), slots)
                .map(|()| std::mem::take(slots))
        };
        // Unknown fields are skipped and a repeated field keeps its last value.
        let got = read(
            &mut plan,
            &mut slots,
            r#"{"x": [1, {"y": 2}], "a": "1", "b": "2", "a": "3"}"#,
        );
        assert_eq!(
            got.unwrap(),
            vec![Some(Ok(Value::Int64(2))), Some(Ok(Value::Text("3".into())))]
        );
        // Another field order, a missing field, and a value that does not decode.
        let got = read(&mut plan, &mut slots, r#"{"b": "x"}"#).unwrap();
        assert!(matches!(&got[..], [Some(Err(_)), None]));
        // JSON that is not an object has no fields.
        for text in ["null", "[1]", "5", "\"s\""] {
            assert_eq!(read(&mut plan, &mut slots, text).unwrap(), vec![None, None]);
        }
        assert!(read(&mut plan, &mut slots, r#"{"a": "1""#).is_err());
        assert!(read(&mut plan, &mut slots, r#"{} {}"#).is_err());
    }

    #[test] // allow(test-attribute)
    fn json_integers_read_as_a_json_value_would() {
        let tree = |text: &str| -> Option<u64> {
            let v: JsonValue = serde_json::from_str(text).ok()?;
            v.as_u64()
                .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        };
        for text in [
            "0",
            "7",
            "\"007\"",
            "\"\"",
            "-1",
            "1.0",
            "1e2",
            "18446744073709551615",
            "18446744073709551616",
            "\"18446744073709551616\"",
            "\" 1\"",
            "\"\\u0031\"",
            "null",
            "true",
        ] {
            let raw = RawValue::from_string(text.into()).unwrap();
            assert_eq!(json_u64(Some(&raw)), tree(text), "{text}");
        }
    }
}
