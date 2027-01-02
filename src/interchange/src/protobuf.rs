// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::collections::BTreeSet;
use std::ops::Range;

use anyhow::{Context, anyhow, bail};
use mz_ore::str::StrExt;
use mz_repr::{ColumnName, Datum, Row, RowPacker, SqlColumnType, SqlScalarType};
use prost_reflect::prost::Message as _;
use prost_reflect::prost_types::{
    DescriptorProto, EnumDescriptorProto, FileDescriptorProto, FileDescriptorSet,
};
use prost_reflect::{
    Cardinality, DescriptorPool, DynamicMessage, FieldDescriptor, Kind, MessageDescriptor,
    ReflectMessage, Value,
};

/// A decoded description of the schema of a Protobuf message.
#[derive(Debug, PartialEq)]
pub struct DecodedDescriptors {
    message_descriptor: MessageDescriptor,
    columns: Vec<(ColumnName, SqlColumnType)>,
    message_name: String,
}

impl DecodedDescriptors {
    /// Builds a `DecodedDescriptors` from an encoded `FileDescriptorSet` and
    /// the fully qualified name of a message inside that file descriptor set.
    pub fn from_bytes(bytes: &[u8], message_name: String) -> Result<Self, anyhow::Error> {
        let fds = DescriptorPool::decode(bytes).context("decoding file descriptor set")?;
        let message_descriptor = fds.get_message_by_name(&message_name).ok_or_else(|| {
            anyhow!(
                "protobuf message {} not found in file descriptor set",
                message_name.quoted(),
            )
        })?;
        let mut seen_messages = BTreeSet::new();
        seen_messages.insert(message_descriptor.name().to_owned());
        let mut columns = vec![];
        for field in message_descriptor.fields() {
            let name = ColumnName::from(field.name());
            let ty = derive_column_type(&mut seen_messages, &field)?;
            columns.push((name, ty))
        }
        Ok(DecodedDescriptors {
            message_descriptor,
            columns,
            message_name,
        })
    }

    /// Describes the columns in the message.
    ///
    /// In other words, the return value describes the shape of the rows that
    /// will be produced by a [`Decoder`] constructed from this
    /// `DecodedDescriptors`.
    pub fn columns(&self) -> &[(ColumnName, SqlColumnType)] {
        &self.columns
    }
}

/// The deepest nesting accepted in an encoded `FileDescriptorSet`, counting
/// both the descriptors and the custom option values they carry.
///
/// The workspace disables prost's recursion limit, so decoding recurses once
/// per level. Debug builds decode about twice this depth on a 2 MiB stack.
const MAX_DESCRIPTOR_DEPTH: usize = 256;

/// Rejects an encoded `FileDescriptorSet` that [`DecodedDescriptors::from_bytes`]
/// would decode more than `MAX_DESCRIPTOR_DEPTH` levels deep.
///
/// Run this on descriptors from users before storing them. Input that fails to
/// decode passes, so the decoder can report it.
pub fn validate_descriptor_depth(bytes: &[u8]) -> Result<(), anyhow::Error> {
    validate_depth(bytes, MAX_DESCRIPTOR_DEPTH)
}

/// Rejects an encoded `desc` message that would decode more than
/// `MAX_DESCRIPTOR_DEPTH` levels deep. The types of a source can't be recursive,
/// but unknown groups can be nested in it to any depth.
fn validate_message_depth(bytes: &[u8], desc: &MessageDescriptor) -> Result<(), anyhow::Error> {
    // Every level takes at least one byte, so a short message needs no walk.
    if bytes.len() < MAX_DESCRIPTOR_DEPTH {
        return Ok(());
    }
    let mut walk = DepthWalk {
        buf: bytes,
        max_depth: MAX_DESCRIPTOR_DEPTH,
        options: None,
    };
    match walk.fields(Some(desc), 0, Frame::Message(bytes.len()), 1) {
        Err(Stop::TooDeep) => {
            bail!("protobuf message nests deeper than {MAX_DESCRIPTOR_DEPTH} levels")
        }
        // The decoder reports malformed input.
        Ok(_) | Err(Stop::Malformed) => Ok(()),
    }
}

fn validate_depth(bytes: &[u8], max_depth: usize) -> Result<(), anyhow::Error> {
    let too_deep = || anyhow!("protobuf descriptors nest deeper than {max_depth} levels");
    let wkt = DescriptorPool::global();
    let set_desc = wkt
        .get_message_by_name("google.protobuf.FileDescriptorSet")
        .expect("well-known type");
    let mut walk = DepthWalk {
        buf: bytes,
        max_depth,
        options: Some(Vec::new()),
    };
    match walk.fields(Some(&set_desc), 0, Frame::Message(bytes.len()), 1) {
        Ok(_) => {}
        Err(Stop::TooDeep) => return Err(too_deep()),
        // Decoding the set fails, so its options are never resolved.
        Err(Stop::Malformed) => return Ok(()),
    }
    let options = walk.options.take().expect("set above");
    if options.is_empty() {
        return Ok(());
    }

    // prost-reflect decodes each options message against the custom option
    // types the set defines (`DescriptorPool::decode` resolves them eagerly).
    // A pool built with options removed tells us those types without decoding
    // the option values.
    let mut set = FileDescriptorSet::decode(bytes).context("decoding file descriptor set")?;
    for file in &mut set.file {
        clear_file_options(file);
    }
    let pool =
        DescriptorPool::from_file_descriptor_set(set).context("decoding file descriptor set")?;
    for (name, range, depth) in options {
        let desc = pool
            .get_message_by_name(&name)
            .or_else(|| wkt.get_message_by_name(&name))
            .expect("recorded from the well-known types");
        match walk.fields(Some(&desc), range.start, Frame::Message(range.end), depth) {
            // A malformed options message fails alone. The rest still decode.
            Ok(_) | Err(Stop::Malformed) => {}
            Err(Stop::TooDeep) => return Err(too_deep()),
        }
    }
    Ok(())
}

/// Follows the recursion of prost and prost-reflect over encoded protobuf.
///
/// Fields whose type is a message are walked as messages. Strings, bytes and
/// unknown length-delimited fields are skipped, as the decoders skip them.
/// Groups are walked whether or not they are known, since prost recurses into
/// unknown groups. Reads are bounded by the whole buffer, not the enclosing
/// message, because prost checks a message's length only after decoding it.
///
/// NOTE: prost-reflect's `descriptor.proto` must know every message field the
/// decoders do, or the walk skips one they recurse into. Enabling its
/// `text-format` feature would also make aggregate option values recurse.
struct DepthWalk<'a> {
    buf: &'a [u8],
    max_depth: usize,
    /// When set, collects each `google.protobuf.*Options` message walked, with
    /// its byte range and depth.
    options: Option<Vec<(String, Range<usize>, usize)>>,
}

#[derive(Clone, Copy)]
enum Frame {
    /// A length-delimited message ending at this offset.
    Message(usize),
    /// A group closed by an end-group key with this field number.
    Group(u32),
}

/// Why a walk stopped early. `Malformed` marks input that the decoders reject
/// at the same point, so nothing after it is decoded.
enum Stop {
    TooDeep,
    Malformed,
}

impl DepthWalk<'_> {
    /// Walks the fields of a `desc` message, or of an unknown group when `desc`
    /// is `None`, and returns the offset just past them.
    fn fields(
        &mut self,
        desc: Option<&MessageDescriptor>,
        mut pos: usize,
        frame: Frame,
        depth: usize,
    ) -> Result<usize, Stop> {
        if depth > self.max_depth {
            return Err(Stop::TooDeep);
        }
        loop {
            if let Frame::Message(end) = frame {
                if pos >= end {
                    return if pos == end {
                        Ok(pos)
                    } else {
                        Err(Stop::Malformed)
                    };
                }
            }
            let (key, next) = read_varint(self.buf, pos)?;
            pos = next;
            let number = u32::try_from(key >> 3)
                .ok()
                .filter(|&n| n != 0)
                .ok_or(Stop::Malformed)?;
            let message = desc
                .and_then(|desc| {
                    desc.get_field(number)
                        .map(|f| f.kind())
                        .or_else(|| desc.get_extension(number).map(|e| e.kind()))
                })
                .and_then(|kind| match kind {
                    Kind::Message(message) => Some(message),
                    _ => None,
                });
            // prost-reflect reads a map field as length-delimited, whatever
            // wire type its key has. Only the end of a group comes first.
            let is_map = message.as_ref().is_some_and(|m| m.is_map_entry());
            let wire_type = match (key & 7, frame) {
                (4, Frame::Group(_)) => 4,
                (0..=5, _) if is_map => 2,
                (wire_type, _) => wire_type,
            };
            match wire_type {
                0 => pos = read_varint(self.buf, pos)?.1,
                1 => pos = self.skip(pos, 8)?,
                5 => pos = self.skip(pos, 4)?,
                2 => {
                    let (len, start) = read_varint(self.buf, pos)?;
                    let len = usize::try_from(len).map_err(|_| Stop::Malformed)?;
                    pos = self.skip(start, len)?;
                    if let Some(message) = message {
                        self.fields(Some(&message), start, Frame::Message(pos), depth + 1)?;
                        let name = message.full_name();
                        if let Some(options) = &mut self.options {
                            if name.starts_with("google.protobuf.") && name.ends_with("Options") {
                                options.push((name.to_owned(), start..pos, depth + 1));
                            }
                        }
                    }
                }
                3 => pos = self.fields(message.as_ref(), pos, Frame::Group(number), depth + 1)?,
                4 => {
                    return match frame {
                        Frame::Group(open) if open == number => Ok(pos),
                        _ => Err(Stop::Malformed),
                    };
                }
                _ => return Err(Stop::Malformed),
            }
        }
    }

    fn skip(&self, pos: usize, len: usize) -> Result<usize, Stop> {
        pos.checked_add(len)
            .filter(|&next| next <= self.buf.len())
            .ok_or(Stop::Malformed)
    }
}

fn read_varint(buf: &[u8], mut pos: usize) -> Result<(u64, usize), Stop> {
    let mut value = 0;
    for shift in (0..64).step_by(7) {
        let byte = *buf.get(pos).ok_or(Stop::Malformed)?;
        pos += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok((value, pos));
        }
    }
    Err(Stop::Malformed)
}

fn clear_file_options(file: &mut FileDescriptorProto) {
    file.options = None;
    for message in &mut file.message_type {
        clear_message_options(message);
    }
    for enum_ in &mut file.enum_type {
        clear_enum_options(enum_);
    }
    for field in &mut file.extension {
        field.options = None;
    }
    for service in &mut file.service {
        service.options = None;
        for method in &mut service.method {
            method.options = None;
        }
    }
}

fn clear_message_options(message: &mut DescriptorProto) {
    message.options = None;
    for field in message.field.iter_mut().chain(&mut message.extension) {
        field.options = None;
    }
    for range in &mut message.extension_range {
        range.options = None;
    }
    for oneof in &mut message.oneof_decl {
        oneof.options = None;
    }
    for enum_ in &mut message.enum_type {
        clear_enum_options(enum_);
    }
    for nested in &mut message.nested_type {
        clear_message_options(nested);
    }
}

fn clear_enum_options(enum_: &mut EnumDescriptorProto) {
    enum_.options = None;
    for value in &mut enum_.value {
        value.options = None;
    }
}

/// Decodes a particular Protobuf message from its wire format.
#[derive(Debug)]
pub struct Decoder {
    descriptors: DecodedDescriptors,
    row: Row,
    confluent_wire_format: bool,
}

impl Decoder {
    /// Constructs a decoder for a particular Protobuf message.
    pub fn new(
        descriptors: DecodedDescriptors,
        confluent_wire_format: bool,
    ) -> Result<Self, anyhow::Error> {
        Ok(Decoder {
            descriptors,
            row: Row::default(),
            confluent_wire_format,
        })
    }

    /// Decodes the encoded Protobuf message into a [`Row`].
    pub fn decode(&mut self, mut bytes: &[u8]) -> Result<Option<Row>, anyhow::Error> {
        if self.confluent_wire_format {
            // We support Protobuf schema evolution by ignoring the schema that
            // the message was written with and attempting to decode into the
            // schema we know about. As long as the new schema has been evolved
            // according to the Protobuf evolution rules [0], this produces
            // sensible and desirable results.
            //
            // There is the possibility that the message has been written with
            // an incompatible schema, but this is relatively unlikely as the
            // schema registry enforces compatible evolution by default. We
            // don't bother to perform our own compatibility checks because the
            // rules are complex and the Protobuf format is self-describing
            // enough that decoding an Protobuf message with an incompatible
            // schema is handled gracefully (e.g., no accidentally massive
            // allocations).
            //
            // [0]: https://developers.google.com/protocol-buffers/docs/overview
            let (_schema_id, adjusted_bytes) = crate::confluent::extract_protobuf_header(bytes)?;
            bytes = adjusted_bytes;
        }
        validate_message_depth(bytes, &self.descriptors.message_descriptor)?;
        let message = DynamicMessage::decode(self.descriptors.message_descriptor.clone(), bytes)?;
        let mut packer = self.row.packer();
        pack_message(&mut packer, &message)?;
        Ok(Some(self.row.clone()))
    }
}

fn derive_column_type(
    seen_messages: &mut BTreeSet<String>,
    field: &FieldDescriptor,
) -> Result<SqlColumnType, anyhow::Error> {
    if field.is_map() {
        bail!("Protobuf map fields are not supported");
    }

    let ty = derive_inner_type(seen_messages, field.kind())?;
    if field.is_list() {
        Ok(SqlColumnType {
            nullable: false,
            scalar_type: SqlScalarType::List {
                element_type: Box::new(ty.scalar_type),
                custom_id: None,
            },
        })
    } else {
        Ok(ty)
    }
}

fn derive_inner_type(
    seen_messages: &mut BTreeSet<String>,
    ty: Kind,
) -> Result<SqlColumnType, anyhow::Error> {
    match ty {
        Kind::Bool => Ok(SqlScalarType::Bool.nullable(false)),
        Kind::Int32 | Kind::Sint32 | Kind::Sfixed32 => Ok(SqlScalarType::Int32.nullable(false)),
        Kind::Int64 | Kind::Sint64 | Kind::Sfixed64 => Ok(SqlScalarType::Int64.nullable(false)),
        Kind::Uint32 | Kind::Fixed32 => Ok(SqlScalarType::UInt32.nullable(false)),
        Kind::Uint64 | Kind::Fixed64 => Ok(SqlScalarType::UInt64.nullable(false)),
        Kind::Float => Ok(SqlScalarType::Float32.nullable(false)),
        Kind::Double => Ok(SqlScalarType::Float64.nullable(false)),
        Kind::String => Ok(SqlScalarType::String.nullable(false)),
        Kind::Bytes => Ok(SqlScalarType::Bytes.nullable(false)),
        Kind::Enum(_) => Ok(SqlScalarType::String.nullable(false)),
        Kind::Message(m) => {
            if seen_messages.contains(m.name()) {
                bail!("Recursive types are not supported: {}", m.name());
            }
            seen_messages.insert(m.name().to_owned());
            let mut fields = Vec::with_capacity(m.fields().len());
            for field in m.fields() {
                let column_name = ColumnName::from(field.name());
                let column_type = derive_column_type(seen_messages, &field)?;
                fields.push((column_name, column_type))
            }
            seen_messages.remove(m.name());
            let ty = SqlScalarType::Record {
                fields: fields.into(),
                custom_id: None,
            };
            Ok(ty.nullable(true))
        }
    }
}

fn pack_message(packer: &mut RowPacker, message: &DynamicMessage) -> Result<(), anyhow::Error> {
    for field_desc in message.descriptor().fields() {
        if !message.has_field(&field_desc) {
            if field_desc.cardinality() == Cardinality::Required {
                bail!(
                    "protobuf message missing required field {}",
                    field_desc.name()
                );
            }
            if field_desc.kind().as_message().is_some() && !field_desc.is_list() {
                packer.push(Datum::Null);
                continue;
            }
        }
        let value = message.get_field(&field_desc);
        pack_value(packer, &field_desc, &*value)?;
    }
    Ok(())
}

fn pack_value(
    packer: &mut RowPacker,
    field_desc: &FieldDescriptor,
    value: &Value,
) -> Result<(), anyhow::Error> {
    match value {
        Value::Bool(false) => packer.push(Datum::False),
        Value::Bool(true) => packer.push(Datum::True),
        Value::I32(i) => packer.push(Datum::Int32(*i)),
        Value::I64(i) => packer.push(Datum::Int64(*i)),
        Value::U32(i) => packer.push(Datum::UInt32(*i)),
        Value::U64(i) => packer.push(Datum::UInt64(*i)),
        Value::F32(f) => packer.push(Datum::Float32((*f).into())),
        Value::F64(f) => packer.push(Datum::Float64((*f).into())),
        Value::String(s) => packer.push(Datum::String(s)),
        Value::Bytes(s) => packer.push(Datum::Bytes(s)),
        Value::EnumNumber(i) => {
            let kind = field_desc.kind();
            let enum_desc = kind.as_enum().ok_or_else(|| {
                anyhow!(
                    "internal error: decoding protobuf: field {} missing enum descriptor",
                    field_desc.name()
                )
            })?;
            let value = enum_desc.get_value(*i).ok_or_else(|| {
                anyhow!(
                    "error decoding protobuf: unknown enum value {} while decoding field {}",
                    i,
                    field_desc.name()
                )
            })?;
            packer.push(Datum::String(value.name()));
        }
        Value::Message(m) => packer.push_list_with(|packer| pack_message(packer, m))?,
        Value::List(values) => {
            packer.push_list_with(|packer| {
                for value in values {
                    pack_value(packer, field_desc, value)?;
                }
                Ok::<_, anyhow::Error>(())
            })?;
        }
        Value::Map(_) => bail!(
            "internal error: unexpected value while decoding protobuf message: {:?}",
            value
        ),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use prost_reflect::prost::encoding::{WireType, encode_key, encode_varint};
    use prost_reflect::prost_types::{FieldDescriptorProto, field_descriptor_proto};

    use super::*;

    /// Appends field `number` holding `value` as a length-delimited field.
    fn put_bytes(buf: &mut Vec<u8>, number: u32, value: &[u8]) {
        encode_key(number, WireType::LengthDelimited, buf);
        encode_varint(u64::try_from(value.len()).expect("fits"), buf);
        buf.extend_from_slice(value);
    }

    /// Wraps `inner` in `levels` messages, each holding the next in `number`.
    fn nest(levels: usize, number: u32, inner: Vec<u8>) -> Vec<u8> {
        (0..levels).fold(inner, |inner, _| {
            let mut outer = vec![];
            put_bytes(&mut outer, number, &inner);
            outer
        })
    }

    /// A set with one file declaring `M` nested `levels` deep.
    fn nested_messages(levels: usize, name: &str) -> Vec<u8> {
        let leaf = DescriptorProto {
            name: Some(name.into()),
            ..Default::default()
        };
        let message = (1..levels).fold(leaf, |inner, _| DescriptorProto {
            name: Some(name.into()),
            nested_type: vec![inner],
            ..Default::default()
        });
        FileDescriptorSet {
            file: vec![FileDescriptorProto {
                name: Some("p.proto".into()),
                message_type: vec![message],
                ..Default::default()
            }],
        }
        .encode_to_vec()
    }

    #[mz_ore::test]
    fn descriptor_nesting() {
        // The set, the file and each message are one level.
        assert!(validate_depth(&nested_messages(8, "M"), 10).is_ok());
        assert!(validate_depth(&nested_messages(9, "M"), 10).is_err());

        // `c` and `s` are start-group keys, but strings are opaque.
        let name = "cs".repeat(100);
        assert!(validate_depth(&nested_messages(8, &name), 10).is_ok());

        // Unknown groups count, since prost recurses into them.
        let groups = [vec![0x7b; 9], vec![0x7c; 9]].concat(); // field 15
        assert!(validate_depth(&groups, 9).is_err());
        assert!(validate_depth(&groups, 10).is_ok());
    }

    #[mz_ore::test]
    fn compiled_descriptors() {
        let bytes = include_bytes!(concat!(env!("OUT_DIR"), "/file_descriptor_set.pb"));
        validate_descriptor_depth(bytes).unwrap();
    }

    #[mz_ore::test]
    fn message_overrunning_its_parent() {
        // Each step is a nested_type (field 3) of length 2 whose own nested_type
        // claims the rest of the buffer. prost decodes that child before it
        // notices the overrun, so each step adds two levels.
        let mut steps = vec![];
        for _ in 0..20 {
            let rest_len = u8::try_from(steps.len()).expect("fits");
            steps = [vec![0x1a, 0x02, 0x1a, rest_len], steps].concat();
        }
        let mut file = vec![];
        put_bytes(
            &mut file,
            4,
            &[0x1a, u8::try_from(steps.len()).expect("fits")],
        );
        file.extend(&steps);
        let mut set = vec![];
        put_bytes(&mut set, 1, &file);
        assert!(validate_depth(&set, 30).is_err());
    }

    /// A set whose file option `deep` holds a recursive message `M` nested
    /// `levels` deep. prost-reflect decodes it while building the pool.
    fn deep_custom_option(levels: usize) -> Vec<u8> {
        let message_field = |name: &str, number, extendee: Option<&str>| FieldDescriptorProto {
            name: Some(name.into()),
            number: Some(number),
            label: Some(field_descriptor_proto::Label::Optional.into()),
            r#type: Some(field_descriptor_proto::Type::Message.into()),
            type_name: Some(".M".into()),
            extendee: extendee.map(Into::into),
            ..Default::default()
        };
        let file = FileDescriptorProto {
            name: Some("p.proto".into()),
            dependency: vec!["google/protobuf/descriptor.proto".into()],
            message_type: vec![
                DescriptorProto {
                    name: Some("M".into()),
                    field: vec![message_field("next", 1, None)],
                    ..Default::default()
                },
                DescriptorProto {
                    name: Some("R".into()),
                    ..Default::default()
                },
            ],
            extension: vec![message_field(
                "deep",
                50000,
                Some(".google.protobuf.FileOptions"),
            )],
            ..Default::default()
        };
        let mut file = file.encode_to_vec();
        let mut options = vec![];
        put_bytes(&mut options, 50000, &nest(levels, 1, vec![]));
        put_bytes(&mut file, 8, &options);

        let descriptor_proto = DescriptorPool::global()
            .get_file_by_name("google/protobuf/descriptor.proto")
            .expect("well-known type")
            .file_descriptor_proto()
            .encode_to_vec();
        let mut set = vec![];
        put_bytes(&mut set, 1, &descriptor_proto);
        put_bytes(&mut set, 1, &file);
        set
    }

    #[mz_ore::test]
    fn deep_custom_options() {
        // The set, the file, its options and the `deep` value are four levels.
        let bytes = deep_custom_option(MAX_DESCRIPTOR_DEPTH - 4);
        validate_descriptor_depth(&bytes).unwrap();
        DecodedDescriptors::from_bytes(&bytes, ".R".into()).unwrap();

        let bytes = deep_custom_option(MAX_DESCRIPTOR_DEPTH - 3);
        let err = validate_descriptor_depth(&bytes).unwrap_err();
        assert!(err.to_string().contains("nest deeper"), "{err}");
    }

    #[mz_ore::test]
    fn deeply_nested_descriptors() {
        let bytes = nested_messages(MAX_DESCRIPTOR_DEPTH - 2, "M");
        validate_descriptor_depth(&bytes).unwrap();
        DecodedDescriptors::from_bytes(&bytes, ".M".into()).unwrap();

        let bytes = nested_messages(MAX_DESCRIPTOR_DEPTH - 1, "M");
        assert!(validate_descriptor_depth(&bytes).is_err());
    }

    #[mz_ore::test]
    fn deeply_nested_message() {
        let descriptors =
            DecodedDescriptors::from_bytes(&nested_messages(1, "M"), ".M".into()).unwrap();
        let mut decoder = Decoder::new(descriptors, false).unwrap();

        // Unknown groups (field 15) next to each other, then inside each other.
        decoder.decode(&[0x7b, 0x7c].repeat(100_000)).unwrap();
        let nested = [vec![0x7b; 100_000], vec![0x7c; 100_000]].concat();
        let err = decoder.decode(&nested).unwrap_err();
        assert!(err.to_string().contains("nests deeper"), "{err}");
    }

    #[mz_ore::test]
    fn map_field_with_any_wire_type() {
        // `fields` (1) of a `Struct` is a map, and its values are in field 2.
        let desc = DescriptorPool::global()
            .get_message_by_name("google.protobuf.Struct")
            .expect("well-known type");
        let message = |wire_type: u8, levels: usize| {
            let groups = [vec![0x7b; levels], vec![0x7c; levels]].concat();
            let mut entry = vec![];
            put_bytes(&mut entry, 2, &groups);
            let mut message = vec![(1 << 3) | wire_type];
            encode_varint(u64::try_from(entry.len()).expect("fits"), &mut message);
            message.extend(&entry);
            message
        };
        for wire_type in 0..=5 {
            assert!(validate_message_depth(&message(wire_type, 200), &desc).is_ok());
            assert!(validate_message_depth(&message(wire_type, 300), &desc).is_err());
        }
    }
}
