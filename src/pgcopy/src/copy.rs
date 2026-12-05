// Copyright Materialize, Inc. and contributors. All rights reserved.
//
// Use of this software is governed by the Business Source License
// included in the LICENSE file.
//
// As of the Change Date specified in that file, in accordance with
// the Business Source License, use of this software will be governed
// by the Apache License, Version 2.0.

use std::borrow::Cow;
use std::io;

use bytes::BytesMut;
use itertools::Itertools;
use mz_pgrepr::TextEncodeSettings;
use mz_repr::{
    Datum, RelationDesc, Row, RowArena, RowRef, SharedRow, SqlColumnType, SqlRelationType,
    SqlScalarType,
};
use proptest::prelude::{Arbitrary, any};
use proptest::strategy::{BoxedStrategy, Strategy};
use serde::{Deserialize, Serialize};

static END_OF_COPY_MARKER: &[u8] = b"\\.";

fn encode_copy_row_binary(
    row: &RowRef,
    typ: &SqlRelationType,
    out: &mut Vec<u8>,
) -> Result<(), io::Error> {
    const NULL_BYTES: [u8; 4] = (-1i32).to_be_bytes();

    // 16-bit int of number of tuples.
    let count = i16::try_from(typ.column_types.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            "column count does not fit into an i16",
        )
    })?;

    out.extend(count.to_be_bytes());
    let mut buf = BytesMut::new();
    for (field, typ) in row
        .iter()
        .zip_eq(&typ.column_types)
        .map(|(datum, typ)| (mz_pgrepr::Value::from_datum(datum, &typ.scalar_type), typ))
    {
        match field {
            None => out.extend(NULL_BYTES),
            Some(field) => {
                buf.clear();
                field.encode_binary(&mz_pgrepr::Type::from(&typ.scalar_type), &mut buf)?;
                out.extend(
                    i32::try_from(buf.len())
                        .map_err(|_| {
                            io::Error::new(
                                io::ErrorKind::InvalidData,
                                "field length does not fit into an i32",
                            )
                        })?
                        .to_be_bytes(),
                );
                out.extend(&buf);
            }
        }
    }
    Ok(())
}

fn encode_copy_row_text(
    CopyTextFormatParams { null, delimiter }: &CopyTextFormatParams,
    row: &RowRef,
    typ: &SqlRelationType,
    out: &mut Vec<u8>,
    settings: TextEncodeSettings,
) -> Result<(), io::Error> {
    let null = null.as_bytes();
    let mut buf = BytesMut::new();
    for (idx, field) in mz_pgrepr::values_from_row(row, typ).into_iter().enumerate() {
        if idx > 0 {
            out.push(*delimiter);
        }
        match field {
            None => out.extend(null),
            Some(field) => {
                buf.clear();
                field.encode_text(&mut buf, settings);
                for b in &buf {
                    match b {
                        b'\\' => out.extend(b"\\\\"),
                        b'\n' => out.extend(b"\\n"),
                        b'\r' => out.extend(b"\\r"),
                        b'\t' => out.extend(b"\\t"),
                        _ => out.push(*b),
                    }
                }
            }
        }
    }
    out.push(b'\n');
    Ok(())
}

fn encode_copy_row_csv(
    CopyCsvFormatParams {
        delimiter: delim,
        quote,
        escape,
        header: _,
        null,
    }: &CopyCsvFormatParams,
    row: &RowRef,
    typ: &SqlRelationType,
    out: &mut Vec<u8>,
    settings: TextEncodeSettings,
) -> Result<(), io::Error> {
    let null = null.as_bytes();
    let is_special = |c: &u8| *c == *delim || *c == *quote || *c == b'\r' || *c == b'\n';
    let mut buf = BytesMut::new();
    for (idx, field) in mz_pgrepr::values_from_row(row, typ).into_iter().enumerate() {
        if idx > 0 {
            out.push(*delim);
        }
        match field {
            None => out.extend(null),
            Some(field) => {
                buf.clear();
                field.encode_text(&mut buf, settings);
                // A field needs quoting if:
                //   * It is the only field and the value is exactly the end
                //     of copy marker.
                //   * The field contains a special character.
                //   * The field is exactly the NULL sentinel.
                if (typ.column_types.len() == 1 && buf == END_OF_COPY_MARKER)
                    || buf.iter().any(is_special)
                    || &*buf == null
                {
                    // Quote the value by wrapping it in the quote character and
                    // emitting the escape character before any quote or escape
                    // characters within.
                    out.push(*quote);
                    for b in &buf {
                        if *b == *quote || *b == *escape {
                            out.push(*escape);
                        }
                        out.push(*b);
                    }
                    out.push(*quote);
                } else {
                    // The value does not need quoting and can be emitted
                    // directly.
                    out.extend(&buf);
                }
            }
        }
    }
    out.push(b'\n');
    Ok(())
}

pub struct CopyTextFormatParser<'a> {
    data: &'a [u8],
    position: usize,
    column_delimiter: u8,
    null_string: &'a str,
    check_cr_prefixes: bool,
    buffer: Vec<u8>,
}

impl<'a> CopyTextFormatParser<'a> {
    pub fn new(data: &'a [u8], column_delimiter: u8, null_string: &'a str) -> Self {
        Self {
            data,
            position: 0,
            column_delimiter,
            null_string,
            // A marker can span several columns. Skip the CR probe across them on CR-free input.
            check_cr_prefixes: !null_string.is_empty()
                && (!null_string.as_bytes().contains(&column_delimiter) || data.contains(&b'\r')),
            buffer: Vec::new(),
        }
    }

    fn peek(&self) -> Option<u8> {
        if self.position < self.data.len() {
            Some(self.data[self.position])
        } else {
            None
        }
    }

    fn consume_n(&mut self, n: usize) {
        self.position = std::cmp::min(self.position + n, self.data.len());
    }

    pub fn is_eof(&self) -> bool {
        self.peek().is_none() || self.is_end_of_copy_marker()
    }

    pub fn is_end_of_copy_marker(&self) -> bool {
        self.check_bytes(END_OF_COPY_MARKER)
    }

    fn is_end_of_line(&self) -> bool {
        match self.peek() {
            Some(b'\n') | None => true,
            _ => false,
        }
    }

    pub fn expect_end_of_line(&mut self) -> Result<(), io::Error> {
        if self.is_end_of_line() {
            self.consume_n(1);
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "extra data after last expected column",
            ))
        }
    }

    fn is_column_delimiter(&self) -> bool {
        self.check_bytes(&[self.column_delimiter])
    }

    pub fn expect_column_delimiter(&mut self) -> Result<(), io::Error> {
        if self.consume_bytes(&[self.column_delimiter]) {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "missing data for column",
            ))
        }
    }

    fn check_bytes(&self, bytes: &[u8]) -> bool {
        self.data
            .get(self.position..self.position + bytes.len())
            .map_or(false, |d| d == bytes)
    }

    fn consume_bytes(&mut self, bytes: &[u8]) -> bool {
        if self.check_bytes(bytes) {
            self.consume_n(bytes.len());
            true
        } else {
            false
        }
    }

    // A marker followed by an unsupported CR record ending must still fail the import.
    #[cold]
    fn ambiguous_cr(&self, data: &[u8], marker_len: usize) -> bool {
        let mut probe = CopyTextFormatParser::new(data, self.column_delimiter, "");
        loop {
            probe.consume_text_field();
            if probe.position >= marker_len {
                break;
            }
            if probe.expect_column_delimiter().is_err() {
                return false;
            }
        }
        probe.is_end_of_line()
            && data[..probe.position]
                .strip_suffix(b"\r")
                .is_some_and(|before_cr| {
                    self.column_delimiter == b'\\' || !ends_with_escape(before_cr)
                })
    }

    pub fn consume_raw_value(&mut self) -> Result<Option<&[u8]>, io::Error> {
        let data = &self.data[self.position..];
        let marker = self.null_string.as_bytes();
        if let Some((prefix, rest)) = data.split_at_checked(marker.len()) {
            let boundary = matches!(rest, [] | [b'\n', ..])
                || rest.first() == Some(&self.column_delimiter)
                || (marker.is_empty() && self.is_end_of_copy_marker());
            if (boundary || self.check_cr_prefixes) && prefix == marker {
                if boundary {
                    self.consume_n(marker.len());
                    return Ok(None);
                }
                if self.ambiguous_cr(data, marker.len()) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "ambiguous COPY marker in field containing a carriage return",
                    ));
                }
            }
        }

        Ok(Some(self.consume_text_field()))
    }

    #[inline(always)]
    fn consume_text_field(&mut self) -> &[u8] {
        let mut start = self.position;

        // buffer where unescaped data is accumulated
        self.buffer.clear();

        while !self.is_eof() && !self.is_end_of_copy_marker() {
            if self.is_end_of_line() || self.is_column_delimiter() {
                break;
            }
            match self.peek() {
                Some(b'\\') => {
                    // Add non-escaped data parsed so far
                    self.buffer.extend(&self.data[start..self.position]);

                    self.consume_n(1);
                    match self.peek() {
                        Some(b'b') => {
                            self.consume_n(1);
                            self.buffer.push(8);
                        }
                        Some(b'f') => {
                            self.consume_n(1);
                            self.buffer.push(12);
                        }
                        Some(b'n') => {
                            self.consume_n(1);
                            self.buffer.push(b'\n');
                        }
                        Some(b'r') => {
                            self.consume_n(1);
                            self.buffer.push(b'\r');
                        }
                        Some(b't') => {
                            self.consume_n(1);
                            self.buffer.push(b'\t');
                        }
                        Some(b'v') => {
                            self.consume_n(1);
                            self.buffer.push(11);
                        }
                        Some(b'x') => {
                            self.consume_n(1);
                            match self.peek() {
                                Some(_c @ b'0'..=b'9')
                                | Some(_c @ b'A'..=b'F')
                                | Some(_c @ b'a'..=b'f') => {
                                    let mut value: u8 = 0;
                                    let decode_nibble = |b| match b {
                                        Some(c @ b'a'..=b'f') => Some(c - b'a' + 10),
                                        Some(c @ b'A'..=b'F') => Some(c - b'A' + 10),
                                        Some(c @ b'0'..=b'9') => Some(c - b'0'),
                                        _ => None,
                                    };
                                    for _ in 0..2 {
                                        match decode_nibble(self.peek()) {
                                            Some(c) => {
                                                self.consume_n(1);
                                                value = (value << 4) | c;
                                            }
                                            _ => break,
                                        }
                                    }
                                    self.buffer.push(value);
                                }
                                _ => {
                                    self.buffer.push(b'x');
                                }
                            }
                        }
                        Some(_c @ b'0'..=b'7') => {
                            let mut value: u8 = 0;
                            for _ in 0..3 {
                                match self.peek() {
                                    Some(c @ b'0'..=b'7') => {
                                        self.consume_n(1);
                                        value = (value << 3) | (c - b'0');
                                    }
                                    _ => break,
                                }
                            }
                            self.buffer.push(value);
                        }
                        Some(c) => {
                            self.consume_n(1);
                            self.buffer.push(c);
                        }
                        None => {
                            self.buffer.push(b'\\');
                        }
                    }

                    start = self.position;
                }
                Some(_) => {
                    self.consume_n(1);
                }
                None => {}
            }
        }

        // Return a slice of the original buffer if no escaped characters where processed
        if self.buffer.is_empty() {
            &self.data[start..self.position]
        } else {
            // ... otherwise, add the remaining non-escaped data to the decoding buffer
            // and return a pointer to it
            self.buffer.extend(&self.data[start..self.position]);
            &self.buffer
        }
    }

    /// Error if more than `num_columns` values in `parser`.
    pub fn iter_raw(self, num_columns: usize) -> RawIterator<'a> {
        RawIterator {
            parser: self,
            current_column: 0,
            num_columns,
            truncate: false,
        }
    }

    /// Return no more than `num_columns` values from `parser`.
    pub fn iter_raw_truncating(self, num_columns: usize) -> RawIterator<'a> {
        RawIterator {
            parser: self,
            current_column: 0,
            num_columns,
            truncate: true,
        }
    }
}

pub struct RawIterator<'a> {
    parser: CopyTextFormatParser<'a>,
    current_column: usize,
    num_columns: usize,
    truncate: bool,
}

impl<'a> RawIterator<'a> {
    pub fn next(&mut self) -> Option<Result<Option<&[u8]>, io::Error>> {
        if self.current_column > self.num_columns {
            return None;
        }

        if self.current_column == self.num_columns {
            if !self.truncate {
                if let Some(err) = self.parser.expect_end_of_line().err() {
                    return Some(Err(err));
                }
            }

            return None;
        }

        if self.current_column > 0 {
            if let Some(err) = self.parser.expect_column_delimiter().err() {
                return Some(Err(err));
            }
        }

        self.current_column += 1;
        Some(self.parser.consume_raw_value())
    }
}

#[derive(Debug, Eq, PartialEq, Clone, Serialize, Deserialize)]
pub enum CopyFormatParams<'a> {
    Text(CopyTextFormatParams<'a>),
    Csv(CopyCsvFormatParams<'a>),
    Binary,
    Parquet,
}

impl CopyFormatParams<'static> {
    pub fn file_extension(&self) -> &str {
        match self {
            &CopyFormatParams::Text(_) => "txt",
            &CopyFormatParams::Csv(_) => "csv",
            &CopyFormatParams::Binary => "bin",
            &CopyFormatParams::Parquet => "parquet",
        }
    }

    pub fn requires_header(&self) -> bool {
        match self {
            CopyFormatParams::Text(_) => false,
            CopyFormatParams::Csv(params) => params.header,
            CopyFormatParams::Binary => false,
            CopyFormatParams::Parquet => false,
        }
    }
}

/// Decodes the given bytes into `Row`-s based on the given `CopyFormatParams`.
pub fn decode_copy_format<'a>(
    data: &[u8],
    column_types: &[mz_pgrepr::Type],
    params: CopyFormatParams<'a>,
) -> Result<Vec<Row>, io::Error> {
    match params {
        CopyFormatParams::Text(params) => decode_copy_format_text(data, column_types, params),
        CopyFormatParams::Csv(params) => decode_copy_format_csv(data, column_types, params),
        CopyFormatParams::Binary => Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "cannot decode as binary format",
        )),
        CopyFormatParams::Parquet => {
            // TODO(cf2): Support Parquet over STDIN.
            Err(io::Error::new(io::ErrorKind::Unsupported, "parquet format"))
        }
    }
}

/// Encodes the given `Row` into bytes based on the given `CopyFormatParams`.
///
/// `settings` affects only the text and CSV formats. Callers that do not encode
/// on behalf of a session, such as `COPY TO <external destination>`, which is
/// executed in the dataflow layer, must pass [`TextEncodeSettings::STABLE`].
pub fn encode_copy_format<'a>(
    params: &CopyFormatParams<'a>,
    row: &RowRef,
    typ: &SqlRelationType,
    out: &mut Vec<u8>,
    settings: TextEncodeSettings,
) -> Result<(), io::Error> {
    match params {
        CopyFormatParams::Text(params) => encode_copy_row_text(params, row, typ, out, settings),
        CopyFormatParams::Csv(params) => encode_copy_row_csv(params, row, typ, out, settings),
        CopyFormatParams::Binary => encode_copy_row_binary(row, typ, out),
        CopyFormatParams::Parquet => {
            // TODO(cf2): Support Parquet over STDIN.
            Err(io::Error::new(io::ErrorKind::Unsupported, "parquet format"))
        }
    }
}

pub fn encode_copy_format_header<'a>(
    params: &CopyFormatParams<'a>,
    desc: &RelationDesc,
    out: &mut Vec<u8>,
) -> Result<(), io::Error> {
    match params {
        CopyFormatParams::Text(_) => Ok(()),
        CopyFormatParams::Binary => Ok(()),
        CopyFormatParams::Csv(params) => {
            let mut header_row = Row::with_capacity(desc.arity());
            header_row
                .packer()
                .extend(desc.iter_names().map(|s| Datum::from(s.as_str())));
            let typ = SqlRelationType::new(vec![
                SqlColumnType {
                    scalar_type: SqlScalarType::String,
                    nullable: false,
                };
                desc.arity()
            ]);
            encode_copy_row_csv(params, &header_row, &typ, out, TextEncodeSettings::STABLE)
        }
        CopyFormatParams::Parquet => {
            // TODO(cf2): Support Parquet over STDIN.
            Err(io::Error::new(io::ErrorKind::Unsupported, "parquet format"))
        }
    }
}

#[derive(Debug, Eq, PartialEq, Clone, Serialize, Deserialize)]
pub struct CopyTextFormatParams<'a> {
    pub null: Cow<'a, str>,
    pub delimiter: u8,
}

impl<'a> Default for CopyTextFormatParams<'a> {
    fn default() -> Self {
        CopyTextFormatParams {
            delimiter: b'\t',
            null: Cow::from("\\N"),
        }
    }
}

fn ends_with_escape(bytes: &[u8]) -> bool {
    bytes.iter().rev().take_while(|&&b| b == b'\\').count() % 2 == 1
}

impl CopyTextFormatParams<'_> {
    /// Whether a physical LF after these bytes continues the field when text escapes are active.
    pub fn escapes_newline(&self, row: &[u8]) -> bool {
        ends_with_escape(row) && !(self.null.ends_with('\\') && self.ends_with_null_field(row))
    }

    fn ends_with_null_field(&self, row: &[u8]) -> bool {
        let line = row.rsplit(|&b| b == b'\n').next().unwrap();
        let Some(prefix) = line.strip_suffix(self.null.as_bytes()) else {
            return false;
        };
        let continued = line.len() < row.len();
        if prefix.is_empty() {
            return !continued;
        }
        if prefix.last() != Some(&self.delimiter) {
            return false;
        }
        // After an escaped LF the first field continues from the previous line.
        let mut parser = CopyTextFormatParser::new(line, self.delimiter, &self.null);
        if continued {
            parser.null_string = "";
        }
        while parser.position < prefix.len() {
            if parser.consume_raw_value().is_err() || parser.expect_column_delimiter().is_err() {
                return false;
            }
            parser.null_string = &self.null;
        }
        parser.position == prefix.len()
    }
}

pub fn decode_copy_format_text(
    data: &[u8],
    column_types: &[mz_pgrepr::Type],
    CopyTextFormatParams { null, delimiter }: CopyTextFormatParams,
) -> Result<Vec<Row>, io::Error> {
    let mut rows = Vec::new();

    // TODO: pass the `CopyTextFormatParams` to the `new` method
    let mut parser = CopyTextFormatParser::new(data, delimiter, &null);
    while !parser.is_eof() && !parser.is_end_of_copy_marker() {
        let mut row = Vec::new();
        let buf = RowArena::new();
        for (col, typ) in column_types.iter().enumerate() {
            if col > 0 {
                parser.expect_column_delimiter()?;
            }
            let raw_value = parser.consume_raw_value()?;
            if let Some(raw_value) = raw_value {
                match mz_pgrepr::Value::decode_text(typ, raw_value) {
                    Ok(value) => {
                        row.push(
                            value
                                .into_datum_decode_error(&buf, typ, "column")
                                .map_err(|msg| io::Error::new(io::ErrorKind::InvalidData, msg))?,
                        );
                    }
                    Err(err) => {
                        let msg = format!("unable to decode column: {}", err);
                        return Err(io::Error::new(io::ErrorKind::InvalidData, msg));
                    }
                }
            } else {
                row.push(Datum::Null);
            }
        }
        parser.expect_end_of_line()?;
        rows.push(Row::pack(row));
    }
    // Note that if there is any junk data after the end of copy marker, we drop
    // it on the floor as PG does.
    Ok(rows)
}

#[derive(Debug, Eq, PartialEq, Clone, Serialize, Deserialize)]
pub struct CopyCsvFormatParams<'a> {
    pub delimiter: u8,
    pub quote: u8,
    pub escape: u8,
    pub header: bool,
    pub null: Cow<'a, str>,
}

impl<'a> CopyCsvFormatParams<'a> {
    pub fn to_owned(&self) -> CopyCsvFormatParams<'static> {
        CopyCsvFormatParams {
            delimiter: self.delimiter,
            quote: self.quote,
            escape: self.escape,
            header: self.header,
            null: Cow::Owned(self.null.to_string()),
        }
    }
}

impl Arbitrary for CopyCsvFormatParams<'static> {
    type Parameters = ();
    type Strategy = BoxedStrategy<Self>;

    fn arbitrary_with(_args: Self::Parameters) -> Self::Strategy {
        (
            any::<u8>(),
            any::<u8>(),
            any::<u8>(),
            any::<bool>(),
            any::<String>(),
        )
            .prop_map(|(delimiter, diff, escape, header, null)| {
                // Delimiter and Quote need to be different.
                let diff = diff.saturating_sub(1).max(1);
                let quote = delimiter.wrapping_add(diff);

                Self::try_new(
                    Some(delimiter),
                    Some(quote),
                    Some(escape),
                    Some(header),
                    Some(null),
                )
                .expect("delimiter and quote should be different")
            })
            .boxed()
    }
}

impl<'a> Default for CopyCsvFormatParams<'a> {
    fn default() -> Self {
        CopyCsvFormatParams {
            delimiter: b',',
            quote: b'"',
            escape: b'"',
            header: false,
            null: Cow::from(""),
        }
    }
}

impl<'a> CopyCsvFormatParams<'a> {
    pub fn try_new(
        delimiter: Option<u8>,
        quote: Option<u8>,
        escape: Option<u8>,
        header: Option<bool>,
        null: Option<String>,
    ) -> Result<CopyCsvFormatParams<'a>, String> {
        let mut params = CopyCsvFormatParams::default();

        if let Some(delimiter) = delimiter {
            params.delimiter = delimiter;
        }
        if let Some(quote) = quote {
            params.quote = quote;
            // escape defaults to the value provided for quote
            params.escape = quote;
        }
        if let Some(escape) = escape {
            params.escape = escape;
        }
        if let Some(header) = header {
            params.header = header;
        }
        if let Some(null) = null {
            params.null = Cow::from(null);
        }

        if params.quote == params.delimiter {
            return Err("COPY delimiter and quote must be different".to_string());
        }
        Ok(params)
    }

    /// Returns a reader for these options that never strips a BOM.
    pub fn reader(&self) -> csv_core::Reader {
        let double_quote = self.quote == self.escape;
        let mut reader = csv_core::ReaderBuilder::new()
            .delimiter(self.delimiter)
            .quote(self.quote)
            .escape((!double_quote).then_some(self.escape))
            .double_quote(double_quote)
            .build();
        // csv-core strips a BOM from the first input it reads. A chunk past
        // the first starts mid-stream, where those bytes are data.
        reader.read_field(b"\n", &mut [0]);
        reader
    }
}

/// Returns whether a blank line in CSV `COPY FROM STDIN` input is a record
/// when `column_count` columns are copied.
///
/// A blank line is one unquoted empty field. For one column that is a full
/// row, and how `COPY TO` writes a NULL under the default NULL marker. For no
/// columns it is the only way to write a row.
///
/// NOTE: For several columns PostgreSQL fails a blank line with `missing data
/// for column`. We skip it there, so that files with a stray blank line keep
/// loading: COPY skipped every blank line before one could be a record. With
/// `HEADER`, the header is then the first line that is not blank.
pub fn csv_blank_line_is_record(column_count: usize) -> bool {
    column_count <= 1
}

/// One field decoded out of a CSV record by [`decode_copy_format_csv`]:
/// `start..end` indexes into the per-record `output` buffer (csv-core
/// unquotes/unescapes into that buffer), and `quoted` records whether the
/// field's first input byte was the quote character. The quote flag is what
/// distinguishes a literal `""` (quoted empty string) from an unquoted empty
/// field (the default NULL marker), and a quoted `"\."` data row from the bare
/// `\.` end-of-copy marker.
struct DecodedField {
    start: usize,
    end: usize,
    quoted: bool,
}

/// Decodes one chunk of CSV `COPY FROM STDIN` data into rows.
///
/// The caller cuts the stream into chunks, and must uphold:
///
/// * `data` does not start with the stream's BOM. It would decode as data.
/// * `data` does not start between the CR and the LF of a line ending. The LF
///   would decode as a blank line.
/// * `params.quote` is neither CR nor LF. A record that starts with a quoted
///   field would decode as a blank line.
pub fn decode_copy_format_csv(
    data: &[u8],
    column_types: &[mz_pgrepr::Type],
    params: CopyCsvFormatParams,
) -> Result<Vec<Row>, io::Error> {
    let mut rdr = params.reader();
    let null_as_bytes = params.null.as_bytes();
    let mut rows = Vec::new();
    // We use csv-core (rather than the higher-level csv crate) so we can
    // recover per-field "was this field quoted?" information by inspecting the
    // first byte of each field's input. csv unquotes during parsing, which
    // makes a quoted empty string indistinguishable from an unquoted empty
    // field — and PostgreSQL COPY ... FORMAT CSV semantics need that
    // distinction to honor the NULL marker.
    let mut input = data;
    let mut output = vec![0u8; data.len().max(1024)];
    let mut out_pos = 0;
    let mut fields: Vec<DecodedField> = Vec::new();
    let mut field_start = 0;
    let mut field_quoted: Option<bool> = None;
    let mut skip_header = params.header;
    let blank_line_is_record = csv_blank_line_is_record(column_types.len());

    loop {
        // csv-core skips blank lines without reporting them, so they are
        // handled here.
        let empty_line = fields.is_empty()
            && field_quoted.is_none()
            && matches!(input.first(), Some(b'\r' | b'\n'));
        if empty_line && !blank_line_is_record {
            input = &input[1..];
            continue;
        }
        if field_quoted.is_none() {
            field_quoted = Some(input.first() == Some(&params.quote));
            field_start = out_pos;
        }
        let (result, nin, nout) = if empty_line {
            (csv_core::ReadFieldResult::Field { record_end: true }, 1, 0)
        } else {
            rdr.read_field(input, &mut output[out_pos..])
        };
        let ends_in_cr = input[..nin].ends_with(b"\r");
        input = &input[nin..];
        out_pos += nout;

        match result {
            csv_core::ReadFieldResult::Field { record_end } => {
                let quoted = field_quoted.take().unwrap();
                if !empty_line || !column_types.is_empty() {
                    fields.push(DecodedField {
                        start: field_start,
                        end: out_pos,
                        quoted,
                    });
                }
                if record_end {
                    if ends_in_cr && input.starts_with(b"\n") {
                        input = &input[1..];
                    }
                    if skip_header {
                        skip_header = false;
                    } else if let [
                        DecodedField {
                            start,
                            end,
                            quoted: false,
                        },
                    ] = fields[..]
                        && &output[start..end] == END_OF_COPY_MARKER
                    {
                        // Bare `\.` on its own line: end-of-copy marker. A
                        // quoted `"\."` also decodes to `\.` but is data, so
                        // only an unquoted match terminates the import.
                        return Ok(rows);
                    } else {
                        match fields.len().cmp(&column_types.len()) {
                            std::cmp::Ordering::Less => {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    "missing data for column",
                                ));
                            }
                            std::cmp::Ordering::Greater => {
                                return Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    "extra data after last expected column",
                                ));
                            }
                            std::cmp::Ordering::Equal => {}
                        }

                        let mut row_builder = SharedRow::get();
                        let mut row_packer = row_builder.packer();
                        for (typ, field) in column_types.iter().zip_eq(fields.iter()) {
                            let raw_value = &output[field.start..field.end];
                            if !field.quoted && raw_value == null_as_bytes {
                                row_packer.push(Datum::Null);
                            } else {
                                let s = match std::str::from_utf8(raw_value) {
                                    Ok(s) => s,
                                    Err(err) => {
                                        let msg = format!("invalid utf8 data in column: {}", err);
                                        return Err(io::Error::new(
                                            io::ErrorKind::InvalidData,
                                            msg,
                                        ));
                                    }
                                };
                                if let Err(err) =
                                    mz_pgrepr::Value::decode_text_into_row(typ, s, &mut row_packer)
                                {
                                    let msg = format!("unable to decode column: {}", err);
                                    return Err(io::Error::new(io::ErrorKind::InvalidData, msg));
                                }
                            }
                        }
                        rows.push(row_builder.clone());
                    }
                    fields.clear();
                    out_pos = 0;
                }
            }
            csv_core::ReadFieldResult::OutputFull => {
                let new_len = output.len().saturating_mul(2).max(out_pos + 1);
                output.resize(new_len, 0);
            }
            csv_core::ReadFieldResult::InputEmpty => {
                // InputEmpty means csv-core consumed all our input mid-field
                // and wants more. We have no more to give, so the next
                // iteration calls it with the now-empty slice; per its
                // documented termination protocol, that yields the partial
                // field (if any) as a final `Field`, then `End`.
            }
            csv_core::ReadFieldResult::End => return Ok(rows),
        }
    }
}

#[cfg(test)]
mod tests {
    use mz_ore::collections::CollectionExt;
    use mz_repr::SqlColumnType;
    use proptest::prelude::*;

    use super::*;

    #[mz_ore::test]
    fn test_copy_format_text_parser() {
        let text = "\t\\nt e\t\\N\t\n\\x60\\xA\\x7D\\x4a\n\\44\\044\\123".as_bytes();
        let mut parser = CopyTextFormatParser::new(text, b'\t', "\\N");
        assert!(parser.is_column_delimiter());
        parser
            .expect_column_delimiter()
            .expect("expected column delimiter");
        assert_eq!(
            parser
                .consume_raw_value()
                .expect("unexpected error")
                .expect("unexpected empty result"),
            "\nt e".as_bytes()
        );
        parser
            .expect_column_delimiter()
            .expect("expected column delimiter");
        // null value
        assert!(
            parser
                .consume_raw_value()
                .expect("unexpected error")
                .is_none()
        );
        parser
            .expect_column_delimiter()
            .expect("expected column delimiter");
        assert!(parser.is_end_of_line());
        parser.expect_end_of_line().expect("expected eol");
        // hex value
        assert_eq!(
            parser
                .consume_raw_value()
                .expect("unexpected error")
                .expect("unexpected empty result"),
            "`\n}J".as_bytes()
        );
        parser.expect_end_of_line().expect("expected eol");
        // octal value
        assert_eq!(
            parser
                .consume_raw_value()
                .expect("unexpected error")
                .expect("unexpected empty result"),
            "$$S".as_bytes()
        );
        assert!(parser.is_eof());
    }

    #[mz_ore::test]
    fn test_copy_format_text_empty_null_string() {
        let mut end_marker = CopyTextFormatParser::new(br"\.", b'\t', "");
        assert_eq!(end_marker.consume_raw_value().unwrap(), None);
        let text = "\t\n10\t20\n30\t\n40\t".as_bytes();
        let expect = vec![
            vec![None, None],
            vec![Some("10"), Some("20")],
            vec![Some("30"), None],
            vec![Some("40"), None],
        ];
        let mut parser = CopyTextFormatParser::new(text, b'\t', "");
        for line in expect {
            for (i, value) in line.iter().enumerate() {
                if i > 0 {
                    parser
                        .expect_column_delimiter()
                        .expect("expected column delimiter");
                }
                assert_eq!(
                    parser.consume_raw_value().unwrap(),
                    value.map(str::as_bytes)
                );
            }
            parser.expect_end_of_line().expect("expected eol");
        }
    }

    #[mz_ore::test]
    fn test_copy_text_null_boundaries() {
        for (marker, delimiter, input, expected) in [
            ("NULL", b'\t', &b"NULL"[..], Some(Datum::Null)),
            (
                "NULL",
                b'\t',
                b"NULLABLE\n",
                Some(Datum::String("NULLABLE")),
            ),
            ("NULL", b'\t', b"\\116ULL\n", Some(Datum::String("NULL"))),
            (
                "NULL",
                b'\t',
                b"NULL\rmore\n",
                Some(Datum::String("NULL\rmore")),
            ),
            ("", b'\t', b"\r\n", Some(Datum::String("\r"))),
            (r"X\", b'\t', b"X\\\n", Some(Datum::Null)),
            (r"X\", b'\t', b"X\\\r\n", Some(Datum::String("X\r"))),
            (r"X\", b'\t', b"X\\\r", Some(Datum::String("X\r"))),
            ("A|B", b'|', b"A|B\n", Some(Datum::Null)),
            (r"\N", b'\t', b"\\N\r\n", None),
            (r"\N", b'\t', b"\\N\rnext\r", None),
            (r"\N", b'\t', b"\\Nprefix\r\n", None),
            (r"\N", b'\t', b"\\Nprefix\r", None),
            ("A|B", b'|', b"A|B\rx\\|y\r", None),
        ] {
            let params = CopyTextFormatParams {
                null: marker.into(),
                delimiter,
            };
            let result = decode_copy_format_text(input, &[mz_pgrepr::Type::Text], params);
            assert_eq!(
                result.ok(),
                expected.map(|d| vec![Row::pack([d])]),
                "{input:?}"
            );
        }
    }

    #[mz_ore::test]
    fn test_copy_format_text_parser_escapes() {
        struct TestCase {
            input: &'static str,
            expect: &'static [u8],
        }
        let tests = vec![
            TestCase {
                input: "simple",
                expect: b"simple",
            },
            TestCase {
                input: r#"new\nline"#,
                expect: b"new\nline",
            },
            TestCase {
                input: r#"\b\f\n\r\t\v\\"#,
                expect: b"\x08\x0c\n\r\t\x0b\\",
            },
            TestCase {
                input: r#"\0\12\123"#,
                expect: &[0, 0o12, 0o123],
            },
            TestCase {
                input: r#"\x1\xaf"#,
                expect: &[0x01, 0xaf],
            },
            TestCase {
                input: r#"T\n\07\xEV\x0fA\xb2C\1"#,
                expect: b"T\n\x07\x0eV\x0fA\xb2C\x01",
            },
            TestCase {
                input: r#"\\\""#,
                expect: b"\\\"",
            },
            TestCase {
                input: r#"\x"#,
                expect: b"x",
            },
            TestCase {
                input: r#"\xg"#,
                expect: b"xg",
            },
            TestCase {
                input: r#"\"#,
                expect: b"\\",
            },
            TestCase {
                input: r#"\8"#,
                expect: b"8",
            },
            TestCase {
                input: r#"\a"#,
                expect: b"a",
            },
            TestCase {
                input: r#"\x\xg\8\xH\x32\s\"#,
                expect: b"xxg8xH2s\\",
            },
        ];

        for test in tests {
            let mut parser = CopyTextFormatParser::new(test.input.as_bytes(), b'\t', "\\N");
            assert_eq!(
                parser
                    .consume_raw_value()
                    .expect("unexpected error")
                    .expect("unexpected empty result"),
                test.expect,
                "input: {}, expect: {:?}",
                test.input,
                std::str::from_utf8(test.expect),
            );
            assert!(parser.is_eof());
        }
    }

    #[mz_ore::test]
    fn test_copy_csv_format_params() {
        assert_eq!(
            CopyCsvFormatParams::try_new(Some(b't'), Some(b'q'), None, None, None),
            Ok(CopyCsvFormatParams {
                delimiter: b't',
                quote: b'q',
                escape: b'q',
                header: false,
                null: Cow::from(""),
            })
        );

        assert_eq!(
            CopyCsvFormatParams::try_new(
                Some(b't'),
                Some(b'q'),
                Some(b'e'),
                Some(true),
                Some("null".to_string())
            ),
            Ok(CopyCsvFormatParams {
                delimiter: b't',
                quote: b'q',
                escape: b'e',
                header: true,
                null: Cow::from("null"),
            })
        );

        assert_eq!(
            CopyCsvFormatParams::try_new(
                None,
                Some(b','),
                Some(b'e'),
                Some(true),
                Some("null".to_string())
            ),
            Err("COPY delimiter and quote must be different".to_string())
        );
    }

    #[mz_ore::test]
    fn test_copy_csv_row() -> Result<(), io::Error> {
        let mut row = Row::default();
        let mut packer = row.packer();
        packer.push(Datum::from("1,2,\"3\""));
        packer.push(Datum::Null);
        packer.push(Datum::from(1000u64));
        packer.push(Datum::from("qe")); // overridden quote and escape character in test below
        packer.push(Datum::from(""));

        let typ: SqlRelationType = SqlRelationType::new(vec![
            SqlColumnType {
                scalar_type: mz_repr::SqlScalarType::String,
                nullable: false,
            },
            SqlColumnType {
                scalar_type: mz_repr::SqlScalarType::String,
                nullable: true,
            },
            SqlColumnType {
                scalar_type: mz_repr::SqlScalarType::UInt64,
                nullable: false,
            },
            SqlColumnType {
                scalar_type: mz_repr::SqlScalarType::String,
                nullable: false,
            },
            SqlColumnType {
                scalar_type: mz_repr::SqlScalarType::String,
                nullable: false,
            },
        ]);

        let mut out = Vec::new();

        struct TestCase<'a> {
            params: CopyCsvFormatParams<'a>,
            expected: &'static [u8],
        }

        let tests = [
            TestCase {
                params: CopyCsvFormatParams::default(),
                expected: b"\"1,2,\"\"3\"\"\",,1000,qe,\"\"\n",
            },
            TestCase {
                params: CopyCsvFormatParams {
                    null: Cow::from("NULL"),
                    quote: b'q',
                    escape: b'e',
                    ..Default::default()
                },
                expected: b"q1,2,\"3\"q,NULL,1000,qeqeeq,\n",
            },
        ];

        for TestCase { params, expected } in tests {
            out.clear();
            let params = CopyFormatParams::Csv(params);
            let _ = encode_copy_format(&params, &row, &typ, &mut out, TextEncodeSettings::STABLE);
            let output = std::str::from_utf8(&out);
            assert_eq!(output, std::str::from_utf8(expected));
        }

        Ok(())
    }

    #[mz_ore::test]
    fn test_decode_copy_format_csv_empty_line() {
        use mz_pgrepr::Type::Text;
        let decode = |types: &[mz_pgrepr::Type]| {
            decode_copy_format_csv(b"\n\r\n\r", types, Default::default())
        };
        assert_eq!(decode(&[Text]).unwrap(), vec![Row::pack([Datum::Null]); 3]);
        assert_eq!(decode(&[]).unwrap(), vec![Row::default(); 3]);
        assert_eq!(decode(&[Text, Text]).unwrap(), vec![]);
    }

    #[mz_ore::test]
    fn test_decode_copy_format_csv_skipped_blank_lines() {
        use mz_pgrepr::Type::Text;
        let strings = |a, b| Row::pack([Datum::String(a), Datum::String(b)]);
        let decode = |data: &[u8], header| {
            let params = CopyCsvFormatParams {
                header,
                ..Default::default()
            };
            decode_copy_format_csv(data, &[Text, Text], params).unwrap()
        };
        assert_eq!(
            decode(b"\na,b\r\n\r\n\"\",d\r\r", false),
            vec![strings("a", "b"), strings("", "d")],
            "a quoted field after skipped lines stays quoted"
        );
        assert_eq!(
            decode(b"\r\n\nh,h\n\na,b\n\n", true),
            vec![strings("a", "b")],
            "the header is the first line that is not blank"
        );
        assert_eq!(
            decode(b"a,b\n\n\\.\nc,d\n", false),
            vec![strings("a", "b")],
            "the end marker ends the chunk after skipped lines"
        );
    }

    #[mz_ore::test]
    fn test_decode_copy_format_csv_blank_header() {
        let params = CopyCsvFormatParams {
            header: true,
            ..Default::default()
        };
        let rows = decode_copy_format_csv(b"\nh\n", &[mz_pgrepr::Type::Text], params).unwrap();
        assert_eq!(rows, [Row::pack([Datum::String("h")])]);
    }

    #[mz_ore::test]
    fn test_csv_record_start() {
        for (header, data) in [(false, "\u{feff}\\.\n"), (true, "\n\u{feff}\\.\n")] {
            let params = CopyCsvFormatParams {
                header,
                ..Default::default()
            };
            let rows =
                decode_copy_format_csv(data.as_bytes(), &[mz_pgrepr::Type::Text], params).unwrap();
            assert_eq!(rows, [Row::pack([Datum::String("\u{feff}\\.")])]);
        }
    }

    #[mz_ore::test]
    fn test_decode_copy_format_csv_end_marker() {
        // Bare `\.` on its own line terminates the COPY. A quoted `"\."`
        // decodes to the same bytes but must be treated as data. This must
        // hold for every line ending (LF, CRLF, CR): csv-core places a CRLF
        // record boundary between `\r` and `\n`, so a naive raw-byte check is
        // fooled by the orphaned terminator bytes on CRLF/CR input.
        let column_types = vec![mz_pgrepr::Type::from(&mz_repr::SqlScalarType::String)];

        let decode_strings = |input: &[u8]| -> Vec<String> {
            decode_copy_format_csv(input, &column_types, CopyCsvFormatParams::default())
                .expect("decode should succeed")
                .iter()
                .map(|r| match r.iter().next().unwrap() {
                    Datum::String(s) => s.to_owned(),
                    d => panic!("unexpected datum: {:?}", d),
                })
                .collect()
        };

        for eol in [&b"\n"[..], b"\r\n", b"\r"] {
            let join = |lines: &[&str]| -> Vec<u8> {
                let mut out = Vec::new();
                for line in lines {
                    out.extend_from_slice(line.as_bytes());
                    out.extend_from_slice(eol);
                }
                out
            };

            // Quoted "\." is data — all three rows are imported.
            assert_eq!(
                decode_strings(&join(&["before", "\"\\.\"", "after"])),
                vec!["before", "\\.", "after"],
                "quoted marker, eol={eol:?}"
            );

            // Bare `\.` terminates the COPY; rows after it are dropped.
            assert_eq!(
                decode_strings(&join(&["first", "\\.", "ignored"])),
                vec!["first"],
                "bare marker, eol={eol:?}"
            );
        }
    }

    #[mz_ore::test]
    fn test_decode_copy_format_csv_quoted_null() {
        // PG COPY ... FORMAT CSV distinguishes quoted vs unquoted NULL
        // markers: unquoted → SQL NULL, quoted → the literal string.
        let column_types = vec![
            mz_pgrepr::Type::from(&mz_repr::SqlScalarType::String),
            mz_pgrepr::Type::from(&mz_repr::SqlScalarType::String),
        ];

        // Lines as (col_a, col_b) literals, joined per-eol below. The quoted
        // vs unquoted distinction must survive CRLF/CR line endings, where
        // csv-core leaves an orphaned terminator byte at the start of every
        // non-first record.
        let cases: &[(CopyCsvFormatParams, &[(&str, &str)], &[[Option<&str>; 2]])] = &[
            // Default params: NULL marker is empty string.
            (
                CopyCsvFormatParams::default(),
                &[("a", ""), ("b", "\"\""), ("\"\"", "c")],
                &[
                    [Some("a"), None],
                    [Some("b"), Some("")],
                    [Some(""), Some("c")],
                ],
            ),
            // Custom NULL marker "NULL".
            (
                CopyCsvFormatParams {
                    null: Cow::from("NULL"),
                    ..Default::default()
                },
                &[("a", "NULL"), ("b", "\"NULL\""), ("NULL", "c")],
                &[
                    [Some("a"), None],
                    [Some("b"), Some("NULL")],
                    [None, Some("c")],
                ],
            ),
        ];

        for eol in [&b"\n"[..], b"\r\n", b"\r"] {
            for (params, lines, expected) in cases {
                let mut input = Vec::new();
                for (a, b) in *lines {
                    input.extend_from_slice(a.as_bytes());
                    input.push(b',');
                    input.extend_from_slice(b.as_bytes());
                    input.extend_from_slice(eol);
                }
                let rows = decode_copy_format_csv(&input, &column_types, params.clone())
                    .expect("decode should succeed");
                assert_eq!(rows.len(), expected.len(), "eol={eol:?}");
                for (row, want) in rows.iter().zip_eq(expected.iter()) {
                    let got: Vec<Datum> = row.iter().collect();
                    assert_eq!(got.len(), 2);
                    for (g, w) in got.iter().zip_eq(want.iter()) {
                        match (g, w) {
                            (Datum::Null, None) => {}
                            (Datum::String(s), Some(w)) => assert_eq!(s, w, "eol={eol:?}"),
                            _ => panic!("mismatch: got {g:?}, want {w:?}, eol={eol:?}"),
                        }
                    }
                }
            }
        }
    }

    proptest! {
        #[mz_ore::test]
        #[cfg_attr(miri, ignore)]
        fn proptest_csv_roundtrips(copy_csv_params: CopyCsvFormatParams)  {
            prop_assume!(!matches!(copy_csv_params.quote, b'\r' | b'\n'));
            // Given a SqlScalarType and Datum roundtrips it through the CSV COPY format.
            let try_roundtrip_datum = |scalar_type: &SqlScalarType, datum| {
                let row = Row::pack_slice(&[datum]);
                let typ = SqlRelationType::new(vec![
                    SqlColumnType {
                        scalar_type: scalar_type.clone(),
                        nullable: true,
                    }
                ]);

                let mut buf = Vec::new();
                let mut csv_params = copy_csv_params.clone();
                // TODO: Encoding never writes a header.
                csv_params.header = false;
                let params = CopyFormatParams::Csv(csv_params);

                // Roundtrip the Row through our CSV format.
                encode_copy_format(&params, &row, &typ, &mut buf, TextEncodeSettings::STABLE)?;
                let column_types = typ
                    .column_types
                    .iter()
                    .map(|x| &x.scalar_type)
                    .map(mz_pgrepr::Type::from)
                    .collect::<Vec<mz_pgrepr::Type>>();
                let result = decode_copy_format(&buf, &column_types, params);

                match result {
                    Ok(rows) => {
                        let out_str = std::str::from_utf8(&buf[..]);

                        prop_assert_eq!(
                            rows.len(),
                            1,
                            "unexpected number of rows! {:?}, csv string: {:?}", rows, out_str
                        );
                        let output = rows.into_element();

                        prop_assert_eq!(
                            row,
                            output,
                            "csv string: {:?}, scalar_type: {:?}", out_str, scalar_type
                        );
                    }
                    _ => {
                        // ignoring decoding failures
                    }
                }

                Ok(())
            };

            // Try roundtripping all of our interesting Datums.
            for scalar_type in SqlScalarType::enumerate() {
                for datum in scalar_type.interesting_datums() {
                    // TODO: The decoder cannot differentiate between empty string and null.
                    if let Some(value) = mz_pgrepr::Value::from_datum(datum, scalar_type) {
                        let mut buf = bytes::BytesMut::new();
                        value.encode_text(&mut buf, TextEncodeSettings::STABLE);

                        if let Ok(datum_str) = std::str::from_utf8(&buf[..]) {
                            if datum_str == copy_csv_params.null {
                                continue;
                            }
                        }
                    }

                    let updated_datum = match datum {
                        // TODO: Fix roundtrip decoding of these types.
                        Datum::Timestamp(_) | Datum::TimestampTz(_) | Datum::Null => {
                            continue;
                        }
                        // Text carries no sign for NaN, so `-NaN` decodes as
                        // `NaN`, and `Row` equality compares the encoded bytes,
                        // which differ. The positive NaN of the interesting set
                        // covers the roundtrip itself.
                        Datum::Float32(f) if f.is_nan() && f.is_sign_negative() => {
                            continue;
                        }
                        Datum::Float64(f) if f.is_nan() && f.is_sign_negative() => {
                            continue;
                        }
                        Datum::String(s) => {
                            // TODO: The decoder cannot differentiate between empty string and null.
                            if s.trim() == copy_csv_params.null || s.trim().is_empty() {
                                continue;
                            } else {
                                Datum::String(s)
                            }
                        }
                        other => other,
                    };

                    let result = try_roundtrip_datum(scalar_type, updated_datum);
                    prop_assert!(result.is_ok(), "failure: {result:?}");
                }
            }
        }
    }
}
