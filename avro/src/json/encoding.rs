// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! The Avro JSON encoding for the schema-aware serializer.

use std::{
    fmt::{self, Write as _},
    io::{self, Write},
};

use serde::{Serialize, Serializer};

use crate::{
    AvroResult, Schema,
    error::Details,
    schema::{DecimalSchema, InnerDecimalSchema, UuidSchema},
    serde::ser_schema::{BlockKind, Encoding, write_raw},
};

/// The JSON encoding.
pub(crate) enum Json {}

#[derive(Clone, Copy)]
pub(crate) struct JsonBlock {
    kind: BlockKind,
    first: bool,
}

impl Encoding for Json {
    /// Whether the branch value is wrapped in an object that has to be closed.
    type Branch = bool;
    type Block = JsonBlock;

    const NO_BRANCH: Self::Branch = false;
    const BLOCKS: bool = false;

    fn write_null<W: Write>(writer: &mut W) -> AvroResult<usize> {
        write_raw(writer, b"null")
    }

    fn write_boolean<W: Write>(writer: &mut W, value: bool) -> AvroResult<usize> {
        write_raw(writer, if value { b"true" } else { b"false" })
    }

    fn write_int<W: Write>(writer: &mut W, value: i32) -> AvroResult<usize> {
        write_json(writer, &value)
    }

    fn write_long<W: Write>(writer: &mut W, value: i64) -> AvroResult<usize> {
        write_json(writer, &value)
    }

    fn write_float<W: Write>(writer: &mut W, value: f32) -> AvroResult<usize> {
        match non_finite_name(f64::from(value)) {
            Some(name) => write_json(writer, name),
            None => write_json(writer, &value),
        }
    }

    fn write_double<W: Write>(writer: &mut W, value: f64) -> AvroResult<usize> {
        match non_finite_name(value) {
            Some(name) => write_json(writer, name),
            None => write_json(writer, &value),
        }
    }

    fn write_bytes<W: Write>(writer: &mut W, value: &[u8]) -> AvroResult<usize> {
        write_json(writer, &CodePointString(value))
    }

    fn write_string<W: Write>(writer: &mut W, value: &str) -> AvroResult<usize> {
        write_json(writer, value)
    }

    fn write_fixed<W: Write>(writer: &mut W, value: &[u8]) -> AvroResult<usize> {
        write_json(writer, &CodePointString(value))
    }

    fn write_enum<W: Write>(writer: &mut W, _: usize, symbol: &str) -> AvroResult<usize> {
        write_json(writer, symbol)
    }

    fn start_union_branch<W: Write>(
        writer: &mut W,
        _: usize,
        branch: &Schema,
    ) -> AvroResult<(usize, Self::Branch)> {
        // The null branch is a bare `null`, the serializer writes no value after it
        if let Schema::Null = branch {
            return Ok((write_raw(writer, b"null")?, false));
        }
        let written = write_raw(writer, b"{")?
            + write_json(writer, union_branch_name(branch))?
            + write_raw(writer, b":")?;
        Ok((written, true))
    }

    fn end_union_branch<W: Write>(writer: &mut W, wrapped: Self::Branch) -> AvroResult<usize> {
        if wrapped {
            write_raw(writer, b"}")
        } else {
            Ok(0)
        }
    }

    fn start_record<W: Write>(writer: &mut W) -> AvroResult<usize> {
        write_raw(writer, b"{")
    }

    fn start_record_field<W: Write>(
        writer: &mut W,
        position: usize,
        name: &str,
    ) -> AvroResult<usize> {
        let separator = if position == 0 {
            0
        } else {
            write_raw(writer, b",")?
        };
        Ok(separator + write_json(writer, name)? + write_raw(writer, b":")?)
    }

    fn end_record<W: Write>(writer: &mut W) -> AvroResult<usize> {
        write_raw(writer, b"}")
    }

    fn start_block<W: Write>(
        writer: &mut W,
        kind: BlockKind,
        _: Option<usize>,
    ) -> AvroResult<(usize, Self::Block)> {
        let open = match kind {
            BlockKind::Array => b"[",
            BlockKind::Map => b"{",
        };
        Ok((write_raw(writer, open)?, JsonBlock { kind, first: true }))
    }

    fn start_block_item<W: Write>(writer: &mut W, block: &mut Self::Block) -> AvroResult<usize> {
        if block.first {
            block.first = false;
            Ok(0)
        } else {
            write_raw(writer, b",")
        }
    }

    fn end_map_key<W: Write>(writer: &mut W) -> AvroResult<usize> {
        write_raw(writer, b":")
    }

    fn end_block<W: Write>(writer: &mut W, block: Self::Block) -> AvroResult<usize> {
        let close = match block.kind {
            BlockKind::Array => b"]",
            BlockKind::Map => b"}",
        };
        write_raw(writer, close)
    }
}

/// Writes a number or string with `serde_json`, which escapes and formats it for JSON.
fn write_json<W: Write, T: Serialize + ?Sized>(writer: &mut W, value: &T) -> AvroResult<usize> {
    let mut counting = CountingWriter {
        inner: writer,
        count: 0,
    };
    // Writing a number or a string can only fail in the writer
    serde_json::to_writer(&mut counting, value).map_err(|e| Details::WriteBytes(e.into()))?;
    Ok(counting.count)
}

struct CountingWriter<'w, W> {
    inner: &'w mut W,
    count: usize,
}

impl<W: Write> Write for CountingWriter<'_, W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let written = self.inner.write(buf)?;
        self.count += written;
        Ok(written)
    }

    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        self.inner.write_all(buf)?;
        self.count += buf.len();
        Ok(())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

/// The key of a non-null union branch.
///
/// Named types use their full name, as Java's `JsonEncoder` does. Logical types use the name of
/// the type they annotate.
pub(crate) fn union_branch_name(branch: &Schema) -> &str {
    match branch {
        Schema::Null => "null",
        Schema::Boolean => "boolean",
        Schema::Int | Schema::Date | Schema::TimeMillis => "int",
        Schema::Long
        | Schema::TimeMicros
        | Schema::TimestampMillis
        | Schema::TimestampMicros
        | Schema::TimestampNanos
        | Schema::LocalTimestampMillis
        | Schema::LocalTimestampMicros
        | Schema::LocalTimestampNanos => "long",
        Schema::Float => "float",
        Schema::Double => "double",
        Schema::Bytes
        | Schema::BigDecimal
        | Schema::Decimal(DecimalSchema {
            inner: InnerDecimalSchema::Bytes,
            ..
        })
        | Schema::Uuid(UuidSchema::Bytes) => "bytes",
        Schema::String | Schema::Uuid(UuidSchema::String) => "string",
        Schema::Array(_) => "array",
        Schema::Map(_) => "map",
        Schema::Union(_) => "union",
        Schema::Record(schema) => schema.name.as_ref(),
        Schema::Enum(schema) => schema.name.as_ref(),
        Schema::Fixed(fixed)
        | Schema::Duration(fixed)
        | Schema::Decimal(DecimalSchema {
            inner: InnerDecimalSchema::Fixed(fixed),
            ..
        })
        | Schema::Uuid(UuidSchema::Fixed(fixed)) => fixed.name.as_ref(),
        Schema::Ref { name } => name.as_ref(),
    }
}

/// JSON has no representation for these values, Java's `JsonEncoder` writes them as strings.
pub(crate) fn non_finite_name(value: f64) -> Option<&'static str> {
    if value.is_nan() {
        Some("NaN")
    } else if value == f64::INFINITY {
        Some("Infinity")
    } else if value == f64::NEG_INFINITY {
        Some("-Infinity")
    } else {
        None
    }
}

/// Maps every byte to the Unicode code point of the same value, the specification's JSON form of
/// `bytes` and `fixed`.
pub(crate) struct CodePoints<'b>(pub(crate) &'b [u8]);

impl fmt::Display for CodePoints<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0
            .iter()
            .try_for_each(|&byte| f.write_char(char::from(byte)))
    }
}

struct CodePointString<'b>(&'b [u8]);

impl Serialize for CodePointString<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&CodePoints(self.0))
    }
}
