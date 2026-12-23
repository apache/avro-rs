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

use std::{borrow::Borrow, io::Write};

use serde::{Serialize, Serializer};

use super::{Config, Encoding, MapOrRecordSerializer, SchemaAwareSerializer};
use crate::{
    Error, Schema,
    error::Details,
    schema::{FixedSchema, SchemaKind, UnionSchema},
    serde::{
        ser_schema::{
            block::BlockSerializer,
            record::RecordSerializer,
            tuple::{ManyTupleSerializer, TupleSerializer},
        },
        with::{BytesType, SER_BYTES_TYPE},
    },
};

/// Serializer that finds the right union variant for the type being serialized.
///
/// `serialize_*_variant`, `serialize_some`, and `serialize_none` will all return an error as nested
/// unions are invalid in the Avro specification.
pub struct UnionSerializer<'s, 'w, W: Write, S: Borrow<Schema>, E: Encoding> {
    writer: &'w mut W,
    union: &'s UnionSchema,
    config: Config<'s, S, E>,
}

impl<'s, 'w, W: Write, S: Borrow<Schema>, E: Encoding> UnionSerializer<'s, 'w, W, S, E> {
    pub fn new(writer: &'w mut W, union: &'s UnionSchema, config: Config<'s, S, E>) -> Self {
        UnionSerializer {
            writer,
            union,
            config,
        }
    }

    fn error(&self, ty: &'static str, error: impl Into<String>) -> Error {
        Error::new(Details::SerializeValueWithSchema {
            value_type: ty,
            value: error.into(),
            schema: Schema::Union(self.union.clone()),
        })
    }

    /// The variant at `index` as written in the union, so a reference keeps its name.
    fn variant(&self, index: usize) -> &'s Schema {
        &self.union.variants()[index]
    }

    /// Write the variant `index` of the union, with its value written by `write_value`.
    fn write_variant(
        &mut self,
        index: usize,
        write_value: impl FnOnce(&mut W) -> Result<usize, Error>,
    ) -> Result<usize, Error> {
        let (mut bytes_written, variant) =
            E::start_union_variant(self.writer, index, self.variant(index))?;
        bytes_written += write_value(self.writer)?;
        bytes_written += E::end_union_variant(self.writer, variant)?;
        Ok(bytes_written)
    }

    /// Write an integer to the writer.
    ///
    /// This will check that the current schema is [`Schema::Int`] or a logical type based on that.
    /// This will write the union index.
    pub(super) fn checked_write_int(
        &mut self,
        original_ty: &'static str,
        v: i32,
    ) -> Result<usize, Error> {
        if let Some(index) = self.union.index_of_schema_kind(SchemaKind::Int) {
            self.write_variant(index, |writer| E::write_int(writer, v))
        } else {
            Err(self.error(
                original_ty,
                "Expected Schema::Int | Schema::Date | Schema::TimeMillis in variants",
            ))
        }
    }

    /// Write a long to the writer.
    ///
    /// This will check that the current schema is [`Schema::Long`] or a logical type based on that.
    /// This will write the union index.
    pub(super) fn checked_write_long(
        &mut self,
        original_ty: &'static str,
        v: i64,
    ) -> Result<usize, Error> {
        if let Some(index) = self.union.index_of_schema_kind(SchemaKind::Long) {
            self.write_variant(index, |writer| E::write_long(writer, v))
        } else {
            Err(self.error(original_ty, "Expected Schema::Long | Schema::TimeMicros | Schema::{,Local}Timestamp{Millis,Micros,Nanos} in variants"))
        }
    }
}

impl<'s, 'w, W: Write, S: Borrow<Schema>, E: Encoding> Serializer
    for UnionSerializer<'s, 'w, W, S, E>
{
    type Ok = usize;
    type Error = Error;
    type SerializeSeq = BlockSerializer<'s, 'w, W, S, E>;
    type SerializeTuple = TupleSerializer<'s, 'w, W, S, E>;
    type SerializeTupleStruct = ManyTupleSerializer<'s, 'w, W, S, E>;
    type SerializeTupleVariant = ManyTupleSerializer<'s, 'w, W, S, E>;
    type SerializeMap = MapOrRecordSerializer<'s, 'w, W, S, E>;
    type SerializeStruct = RecordSerializer<'s, 'w, W, S, E>;
    type SerializeStructVariant = RecordSerializer<'s, 'w, W, S, E>;

    fn serialize_bool(mut self, v: bool) -> Result<Self::Ok, Self::Error> {
        if let Some(index) = self.union.index_of_schema_kind(SchemaKind::Boolean) {
            self.write_variant(index, |writer| E::write_boolean(writer, v))
        } else {
            Err(self.error("bool", "Expected Schema::Boolean in variants"))
        }
    }

    fn serialize_i8(mut self, v: i8) -> Result<Self::Ok, Self::Error> {
        self.checked_write_int("i8", i32::from(v))
    }

    fn serialize_i16(mut self, v: i16) -> Result<Self::Ok, Self::Error> {
        self.checked_write_int("i16", i32::from(v))
    }

    fn serialize_i32(mut self, v: i32) -> Result<Self::Ok, Self::Error> {
        self.checked_write_int("i32", v)
    }

    fn serialize_i64(mut self, v: i64) -> Result<Self::Ok, Self::Error> {
        self.checked_write_long("i64", v)
    }

    fn serialize_i128(mut self, v: i128) -> Result<Self::Ok, Self::Error> {
        match self
            .union
            .find_fully_qualified_named_schema("org.apache.avro.rust.i128", self.config.names)?
        {
            Some((index, Schema::Fixed(FixedSchema { size: 16, .. }))) => {
                self.write_variant(index, |writer| E::write_fixed(writer, &v.to_le_bytes()))
            }
            _ => Err(self.error(
                "i128",
                r#"Expected Schema::Fixed(name: "org.apache.avro.rust.i128", size: 16) in variants"#,
            )),
        }
    }

    fn serialize_u8(mut self, v: u8) -> Result<Self::Ok, Self::Error> {
        self.checked_write_int("u8", i32::from(v))
    }

    fn serialize_u16(mut self, v: u16) -> Result<Self::Ok, Self::Error> {
        self.checked_write_int("u16", i32::from(v))
    }

    fn serialize_u32(mut self, v: u32) -> Result<Self::Ok, Self::Error> {
        self.checked_write_long("u32", i64::from(v))
    }

    fn serialize_u64(mut self, v: u64) -> Result<Self::Ok, Self::Error> {
        match self
            .union
            .find_fully_qualified_named_schema("org.apache.avro.rust.u64", self.config.names)?
        {
            Some((index, Schema::Fixed(FixedSchema { size: 8, .. }))) => {
                self.write_variant(index, |writer| E::write_fixed(writer, &v.to_le_bytes()))
            }
            _ => Err(self.error(
                "u64",
                r#"Expected Schema::Fixed(name: "org.apache.avro.rust.u64", size: 8) in variants"#,
            )),
        }
    }

    fn serialize_u128(mut self, v: u128) -> Result<Self::Ok, Self::Error> {
        match self
            .union
            .find_fully_qualified_named_schema("org.apache.avro.rust.u128", self.config.names)?
        {
            Some((index, Schema::Fixed(FixedSchema { size: 16, .. }))) => {
                self.write_variant(index, |writer| E::write_fixed(writer, &v.to_le_bytes()))
            }
            _ => Err(self.error(
                "u128",
                r#"Expected Schema::Fixed(name: "org.apache.avro.rust.u128", size: 16) in variants"#,
            )),
        }
    }

    fn serialize_f32(mut self, v: f32) -> Result<Self::Ok, Self::Error> {
        if let Some(index) = self.union.index_of_schema_kind(SchemaKind::Float) {
            self.write_variant(index, |writer| E::write_float(writer, v))
        } else {
            Err(self.error("f32", "Expected Schema::Float in variants"))
        }
    }

    fn serialize_f64(mut self, v: f64) -> Result<Self::Ok, Self::Error> {
        if let Some(index) = self.union.index_of_schema_kind(SchemaKind::Double) {
            self.write_variant(index, |writer| E::write_double(writer, v))
        } else {
            Err(self.error("f64", "Expected Schema::Double in variants"))
        }
    }

    fn serialize_char(mut self, v: char) -> Result<Self::Ok, Self::Error> {
        if let Some(index) = self.union.index_of_schema_kind(SchemaKind::String) {
            self.write_variant(index, |writer| {
                E::write_string(writer, v.encode_utf8(&mut [0; 4]))
            })
        } else {
            Err(self.error("char", "Expected Schema::String in variants"))
        }
    }

    fn serialize_str(mut self, v: &str) -> Result<Self::Ok, Self::Error> {
        if let Some(index) = self.union.index_of_schema_kind(SchemaKind::String) {
            self.write_variant(index, |writer| E::write_string(writer, v))
        } else {
            Err(self.error("str", "Expected Schema::String in variants"))
        }
    }

    fn serialize_bytes(mut self, v: &[u8]) -> Result<Self::Ok, Self::Error> {
        let (index, with_len) = match SER_BYTES_TYPE.get() {
            BytesType::Bytes => {
                if let Some(index) = self.union.index_of_schema_kind(SchemaKind::Bytes) {
                    (index, true)
                } else {
                    return Err(self.error("bytes", "Expected Schema::Bytes in variants"));
                }
            }
            BytesType::Fixed => {
                if let Some((index, _)) = self
                    .union
                    .find_fixed_of_size_n(v.len(), self.config.names)?
                {
                    (index, false)
                } else {
                    return Err(self.error(
                        "bytes",
                        format!("Expected Schema::Fixed(size: {}) in variants", v.len()),
                    ));
                }
            }
            BytesType::Unset => {
                let bytes_index = self.union.index_of_schema_kind(SchemaKind::Bytes);
                let fixed_index = self
                    .union
                    .find_fixed_of_size_n(v.len(), self.config.names)?;
                // Find the first variant that matches the bytes or fixed
                match (bytes_index, fixed_index) {
                    (Some(bytes_index), Some((fixed_index, _))) => {
                        (bytes_index.min(fixed_index), bytes_index < fixed_index)
                    }
                    (Some(bytes_index), None) => (bytes_index, true),
                    (None, Some((fixed_index, _))) => (fixed_index, false),
                    (None, None) => {
                        return Err(self.error(
                            "bytes",
                            format!(
                                "Expected Schema::Bytes | Schema::Fixed(size: {}) in variants",
                                v.len()
                            ),
                        ));
                    }
                }
            }
        };
        if with_len
            && v.is_empty()
            && matches!(
                self.union.get_variant(index)?,
                Schema::Decimal(crate::schema::DecimalSchema {
                    inner: crate::schema::InnerDecimalSchema::Bytes,
                    ..
                })
            )
        {
            return Err(self.error("bytes", "Bytes cannot be empty for a Schema::Decimal"));
        }
        self.write_variant(index, |writer| {
            if with_len {
                E::write_bytes(writer, v)
            } else {
                E::write_fixed(writer, v)
            }
        })
    }

    fn serialize_none(self) -> Result<Self::Ok, Self::Error> {
        Err(self.error("none", "Nested unions are not supported"))
    }

    fn serialize_some<T>(self, _: &T) -> Result<Self::Ok, Self::Error>
    where
        T: ?Sized + Serialize,
    {
        Err(self.error("some", "Nested unions are not supported"))
    }

    fn serialize_unit(mut self) -> Result<Self::Ok, Self::Error> {
        if let Some(index) = self.union.index_of_schema_kind(SchemaKind::Null) {
            self.write_variant(index, |_| Ok(0))
        } else {
            Err(self.error("unit", "Expected Schema::Null in variants"))
        }
    }

    fn serialize_unit_struct(mut self, name: &'static str) -> Result<Self::Ok, Self::Error> {
        match self.union.find_named_schema(name, self.config.names)? {
            Some((index, Schema::Record(record))) if record.fields.is_empty() => self
                .write_variant(index, |writer| {
                    Ok(E::start_record(writer)? + E::end_record(writer)?)
                }),
            _ => Err(self.error(
                "unit struct",
                format!("Expected Schema::Record(name: {name}, fields: []) in variants"),
            )),
        }
    }

    fn serialize_unit_variant(
        mut self,
        name: &'static str,
        variant_index: u32,
        variant: &'static str,
    ) -> Result<Self::Ok, Self::Error> {
        if let Some((index, Schema::Enum(enum_schema))) =
            self.union.find_named_schema(name, self.config.names)?
        {
            let symbol_index = if enum_schema
                .symbols
                .get(variant_index as usize)
                .map(String::as_str)
                == Some(variant)
            {
                variant_index as usize
            } else if let Some(symbol) = enum_schema.symbols.iter().position(|s| s == variant) {
                symbol
            } else {
                return Err(self.error(
                    "unit variant",
                    format!(r#"No variant named "{variant}" in enum schema"#),
                ));
            };
            self.write_variant(index, |writer| E::write_enum(writer, symbol_index, variant))
        } else {
            Err(self.error(
                "unit variant",
                format!(
                    r#"Expected Schema::Enum(name: "{name}", symbols: [.., "{variant}", ..]) in variants"#
                ),
            ))
        }
    }

    fn serialize_newtype_struct<T>(
        mut self,
        name: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Self::Error>
    where
        T: ?Sized + Serialize,
    {
        match self.union.find_named_schema(name, self.config.names)? {
            Some((index, Schema::Record(record))) if record.fields.len() == 1 => {
                let config = self.config;
                self.write_variant(index, |writer| {
                    SchemaAwareSerializer::write_single_field_record(writer, config, record, value)
                })
            }
            _ => Err(self.error(
                "newtype struct",
                format!("Expected Schema::Record(name: {name}, fields: [_]) in variants"),
            )),
        }
    }

    fn serialize_newtype_variant<T>(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: &T,
    ) -> Result<Self::Ok, Self::Error>
    where
        T: ?Sized + Serialize,
    {
        Err(self.error("newtype variant", "Nested unions are not supported"))
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Self::SerializeSeq, Self::Error> {
        if let Some(index) = self.union.index_of_schema_kind(SchemaKind::Array)
            && let Schema::Array(array) = &self.union.variants()[index]
        {
            let variant = self.variant(index);
            let (bytes_written, variant) = E::start_union_variant(self.writer, index, variant)?;
            BlockSerializer::array(
                self.writer,
                array,
                self.config,
                len,
                Some(bytes_written),
                variant,
            )
        } else {
            Err(self.error("array", "Expected Schema::Array in variants"))
        }
    }

    fn serialize_tuple(self, len: usize) -> Result<Self::SerializeTuple, Self::Error> {
        // A empty tuple can also be represented as a struct with no fields
        if len == 0
            && let Some(index) = self.union.index_of_schema_kind(SchemaKind::Null)
        {
            let variant = self.variant(index);
            let (written, variant) = E::start_union_variant(self.writer, index, variant)?;
            let bytes_written = written + E::end_union_variant(self.writer, variant)?;
            Ok(TupleSerializer::unit(Some(bytes_written)))
        } else if len == 1 {
            Ok(TupleSerializer::one_union(
                self.writer,
                self.union,
                self.config,
            ))
        } else if let Some((index, record)) = self
            .union
            .find_record_with_n_fields(len, self.config.names)?
        {
            let variant = self.variant(index);
            let (bytes_written, variant) = E::start_union_variant(self.writer, index, variant)?;
            TupleSerializer::many(
                self.writer,
                record,
                self.config,
                Some(bytes_written),
                variant,
            )
        } else {
            Err(self.error(
                "tuple",
                format!(
                    "Expected Schema::Record(fields.len() == {len}) in variants for {len}-tuple"
                ),
            ))
        }
    }

    fn serialize_tuple_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleStruct, Self::Error> {
        match self.union.find_named_schema(name, self.config.names)? {
            Some((index, Schema::Record(record))) if record.fields.len() == len => {
                let variant = self.variant(index);
                let (bytes_written, variant) = E::start_union_variant(self.writer, index, variant)?;
                ManyTupleSerializer::new(
                    self.writer,
                    record,
                    self.config,
                    Some(bytes_written),
                    variant,
                )
            }
            _ => Err(self.error(
                "tuple struct",
                format!("Expected Schema::Record(name: {name}, fields.len() == {len}) in variants"),
            )),
        }
    }

    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeTupleVariant, Self::Error> {
        Err(self.error("tuple variant", "Nested unions are not supported"))
    }

    fn serialize_map(self, len: Option<usize>) -> Result<Self::SerializeMap, Self::Error> {
        let map_index = self.union.index_of_schema_kind(SchemaKind::Map).map(|i| {
            if let Schema::Map(map) = &self.union.variants()[i] {
                (i, map)
            } else {
                unreachable!("SchemaKind is Map so Schema must also be a Map")
            }
        });
        let record_index = if let Some(len) = len {
            self.union
                .find_record_with_n_fields(len, self.config.names)?
        } else {
            None
        };
        let map_or_record = match (map_index, record_index) {
            (Some((map_index, map)), Some((record_index, record))) => {
                if map_index < record_index {
                    (map_index, Ok(map))
                } else {
                    (record_index, Err(record))
                }
            }
            (Some((map_index, map)), None) => (map_index, Ok(map)),
            (None, Some((record_index, record))) => (record_index, Err(record)),
            (None, None) => {
                return Err(self.error(
                    "map",
                    "Expected Schema::Map or Schema::Record for structs with flattened fields in variants",
                ));
            }
        };
        let (index, schema) = map_or_record;
        let variant = self.variant(index);
        let (bytes_written, variant) = E::start_union_variant(self.writer, index, variant)?;
        match schema {
            Ok(map) => MapOrRecordSerializer::map(
                self.writer,
                map,
                self.config,
                len,
                Some(bytes_written),
                variant,
            ),
            Err(record) => MapOrRecordSerializer::record(
                self.writer,
                record,
                self.config,
                Some(bytes_written),
                variant,
            ),
        }
    }

    fn serialize_struct(
        self,
        name: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeStruct, Self::Error> {
        if let Some((index, Schema::Record(record))) =
            self.union.find_named_schema(name, self.config.names)?
        {
            let variant = self.variant(index);
            let (bytes_written, variant) = E::start_union_variant(self.writer, index, variant)?;
            RecordSerializer::new(
                self.writer,
                record,
                self.config,
                Some(bytes_written),
                variant,
            )
        } else {
            Err(self.error(
                "struct",
                format!("Expected Schema::Record(name: {name}) in variants"),
            ))
        }
    }

    fn serialize_struct_variant(
        self,
        _: &'static str,
        _: u32,
        _: &'static str,
        _: usize,
    ) -> Result<Self::SerializeStructVariant, Self::Error> {
        Err(self.error("struct variant", "Nested unions are not supported"))
    }

    fn is_human_readable(&self) -> bool {
        self.config.human_readable
    }
}
