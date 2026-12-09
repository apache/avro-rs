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

use crate::schema::{InnerDecimalSchema, NamespaceRef, UuidSchema};
use crate::{
    AvroResult,
    bigdecimal::serialize_big_decimal,
    error::Details,
    schema::{
        DecimalSchema, EnumSchema, FixedSchema, Name, RecordSchema, ResolvedSchema, Schema,
        SchemaKind, UnionSchema,
    },
    types::{Value, ValueKind},
    util::{zig_i32, zig_i64},
};
use log::error;
use std::{borrow::Borrow, collections::HashMap, io::Write};

/// Encode a `Value` into avro format.
///
/// **NOTE** This will not perform schema validation. The value is assumed to
/// be valid with regards to the schema. Schema are needed only to guide the
/// encoding for complex type values.
pub fn encode<W: Write>(value: &Value, schema: &Schema, writer: &mut W) -> AvroResult<usize> {
    let rs = ResolvedSchema::try_from(schema)?;
    encode_internal(value, schema, rs.get_names(), None, writer)
}

/// Encode `s` as the _bytes_ primitive type.
///
/// This writes the length as the _long_ primitive and then the raw bytes.
pub(crate) fn encode_bytes<B: AsRef<[u8]> + ?Sized, W: Write>(
    s: &B,
    mut writer: W,
) -> AvroResult<usize> {
    let bytes = s.as_ref();
    encode_long(bytes.len() as i64, &mut writer)?;
    writer
        .write(bytes)
        .map_err(|e| Details::WriteBytes(e).into())
}

pub(crate) fn encode_long<W: Write>(i: i64, writer: W) -> AvroResult<usize> {
    zig_i64(i, writer)
}

pub(crate) fn encode_int<W: Write>(i: i32, writer: W) -> AvroResult<usize> {
    zig_i32(i, writer)
}

pub(crate) fn encode_internal<W: Write, S: Borrow<Schema>>(
    value: &Value,
    schema: &Schema,
    names: &HashMap<Name, S>,
    enclosing_namespace: NamespaceRef,
    writer: &mut W,
) -> AvroResult<usize> {
    if let Schema::Ref { name } = schema {
        let fully_qualified_name = name.fully_qualified_name(enclosing_namespace);
        let resolved = names
            .get(&fully_qualified_name)
            .ok_or(Details::SchemaResolutionError(
                fully_qualified_name.into_owned(),
            ))?;
        return encode_internal(value, resolved.borrow(), names, enclosing_namespace, writer);
    }

    match value {
        Value::Null => {
            if let Schema::Union(union) = schema {
                match union.schemas.iter().position(|sch| *sch == Schema::Null) {
                    None => Err(Details::EncodeValueAsSchemaError {
                        value_kind: ValueKind::Null,
                        supported_schema: vec![SchemaKind::Null, SchemaKind::Union],
                    }
                    .into()),
                    Some(p) => encode_long(p as i64, writer),
                }
            } else {
                Ok(0)
            }
        }
        Value::Boolean(b) => writer
            .write(&[u8::from(*b)])
            .map_err(|e| Details::WriteBytes(e).into()),
        // Pattern | Pattern here to signify that these _must_ have the same encoding.
        Value::Int(i) | Value::Date(i) | Value::TimeMillis(i) => encode_int(*i, writer),
        Value::Long(i)
        | Value::TimestampMillis(i)
        | Value::TimestampMicros(i)
        | Value::TimestampNanos(i)
        | Value::LocalTimestampMillis(i)
        | Value::LocalTimestampMicros(i)
        | Value::LocalTimestampNanos(i)
        | Value::TimeMicros(i) => encode_long(*i, writer),
        Value::Float(x) => match schema {
            // Automatically resolve float to double to match `.validate()` implementation
            Schema::Double => writer.write(&f64::from(*x).to_le_bytes()),
            _ => writer.write(&x.to_le_bytes()),
        }
        .map_err(|e| Details::WriteBytes(e).into()),
        Value::Double(x) => writer
            .write(&x.to_le_bytes())
            .map_err(|e| Details::WriteBytes(e).into()),
        Value::Decimal(decimal) => match schema {
            Schema::Decimal(DecimalSchema { inner, .. }) => match inner {
                InnerDecimalSchema::Fixed(fixed) => {
                    let bytes = decimal.to_sign_extended_bytes_with_len(fixed.size)?;
                    let num_bytes = bytes.len();
                    if num_bytes != fixed.size {
                        return Err(
                            Details::EncodeDecimalAsFixedError(num_bytes, fixed.size).into()
                        );
                    }
                    encode(
                        &Value::Fixed(fixed.size, bytes),
                        &Schema::Fixed(fixed.copy_only_size()),
                        writer,
                    )
                }
                InnerDecimalSchema::Bytes => {
                    encode(&Value::Bytes(decimal.try_into()?), &Schema::Bytes, writer)
                }
            },
            _ => Err(Details::EncodeValueAsSchemaError {
                value_kind: ValueKind::Decimal,
                supported_schema: vec![SchemaKind::Decimal],
            }
            .into()),
        },
        &Value::Duration(duration) => {
            let slice: [u8; 12] = duration.into();
            writer
                .write(&slice)
                .map_err(|e| Details::WriteBytes(e).into())
        }
        Value::Uuid(uuid) => match *schema {
            Schema::Uuid(UuidSchema::String) | Schema::String => encode_bytes(
                // we need the call .to_string() to properly convert ASCII to UTF-8
                #[allow(clippy::unnecessary_to_owned)]
                &uuid.to_string(),
                writer,
            ),
            Schema::Uuid(UuidSchema::Bytes) | Schema::Bytes => {
                let bytes = uuid.as_bytes();
                encode_bytes(bytes, writer)
            }
            Schema::Uuid(UuidSchema::Fixed(FixedSchema { size, .. }))
            | Schema::Fixed(FixedSchema { size, .. }) => {
                if size != 16 {
                    return Err(Details::ConvertFixedToUuid(size).into());
                }

                let bytes = uuid.as_bytes();
                writer
                    .write(bytes.as_slice())
                    .map_err(|e| Details::WriteBytes(e).into())
            }
            _ => Err(Details::EncodeValueAsSchemaError {
                value_kind: ValueKind::Uuid,
                supported_schema: vec![
                    SchemaKind::Uuid,
                    SchemaKind::Fixed,
                    SchemaKind::Bytes,
                    SchemaKind::String,
                ],
            }
            .into()),
        },
        Value::BigDecimal(bg) => {
            let buf: Vec<u8> = serialize_big_decimal(bg)?;
            writer
                .write(buf.as_slice())
                .map_err(|e| Details::WriteBytes(e).into())
        }
        Value::Bytes(bytes) => match *schema {
            Schema::Bytes | Schema::Uuid(UuidSchema::Bytes) => encode_bytes(bytes, writer),
            Schema::Fixed { .. } => writer
                .write(bytes.as_slice())
                .map_err(|e| Details::WriteBytes(e).into()),
            _ => Err(Details::EncodeValueAsSchemaError {
                value_kind: ValueKind::Bytes,
                supported_schema: vec![SchemaKind::Bytes, SchemaKind::Fixed, SchemaKind::Uuid],
            }
            .into()),
        },
        Value::String(s) => match *schema {
            Schema::String | Schema::Uuid(UuidSchema::String) => encode_bytes(s, writer),
            Schema::Enum(EnumSchema { ref symbols, .. }) => {
                if let Some(index) = symbols.iter().position(|item| item == s) {
                    encode_int(index as i32, writer)
                } else {
                    error!("Invalid symbol string {:?}.", &s[..]);
                    Err(Details::GetEnumSymbol(s.clone()).into())
                }
            }
            _ => Err(Details::EncodeValueAsSchemaError {
                value_kind: ValueKind::String,
                supported_schema: vec![SchemaKind::String, SchemaKind::Enum],
            }
            .into()),
        },
        Value::Fixed(_, bytes) => writer
            .write(bytes.as_slice())
            .map_err(|e| Details::WriteBytes(e).into()),
        Value::Enum(i, _) => encode_int(*i as i32, writer),
        Value::Union(idx, item) => {
            if let Schema::Union(ref inner) = *schema {
                let inner_schema = inner.get_variant(*idx as usize)?;
                encode_long(*idx as i64, &mut *writer)?;
                encode_internal(item, inner_schema, names, enclosing_namespace, &mut *writer)
            } else {
                error!("invalid schema type for Union: {schema:?}");
                Err(Details::EncodeValueAsSchemaError {
                    value_kind: ValueKind::Union,
                    supported_schema: vec![SchemaKind::Union],
                }
                .into())
            }
        }
        Value::Array(items) => {
            if let Schema::Array(ref inner) = *schema {
                if !items.is_empty() {
                    encode_long(items.len() as i64, &mut *writer)?;
                    for item in items.iter() {
                        encode_internal(
                            item,
                            &inner.items,
                            names,
                            enclosing_namespace,
                            &mut *writer,
                        )?;
                    }
                }
                writer
                    .write(&[0u8])
                    .map_err(|e| Details::WriteBytes(e).into())
            } else {
                error!("invalid schema type for Array: {schema:?}");
                Err(Details::EncodeValueAsSchemaError {
                    value_kind: ValueKind::Array,
                    supported_schema: vec![SchemaKind::Array],
                }
                .into())
            }
        }
        Value::Map(items) => {
            if let Schema::Map(ref inner) = *schema {
                if !items.is_empty() {
                    encode_long(items.len() as i64, &mut *writer)?;
                    for (key, value) in items {
                        encode_bytes(key, &mut *writer)?;
                        encode_internal(
                            value,
                            &inner.types,
                            names,
                            enclosing_namespace,
                            &mut *writer,
                        )?;
                    }
                }
                writer
                    .write(&[0u8])
                    .map_err(|e| Details::WriteBytes(e).into())
            } else {
                error!("invalid schema type for Map: {schema:?}");
                Err(Details::EncodeValueAsSchemaError {
                    value_kind: ValueKind::Map,
                    supported_schema: vec![SchemaKind::Map],
                }
                .into())
            }
        }
        Value::Record(value_fields) => {
            if let Schema::Record(RecordSchema {
                ref name,
                fields: ref schema_fields,
                lookup: ref schema_lookup,
                ..
            }) = *schema
            {
                let record_namespace = name.namespace().or(enclosing_namespace);

                let mut lookup = HashMap::new();
                value_fields.iter().for_each(|(name, field)| {
                    lookup.insert(name, field);
                });

                let mut written_bytes = 0;
                for (position, schema_field) in schema_fields.iter().enumerate() {
                    let name = &schema_field.name;
                    // Only use an alias that the schema's lookup table maps to this field, as
                    // `Value::validate` does
                    let value_opt = lookup.get(name).or_else(|| {
                        schema_field
                            .aliases
                            .iter()
                            .filter(|alias| schema_lookup.get(*alias) == Some(&position))
                            .find_map(|alias| lookup.get(alias))
                    });

                    if let Some(value) = value_opt {
                        written_bytes += encode_internal(
                            value,
                            &schema_field.schema,
                            names,
                            record_namespace,
                            writer,
                        )?;
                    } else {
                        return Err(Details::NoEntryInLookupTable(
                            name.clone(),
                            format!("{lookup:?}"),
                        )
                        .into());
                    }
                }
                Ok(written_bytes)
            } else if let Schema::Union(UnionSchema { schemas, .. }) = schema {
                let mut union_buffer: Vec<u8> = Vec::new();
                for (index, schema) in schemas.iter().enumerate() {
                    encode_long(index as i64, &mut union_buffer)?;
                    let encode_res = encode_internal(
                        value,
                        schema,
                        names,
                        enclosing_namespace,
                        &mut union_buffer,
                    );
                    match encode_res {
                        Ok(_) => {
                            return writer
                                .write(union_buffer.as_slice())
                                .map_err(|e| Details::WriteBytes(e).into());
                        }
                        Err(_) => {
                            union_buffer.clear(); //undo any partial encoding
                        }
                    }
                }
                Err(Details::EncodeValueAsSchemaError {
                    value_kind: ValueKind::Record,
                    supported_schema: vec![SchemaKind::Record, SchemaKind::Union],
                }
                .into())
            } else {
                error!("invalid schema type for Record: {schema:?}");
                Err(Details::EncodeValueAsSchemaError {
                    value_kind: ValueKind::Record,
                    supported_schema: vec![SchemaKind::Record, SchemaKind::Union],
                }
                .into())
            }
        }
    }
}

pub fn encode_to_vec(value: &Value, schema: &Schema) -> AvroResult<Vec<u8>> {
    let mut buffer = Vec::new();
    encode(value, schema, &mut buffer)?;
    Ok(buffer)
}

#[cfg(test)]
#[allow(clippy::expect_fun_call)]
pub(crate) mod tests {
    use super::*;
    use crate::error::{Details, Error};
    use apache_avro_test_helper::TestResult;
    use pretty_assertions::assert_eq;
    use uuid::Uuid;

    pub(crate) fn success(value: &Value, schema: &Schema) -> String {
        format!("Value: {value:?}\n should encode with schema:\n{schema:?}")
    }

    #[test]
    fn test_encode_empty_array() {
        let mut buf = Vec::new();
        let empty: Vec<Value> = Vec::new();
        encode(
            &Value::Array(empty.clone()),
            &Schema::array(Schema::Int).build(),
            &mut buf,
        )
        .expect(&success(
            &Value::Array(empty),
            &Schema::array(Schema::Int).build(),
        ));
        assert_eq!(vec![0u8], buf);
    }

    #[test]
    fn test_encode_empty_map() {
        let mut buf = Vec::new();
        let empty: HashMap<String, Value> = HashMap::new();
        encode(
            &Value::Map(empty.clone()),
            &Schema::map(Schema::Int).build(),
            &mut buf,
        )
        .expect(&success(
            &Value::Map(empty),
            &Schema::map(Schema::Int).build(),
        ));
        assert_eq!(vec![0u8], buf);
    }

    #[test]
    fn test_avro_3433_recursive_definition_encode_record() {
        let mut buf = Vec::new();
        let schema = Schema::parse_str(
            r#"
            {
                "type":"record",
                "name":"TestStruct",
                "fields": [
                    {
                        "name":"a",
                        "type":{
                            "type":"record",
                            "name": "Inner",
                            "fields": [ {
                                "name":"z",
                                "type":"int"
                            }]
                        }
                    },
                    {
                        "name":"b",
                        "type":"Inner"
                    }
                ]
            }"#,
        )
        .unwrap();

        let inner_value1 = Value::Record(vec![("z".into(), Value::Int(3))]);
        let inner_value2 = Value::Record(vec![("z".into(), Value::Int(6))]);
        let outer_value =
            Value::Record(vec![("a".into(), inner_value1), ("b".into(), inner_value2)]);
        encode(&outer_value, &schema, &mut buf).expect(&success(&outer_value, &schema));
        assert!(!buf.is_empty());
    }

    #[test]
    fn test_avro_3433_recursive_definition_encode_array() {
        let mut buf = Vec::new();
        let schema = Schema::parse_str(
            r#"
            {
                "type":"record",
                "name":"TestStruct",
                "fields": [
                    {
                        "name":"a",
                        "type":{
                            "type":"array",
                            "items": {
                                "type":"record",
                                "name": "Inner",
                                "fields": [ {
                                    "name":"z",
                                    "type":"int"
                                }]
                            }
                        }
                    },
                    {
                        "name":"b",
                        "type": {
                            "type":"map",
                            "values":"Inner"
                        }
                    }
                ]
            }"#,
        )
        .unwrap();

        let inner_value1 = Value::Record(vec![("z".into(), Value::Int(3))]);
        let inner_value2 = Value::Record(vec![("z".into(), Value::Int(6))]);
        let outer_value = Value::Record(vec![
            ("a".into(), Value::Array(vec![inner_value1])),
            (
                "b".into(),
                Value::Map(vec![("akey".into(), inner_value2)].into_iter().collect()),
            ),
        ]);
        encode(&outer_value, &schema, &mut buf).expect(&success(&outer_value, &schema));
        assert!(!buf.is_empty());
    }

    #[test]
    fn test_avro_3433_recursive_definition_encode_map() {
        let mut buf = Vec::new();
        let schema = Schema::parse_str(
            r#"
            {
                "type":"record",
                "name":"TestStruct",
                "fields": [
                {
                    "name":"a",
                    "type":{
                        "type":"record",
                        "name": "Inner",
                        "fields": [ {
                            "name":"z",
                            "type":"int"
                        }]
                    }
                },
                {
                    "name":"b",
                    "type": {
                        "type":"map",
                        "values":"Inner"
                    }
                }
            ]
        }"#,
        )
        .unwrap();

        let inner_value1 = Value::Record(vec![("z".into(), Value::Int(3))]);
        let inner_value2 = Value::Record(vec![("z".into(), Value::Int(6))]);
        let outer_value = Value::Record(vec![
            ("a".into(), inner_value1),
            (
                "b".into(),
                Value::Map(vec![("akey".into(), inner_value2)].into_iter().collect()),
            ),
        ]);
        encode(&outer_value, &schema, &mut buf).expect(&success(&outer_value, &schema));
        assert!(!buf.is_empty());
    }

    #[test]
    fn test_avro_3433_recursive_definition_encode_record_wrapper() {
        let mut buf = Vec::new();
        let schema = Schema::parse_str(
            r#"
        {
            "type":"record",
            "name":"TestStruct",
            "fields": [
                {
                    "name":"a",
                    "type":{
                        "type":"record",
                        "name": "Inner",
                        "fields": [ {
                            "name":"z",
                            "type":"int"
                        }]
                    }
                },
                {
                    "name":"b",
                    "type": {
                        "type":"record",
                        "name": "InnerWrapper",
                        "fields": [ {
                            "name":"j",
                            "type":"Inner"
                        }]
                    }
                }
            ]
        }"#,
        )
        .unwrap();

        let inner_value1 = Value::Record(vec![("z".into(), Value::Int(3))]);
        let inner_value2 = Value::Record(vec![(
            "j".into(),
            Value::Record(vec![("z".into(), Value::Int(6))]),
        )]);
        let outer_value =
            Value::Record(vec![("a".into(), inner_value1), ("b".into(), inner_value2)]);
        encode(&outer_value, &schema, &mut buf).expect(&success(&outer_value, &schema));
        assert!(!buf.is_empty());
    }

    #[test]
    fn test_avro_3433_recursive_definition_encode_map_and_array() {
        let mut buf = Vec::new();
        let schema = Schema::parse_str(
            r#"
        {
            "type":"record",
            "name":"TestStruct",
            "fields": [
                {
                    "name":"a",
                    "type":{
                        "type":"map",
                        "values": {
                            "type":"record",
                            "name": "Inner",
                            "fields": [ {
                                "name":"z",
                                "type":"int"
                            }]
                        }
                    }
                },
                {
                    "name":"b",
                    "type": {
                        "type":"array",
                        "items":"Inner"
                    }
                }
            ]
        }"#,
        )
        .unwrap();

        let inner_value1 = Value::Record(vec![("z".into(), Value::Int(3))]);
        let inner_value2 = Value::Record(vec![("z".into(), Value::Int(6))]);
        let outer_value = Value::Record(vec![
            (
                "a".into(),
                Value::Map(vec![("akey".into(), inner_value2)].into_iter().collect()),
            ),
            ("b".into(), Value::Array(vec![inner_value1])),
        ]);
        encode(&outer_value, &schema, &mut buf).expect(&success(&outer_value, &schema));
        assert!(!buf.is_empty());
    }

    #[test]
    fn test_avro_3433_recursive_definition_encode_union() {
        let mut buf = Vec::new();
        let schema = Schema::parse_str(
            r#"
        {
            "type":"record",
            "name":"TestStruct",
            "fields": [
                {
                    "name":"a",
                    "type":["null", {
                        "type":"record",
                        "name": "Inner",
                        "fields": [ {
                            "name":"z",
                            "type":"int"
                        }]
                    }]
                },
                {
                    "name":"b",
                    "type":"Inner"
                }
            ]
        }"#,
        )
        .unwrap();

        let inner_value1 = Value::Record(vec![("z".into(), Value::Int(3))]);
        let inner_value2 = Value::Record(vec![("z".into(), Value::Int(6))]);
        let outer_value1 = Value::Record(vec![
            ("a".into(), Value::Union(1, Box::new(inner_value1))),
            ("b".into(), inner_value2.clone()),
        ]);
        encode(&outer_value1, &schema, &mut buf).expect(&success(&outer_value1, &schema));
        assert!(!buf.is_empty());

        buf.drain(..);
        let outer_value2 = Value::Record(vec![
            ("a".into(), Value::Union(0, Box::new(Value::Null))),
            ("b".into(), inner_value2),
        ]);
        encode(&outer_value2, &schema, &mut buf).expect(&success(&outer_value1, &schema));
        assert!(!buf.is_empty());
    }

    #[test]
    fn test_avro_3448_proper_multi_level_encoding_outer_namespace() {
        let schema = r#"
        {
          "name": "record_name",
          "namespace": "space",
          "type": "record",
          "fields": [
            {
              "name": "outer_field_1",
              "type": [
                        "null",
                        {
                            "type": "record",
                            "name": "middle_record_name",
                            "fields":[
                                {
                                    "name":"middle_field_1",
                                    "type":[
                                        "null",
                                        {
                                            "type":"record",
                                            "name":"inner_record_name",
                                            "fields":[
                                                {
                                                    "name":"inner_field_1",
                                                    "type":"double"
                                                }
                                            ]
                                        }
                                    ]
                                }
                            ]
                        }
                    ]
            },
            {
                "name": "outer_field_2",
                "type" : "space.inner_record_name"
            }
          ]
        }
        "#;
        let schema = Schema::parse_str(schema).unwrap();
        let inner_record = Value::Record(vec![("inner_field_1".into(), Value::Double(5.4))]);
        let middle_record_variation_1 = Value::Record(vec![(
            "middle_field_1".into(),
            Value::Union(0, Box::new(Value::Null)),
        )]);
        let middle_record_variation_2 = Value::Record(vec![(
            "middle_field_1".into(),
            Value::Union(1, Box::new(inner_record.clone())),
        )]);
        let outer_record_variation_1 = Value::Record(vec![
            (
                "outer_field_1".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            ("outer_field_2".into(), inner_record.clone()),
        ]);
        let outer_record_variation_2 = Value::Record(vec![
            (
                "outer_field_1".into(),
                Value::Union(1, Box::new(middle_record_variation_1)),
            ),
            ("outer_field_2".into(), inner_record.clone()),
        ]);
        let outer_record_variation_3 = Value::Record(vec![
            (
                "outer_field_1".into(),
                Value::Union(1, Box::new(middle_record_variation_2)),
            ),
            ("outer_field_2".into(), inner_record),
        ]);

        let mut buf = Vec::new();
        encode(&outer_record_variation_1, &schema, &mut buf)
            .expect(&success(&outer_record_variation_1, &schema));
        assert!(!buf.is_empty());
        buf.drain(..);
        encode(&outer_record_variation_2, &schema, &mut buf)
            .expect(&success(&outer_record_variation_2, &schema));
        assert!(!buf.is_empty());
        buf.drain(..);
        encode(&outer_record_variation_3, &schema, &mut buf)
            .expect(&success(&outer_record_variation_3, &schema));
        assert!(!buf.is_empty());
    }

    #[test]
    fn test_avro_3448_proper_multi_level_encoding_middle_namespace() {
        let schema = r#"
        {
          "name": "record_name",
          "namespace": "space",
          "type": "record",
          "fields": [
            {
              "name": "outer_field_1",
              "type": [
                        "null",
                        {
                            "type": "record",
                            "name": "middle_record_name",
                            "namespace":"middle_namespace",
                            "fields":[
                                {
                                    "name":"middle_field_1",
                                    "type":[
                                        "null",
                                        {
                                            "type":"record",
                                            "name":"inner_record_name",
                                            "fields":[
                                                {
                                                    "name":"inner_field_1",
                                                    "type":"double"
                                                }
                                            ]
                                        }
                                    ]
                                }
                            ]
                        }
                    ]
            },
            {
                "name": "outer_field_2",
                "type" : "middle_namespace.inner_record_name"
            }
          ]
        }
        "#;
        let schema = Schema::parse_str(schema).unwrap();
        let inner_record = Value::Record(vec![("inner_field_1".into(), Value::Double(5.4))]);
        let middle_record_variation_1 = Value::Record(vec![(
            "middle_field_1".into(),
            Value::Union(0, Box::new(Value::Null)),
        )]);
        let middle_record_variation_2 = Value::Record(vec![(
            "middle_field_1".into(),
            Value::Union(1, Box::new(inner_record.clone())),
        )]);
        let outer_record_variation_1 = Value::Record(vec![
            (
                "outer_field_1".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            ("outer_field_2".into(), inner_record.clone()),
        ]);
        let outer_record_variation_2 = Value::Record(vec![
            (
                "outer_field_1".into(),
                Value::Union(1, Box::new(middle_record_variation_1)),
            ),
            ("outer_field_2".into(), inner_record.clone()),
        ]);
        let outer_record_variation_3 = Value::Record(vec![
            (
                "outer_field_1".into(),
                Value::Union(1, Box::new(middle_record_variation_2)),
            ),
            ("outer_field_2".into(), inner_record),
        ]);

        let mut buf = Vec::new();
        encode(&outer_record_variation_1, &schema, &mut buf)
            .expect(&success(&outer_record_variation_1, &schema));
        assert!(!buf.is_empty());
        buf.drain(..);
        encode(&outer_record_variation_2, &schema, &mut buf)
            .expect(&success(&outer_record_variation_2, &schema));
        assert!(!buf.is_empty());
        buf.drain(..);
        encode(&outer_record_variation_3, &schema, &mut buf)
            .expect(&success(&outer_record_variation_3, &schema));
        assert!(!buf.is_empty());
    }

    #[test]
    fn test_avro_3448_proper_multi_level_encoding_inner_namespace() {
        let schema = r#"
        {
          "name": "record_name",
          "namespace": "space",
          "type": "record",
          "fields": [
            {
              "name": "outer_field_1",
              "type": [
                        "null",
                        {
                            "type": "record",
                            "name": "middle_record_name",
                            "namespace":"middle_namespace",
                            "fields":[
                                {
                                    "name":"middle_field_1",
                                    "type":[
                                        "null",
                                        {
                                            "type":"record",
                                            "name":"inner_record_name",
                                            "namespace":"inner_namespace",
                                            "fields":[
                                                {
                                                    "name":"inner_field_1",
                                                    "type":"double"
                                                }
                                            ]
                                        }
                                    ]
                                }
                            ]
                        }
                    ]
            },
            {
                "name": "outer_field_2",
                "type" : "inner_namespace.inner_record_name"
            }
          ]
        }
        "#;
        let schema = Schema::parse_str(schema).unwrap();
        let inner_record = Value::Record(vec![("inner_field_1".into(), Value::Double(5.4))]);
        let middle_record_variation_1 = Value::Record(vec![(
            "middle_field_1".into(),
            Value::Union(0, Box::new(Value::Null)),
        )]);
        let middle_record_variation_2 = Value::Record(vec![(
            "middle_field_1".into(),
            Value::Union(1, Box::new(inner_record.clone())),
        )]);
        let outer_record_variation_1 = Value::Record(vec![
            (
                "outer_field_1".into(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            ("outer_field_2".into(), inner_record.clone()),
        ]);
        let outer_record_variation_2 = Value::Record(vec![
            (
                "outer_field_1".into(),
                Value::Union(1, Box::new(middle_record_variation_1)),
            ),
            ("outer_field_2".into(), inner_record.clone()),
        ]);
        let outer_record_variation_3 = Value::Record(vec![
            (
                "outer_field_1".into(),
                Value::Union(1, Box::new(middle_record_variation_2)),
            ),
            ("outer_field_2".into(), inner_record),
        ]);

        let mut buf = Vec::new();
        encode(&outer_record_variation_1, &schema, &mut buf)
            .expect(&success(&outer_record_variation_1, &schema));
        assert!(!buf.is_empty());
        buf.drain(..);
        encode(&outer_record_variation_2, &schema, &mut buf)
            .expect(&success(&outer_record_variation_2, &schema));
        assert!(!buf.is_empty());
        buf.drain(..);
        encode(&outer_record_variation_3, &schema, &mut buf)
            .expect(&success(&outer_record_variation_3, &schema));
        assert!(!buf.is_empty());
    }

    #[test]
    fn test_avro_3585_encode_uuids() {
        let value = Value::String(String::from("00000000-0000-0000-0000-000000000000"));
        let schema = Schema::Uuid(UuidSchema::String);
        let mut buffer = Vec::new();
        let encoded = encode(&value, &schema, &mut buffer);
        assert!(encoded.is_ok());
        assert!(!buffer.is_empty());
    }

    #[test]
    fn avro_3926_encode_decode_uuid_to_fixed_wrong_schema_size() -> TestResult {
        let schema = Schema::Fixed(FixedSchema {
            size: 15,
            name: "uuid".try_into()?,
            aliases: None,
            doc: None,
            attributes: Default::default(),
        });
        let value = Value::Uuid(Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000")?);

        let mut buffer = Vec::new();
        match encode(&value, &schema, &mut buffer).map_err(Error::into_details) {
            Err(Details::ConvertFixedToUuid(actual)) => {
                assert_eq!(actual, 15);
            }
            _ => panic!("Expected Details::ConvertFixedToUuid"),
        }

        Ok(())
    }

    #[test]
    fn avro_rs_706_encode_float_with_schema_double() -> TestResult {
        let schema = Schema::Double;
        let value = Value::Float(0.1);

        value.validate(&schema)?;

        let encoded = encode_to_vec(&value, &schema)?;
        assert_eq!(encoded, &[0x0, 0x0, 0x0, 0xA0, 0x99, 0x99, 0xB9, 0x3F]);

        Ok(())
    }

    #[test]
    fn avro_rs_752_encode_record_with_field_alias_shared_by_fields() -> TestResult {
        let schema = Schema::parse_str(
            r#"{
            "type": "record",
            "name": "R",
            "fields": [
                {"name": "a", "type": "string", "aliases": ["z"]},
                {"name": "b", "type": "int", "aliases": ["z"]}
            ]
        }"#,
        )?;
        let value = Value::Record(vec![
            ("z".to_string(), Value::Int(1)),
            ("b".to_string(), Value::Int(2)),
        ]);

        assert!(value.validate(&schema).is_err());
        match encode_to_vec(&value, &schema).map_err(Error::into_details) {
            Err(Details::NoEntryInLookupTable(name, _)) => assert_eq!(name, "a"),
            other => {
                return Err(
                    format!("Expected Details::NoEntryInLookupTable, got {other:?}").into(),
                );
            }
        }

        Ok(())
    }

    #[test]
    fn avro_rs_752_validate_record_with_field_alias_equal_to_another_field_name() -> TestResult {
        let schema = Schema::parse_str(
            r#"{
            "type": "record",
            "name": "R",
            "fields": [
                {"name": "x", "type": {"type": "fixed", "name": "F2", "size": 2}},
                {"name": "y", "type": {"type": "fixed", "name": "F4", "size": 4}, "aliases": ["x"]}
            ]
        }"#,
        )?;
        let value = Value::Record(vec![
            ("x".to_string(), Value::Fixed(4, vec![1, 2, 3, 4])),
            ("y".to_string(), Value::Fixed(4, vec![3, 4, 5, 6])),
        ]);

        assert!(value.validate(&schema).is_err());

        Ok(())
    }

    #[test]
    fn avro_rs_752_encode_record_with_field_alias_equal_to_another_field_name() -> TestResult {
        let schema = Schema::parse_str(
            r#"{
            "type": "record",
            "name": "R",
            "fields": [
                {"name": "x", "type": ["null", "string"]},
                {"name": "y", "type": ["null", "string"], "aliases": ["x"]}
            ]
        }"#,
        )?;
        let value = Value::Record(vec![(
            "x".to_string(),
            Value::Union(1, Box::new(Value::String("s".to_string()))),
        )]);

        match encode_to_vec(&value, &schema).map_err(Error::into_details) {
            Err(Details::NoEntryInLookupTable(name, _)) => assert_eq!(name, "y"),
            other => {
                return Err(
                    format!("Expected Details::NoEntryInLookupTable, got {other:?}").into(),
                );
            }
        }

        Ok(())
    }

    #[test]
    fn avro_rs_772_encode_union_out_of_bounds_index_returns_error() -> TestResult {
        let schema = Schema::parse_str(r#"["null", "int"]"#)?;
        let value = Value::Union(2, Box::new(Value::Int(42)));
        assert!(matches!(
            encode_to_vec(&value, &schema).map_err(Error::into_details),
            Err(Details::GetUnionVariant {
                index: 2,
                num_variants: 2
            })
        ));

        let record_union = Schema::parse_str(
            r#"[
                {"type": "record", "name": "A", "fields": [{"name": "f", "type": ["null", "int"]}]},
                {"type": "record", "name": "B", "fields": [{"name": "f", "type": ["null", "string", "int"]}]}
            ]"#,
        )?;
        let record = Value::Record(vec![(
            "f".into(),
            Value::Union(2, Box::new(Value::Int(42))),
        )]);
        record.validate(&record_union)?;
        let raw = encode_to_vec(&record, &record_union)?;
        assert_eq!(
            crate::decode::decode(&record_union, &mut &raw[..])?,
            Value::Union(1, Box::new(record))
        );

        Ok(())
    }
}
