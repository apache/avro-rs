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

//! Reading a logical type with a reader schema that only has the underlying type.

use apache_avro::{
    BigDecimal, Days, Decimal, Duration, Error, Millis, Months, Reader, Schema, Writer, from_value,
    types::Value,
};
use apache_avro_test_helper::TestResult;
use pretty_assertions::assert_eq;
use serde::Deserialize;
use std::{collections::HashMap, str::FromStr};
use uuid::Uuid;

const UUID: &str = "550e8400-e29b-41d4-a716-446655440000";
const UUID_FIXED: &str = r#"{"type": "fixed", "name": "F", "size": 16, "logicalType": "uuid"}"#;
const DURATION: &str = r#"{"type": "fixed", "name": "F", "size": 12, "logicalType": "duration"}"#;
const DECIMAL: &str = r#"{"type": "bytes", "logicalType": "decimal", "precision": 10, "scale": 2}"#;
const DECIMAL_FIXED: &str = r#"{"type": "fixed", "name": "F", "size": 6,
    "logicalType": "decimal", "precision": 10, "scale": 2}"#;

fn logical(base: &str, logical_type: &str) -> String {
    format!(r#"{{"type": "{base}", "logicalType": "{logical_type}"}}"#)
}

fn fixed(size: usize) -> String {
    format!(r#"{{"type": "fixed", "name": "F", "size": {size}}}"#)
}

/// A record with one field.
fn record(field: &str) -> Result<Schema, Error> {
    Schema::parse_str(&format!(
        r#"{{"type": "record", "name": "R", "fields": [{{"name": "f", "type": {field}}}]}}"#
    ))
}

/// Write `value` with the writer schema and read it back with the reader schema, both are the type
/// of a record field.
fn write_and_read(writer: &str, value: Value, reader: &str) -> Result<Result<Value, Error>, Error> {
    let (writer_schema, reader_schema) = (record(writer)?, record(reader)?);
    let mut writer = Writer::new(&writer_schema, Vec::new())?;
    writer.append_value(Value::Record(vec![("f".into(), value)]))?;
    let file = writer.into_inner()?;

    let mut reader = Reader::builder(&file[..])
        .reader_schema(&reader_schema)
        .build()?;
    Ok(reader.next().unwrap().map(|value| match value {
        Value::Record(mut fields) => fields.remove(0).1,
        other => panic!("Expected a record, got {other:?}"),
    }))
}

fn assert_reads(writer: &str, value: Value, reader: &str, expected: &Value) -> TestResult {
    let actual = write_and_read(writer, value, reader)?
        .unwrap_or_else(|e| panic!("{writer} -> {reader}: {e}"));
    assert_eq!(&actual, expected, "{writer} -> {reader}");
    Ok(())
}

fn assert_fails(writer: &str, value: Value, reader: &str, expected: &str) -> TestResult {
    let error = write_and_read(writer, value, reader)?.expect_err(&format!("{writer} -> {reader}"));
    assert_eq!(error.to_string(), expected, "{writer} -> {reader}");
    Ok(())
}

#[test]
fn avro_rs_810_read_int_logical_types_as_number() -> TestResult {
    for (logical_type, value) in [
        ("date", Value::Date(-19000)),
        ("time-millis", Value::TimeMillis(-19000)),
    ] {
        let writer = logical("int", logical_type);
        for (reader, expected) in [
            (r#""int""#, Value::Int(-19000)),
            (r#""long""#, Value::Long(-19000)),
            (r#""float""#, Value::Float(-19000.0)),
            (r#""double""#, Value::Double(-19000.0)),
        ] {
            assert_reads(&writer, value.clone(), reader, &expected)?;
        }
    }
    Ok(())
}

#[test]
fn avro_rs_810_read_long_logical_types_as_number() -> TestResult {
    let n = 1_577_836_800_000;
    for (logical_type, value) in [
        ("time-micros", Value::TimeMicros(n)),
        ("timestamp-millis", Value::TimestampMillis(n)),
        ("timestamp-micros", Value::TimestampMicros(n)),
        ("timestamp-nanos", Value::TimestampNanos(n)),
        ("local-timestamp-millis", Value::LocalTimestampMillis(n)),
        ("local-timestamp-micros", Value::LocalTimestampMicros(n)),
        ("local-timestamp-nanos", Value::LocalTimestampNanos(n)),
    ] {
        let writer = logical("long", logical_type);
        for (reader, expected) in [
            (r#""long""#, Value::Long(n)),
            (r#""float""#, Value::Float(n as f32)),
            (r#""double""#, Value::Double(n as f64)),
        ] {
            assert_reads(&writer, value.clone(), reader, &expected)?;
        }
    }
    Ok(())
}

#[test]
fn avro_rs_810_read_decimal_as_bytes_or_fixed() -> TestResult {
    // The leading bytes are only padding, but they are in the file so they have to stay.
    for bytes in [
        vec![0x04, 0xd2],
        vec![0x00, 0x00, 0x04, 0xd2],
        vec![0xff, 0xff, 0xfb, 0x2e],
        vec![0x00],
    ] {
        let value = Value::Decimal(Decimal::new(&bytes)?);
        assert_reads(DECIMAL, value, r#""bytes""#, &Value::Bytes(bytes))?;
    }

    for (bytes, expected) in [
        (vec![0x04, 0xd2], vec![0x00, 0x00, 0x00, 0x00, 0x04, 0xd2]),
        (vec![0xfb, 0x2e], vec![0xff, 0xff, 0xff, 0xff, 0xfb, 0x2e]),
    ] {
        let value = Value::Decimal(Decimal::new(&bytes)?);
        assert_reads(DECIMAL_FIXED, value, &fixed(6), &Value::Fixed(6, expected))?;
    }

    // `bytes` can be promoted to `string`, if it's valid UTF-8
    let value = Value::Decimal(Decimal::new(b"12")?);
    assert_reads(DECIMAL, value, r#""string""#, &Value::String("12".into()))
}

#[test]
fn avro_rs_810_read_big_decimal_as_bytes() -> TestResult {
    let writer = logical("bytes", "big-decimal");
    // The length and bytes of the unscaled value, and then the scale
    for (number, bytes) in [
        ("12.34", vec![4, 0x04, 0xd2, 4]),
        ("-12.34", vec![4, 0xfb, 0x2e, 4]),
        ("1.00", vec![2, 0x64, 4]),
    ] {
        let value = Value::BigDecimal(BigDecimal::from_str(number)?);
        assert_reads(&writer, value, r#""bytes""#, &Value::Bytes(bytes))?;
    }
    Ok(())
}

#[test]
fn avro_rs_810_read_duration_as_fixed() -> TestResult {
    let value = Value::Duration(Duration::new(
        Months::new(1),
        Days::new(0x0203),
        Millis::new(0x0405_0607),
    ));
    let bytes = vec![1, 0, 0, 0, 3, 2, 0, 0, 7, 6, 5, 4];
    assert_reads(DURATION, value, &fixed(12), &Value::Fixed(12, bytes))
}

#[test]
fn avro_rs_810_read_uuid_as_string_bytes_or_fixed() -> TestResult {
    let uuid = Uuid::from_str(UUID)?;
    let bytes = uuid.as_bytes().to_vec();
    for (writer, reader, expected) in [
        (
            logical("string", "uuid"),
            r#""string""#.to_string(),
            Value::String(UUID.into()),
        ),
        (
            logical("bytes", "uuid"),
            r#""bytes""#.to_string(),
            Value::Bytes(bytes.clone()),
        ),
        (UUID_FIXED.into(), fixed(16), Value::Fixed(16, bytes)),
    ] {
        assert_reads(&writer, Value::Uuid(uuid), &reader, &expected)?;
    }
    Ok(())
}

#[test]
fn avro_rs_810_read_nested_logical_types_as_plain_types() -> TestResult {
    let date = logical("int", "date");
    let value = Value::Date(7);

    for reader in ["int", "long"] {
        let plain = |n: i32| match reader {
            "int" => Value::Int(n),
            _ => Value::Long(n.into()),
        };
        assert_reads(
            &format!(r#"{{"type": "array", "items": {date}}}"#),
            Value::Array(vec![value.clone()]),
            &format!(r#"{{"type": "array", "items": "{reader}"}}"#),
            &Value::Array(vec![plain(7)]),
        )?;
        assert_reads(
            &format!(r#"{{"type": "map", "values": {date}}}"#),
            Value::Map(HashMap::from([("k".to_string(), value.clone())])),
            &format!(r#"{{"type": "map", "values": "{reader}"}}"#),
            &Value::Map(HashMap::from([("k".to_string(), plain(7))])),
        )?;
        assert_reads(
            &format!(r#"["null", {date}]"#),
            Value::Union(1, Box::new(value.clone())),
            &format!(r#"["null", "{reader}"]"#),
            &Value::Union(1, Box::new(plain(7))),
        )?;
        // Only one of the two is a union
        assert_reads(
            &format!(r#"["null", {date}]"#),
            Value::Union(1, Box::new(value.clone())),
            &format!(r#""{reader}""#),
            &plain(7),
        )?;
        assert_reads(
            &date,
            value.clone(),
            &format!(r#"["null", "{reader}"]"#),
            &Value::Union(1, Box::new(plain(7))),
        )?;
        // The new field is filled with its default
        let inner =
            |fields: &str| format!(r#"{{"type": "record", "name": "I", "fields": [{fields}]}}"#);
        assert_reads(
            &inner(&format!(r#"{{"name": "a", "type": {date}}}"#)),
            Value::Record(vec![("a".into(), value.clone())]),
            &inner(&format!(
                r#"{{"name": "a", "type": "{reader}"}}, {{"name": "b", "type": "{reader}", "default": 3}}"#
            )),
            &Value::Record(vec![("a".into(), plain(7)), ("b".into(), plain(3))]),
        )?;
    }
    Ok(())
}

/// If a union has both the logical type and the plain type, the value has to keep the logical type.
#[test]
fn avro_rs_810_union_prefers_the_logical_type() -> TestResult {
    let plain = |size: usize| format!(r#"{{"type": "fixed", "name": "P", "size": {size}}}"#);
    let record = |name: &str, field: &str| {
        format!(
            r#"{{"type": "record", "name": "{name}", "fields": [{{"name": "t", "type": {field}}}]}}"#
        )
    };
    let decimal = Value::Decimal(Decimal::new([0, 0, 0, 0, 4, 0xd2])?);
    let big_decimal = Value::BigDecimal(BigDecimal::from_str("1.00")?);
    let uuid = Value::Uuid(Uuid::from_str(UUID)?);
    let duration = Value::Duration(Duration::new(Months::new(1), Days::new(2), Millis::new(3)));
    let timestamp = Value::Record(vec![("t".into(), Value::TimestampMillis(5))]);

    for (first, second, value) in [
        (plain(6), DECIMAL_FIXED.into(), decimal.clone()),
        (r#""bytes""#.into(), DECIMAL_FIXED.into(), decimal),
        (plain(16), UUID_FIXED.into(), uuid.clone()),
        (r#""string""#.into(), UUID_FIXED.into(), uuid.clone()),
        (
            r#""bytes""#.into(),
            logical("bytes", "big-decimal"),
            big_decimal.clone(),
        ),
        (
            r#""string""#.into(),
            logical("bytes", "big-decimal"),
            big_decimal,
        ),
        (r#""string""#.into(), logical("bytes", "uuid"), uuid.clone()),
        (logical("bytes", "uuid"), logical("string", "uuid"), uuid),
        (plain(12), DURATION.into(), duration),
        (
            record("A", r#""long""#),
            record("B", &logical("long", "timestamp-millis")),
            timestamp,
        ),
    ] {
        let union = format!("[{first}, {second}]");
        // Nothing is resolved if both schemas are the same, so the reader has one more type
        let reader = format!(r#"[{first}, {second}, "boolean"]"#);
        let value = Value::Union(1, Box::new(value));
        assert_reads(&union, value.clone(), &reader, &value)?;
    }
    Ok(())
}

#[test]
fn avro_rs_810_deserialize_plain_types() -> TestResult {
    #[derive(Debug, PartialEq, Deserialize)]
    struct Plain {
        date: i64,
        timestamp: Option<i64>,
        uuid: String,
    }

    let writer_schema = Schema::parse_str(
        r#"{"type": "record", "name": "R", "fields": [
            {"name": "date", "type": {"type": "int", "logicalType": "date"}},
            {"name": "timestamp", "type": {"type": "long", "logicalType": "timestamp-millis"}},
            {"name": "uuid", "type": {"type": "string", "logicalType": "uuid"}}
        ]}"#,
    )?;
    let reader_schema = Schema::parse_str(
        r#"{"type": "record", "name": "R", "fields": [
            {"name": "date", "type": "long"},
            {"name": "timestamp", "type": ["null", "long"]},
            {"name": "uuid", "type": "string"}
        ]}"#,
    )?;
    let mut writer = Writer::new(&writer_schema, Vec::new())?;
    writer.append_value(Value::Record(vec![
        ("date".into(), Value::Date(1)),
        ("timestamp".into(), Value::TimestampMillis(2)),
        ("uuid".into(), Value::Uuid(Uuid::from_str(UUID)?)),
    ]))?;
    let file = writer.into_inner()?;

    let mut reader = Reader::builder(&file[..])
        .reader_schema(&reader_schema)
        .build()?;
    assert_eq!(
        from_value::<Plain>(&reader.next().unwrap()?)?,
        Plain {
            date: 1,
            timestamp: Some(2),
            uuid: UUID.into(),
        }
    );
    Ok(())
}

#[test]
fn avro_rs_810_wrong_types_still_fail() -> TestResult {
    let uuid = Value::Uuid(Uuid::from_str(UUID)?);
    let decimal = Value::Decimal(Decimal::new([4, 0xd2])?);
    let duration = Value::Duration(Duration::new(Months::new(1), Days::new(2), Millis::new(3)));
    let timestamp_millis = logical("long", "timestamp-millis");

    // A `long` can't be promoted to an `int`, even if the number fits
    assert_fails(
        &timestamp_millis,
        Value::TimestampMillis(5),
        r#""int""#,
        "Expected Value::Int, got: TimestampMillis(5)",
    )?;
    assert_fails(
        &timestamp_millis,
        Value::TimestampMillis(5),
        &logical("long", "timestamp-micros"),
        "Expected Value::TimestampMicros, Value::Long or Value::Int, got: TimestampMillis(5)",
    )?;
    assert_fails(
        &timestamp_millis,
        Value::TimestampMillis(5),
        r#""string""#,
        "Expected Value::String, Value::Bytes or Value::Fixed, got: TimestampMillis(5)",
    )?;
    for (writer, value, size, actual) in [
        (DECIMAL_FIXED, decimal, 7, 6),
        (DURATION, duration.clone(), 13, 12),
        (UUID_FIXED, uuid, 15, 16),
    ] {
        assert_fails(
            writer,
            value,
            &fixed(size),
            &format!("Fixed size mismatch, expected: {size}, got: {actual}"),
        )?;
    }
    assert!(write_and_read(DURATION, duration, r#""bytes""#)?.is_err());
    // Not valid UTF-8
    let value = Value::Decimal(Decimal::new([0xff])?);
    assert!(write_and_read(DECIMAL, value, r#""string""#)?.is_err());
    Ok(())
}
