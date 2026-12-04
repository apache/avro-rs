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

//! Writing the [Avro JSON encoding].
//!
//! The encoding follows the specification and, where the specification leaves room, the Java
//! implementation:
//!
//! - A union value is `null` for the `null` branch, otherwise an object with one entry whose key
//!   is the full name of a named type or the name of any other type.
//! - `bytes` and `fixed` are strings that map every byte to the code point of the same value.
//! - `NaN`, `Infinity` and `-Infinity` are written as these strings.
//! - Logical types are written in the form of the type they annotate.
//!
//! A Rust type maps to a schema in the same way as for [`GenericDatumWriter`], only the output
//! differs.
//!
//! ```
//! # use apache_avro::{json, Schema};
//! # use serde::Serialize;
//! #[derive(Serialize)]
//! struct Reading {
//!     sensor: String,
//!     value: Option<f64>,
//! }
//!
//! let schema = Schema::parse_str(r#"{"type": "record", "name": "Reading", "fields": [
//!     {"name": "sensor", "type": "string"},
//!     {"name": "value", "type": ["null", "double"]}
//! ]}"#)?;
//! let reading = Reading { sensor: "a".to_string(), value: Some(1.5) };
//! assert_eq!(json::to_string(&schema, &reading)?, r#"{"sensor":"a","value":{"double":1.5}}"#);
//! # Ok::<(), apache_avro::Error>(())
//! ```
//!
//! [Avro JSON encoding]: https://avro.apache.org/docs/++version++/specification/#json-encoding

mod encoding;

use std::{io::Write, marker::PhantomData};

use serde::Serialize;

use crate::{
    AvroResult, Schema,
    error::Details,
    serde::ser_schema::{Config, SchemaAwareSerializer},
    writer::datum::GenericDatumWriter,
};

pub(crate) use encoding::Json;

/// Writes values in the Avro JSON encoding.
///
/// Create it with [`JsonWriter::new`], or from a [`GenericDatumWriter`] to use named types from
/// other schemata or a different `human_readable` setting. Block sizes of the
/// [`GenericDatumWriter`] do not apply, the JSON encoding has no blocks.
pub struct JsonWriter<'s> {
    datum_writer: GenericDatumWriter<'s>,
}

impl<'s> JsonWriter<'s> {
    /// Create a writer for `schema`.
    pub fn new(schema: &'s Schema) -> AvroResult<Self> {
        Ok(GenericDatumWriter::builder(schema).build()?.into())
    }

    /// Write `value` in the Avro JSON encoding.
    ///
    /// Several values are written without a separator in between, for JSON Lines write a newline
    /// after each value. When an error is returned, part of the value may already be written.
    ///
    /// Returns the number of bytes written.
    pub fn write_ser<W: Write, T: Serialize + ?Sized>(
        &self,
        writer: &mut W,
        value: &T,
    ) -> AvroResult<usize> {
        let config = Config {
            names: self.datum_writer.names(),
            target_block_size: None,
            human_readable: self.datum_writer.human_readable(),
            encoding: PhantomData::<Json>,
        };
        value.serialize(SchemaAwareSerializer::new(
            writer,
            self.datum_writer.schema(),
            config,
        )?)
    }
}

impl<'s> From<GenericDatumWriter<'s>> for JsonWriter<'s> {
    fn from(datum_writer: GenericDatumWriter<'s>) -> Self {
        Self { datum_writer }
    }
}

/// Write `value` in the Avro JSON encoding.
///
/// Use a [`JsonWriter`] to write several values with the same schema.
pub fn to_writer<W: Write, T: Serialize + ?Sized>(
    mut writer: W,
    schema: &Schema,
    value: &T,
) -> AvroResult<()> {
    JsonWriter::new(schema)?.write_ser(&mut writer, value)?;
    Ok(())
}

/// Write `value` in the Avro JSON encoding to a [`Vec`].
pub fn to_vec<T: Serialize + ?Sized>(schema: &Schema, value: &T) -> AvroResult<Vec<u8>> {
    let mut json = Vec::new();
    to_writer(&mut json, schema, value)?;
    Ok(json)
}

/// Write `value` in the Avro JSON encoding to a [`String`].
pub fn to_string<T: Serialize + ?Sized>(schema: &Schema, value: &T) -> AvroResult<String> {
    String::from_utf8(to_vec(schema, value)?).map_err(|e| Details::ConvertToUtf8(e).into())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use apache_avro_test_helper::TestResult;
    use pretty_assertions::assert_eq;

    use super::*;

    #[test]
    fn avro_rs_518_primitives() -> TestResult {
        #[derive(Serialize)]
        struct Primitives {
            n: (),
            b: bool,
            i: i32,
            l: i64,
            f: f32,
            d: f64,
            s: String,
        }
        let schema = Schema::parse_str(
            r#"{"type": "record", "name": "Primitives", "fields": [
                {"name": "n", "type": "null"},
                {"name": "b", "type": "boolean"},
                {"name": "i", "type": "int"},
                {"name": "l", "type": "long"},
                {"name": "f", "type": "float"},
                {"name": "d", "type": "double"},
                {"name": "s", "type": "string"}
            ]}"#,
        )?;
        let value = Primitives {
            n: (),
            b: true,
            i: -3,
            l: 1 << 40,
            f: 1.5,
            d: -0.25,
            s: "a\"\n€".to_string(),
        };
        assert_eq!(
            to_string(&schema, &value)?,
            r#"{"n":null,"b":true,"i":-3,"l":1099511627776,"f":1.5,"d":-0.25,"s":"a\"\n€"}"#
        );
        Ok(())
    }

    #[test]
    fn avro_rs_518_non_finite_floats_are_strings() -> TestResult {
        let doubles = Schema::parse_str(r#"{"type": "array", "items": "double"}"#)?;
        assert_eq!(
            to_string(
                &doubles,
                &vec![f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 2.5]
            )?,
            r#"["NaN","Infinity","-Infinity",2.5]"#
        );
        let floats = Schema::parse_str(r#"{"type": "array", "items": "float"}"#)?;
        assert_eq!(to_string(&floats, &vec![f32::NAN, 0.1])?, r#"["NaN",0.1]"#);
        Ok(())
    }

    #[test]
    fn avro_rs_518_bytes_and_fixed_are_code_points() -> TestResult {
        #[derive(Serialize)]
        struct Binary {
            #[serde(with = "crate::serde::bytes")]
            b: Vec<u8>,
            #[serde(with = "crate::serde::fixed")]
            f: [u8; 2],
        }
        let schema = Schema::parse_str(
            r#"{"type": "record", "name": "Binary", "fields": [
                {"name": "b", "type": "bytes"},
                {"name": "f", "type": {"type": "fixed", "name": "F", "size": 2}}
            ]}"#,
        )?;
        let value = Binary {
            b: (0..=255).collect(),
            f: [0x01, 0xff],
        };
        let json: serde_json::Value = serde_json::from_str(&to_string(&schema, &value)?)?;
        let code_points: Vec<u32> = json["b"]
            .as_str()
            .expect("bytes are a string")
            .chars()
            .map(u32::from)
            .collect();
        assert_eq!(code_points, (0..=255).collect::<Vec<u32>>());
        assert_eq!(json["f"], "\u{1}\u{ff}");
        Ok(())
    }

    #[test]
    fn avro_rs_518_union_branch_names_match_java() -> TestResult {
        #[derive(Serialize)]
        struct Foo {
            a: i32,
        }
        #[derive(Serialize)]
        enum Suit {
            #[serde(rename = "SPADES")]
            Spades,
            #[serde(rename = "HEARTS")]
            Hearts,
        }
        #[derive(Serialize)]
        struct Plain {
            b: i32,
        }
        #[derive(Serialize)]
        enum Branch {
            Null,
            Foo(Foo),
            Suit(Suit),
            Hash(#[serde(with = "crate::serde::fixed")] [u8; 2]),
            Plain(Plain),
        }
        #[derive(Serialize)]
        struct Holder {
            u: Branch,
        }
        let schema = Schema::parse_str(
            r#"{"type": "record", "name": "Holder", "namespace": "com.example", "fields": [
                {"name": "u", "type": ["null",
                    {"type": "record", "name": "Foo", "namespace": "com.example.inner",
                     "fields": [{"name": "a", "type": "int"}]},
                    {"type": "enum", "name": "Suit", "symbols": ["SPADES", "HEARTS"]},
                    {"type": "fixed", "name": "Hash", "size": 2},
                    {"type": "record", "name": "Plain", "namespace": "",
                     "fields": [{"name": "b", "type": "int"}]}
                ]}
            ]}"#,
        )?;
        let json = |u| to_string(&schema, &Holder { u });
        // As avro-tools 1.12.2 `fragtojson` writes the binary encoding of these values
        assert_eq!(json(Branch::Null)?, r#"{"u":null}"#);
        assert_eq!(
            json(Branch::Foo(Foo { a: 1 }))?,
            r#"{"u":{"com.example.inner.Foo":{"a":1}}}"#
        );
        assert_eq!(
            json(Branch::Suit(Suit::Spades))?,
            r#"{"u":{"com.example.Suit":"SPADES"}}"#
        );
        assert_eq!(
            json(Branch::Suit(Suit::Hearts))?,
            r#"{"u":{"com.example.Suit":"HEARTS"}}"#
        );
        assert_eq!(
            json(Branch::Hash([0x01, 0xff]))?,
            "{\"u\":{\"com.example.Hash\":\"\\u0001\u{ff}\"}}"
        );
        assert_eq!(
            json(Branch::Plain(Plain { b: 2 }))?,
            r#"{"u":{"Plain":{"b":2}}}"#
        );
        Ok(())
    }

    #[test]
    fn avro_rs_518_union_branch_names_of_unnamed_types() -> TestResult {
        #[derive(Serialize)]
        enum Branch {
            Null,
            Boolean(bool),
            Int(i32),
            Float(f32),
            Bytes(#[serde(with = "crate::serde::bytes")] Vec<u8>),
            Array(Vec<i32>),
            Map(BTreeMap<String, i32>),
        }
        let schema = Schema::parse_str(
            r#"["null", "boolean", "int", "float", "bytes",
                {"type": "array", "items": "int"}, {"type": "map", "values": "int"}]"#,
        )?;
        let branches = [
            (Branch::Null, "null"),
            (Branch::Boolean(true), r#"{"boolean":true}"#),
            (Branch::Int(1), r#"{"int":1}"#),
            (Branch::Float(0.5), r#"{"float":0.5}"#),
            (Branch::Bytes(vec![b'a']), r#"{"bytes":"a"}"#),
            (Branch::Array(vec![2]), r#"{"array":[2]}"#),
            (
                Branch::Map([("k".to_string(), 3)].into()),
                r#"{"map":{"k":3}}"#,
            ),
        ];
        for (value, expected) in branches {
            assert_eq!(to_string(&schema, &value)?, expected);
        }
        Ok(())
    }

    #[test]
    fn avro_rs_518_logical_types_use_the_annotated_type() -> TestResult {
        #[derive(Serialize)]
        struct Logical {
            date: i32,
            ts: i64,
            id: String,
            #[serde(with = "crate::serde::bytes")]
            dec: Vec<u8>,
            u: Option<i64>,
        }
        let schema = Schema::parse_str(
            r#"{"type": "record", "name": "Logical", "fields": [
                {"name": "date", "type": {"type": "int", "logicalType": "date"}},
                {"name": "ts", "type": {"type": "long", "logicalType": "timestamp-millis"}},
                {"name": "id", "type": {"type": "string", "logicalType": "uuid"}},
                {"name": "dec", "type": {"type": "bytes", "logicalType": "decimal",
                                         "precision": 4, "scale": 2}},
                {"name": "u", "type": ["null", {"type": "long", "logicalType": "timestamp-micros"}]}
            ]}"#,
        )?;
        let value = Logical {
            date: 19_000,
            ts: 1_700_000_000_000,
            id: "00000000-0000-0000-0000-000000000000".to_string(),
            dec: vec![0x04, 0xd2],
            u: Some(5),
        };
        assert_eq!(
            to_string(&schema, &value)?,
            "{\"date\":19000,\"ts\":1700000000000,\"id\":\"00000000-0000-0000-0000-000000000000\",\
             \"dec\":\"\\u0004\u{d2}\",\"u\":{\"long\":5}}"
        );
        Ok(())
    }

    #[test]
    fn avro_rs_518_arrays_and_maps_have_no_blocks() -> TestResult {
        #[derive(Serialize)]
        struct Collections {
            a: Vec<i64>,
            m: BTreeMap<String, i32>,
        }
        let schema = Schema::parse_str(
            r#"{"type": "record", "name": "Collections", "fields": [
                {"name": "a", "type": {"type": "array", "items": "long"}},
                {"name": "m", "type": {"type": "map", "values": "int"}}
            ]}"#,
        )?;
        let value = Collections {
            a: vec![1, 2, 3],
            m: [("k".to_string(), 7), ("a\"b".to_string(), 8)].into(),
        };
        let expected = r#"{"a":[1,2,3],"m":{"a\"b":8,"k":7}}"#;
        assert_eq!(to_string(&schema, &value)?, expected);

        let small_blocks: JsonWriter = GenericDatumWriter::builder(&schema)
            .target_block_size(1)
            .build()?
            .into();
        let mut json = Vec::new();
        small_blocks.write_ser(&mut json, &value)?;
        assert_eq!(String::from_utf8(json)?, expected);
        Ok(())
    }

    #[test]
    fn avro_rs_518_recursive_reference() -> TestResult {
        #[derive(Serialize)]
        struct Node {
            v: i32,
            next: Option<Box<Node>>,
        }
        let schema = Schema::parse_str(
            r#"{"type": "record", "name": "Node", "namespace": "list", "fields": [
                {"name": "v", "type": "int"},
                {"name": "next", "type": ["null", "Node"]}
            ]}"#,
        )?;
        let list = Node {
            v: 1,
            next: Some(Box::new(Node { v: 2, next: None })),
        };
        assert_eq!(
            to_string(&schema, &list)?,
            r#"{"v":1,"next":{"list.Node":{"v":2,"next":null}}}"#
        );
        Ok(())
    }

    #[test]
    fn avro_rs_518_null_branch_in_either_position() -> TestResult {
        let null_first = Schema::parse_str(r#"["null", "string"]"#)?;
        let null_last = Schema::parse_str(r#"["string", "null"]"#)?;
        for schema in [null_first, null_last] {
            assert_eq!(to_string(&schema, &None::<String>)?, "null");
            assert_eq!(to_string(&schema, &Some("x"))?, r#"{"string":"x"}"#);
        }
        Ok(())
    }

    #[test]
    fn avro_rs_518_fields_follow_the_schema_order() -> TestResult {
        #[derive(Serialize)]
        struct Reversed {
            c: i32,
            b: i32,
            a: i32,
        }
        let schema = Schema::parse_str(
            r#"{"type": "record", "name": "Reversed", "fields": [
                {"name": "a", "type": "int"},
                {"name": "b", "type": "int"},
                {"name": "c", "type": "int"}
            ]}"#,
        )?;
        assert_eq!(
            to_string(&schema, &Reversed { c: 3, b: 2, a: 1 })?,
            r#"{"a":1,"b":2,"c":3}"#
        );
        Ok(())
    }

    #[test]
    fn avro_rs_518_skipped_fields_use_the_default() -> TestResult {
        #[derive(Serialize)]
        struct Skipped {
            a: i32,
            #[serde(skip_serializing_if = "Option::is_none")]
            b: Option<String>,
            c: i32,
        }
        let schema = Schema::parse_str(
            r#"{"type": "record", "name": "Skipped", "fields": [
                {"name": "a", "type": "int"},
                {"name": "b", "type": ["string", "null"], "default": "fallback"},
                {"name": "c", "type": "int"}
            ]}"#,
        )?;
        let value = Skipped {
            a: 1,
            b: None,
            c: 3,
        };
        assert_eq!(
            to_string(&schema, &value)?,
            r#"{"a":1,"b":{"string":"fallback"},"c":3}"#
        );
        Ok(())
    }

    #[test]
    fn avro_rs_518_tuples_and_structs_as_records() -> TestResult {
        #[derive(Serialize)]
        struct Unit;
        #[derive(Serialize)]
        struct Newtype(i32);
        #[derive(Serialize)]
        struct Pair(i32, String);
        let unit = Schema::parse_str(r#"{"type": "record", "name": "Unit", "fields": []}"#)?;
        let newtype = Schema::parse_str(
            r#"{"type": "record", "name": "Newtype", "fields": [{"name": "v", "type": "int"}]}"#,
        )?;
        let pair = Schema::parse_str(
            r#"{"type": "record", "name": "Pair", "fields": [
                {"name": "x", "type": "int"},
                {"name": "y", "type": "string"}
            ]}"#,
        )?;
        assert_eq!(to_string(&unit, &Unit)?, "{}");
        assert_eq!(to_string(&newtype, &Newtype(1))?, r#"{"v":1}"#);
        assert_eq!(
            to_string(&pair, &Pair(1, "a".to_string()))?,
            r#"{"x":1,"y":"a"}"#
        );
        assert_eq!(to_string(&pair, &(1, "a"))?, r#"{"x":1,"y":"a"}"#);
        Ok(())
    }

    #[test]
    fn avro_rs_518_records_in_unions() -> TestResult {
        #[derive(Serialize)]
        enum Shape {
            Point,
            Circle { radius: f64 },
            Line(i32, i32),
        }
        let schema = Schema::parse_str(
            r#"[
                {"type": "record", "name": "Point", "fields": []},
                {"type": "record", "name": "Circle", "fields": [{"name": "radius", "type": "double"}]},
                {"type": "record", "name": "Line", "fields": [
                    {"name": "from", "type": "int"}, {"name": "to", "type": "int"}]}
            ]"#,
        )?;
        assert_eq!(to_string(&schema, &Shape::Point)?, r#"{"Point":{}}"#);
        assert_eq!(
            to_string(&schema, &Shape::Circle { radius: 0.5 })?,
            r#"{"Circle":{"radius":0.5}}"#
        );
        assert_eq!(
            to_string(&schema, &Shape::Line(1, 2))?,
            r#"{"Line":{"from":1,"to":2}}"#
        );
        Ok(())
    }

    #[test]
    fn avro_rs_518_named_types_from_other_schemata() -> TestResult {
        #[derive(Serialize)]
        struct Inner {
            x: i32,
        }
        #[derive(Serialize)]
        struct Outer {
            inner: Inner,
            maybe: Option<Inner>,
        }
        let schemata = Schema::parse_list([
            r#"{"type": "record", "name": "Inner", "namespace": "a", "fields": [
                {"name": "x", "type": "int"}
            ]}"#,
            r#"{"type": "record", "name": "Outer", "namespace": "b", "fields": [
                {"name": "inner", "type": "a.Inner"},
                {"name": "maybe", "type": ["null", "a.Inner"]}
            ]}"#,
        ])?;
        let writer: JsonWriter = GenericDatumWriter::builder(&schemata[1])
            .schemata(schemata.iter().collect())?
            .build()?
            .into();
        let mut json = Vec::new();
        let value = Outer {
            inner: Inner { x: 1 },
            maybe: Some(Inner { x: 2 }),
        };
        let written = writer.write_ser(&mut json, &value)?;
        assert_eq!(written, json.len());
        assert_eq!(
            String::from_utf8(json)?,
            r#"{"inner":{"x":1},"maybe":{"a.Inner":{"x":2}}}"#
        );
        Ok(())
    }

    #[test]
    fn avro_rs_518_several_values_with_one_writer() -> TestResult {
        #[derive(Serialize)]
        struct Reading {
            sensor: String,
            value: Option<f64>,
            tags: Vec<String>,
        }
        let schema = Schema::parse_str(
            r#"{"type": "record", "name": "Reading", "fields": [
                {"name": "sensor", "type": "string"},
                {"name": "value", "type": ["null", "double"]},
                {"name": "tags", "type": {"type": "array", "items": "string"}}
            ]}"#,
        )?;
        let first = Reading {
            sensor: "a".into(),
            value: Some(1.5),
            tags: vec!["x".into()],
        };
        let second = Reading {
            sensor: "b".into(),
            value: None,
            tags: Vec::new(),
        };

        let writer = JsonWriter::new(&schema)?;
        let mut json = Vec::new();
        writer.write_ser(&mut json, &first)?;
        json.push(b'\n');
        writer.write_ser(&mut json, &second)?;
        assert_eq!(
            String::from_utf8(json)?,
            "{\"sensor\":\"a\",\"value\":{\"double\":1.5},\"tags\":[\"x\"]}\n\
             {\"sensor\":\"b\",\"value\":null,\"tags\":[]}"
        );
        assert_eq!(
            to_vec(&schema, &first)?,
            to_string(&schema, &first)?.into_bytes()
        );
        Ok(())
    }

    #[test]
    fn avro_rs_518_values_are_checked_against_the_schema() -> TestResult {
        let error = to_string(&Schema::Int, "not a number").unwrap_err();
        assert!(matches!(
            error.details(),
            Details::SerializeValueWithSchema { .. }
        ));
        Ok(())
    }

    #[test]
    fn avro_rs_518_write_errors_are_reported() -> TestResult {
        struct Failing;
        impl Write for Failing {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                Err(std::io::ErrorKind::BrokenPipe.into())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        // Numbers are written by serde_json, `null` directly
        let number = to_writer(Failing, &Schema::Int, &1).unwrap_err();
        assert!(
            matches!(number.details(), Details::WriteBytes(_)),
            "{number:?}"
        );
        let null = to_writer(Failing, &Schema::Null, &()).unwrap_err();
        assert!(matches!(null.details(), Details::WriteBytes(_)), "{null:?}");
        Ok(())
    }
}
