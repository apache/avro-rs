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

use std::{
    collections::HashMap,
    io::{Cursor, Read},
};

use apache_avro::{
    Codec, Error, Reader, Schema, Writer,
    error::Details,
    reader::datum::GenericDatumReader,
    schema::{EnumSchema, FixedSchema, Name, RecordField, RecordSchema},
    to_value,
    types::{Record, Value},
    writer::datum::GenericDatumWriter,
};
use apache_avro_test_helper::{
    TestResult,
    data::{DOC_EXAMPLES, OTHER_ATTRIBUTES_EXAMPLES, examples, valid_examples},
};
use serde::{Deserialize, Serialize};

#[test]
fn parse_list_resolves_nested_names_in_input_order() -> TestResult {
    let definition = r#"{
        "type": "record",
        "name": "Container",
        "fields": [
            {"name": "user", "type": {"type": "record", "name": "User", "fields": []}}
        ]
    }"#;
    let reference = r#"{
        "type": "record",
        "name": "Account",
        "fields": [{"name": "owner", "type": "User"}]
    }"#;

    let schemas = Schema::parse_list([definition, reference])?;
    assert_eq!(schemas[1].name().unwrap().name(), "Account");
    Ok(())
}

#[test]
fn test_correct_recursive_extraction() -> TestResult {
    let raw_outer_schema = r#"{
        "type": "record",
        "name": "X",
        "fields": [
            {
                "name": "y",
                "type": {
                    "type": "record",
                    "name": "Y",
                    "fields": [
                        {
                            "name": "Z",
                            "type": "X"
                        }
                    ]
                }
            }
        ]
    }"#;
    let outer_schema = Schema::parse_str(raw_outer_schema)?;
    if let Schema::Record(RecordSchema {
        fields: outer_fields,
        ..
    }) = outer_schema
    {
        let inner_schema = &outer_fields[0].schema;
        if let Schema::Record(RecordSchema {
            fields: inner_fields,
            ..
        }) = inner_schema
        {
            if let Schema::Record(RecordSchema {
                name: recursive_type,
                ..
            }) = &inner_fields[0].schema
            {
                assert_eq!("X", recursive_type.name());
            }
        } else {
            panic!("inner schema {inner_schema:?} should have been a record")
        }
    } else {
        panic!("outer schema {outer_schema:?} should have been a record")
    }

    Ok(())
}

#[test]
fn test_parse() -> TestResult {
    for (raw_schema, valid) in examples().iter() {
        let schema = Schema::parse_str(raw_schema);
        if *valid {
            assert!(
                schema.is_ok(),
                "schema {raw_schema} was supposed to be valid; error: {schema:?}",
            );
        } else {
            assert!(
                schema.is_err(),
                "schema {raw_schema} was supposed to be invalid"
            );
        }
    }
    Ok(())
}

#[test]
fn test_3799_parse_reader() -> TestResult {
    for (raw_schema, valid) in examples().iter() {
        let schema = Schema::parse_reader(&mut Cursor::new(raw_schema));
        if *valid {
            assert!(
                schema.is_ok(),
                "schema {raw_schema} was supposed to be valid; error: {schema:?}",
            );
        } else {
            assert!(
                schema.is_err(),
                "schema {raw_schema} was supposed to be invalid"
            );
        }
    }

    // Ensure it works for trait objects too.
    for (raw_schema, valid) in examples().iter() {
        let reader: &mut dyn Read = &mut Cursor::new(raw_schema);
        let schema = Schema::parse_reader(reader);
        if *valid {
            assert!(
                schema.is_ok(),
                "schema {raw_schema} was supposed to be valid; error: {schema:?}",
            );
        } else {
            assert!(
                schema.is_err(),
                "schema {raw_schema} was supposed to be invalid"
            );
        }
    }
    Ok(())
}

#[test]
fn test_3799_raise_io_error_from_parse_read() -> Result<(), String> {
    // 0xDF is invalid for UTF-8.
    let mut invalid_data = Cursor::new([0xDF]);

    let error = Schema::parse_reader(&mut invalid_data)
        .unwrap_err()
        .into_details();

    if let Details::ReadSchemaFromReader(e) = error {
        assert!(
            e.to_string().contains("stream did not contain valid UTF-8"),
            "{e}"
        );
        Ok(())
    } else {
        Err(format!("Expected std::io::Error, got {error:?}"))
    }
}

#[test]
/// Test that the string generated by an Avro Schema object is, in fact, a valid Avro schema.
fn test_valid_cast_to_string_after_parse() -> TestResult {
    for (raw_schema, _) in valid_examples().iter() {
        let schema = Schema::parse_str(raw_schema)?;
        Schema::parse_str(schema.canonical_form().as_str())?;
    }
    Ok(())
}

#[test]
/// Test that a list of schemas whose definitions do not depend on each other produces the same
/// result as parsing each element of the list individually
fn test_parse_list_without_cross_deps() -> TestResult {
    let schema_str_1 = r#"{
        "name": "A",
        "type": "record",
        "fields": [
            {"name": "field_one", "type": "float"}
        ]
    }"#;
    let schema_str_2 = r#"{
        "name": "B",
        "type": "fixed",
        "size": 16
    }"#;
    let schema_strs = [schema_str_1, schema_str_2];
    let schemas = Schema::parse_list(schema_strs)?;

    for schema_str in &schema_strs {
        let parsed = Schema::parse_str(schema_str)?;
        assert!(schemas.contains(&parsed));
    }
    Ok(())
}

#[test]
/// Test that the parsing of a list of schemas, whose definitions do depend on each other, can
/// perform the necessary schema composition. This should work regardless of the order in which
/// the schemas are input.
/// However, the output order is guaranteed to be the same as the input order.
fn test_parse_list_with_cross_deps_basic() -> TestResult {
    let schema_a_str = r#"{
        "name": "A",
        "type": "record",
        "fields": [
            {"name": "field_one", "type": "float"}
        ]
    }"#;
    let schema_b_str = r#"{
        "name": "B",
        "type": "record",
        "fields": [
            {"name": "field_one", "type": "A"}
        ]
    }"#;

    let schema_strs_first = [schema_a_str, schema_b_str];
    let schema_strs_second = [schema_b_str, schema_a_str];
    let schemas_first = Schema::parse_list(schema_strs_first)?;
    let schemas_second = Schema::parse_list(schema_strs_second)?;

    assert_eq!(schemas_first[0], schemas_second[1]);
    assert_eq!(schemas_first[1], schemas_second[0]);
    Ok(())
}

#[test]
fn test_parse_list_recursive_type() -> TestResult {
    let schema_str_1 = r#"{
        "name": "A",
        "doc": "A's schema",
        "type": "record",
        "fields": [
            {"name": "a_field_one", "type": "B"}
        ]
    }"#;
    let schema_str_2 = r#"{
        "name": "B",
        "doc": "B's schema",
        "type": "record",
        "fields": [
            {"name": "b_field_one", "type": "A"}
        ]
    }"#;
    let schema_strs_first = [schema_str_1, schema_str_2];
    let schema_strs_second = [schema_str_2, schema_str_1];
    let _ = Schema::parse_list(schema_strs_first)?;
    let _ = Schema::parse_list(schema_strs_second)?;
    Ok(())
}

#[test]
/// Test that schema composition resolves namespaces.
fn test_parse_list_with_cross_deps_and_namespaces() -> TestResult {
    let schema_a_str = r#"{
        "name": "A",
        "type": "record",
        "namespace": "namespace",
        "fields": [
            {"name": "field_one", "type": "float"}
        ]
    }"#;
    let schema_b_str = r#"{
        "name": "B",
        "type": "record",
        "fields": [
            {"name": "field_one", "type": "namespace.A"}
        ]
    }"#;

    let schemas_first = Schema::parse_list([schema_a_str, schema_b_str])?;
    let schemas_second = Schema::parse_list([schema_b_str, schema_a_str])?;

    assert_eq!(schemas_first[0], schemas_second[1]);
    assert_eq!(schemas_first[1], schemas_second[0]);

    Ok(())
}

#[test]
/// Test that schema composition fails on namespace errors.
fn test_parse_list_with_cross_deps_and_namespaces_error() -> TestResult {
    let schema_str_1 = r#"{
        "name": "A",
        "type": "record",
        "namespace": "namespace",
        "fields": [
            {"name": "field_one", "type": "float"}
        ]
    }"#;
    let schema_str_2 = r#"{
        "name": "B",
        "type": "record",
        "fields": [
            {"name": "field_one", "type": "A"}
        ]
    }"#;

    let schema_strs_first = [schema_str_1, schema_str_2];
    let schema_strs_second = [schema_str_2, schema_str_1];
    let _ = Schema::parse_list(schema_strs_first).expect_err("Test failed");
    let _ = Schema::parse_list(schema_strs_second).expect_err("Test failed");

    Ok(())
}

#[test]
// <https://issues.apache.org/jira/browse/AVRO-3216>
// test that field's RecordSchema could be referenced by a following field by full name
fn test_parse_reused_record_schema_by_fullname() -> TestResult {
    let schema_str = r#"
        {
          "type" : "record",
          "name" : "Weather",
          "namespace" : "test",
          "doc" : "A weather reading.",
          "fields" : [
            {
                "name" : "station",
                "type" : {
                  "type" : "string",
                  "avro.java.string" : "String"
                }
             },
             {
                "name" : "max_temp",
                "type" : {
                  "type" : "record",
                  "name" : "Temp",
                  "namespace": "prefix",
                  "doc" : "A temperature reading.",
                  "fields" : [ {
                    "name" : "temp",
                    "type" : "long"
                  } ]
                }
            }, {
                "name" : "min_temp",
                "type" : "prefix.Temp"
            }
        ]
       }
    "#;

    let schema = Schema::parse_str(schema_str);
    assert!(schema.is_ok());
    match schema? {
        Schema::Record(RecordSchema {
            ref name,
            aliases: _,
            doc: _,
            ref fields,
            lookup: _,
            attributes: _,
        }) => {
            assert_eq!(name.fullname(None), "test.Weather", "Name does not match!");

            assert_eq!(fields.len(), 3, "The number of the fields is not correct!");

            let RecordField {
                name,
                doc: _,
                default: _,
                aliases: _,
                schema,
                custom_attributes: _,
            } = fields.get(2).unwrap();

            assert_eq!(name, "min_temp");

            match schema {
                Schema::Ref { name } => {
                    assert_eq!(name.fullname(None), "prefix.Temp", "Name does not match!");
                }
                unexpected => unreachable!("Unexpected schema type: {:?}", unexpected),
            }
        }
        unexpected => unreachable!("Unexpected schema type: {:?}", unexpected),
    }

    Ok(())
}

/// Return all permutations of an input slice
fn permutations<T>(list: &[T]) -> Vec<Vec<&T>> {
    let size = list.len();
    let indices = permutation_indices((0..size).collect());
    let mut perms = Vec::new();
    for perm_map in &indices {
        let mut perm = Vec::new();
        for ix in perm_map {
            perm.push(&list[*ix]);
        }
        perms.push(perm);
    }
    perms
}

/// Return all permutations of the indices of a vector
fn permutation_indices(indices: Vec<usize>) -> Vec<Vec<usize>> {
    let size = indices.len();
    let mut perms: Vec<Vec<usize>> = Vec::new();
    if size == 1 {
        perms.push(indices);
        return perms;
    }
    for index in 0..size {
        let (head, tail) = indices.split_at(index);
        let (first, rest) = tail.split_at(1);
        let mut head = head.to_vec();
        head.extend_from_slice(rest);
        for mut sub_index in permutation_indices(head) {
            sub_index.insert(0, first[0]);
            perms.push(sub_index);
        }
    }

    perms
}

#[test]
/// Test that a type that depends on more than one other type is parsed correctly when all
/// definitions are passed in as a list. This should work regardless of the ordering of the list.
fn test_parse_list_multiple_dependencies() -> TestResult {
    let schema_a_str = r#"{
        "name": "A",
        "type": "record",
        "fields": [
            {"name": "field_one", "type": ["null", "B", "C"]}
        ]
    }"#;
    let schema_b_str = r#"{
        "name": "B",
        "type": "fixed",
        "size": 16
    }"#;
    let schema_c_str = r#"{
        "name": "C",
        "type": "record",
        "fields": [
            {"name": "field_one", "type": "string"}
        ]
    }"#;

    let parsed = Schema::parse_list([schema_a_str, schema_b_str, schema_c_str])?;
    let schema_strs = vec![schema_a_str, schema_b_str, schema_c_str];
    for schema_str_perm in permutations(&schema_strs) {
        let schema_str_perm: Vec<&str> = schema_str_perm.iter().map(|s| **s).collect();
        let schemas = Schema::parse_list(&schema_str_perm)?;
        assert_eq!(schemas.len(), 3);
        for parsed_schema in &parsed {
            assert!(schemas.contains(parsed_schema));
        }
    }
    Ok(())
}

#[test]
/// Test that a type that is depended on by more than one other type is parsed correctly when all
/// definitions are passed in as a list. This should work regardless of the ordering of the list.
fn test_parse_list_shared_dependency() -> TestResult {
    let schema_a_str = r#"{
        "name": "A",
        "type": "record",
        "fields": [
            {"name": "field_one", "type": {"type": "array", "items": "C"}}
        ]
    }"#;
    let schema_b_str = r#"{
        "name": "B",
        "type": "record",
        "fields": [
            {"name": "field_one", "type": {"type": "map", "values": "C"}}
        ]
    }"#;
    let schema_c_str = r#"{
        "name": "C",
        "type": "record",
        "fields": [
            {"name": "field_one", "type": "string"}
        ]
    }"#;

    let parsed = Schema::parse_list([schema_a_str, schema_b_str, schema_c_str])?;
    let schema_strs = vec![schema_a_str, schema_b_str, schema_c_str];
    for schema_str_perm in permutations(&schema_strs) {
        let schema_str_perm: Vec<&str> = schema_str_perm.iter().map(|s| **s).collect();
        let schemas = Schema::parse_list(&schema_str_perm)?;
        assert_eq!(schemas.len(), 3);
        for parsed_schema in &parsed {
            assert!(schemas.contains(parsed_schema));
        }
    }
    Ok(())
}

#[test]
/// Test that trying to parse two schemas with the same fullname returns an Error
fn test_name_collision_error() -> TestResult {
    let schema_str_1 = r#"{
        "name": "foo.A",
        "type": "record",
        "fields": [
            {"name": "field_one", "type": "double"}
        ]
    }"#;
    let schema_str_2 = r#"{
        "name": "A",
        "type": "record",
        "namespace": "foo",
        "fields": [
            {"name": "field_two", "type": "string"}
        ]
    }"#;

    let _ = Schema::parse_list([schema_str_1, schema_str_2]).expect_err("Test failed");
    Ok(())
}

#[test]
/// Test that having the same name but different fullnames does not return an error
fn test_namespace_prevents_collisions() -> TestResult {
    let schema_str_1 = r#"{
        "name": "A",
        "type": "record",
        "fields": [
            {"name": "field_one", "type": "double"}
        ]
    }"#;
    let schema_str_2 = r#"{
        "name": "A",
        "type": "record",
        "namespace": "foo",
        "fields": [
            {"name": "field_two", "type": "string"}
        ]
    }"#;

    let parsed = Schema::parse_list([schema_str_1, schema_str_2])?;
    let parsed_1 = Schema::parse_str(schema_str_1)?;
    let parsed_2 = Schema::parse_str(schema_str_2)?;
    assert_eq!(parsed, vec!(parsed_1, parsed_2));
    Ok(())
}

// The fullname is determined in one of the following ways:
//  * A name and namespace are both specified.  For example,
//    one might use "name": "X", "namespace": "org.foo"
//    to indicate the fullname "org.foo.X".
//  * A fullname is specified.  If the name specified contains
//    a dot, then it is assumed to be a fullname, and any
//    namespace also specified is ignored.  For example,
//    use "name": "org.foo.X" to indicate the
//    fullname "org.foo.X".
//  * A name only is specified, i.e., a name that contains no
//    dots.  In this case the namespace is taken from the most
//    tightly enclosing schema or protocol.  For example,
//    if "name": "X" is specified, and this occurs
//    within a field of the record definition ///    of "org.foo.Y", then the fullname is "org.foo.X".

// References to previously defined names are as in the latter
// two cases above: if they contain a dot they are a fullname, if
// they do not contain a dot, the namespace is the namespace of
// the enclosing definition.

// Primitive type names have no namespace and their names may
// not be defined in any namespace. A schema may only contain
// multiple definitions of a fullname if the definitions are
// equivalent.

#[test]
fn test_fullname_name_and_namespace_specified() -> TestResult {
    let name: Name =
        serde_json::from_str(r#"{"name": "a", "namespace": "o.a.h", "aliases": null}"#)?;
    let fullname = name.fullname(None);
    assert_eq!("o.a.h.a", fullname);
    Ok(())
}

#[test]
fn test_fullname_fullname_and_namespace_specified() -> TestResult {
    let name: Name = serde_json::from_str(r#"{"name": "a.b.c.d", "namespace": "o.a.h"}"#)?;
    assert_eq!(name.name(), "d");
    assert_eq!(name.namespace(), Some("a.b.c"));
    let fullname = name.fullname(None);
    assert_eq!("a.b.c.d", fullname);
    Ok(())
}

#[test]
fn test_fullname_name_and_default_namespace_specified() -> TestResult {
    let name: Name = serde_json::from_str(r#"{"name": "a", "namespace": null}"#)?;
    assert_eq!(name.name(), "a");
    assert_eq!(name.namespace(), None);
    let fullname = name.fullname(Some("b.c.d"));
    assert_eq!("b.c.d.a", fullname);
    Ok(())
}

#[test]
fn test_fullname_fullname_and_default_namespace_specified() -> TestResult {
    let name: Name = serde_json::from_str(r#"{"name": "a.b.c.d", "namespace": null}"#)?;
    assert_eq!(name.name(), "d");
    assert_eq!(name.namespace(), Some("a.b.c"));
    let fullname = name.fullname(Some("o.a.h"));
    assert_eq!("a.b.c.d", fullname);
    Ok(())
}

#[test]
fn test_avro_3452_parsing_name_without_namespace() -> TestResult {
    let name: Name = serde_json::from_str(r#"{"name": "a.b.c.d"}"#)?;
    assert_eq!(name.name(), "d");
    assert_eq!(name.namespace(), Some("a.b.c"));
    let fullname = name.fullname(None);
    assert_eq!("a.b.c.d", fullname);
    Ok(())
}

#[test]
fn test_avro_3452_parsing_name_with_leading_dot_without_namespace() -> TestResult {
    let name: Name = serde_json::from_str(r#"{"name": ".a"}"#)?;
    assert_eq!(name.name(), "a");
    assert_eq!(name.namespace(), None);
    assert_eq!("a", name.fullname(None));
    Ok(())
}

#[test]
fn test_avro_3452_parse_json_without_name_field() -> TestResult {
    let result: serde_json::error::Result<Name> = serde_json::from_str(r#"{"unknown": "a"}"#);
    assert!(&result.is_err());
    assert_eq!(result.unwrap_err().to_string(), "No `name` field");
    Ok(())
}

#[test]
fn test_fullname_fullname_namespace_and_default_namespace_specified() -> TestResult {
    let name: Name =
        serde_json::from_str(r#"{"name": "a.b.c.d", "namespace": "o.a.a", "aliases": null}"#)?;
    assert_eq!(name.name(), "d");
    assert_eq!(name.namespace(), Some("a.b.c"));
    let fullname = name.fullname(Some("o.a.h"));
    assert_eq!("a.b.c.d", fullname);
    Ok(())
}

#[test]
fn test_fullname_name_namespace_and_default_namespace_specified() -> TestResult {
    let name: Name =
        serde_json::from_str(r#"{"name": "a", "namespace": "o.a.a", "aliases": null}"#)?;
    assert_eq!(name.name(), "a");
    assert_eq!(name.namespace(), Some("o.a.a"));
    let fullname = name.fullname(Some("o.a.h"));
    assert_eq!("o.a.a.a", fullname);
    Ok(())
}

#[test]
fn test_doc_attributes() -> TestResult {
    fn assert_doc(schema: &Schema) {
        match schema {
            Schema::Enum(EnumSchema { doc, .. }) => assert!(doc.is_some()),
            Schema::Record(RecordSchema { doc, .. }) => assert!(doc.is_some()),
            Schema::Fixed(FixedSchema { doc, .. }) => assert!(doc.is_some()),
            Schema::String => (),
            _ => unreachable!("Unexpected schema type: {:?}", schema),
        }
    }

    for (raw_schema, _) in DOC_EXAMPLES.iter() {
        let original_schema = Schema::parse_str(raw_schema)?;
        assert_doc(&original_schema);
        if let Schema::Record(RecordSchema { fields, .. }) = original_schema {
            for f in fields {
                assert_doc(&f.schema);
            }
        }
    }
    Ok(())
}

// https://github.com/flavray/avro-rs/issues/93
#[test]
fn test_avro_old_93_other_attributes() -> TestResult {
    fn assert_attribute_type(attribute: (&String, &serde_json::Value)) {
        match attribute.0.as_str() {
            "cp_boolean" => assert!(attribute.1.is_boolean()),
            "cp_int" => assert!(attribute.1.is_i64()),
            "cp_object" => assert!(attribute.1.is_object()),
            "cp_float" => assert!(attribute.1.is_f64()),
            "cp_array" => assert!(attribute.1.is_array()),
            "cp_string" => assert!(attribute.1.is_string()),
            "cp_null" => assert!(attribute.1.is_null()),
            _ => panic!("Unexpected attribute name: {attribute:?}"),
        }
    }

    for (raw_schema, _) in OTHER_ATTRIBUTES_EXAMPLES.iter() {
        let schema = Schema::parse_str(raw_schema)?;
        // all inputs have at least some user-defined attributes
        assert!(schema.custom_attributes().is_some());
        for prop in schema.custom_attributes().unwrap().iter() {
            assert_attribute_type(prop);
        }
        if let Schema::Record(RecordSchema { fields, .. }) = schema {
            for f in fields {
                // all fields in the record have at least some user-defined attributes
                assert!(!f.custom_attributes.is_empty());
                for prop in f.custom_attributes.iter() {
                    assert_attribute_type(prop);
                }
            }
        }
    }
    Ok(())
}

#[test]
fn test_root_error_is_not_swallowed_on_parse_error() -> Result<(), String> {
    let raw_schema = "/not/a/real/file";
    let error = Schema::parse_str(raw_schema).unwrap_err().into_details();

    if let Details::ParseSchemaJson(e) = error {
        assert!(
            e.to_string().contains("expected value at line 1 column 1"),
            "{}",
            e
        );
        Ok(())
    } else {
        Err(format!("Expected serde_json::error::Error, got {error:?}"))
    }
}

// AVRO-3302
#[test]
fn test_record_schema_with_cyclic_references() -> TestResult {
    let schema = Schema::parse_str(
        r#"
            {
                "type": "record",
                "name": "test",
                "fields": [{
                    "name": "recordField",
                    "type": {
                        "type": "record",
                        "name": "Node",
                        "fields": [
                            {"name": "label", "type": "string"},
                            {"name": "children", "type": {"type": "array", "items": "Node"}}
                        ]
                    }
                }]
            }
        "#,
    )?;

    let mut datum = Record::new(&schema).unwrap();
    datum.put(
        "recordField",
        Value::Record(vec![
            ("label".into(), Value::String("level_1".into())),
            (
                "children".into(),
                Value::Array(vec![Value::Record(vec![
                    ("label".into(), Value::String("level_2".into())),
                    (
                        "children".into(),
                        Value::Array(vec![Value::Record(vec![
                            ("label".into(), Value::String("level_3".into())),
                            (
                                "children".into(),
                                Value::Array(vec![Value::Record(vec![
                                    ("label".into(), Value::String("level_4".into())),
                                    ("children".into(), Value::Array(vec![])),
                                ])]),
                            ),
                        ])]),
                    ),
                ])]),
            ),
        ]),
    );

    let mut writer = Writer::with_codec(&schema, Vec::new(), Codec::Null)?;
    if let Err(err) = writer.append_value(datum) {
        panic!("An error occurred while writing datum: {err:?}")
    }
    let bytes = writer.into_inner()?;
    assert_eq!(300, bytes.len());

    match Reader::new(&mut bytes.as_slice()) {
        Ok(mut reader) => match reader.next() {
            Some(value) => log::debug!("{:?}", value?),
            None => panic!("No value was read!"),
        },
        Err(err) => panic!("An error occurred while reading datum: {err:?}"),
    }
    Ok(())
}

// https://github.com/flavray/avro-rs/issues/47
#[test]
fn avro_old_issue_47() -> TestResult {
    let schema_str = r#"
    {
      "type": "record",
      "name": "MyRecord",
      "fields": [
        {"name": "a", "type": "long"},
        {"name": "b", "type": "string"}
      ]
    }"#;
    let schema = Schema::parse_str(schema_str)?;

    use serde::{Deserialize, Serialize};

    #[derive(Deserialize, Serialize, Debug, Clone, PartialEq, Eq)]
    pub struct MyRecord {
        b: String,
        a: i64,
    }

    let record = MyRecord {
        b: "hello".to_string(),
        a: 1,
    };

    let serialized_bytes = GenericDatumWriter::builder(&schema)
        .build()?
        .write_ser_to_vec(&record)?;

    let deserialized_record: MyRecord = GenericDatumReader::builder(&schema)
        .build()?
        .read_deser(&mut &serialized_bytes[..])?;

    assert_eq!(record, deserialized_record);
    Ok(())
}

#[test]
fn test_avro_3785_deserialize_namespace_with_nullable_type_containing_reference_type() -> TestResult
{
    #[derive(Debug, PartialEq, Eq, Clone, Deserialize, Serialize)]
    pub struct BarUseParent {
        #[serde(rename = "barUse")]
        pub bar_use: Bar,
    }

    #[derive(Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Clone, Deserialize, Serialize)]
    pub enum Bar {
        #[serde(rename = "bar0")]
        Bar0,
        #[serde(rename = "bar1")]
        Bar1,
        #[serde(rename = "bar2")]
        Bar2,
    }

    #[derive(Debug, PartialEq, Eq, Clone, Deserialize, Serialize)]
    pub struct Foo {
        #[serde(rename = "barInit")]
        pub bar_init: Bar,
        #[serde(rename = "barUseParent")]
        pub bar_use_parent: Option<BarUseParent>,
    }

    let writer_schema = r#"{
            "type": "record",
            "name": "Foo",
            "namespace": "name.space",
            "fields":
            [
                {
                    "name": "barInit",
                    "type":
                    {
                        "type": "enum",
                        "name": "Bar",
                        "symbols":
                        [
                            "bar0",
                            "bar1",
                            "bar2"
                        ]
                    }
                },
                {
                    "name": "barUseParent",
                    "type": [
                        "null",
                        {
                            "type": "record",
                            "name": "BarUseParent",
                            "fields": [
                                {
                                    "name": "barUse",
                                    "type": "Bar"
                                }
                            ]
                        }
                    ]
                }
            ]
        }"#;

    let reader_schema = r#"{
            "type": "record",
            "name": "Foo",
            "namespace": "name.space",
            "fields":
            [
                {
                    "name": "barInit",
                    "type":
                    {
                        "type": "enum",
                        "name": "Bar",
                        "symbols":
                        [
                            "bar0",
                            "bar1"
                        ]
                    }
                },
                {
                    "name": "barUseParent",
                    "type": [
                        "null",
                        {
                            "type": "record",
                            "name": "BarUseParent",
                            "fields": [
                                {
                                    "name": "barUse",
                                    "type": "Bar"
                                }
                            ]
                        }
                    ]
                }
            ]
            }"#;

    let writer_schema = Schema::parse_str(writer_schema)?;
    let foo1 = Foo {
        bar_init: Bar::Bar0,
        bar_use_parent: Some(BarUseParent { bar_use: Bar::Bar1 }),
    };
    let avro_value = to_value(foo1)?;
    avro_value.validate(&writer_schema)?;
    let datum = GenericDatumWriter::builder(&writer_schema)
        .build()?
        .write_value_to_vec(avro_value)?;
    let mut x = &datum[..];
    let reader_schema = Schema::parse_str(reader_schema)?;
    let deser_value = GenericDatumReader::builder(&writer_schema)
        .reader_schema(&reader_schema)
        .build()?
        .read_value(&mut x)?;
    match deser_value {
        Value::Record(fields) => {
            assert_eq!(fields.len(), 2);
        }
        _ => panic!("Expected Value::Record"),
    }

    Ok(())
}

#[test]
fn test_avro_3847_union_field_with_default_value_of_ref() -> TestResult {
    // Test for reference to Record
    let writer_schema_str = r#"
    {
        "name": "record1",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": {
                    "name": "record2",
                    "type": "record",
                    "fields": [
                        {
                            "name": "f1_1",
                            "type": "int"
                        }
                    ]
                }
            }
        ]
    }
    "#;
    let writer_schema = Schema::parse_str(writer_schema_str)?;
    let mut writer = Writer::new(&writer_schema, Vec::new())?;
    let mut record = Record::new(writer.schema()).ok_or("Expected Some(Record), but got None")?;
    record.put("f1", Value::Record(vec![("f1_1".to_string(), 10.into())]));
    writer.append_value(record)?;

    let reader_schema_str = r#"
    {
        "name": "record1",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": {
                    "name": "record2",
                    "type": "record",
                    "fields": [
                        {
                            "name": "f1_1",
                            "type": "int"
                        }
                    ]
                }
            },  {
                "name": "f2",
                "type": ["record2", "int"],
                "default": {
                    "f1_1": 100
                }
            }
        ]
    }
    "#;
    let reader_schema = Schema::parse_str(reader_schema_str)?;
    let input = writer.into_inner()?;
    let reader = Reader::builder(&input[..])
        .reader_schema(&reader_schema)
        .build()?;
    let result = reader.collect::<Result<Vec<_>, _>>()?;

    assert_eq!(1, result.len());

    let expected = Value::Record(vec![
        (
            "f1".to_string(),
            Value::Record(vec![("f1_1".to_string(), 10.into())]),
        ),
        (
            "f2".to_string(),
            Value::Union(
                0,
                Box::new(Value::Record(vec![("f1_1".to_string(), 100.into())])),
            ),
        ),
    ]);

    assert_eq!(expected, result[0]);

    // Test for reference to Enum
    let writer_schema_str = r#"
    {
        "name": "record1",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": {
                    "name": "enum1",
                    "type": "enum",
                    "symbols": ["a", "b"]
                }
            }
        ]
    }
    "#;
    let writer_schema = Schema::parse_str(writer_schema_str)?;
    let mut writer = Writer::new(&writer_schema, Vec::new())?;
    let mut record = Record::new(writer.schema()).ok_or("Expected Some(Record), but got None")?;
    record.put("f1", Value::Enum(1, "b".to_string()));
    writer.append_value(record)?;

    let reader_schema_str = r#"
    {
        "name": "record1",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": {
                    "name": "enum1",
                    "type": "enum",
                    "symbols": ["a", "b"]
                }
            },  {
                "name": "f2",
                "type": ["enum1", "int"],
                "default": "a"
            }
        ]
    }
    "#;
    let reader_schema = Schema::parse_str(reader_schema_str)?;
    let input = writer.into_inner()?;
    let reader = Reader::builder(&input[..])
        .reader_schema(&reader_schema)
        .build()?;
    let result = reader.collect::<Result<Vec<_>, _>>()?;

    assert_eq!(1, result.len());

    let expected = Value::Record(vec![
        ("f1".to_string(), Value::Enum(1, "b".to_string())),
        (
            "f2".to_string(),
            Value::Union(0, Box::new(Value::Enum(0, "a".to_string()))),
        ),
    ]);

    assert_eq!(expected, result[0]);

    // Test for reference to Fixed
    let writer_schema_str = r#"
    {
        "name": "record1",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": {
                    "name": "fixed1",
                    "type": "fixed",
                    "size": 3
                }
            }
        ]
    }
    "#;
    let writer_schema = Schema::parse_str(writer_schema_str)?;
    let mut writer = Writer::new(&writer_schema, Vec::new())?;
    let mut record = Record::new(writer.schema()).ok_or("Expected Some(Record), but got None")?;
    record.put("f1", Value::Fixed(3, vec![0, 1, 2]));
    writer.append_value(record)?;

    let reader_schema_str = r#"
    {
        "name": "record1",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": {
                    "name": "fixed1",
                    "type": "fixed",
                    "size": 3
                }
            },  {
                "name": "f2",
                "type": ["fixed1", "int"],
                "default": "abc"
            }
        ]
    }
    "#;
    let reader_schema = Schema::parse_str(reader_schema_str)?;
    let input = writer.into_inner()?;
    let reader = Reader::builder(&input[..])
        .reader_schema(&reader_schema)
        .build()?;
    let result = reader.collect::<Result<Vec<_>, _>>()?;

    assert_eq!(1, result.len());

    let expected = Value::Record(vec![
        ("f1".to_string(), Value::Fixed(3, vec![0, 1, 2])),
        (
            "f2".to_string(),
            Value::Union(0, Box::new(Value::Fixed(3, vec![b'a', b'b', b'c']))),
        ),
    ]);

    assert_eq!(expected, result[0]);

    Ok(())
}

#[test]
fn test_avro_3847_union_field_with_default_value_of_ref_with_namespace() -> TestResult {
    // Test for reference to Record
    let writer_schema_str = r#"
    {
        "name": "record1",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": {
                    "name": "record2",
                    "namespace": "ns",
                    "type": "record",
                    "fields": [
                        {
                            "name": "f1_1",
                            "type": "int"
                        }
                    ]
                }
            }
        ]
    }
    "#;
    let writer_schema = Schema::parse_str(writer_schema_str)?;
    let mut writer = Writer::new(&writer_schema, Vec::new())?;
    let mut record = Record::new(writer.schema()).ok_or("Expected Some(Record), but got None")?;
    record.put("f1", Value::Record(vec![("f1_1".to_string(), 10.into())]));
    writer.append_value(record)?;

    let reader_schema_str = r#"
    {
        "name": "record1",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": {
                    "name": "record2",
                    "namespace": "ns",
                    "type": "record",
                    "fields": [
                        {
                            "name": "f1_1",
                            "type": "int"
                        }
                    ]
                }
            },  {
                "name": "f2",
                "type": ["ns.record2", "int"],
                "default": {
                    "f1_1": 100
                }
            }
        ]
    }
    "#;
    let reader_schema = Schema::parse_str(reader_schema_str)?;
    let input = writer.into_inner()?;
    let reader = Reader::builder(&input[..])
        .reader_schema(&reader_schema)
        .build()?;
    let result = reader.collect::<Result<Vec<_>, _>>()?;

    assert_eq!(1, result.len());

    let expected = Value::Record(vec![
        (
            "f1".to_string(),
            Value::Record(vec![("f1_1".to_string(), 10.into())]),
        ),
        (
            "f2".to_string(),
            Value::Union(
                0,
                Box::new(Value::Record(vec![("f1_1".to_string(), 100.into())])),
            ),
        ),
    ]);

    assert_eq!(expected, result[0]);

    // Test for reference to Enum
    let writer_schema_str = r#"
    {
        "name": "record1",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": {
                    "name": "enum1",
                    "namespace": "ns",
                    "type": "enum",
                    "symbols": ["a", "b"]
                }
            }
        ]
    }
    "#;
    let writer_schema = Schema::parse_str(writer_schema_str)?;
    let mut writer = Writer::new(&writer_schema, Vec::new())?;
    let mut record = Record::new(writer.schema()).ok_or("Expected Some(Record), but got None")?;
    record.put("f1", Value::Enum(1, "b".to_string()));
    writer.append_value(record)?;

    let reader_schema_str = r#"
    {
        "name": "record1",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": {
                    "name": "enum1",
                    "namespace": "ns",
                    "type": "enum",
                    "symbols": ["a", "b"]
                }
            },  {
                "name": "f2",
                "type": ["ns.enum1", "int"],
                "default": "a"
            }
        ]
    }
    "#;
    let reader_schema = Schema::parse_str(reader_schema_str)?;
    let input = writer.into_inner()?;
    let reader = Reader::builder(&input[..])
        .reader_schema(&reader_schema)
        .build()?;
    let result = reader.collect::<Result<Vec<_>, _>>()?;

    assert_eq!(1, result.len());

    let expected = Value::Record(vec![
        ("f1".to_string(), Value::Enum(1, "b".to_string())),
        (
            "f2".to_string(),
            Value::Union(0, Box::new(Value::Enum(0, "a".to_string()))),
        ),
    ]);

    assert_eq!(expected, result[0]);

    // Test for reference to Fixed
    let writer_schema_str = r#"
    {
        "name": "record1",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": {
                    "name": "fixed1",
                    "namespace": "ns",
                    "type": "fixed",
                    "size": 3
                }
            }
        ]
    }
    "#;
    let writer_schema = Schema::parse_str(writer_schema_str)?;
    let mut writer = Writer::new(&writer_schema, Vec::new())?;
    let mut record = Record::new(writer.schema()).ok_or("Expected Some(Record), but got None")?;
    record.put("f1", Value::Fixed(3, vec![0, 1, 2]));
    writer.append_value(record)?;

    let reader_schema_str = r#"
    {
        "name": "record1",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": {
                    "name": "fixed1",
                    "namespace": "ns",
                    "type": "fixed",
                    "size": 3
                }
            },  {
                "name": "f2",
                "type": ["ns.fixed1", "int"],
                "default": "abc"
            }
        ]
    }
    "#;
    let reader_schema = Schema::parse_str(reader_schema_str)?;
    let input = writer.into_inner()?;
    let reader = Reader::builder(&input[..])
        .reader_schema(&reader_schema)
        .build()?;
    let result = reader.collect::<Result<Vec<_>, _>>()?;

    assert_eq!(1, result.len());

    let expected = Value::Record(vec![
        ("f1".to_string(), Value::Fixed(3, vec![0, 1, 2])),
        (
            "f2".to_string(),
            Value::Union(0, Box::new(Value::Fixed(3, vec![b'a', b'b', b'c']))),
        ),
    ]);

    assert_eq!(expected, result[0]);

    Ok(())
}

#[test]
fn test_avro_3847_union_field_with_default_value_of_ref_with_enclosing_namespace() -> TestResult {
    // Test for reference to Record
    let writer_schema_str = r#"
    {
        "name": "record1",
        "namespace": "ns",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": {
                    "name": "record2",
                    "type": "record",
                    "fields": [
                        {
                            "name": "f1_1",
                            "type": "int"
                        }
                    ]
                }
            }
        ]
    }
    "#;
    let writer_schema = Schema::parse_str(writer_schema_str)?;
    let mut writer = Writer::new(&writer_schema, Vec::new())?;
    let mut record = Record::new(writer.schema()).ok_or("Expected Some(Record), but got None")?;
    record.put("f1", Value::Record(vec![("f1_1".to_string(), 10.into())]));
    writer.append_value(record)?;

    let reader_schema_str = r#"
    {
        "name": "record1",
        "namespace": "ns",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": {
                    "name": "record2",
                    "type": "record",
                    "fields": [
                        {
                            "name": "f1_1",
                            "type": "int"
                        }
                    ]
                }
            },  {
                "name": "f2",
                "type": ["ns.record2", "int"],
                "default": {
                    "f1_1": 100
                }
            }
        ]
    }
    "#;
    let reader_schema = Schema::parse_str(reader_schema_str)?;
    let input = writer.into_inner()?;
    let reader = Reader::builder(&input[..])
        .reader_schema(&reader_schema)
        .build()?;
    let result = reader.collect::<Result<Vec<_>, _>>()?;

    assert_eq!(1, result.len());

    let expected = Value::Record(vec![
        (
            "f1".to_string(),
            Value::Record(vec![("f1_1".to_string(), 10.into())]),
        ),
        (
            "f2".to_string(),
            Value::Union(
                0,
                Box::new(Value::Record(vec![("f1_1".to_string(), 100.into())])),
            ),
        ),
    ]);

    assert_eq!(expected, result[0]);

    // Test for reference to Enum
    let writer_schema_str = r#"
    {
        "name": "record1",
        "namespace": "ns",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": {
                    "name": "enum1",
                    "type": "enum",
                    "symbols": ["a", "b"]
                }
            }
        ]
    }
    "#;
    let writer_schema = Schema::parse_str(writer_schema_str)?;
    let mut writer = Writer::new(&writer_schema, Vec::new())?;
    let mut record = Record::new(writer.schema()).ok_or("Expected Some(Record), but got None")?;
    record.put("f1", Value::Enum(1, "b".to_string()));
    writer.append_value(record)?;

    let reader_schema_str = r#"
    {
        "name": "record1",
        "namespace": "ns",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": {
                    "name": "enum1",
                    "type": "enum",
                    "symbols": ["a", "b"]
                }
            },  {
                "name": "f2",
                "type": ["ns.enum1", "int"],
                "default": "a"
            }
        ]
    }
    "#;
    let reader_schema = Schema::parse_str(reader_schema_str)?;
    let input = writer.into_inner()?;
    let reader = Reader::builder(&input[..])
        .reader_schema(&reader_schema)
        .build()?;
    let result = reader.collect::<Result<Vec<_>, _>>()?;

    assert_eq!(1, result.len());

    let expected = Value::Record(vec![
        ("f1".to_string(), Value::Enum(1, "b".to_string())),
        (
            "f2".to_string(),
            Value::Union(0, Box::new(Value::Enum(0, "a".to_string()))),
        ),
    ]);

    assert_eq!(expected, result[0]);

    // Test for reference to Fixed
    let writer_schema_str = r#"
    {
        "name": "record1",
        "namespace": "ns",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": {
                    "name": "fixed1",
                    "type": "fixed",
                    "size": 3
                }
            }
        ]
    }
    "#;
    let writer_schema = Schema::parse_str(writer_schema_str)?;
    let mut writer = Writer::new(&writer_schema, Vec::new())?;
    let mut record = Record::new(writer.schema()).ok_or("Expected Some(Record), but got None")?;
    record.put("f1", Value::Fixed(3, vec![0, 1, 2]));
    writer.append_value(record)?;

    let reader_schema_str = r#"
    {
        "name": "record1",
        "namespace": "ns",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": {
                    "name": "fixed1",
                    "type": "fixed",
                    "size": 3
                }
            },  {
                "name": "f2",
                "type": ["ns.fixed1", "int"],
                "default": "abc"
            }
        ]
    }
    "#;
    let reader_schema = Schema::parse_str(reader_schema_str)?;
    let input = writer.into_inner()?;
    let reader = Reader::builder(&input[..])
        .reader_schema(&reader_schema)
        .build()?;
    let result = reader.collect::<Result<Vec<_>, _>>()?;

    assert_eq!(1, result.len());

    let expected = Value::Record(vec![
        ("f1".to_string(), Value::Fixed(3, vec![0, 1, 2])),
        (
            "f2".to_string(),
            Value::Union(0, Box::new(Value::Fixed(3, vec![b'a', b'b', b'c']))),
        ),
    ]);

    assert_eq!(expected, result[0]);

    Ok(())
}

fn write_schema_for_default_value_test() -> apache_avro::AvroResult<Vec<u8>> {
    let writer_schema_str = r#"
    {
        "name": "record1",
        "namespace": "ns",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": "int"
            }
        ]
    }
    "#;
    let writer_schema = Schema::parse_str(writer_schema_str)?;
    let mut writer = Writer::new(&writer_schema, Vec::new())?;
    let mut record = Record::new(writer.schema())
        .ok_or("Expected Some(Record), but got None")
        .unwrap();
    record.put("f1", 10);
    writer.append_value(record)?;

    writer.into_inner()
}

#[test]
fn test_avro_3851_read_default_value_for_simple_record_field() -> TestResult {
    let reader_schema_str = r#"
    {
        "name": "record1",
        "namespace": "ns",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": "int"
            },  {
                "name": "f2",
                "type": "int",
                "default": 20
            }
        ]
    }
    "#;
    let reader_schema = Schema::parse_str(reader_schema_str)?;
    let input = write_schema_for_default_value_test()?;
    let reader = Reader::builder(&input[..])
        .reader_schema(&reader_schema)
        .build()?;
    let result = reader.collect::<Result<Vec<_>, _>>()?;

    assert_eq!(1, result.len());

    let expected = Value::Record(vec![
        ("f1".to_string(), Value::Int(10)),
        ("f2".to_string(), Value::Int(20)),
    ]);

    assert_eq!(expected, result[0]);

    Ok(())
}

#[test]
fn test_avro_3851_read_default_value_for_nested_record_field() -> TestResult {
    let reader_schema_str = r#"
    {
        "name": "record1",
        "namespace": "ns",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": "int"
            },  {
                "name": "f2",
                "type": {
                    "name": "record2",
                    "type": "record",
                    "fields": [
                        {
                            "name": "f1_1",
                            "type": "int"
                        }
                    ]
                },
                "default": {
                    "f1_1": 100
                }
            }
        ]
    }
    "#;
    let reader_schema = Schema::parse_str(reader_schema_str)?;
    let input = write_schema_for_default_value_test()?;
    let reader = Reader::builder(&input[..])
        .reader_schema(&reader_schema)
        .build()?;
    let result = reader.collect::<Result<Vec<_>, _>>()?;

    assert_eq!(1, result.len());

    let expected = Value::Record(vec![
        ("f1".to_string(), Value::Int(10)),
        (
            "f2".to_string(),
            Value::Record(vec![("f1_1".to_string(), 100.into())]),
        ),
    ]);

    assert_eq!(expected, result[0]);

    Ok(())
}

#[test]
fn test_avro_3851_read_default_value_for_enum_record_field() -> TestResult {
    let reader_schema_str = r#"
    {
        "name": "record1",
        "namespace": "ns",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": "int"
            },  {
                "name": "f2",
                "type": {
                    "name": "enum1",
                    "type": "enum",
                    "symbols": ["a", "b", "c"]
                },
                "default": "a"
            }
        ]
    }
    "#;
    let reader_schema = Schema::parse_str(reader_schema_str)?;
    let input = write_schema_for_default_value_test()?;
    let reader = Reader::builder(&input[..])
        .reader_schema(&reader_schema)
        .build()?;
    let result = reader.collect::<Result<Vec<_>, _>>()?;

    assert_eq!(1, result.len());

    let expected = Value::Record(vec![
        ("f1".to_string(), Value::Int(10)),
        ("f2".to_string(), Value::Enum(0, "a".to_string())),
    ]);

    assert_eq!(expected, result[0]);

    Ok(())
}

#[test]
fn test_avro_3851_read_default_value_for_fixed_record_field() -> TestResult {
    let reader_schema_str = r#"
    {
        "name": "record1",
        "namespace": "ns",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": "int"
            },  {
                "name": "f2",
                "type": {
                    "name": "fixed1",
                    "type": "fixed",
                    "size": 3
                },
                "default": "abc"
            }
        ]
    }
    "#;
    let reader_schema = Schema::parse_str(reader_schema_str)?;
    let input = write_schema_for_default_value_test()?;
    let reader = Reader::builder(&input[..])
        .reader_schema(&reader_schema)
        .build()?;
    let result = reader.collect::<Result<Vec<_>, _>>()?;

    assert_eq!(1, result.len());

    let expected = Value::Record(vec![
        ("f1".to_string(), Value::Int(10)),
        ("f2".to_string(), Value::Fixed(3, vec![b'a', b'b', b'c'])),
    ]);

    assert_eq!(expected, result[0]);

    Ok(())
}

#[test]
fn test_avro_3851_read_default_value_for_array_record_field() -> TestResult {
    let reader_schema_str = r#"
    {
        "name": "record1",
        "namespace": "ns",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": "int"
            },  {
                "name": "f2",
                "type": {
                    "type": "array",
                    "items": "int"
                },
                "default": [1, 2, 3]
            }
        ]
    }
    "#;
    let reader_schema = Schema::parse_str(reader_schema_str)?;
    let input = write_schema_for_default_value_test()?;
    let reader = Reader::builder(&input[..])
        .reader_schema(&reader_schema)
        .build()?;
    let result = reader.collect::<Result<Vec<_>, _>>()?;

    assert_eq!(1, result.len());

    let expected = Value::Record(vec![
        ("f1".to_string(), Value::Int(10)),
        (
            "f2".to_string(),
            Value::Array(vec![1.into(), 2.into(), 3.into()]),
        ),
    ]);

    assert_eq!(expected, result[0]);

    Ok(())
}

#[test]
fn test_avro_3851_read_default_value_for_map_record_field() -> TestResult {
    let reader_schema_str = r#"
    {
        "name": "record1",
        "namespace": "ns",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": "int"
            },  {
                "name": "f2",
                "type": {
                    "type": "map",
                    "values": "string"
                },
                "default": { "a": "A", "b": "B", "c": "C" }
            }
        ]
    }
    "#;
    let reader_schema = Schema::parse_str(reader_schema_str)?;
    let input = write_schema_for_default_value_test()?;
    let reader = Reader::builder(&input[..])
        .reader_schema(&reader_schema)
        .build()?;
    let result = reader.collect::<Result<Vec<_>, _>>()?;

    assert_eq!(1, result.len());

    let map = HashMap::from_iter([
        ("a".to_string(), "A".into()),
        ("b".to_string(), "B".into()),
        ("c".to_string(), "C".into()),
    ]);
    let expected = Value::Record(vec![
        ("f1".to_string(), Value::Int(10)),
        ("f2".to_string(), Value::Map(map)),
    ]);

    assert_eq!(expected, result[0]);

    Ok(())
}

#[test]
fn test_avro_3851_read_default_value_for_ref_record_field() -> TestResult {
    let writer_schema_str = r#"
    {
        "name": "record1",
        "namespace": "ns",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": {
                    "name": "record2",
                    "type": "record",
                    "fields": [
                        {
                            "name": "f1_1",
                            "type": "int"
                        }
                    ]
                }
            }
        ]
    }
    "#;
    let writer_schema = Schema::parse_str(writer_schema_str)?;
    let mut writer = Writer::new(&writer_schema, Vec::new())?;
    let mut record = Record::new(writer.schema()).ok_or("Expected Some(Record), but got None")?;
    record.put("f1", Value::Record(vec![("f1_1".to_string(), 10.into())]));
    writer.append_value(record)?;

    let reader_schema_str = r#"
    {
        "name": "record1",
        "namespace": "ns",
        "type": "record",
        "fields": [
            {
                "name": "f1",
                "type": {
                    "name": "record2",
                    "type": "record",
                    "fields": [
                        {
                            "name": "f1_1",
                            "type": "int"
                        }
                    ]
                }
            },  {
                "name": "f2",
                "type": "ns.record2",
                "default": { "f1_1": 100 }
            }
        ]
    }
    "#;
    let reader_schema = Schema::parse_str(reader_schema_str)?;
    let input = writer.into_inner()?;
    let reader = Reader::builder(&input[..])
        .reader_schema(&reader_schema)
        .build()?;
    let result = reader.collect::<Result<Vec<_>, _>>()?;

    assert_eq!(1, result.len());

    let expected = Value::Record(vec![
        (
            "f1".to_string(),
            Value::Record(vec![("f1_1".to_string(), 10.into())]),
        ),
        (
            "f2".to_string(),
            Value::Record(vec![("f1_1".to_string(), 100.into())]),
        ),
    ]);

    assert_eq!(expected, result[0]);

    Ok(())
}

#[test]
fn test_avro_3851_read_default_value_for_enum() -> TestResult {
    let writer_schema_str = r#"
    {
        "name": "enum1",
        "namespace": "ns",
        "type": "enum",
        "symbols": ["a", "b", "c"]
    }
    "#;
    let writer_schema = Schema::parse_str(writer_schema_str)?;
    let mut writer = Writer::new(&writer_schema, Vec::new())?;
    writer.append_value("c")?;

    let reader_schema_str = r#"
    {
        "name": "enum1",
        "namespace": "ns",
        "type": "enum",
        "symbols": ["a", "b"],
        "default": "a"
    }
    "#;
    let reader_schema = Schema::parse_str(reader_schema_str)?;
    let input = writer.into_inner()?;
    let reader = Reader::builder(&input[..])
        .reader_schema(&reader_schema)
        .build()?;
    let result = reader.collect::<Result<Vec<_>, _>>()?;

    assert_eq!(1, result.len());

    let expected = Value::Enum(0, "a".to_string());
    assert_eq!(expected, result[0]);

    Ok(())
}

#[test]
fn avro_rs_66_test_independent_canonical_form_primitives() -> TestResult {
    let record_primitive = r#"{
        "name": "Rec",
        "namespace": "ns",
        "type": "record",
        "fields": [
            {"name": "v", "type": "int"}
        ]
    }"#;

    let enum_primitive = r#"{
        "name": "En",
        "type": "enum",
        "symbols": [ "bar0", "bar1" ]
    }"#;

    let fixed_primitive = r#"{
        "name": "Fix",
        "type": "fixed",
        "size": 4
    }"#;

    let record_with_dependencies = r#"{
        "name": "RecWithDeps",
        "type": "record",
        "fields": [
            {"name": "v1", "type": "ns.Rec"},
            {"name": "v2", "type": "En"},
            {"name": "v3", "type": "Fix"},
            {"name": "v4", "type": "ns.Rec"},
            {"name": "v5", "type": "En"},
            {"name": "v6", "type": "Fix"}
        ]
    }"#;

    let record_with_no_dependencies = r#"{
        "name": "RecWithDeps",
        "type": "record",
        "fields": [
            {
                "name": "v1", "type": {
                    "name": "Rec",
                    "namespace": "ns",
                    "type": "record",
                    "fields": [
                        {"name": "v", "type": "int"}
                    ]
                }
            },
            {
                "name": "v2", "type": {
                    "name": "En",
                    "type": "enum",
                    "symbols": [ "bar0", "bar1" ]
                }
            },
            {"name": "v3", "type":
                {
                    "name": "Fix",
                    "type": "fixed",
                    "size": 4
                }
            },
            {"name": "v4", "type": "ns.Rec"},
            {"name": "v5", "type": "En"},
            {"name": "v6", "type": "Fix"}
        ]
    }"#;

    let independent_schema = Schema::parse_str(record_with_no_dependencies)?;
    let schema_strs = [
        fixed_primitive,
        enum_primitive,
        record_primitive,
        record_with_dependencies,
    ];

    for schema_str_perm in permutations(&schema_strs) {
        let schema_str_perm: Vec<&str> = schema_str_perm.iter().map(|s| **s).collect();
        let schemata = Schema::parse_list(&schema_str_perm)?;
        assert_eq!(schemata.len(), schema_strs.len());
        let test_schema = schemata
            .iter()
            .find(|a| a.name().unwrap().to_string() == *"RecWithDeps")
            .unwrap();

        assert_eq!(
            independent_schema.independent_canonical_form(&schemata)?,
            independent_schema.canonical_form()
        );

        assert_eq!(
            independent_schema.canonical_form(),
            test_schema.independent_canonical_form(&schemata)?
        );
    }
    Ok(())
}

#[test]
fn avro_rs_66_test_independent_canonical_form_usages() -> TestResult {
    let record_primitive = r#"{
        "name": "Rec",
        "namespace": "ns",
        "type": "record",
        "fields": [
            {"name": "v", "type": "int"}
        ]
    }"#;

    let record_usage = r#"{
        "name": "RecUsage",
        "type": "record",
        "fields": [
            {"name": "v1", "type": "ns.Rec"},
            {"name": "v2", "type": "ns.Rec"}
        ]
    }"#;
    let record_usage_independent = r#"{
        "name": "RecUsage",
        "type": "record",
        "fields": [
            {"name": "v1", "type": {
                "name": "ns.Rec", "type": "record","fields": [{"name": "v", "type": "int"}]}
            },
            {"name": "v2", "type": "ns.Rec"}
        ]
    }"#;

    let array_usage = r#"{
        "name": "ArrayUsage",
        "type": "record",
        "fields": [
            {"name": "field_one", "type": {"type": "array", "items": "ns.Rec"}},
            {"name": "field_two", "type": {"type": "array", "items": "ns.Rec"}}
        ]
    }"#;
    let array_usage_independent = r#"{
        "name": "ArrayUsage",
        "type": "record",
        "fields": [
            {"name": "field_one", "type": {"type": "array", "items": {
                "name": "ns.Rec", "type": "record","fields": [{"name": "v", "type": "int"}]}
            }},
            {"name": "field_two", "type": {"type": "array", "items": "ns.Rec"}}
        ]
    }"#;

    let union_usage = r#"{
        "name": "UnionUsage",
        "type": "record",
        "fields": [
            {"name": "field_one", "type": ["null", "ns.Rec"]},
            {"name": "field_two", "type": ["null", "ns.Rec"]}
        ]
    }"#;
    let union_usage_independent = r#"{
        "name": "UnionUsage",
        "type": "record",
        "fields": [
            {"name": "field_one", "type": ["null", {
                "name": "ns.Rec", "type": "record","fields": [{"name": "v", "type": "int"}]}
            ]},
            {"name": "field_two", "type": ["null", "ns.Rec"]}
        ]
    }"#;

    let map_usage = r#"{
        "name": "MapUsage",
        "type": "record",
        "fields": [
            {"name": "field_one", "type": {"type": "map", "values": "ns.Rec"}},
            {"name": "field_two", "type": {"type": "map", "values": "ns.Rec"}}
        ]
    }"#;
    let map_usage_independent = r#"{
        "name": "MapUsage",
        "type": "record",
        "fields": [
            {"name": "field_one", "type": {"type": "map", "values": {
                "name": "ns.Rec", "type": "record","fields": [{"name": "v", "type": "int"}]}
            }},
            {"name": "field_two", "type": {"type": "map", "values": "ns.Rec"}}
        ]
    }"#;

    let schema_strs = [
        record_primitive,
        record_usage,
        array_usage,
        map_usage,
        union_usage,
    ];

    for schema_str_perm in permutations(&schema_strs) {
        let schema_str_perm: Vec<&str> = schema_str_perm.iter().map(|s| **s).collect();
        let schemata = Schema::parse_list(&schema_str_perm)?;
        for schema in &schemata {
            match schema.name().unwrap().to_string().as_str() {
                "RecUsage" => {
                    assert_eq!(
                        schema.independent_canonical_form(&schemata)?,
                        Schema::parse_str(record_usage_independent)?.canonical_form()
                    );
                }
                "ArrayUsage" => {
                    assert_eq!(
                        schema.independent_canonical_form(&schemata)?,
                        Schema::parse_str(array_usage_independent)?.canonical_form()
                    );
                }
                "UnionUsage" => {
                    assert_eq!(
                        schema.independent_canonical_form(&schemata)?,
                        Schema::parse_str(union_usage_independent)?.canonical_form()
                    );
                }
                "MapUsage" => {
                    assert_eq!(
                        schema.independent_canonical_form(&schemata)?,
                        Schema::parse_str(map_usage_independent)?.canonical_form()
                    );
                }
                "ns.Rec" => {
                    assert_eq!(
                        schema.independent_canonical_form(&schemata)?,
                        schema.canonical_form()
                    );
                }
                other => unreachable!("Unknown schema name: {}", other),
            }
        }
    }
    Ok(())
}

#[test]
fn avro_rs_66_test_independent_canonical_form_deep_recursion() -> TestResult {
    let record_primitive = r#"{
        "name": "Rec",
        "namespace": "ns",
        "type": "record",
        "fields": [
            {"name": "v", "type": "int"}
        ]
    }"#;

    let record_usage = r#"{
        "name": "RecUsage",
        "type": "record",
        "fields": [
            {"name": "v1", "type": "ns.Rec"},
            {"name": "v2", "type": "ns.Rec"}
        ]
    }"#;

    let record_usage_usage = r#"{
        "name": "RecUsageUsage",
        "type": "record",
        "fields": [
            {"name": "r1", "type": "RecUsage"},
            {"name": "r2", "type": "RecUsage"}
        ]
    }"#;

    let record_usage_usage_independent = r#"{
        "name": "RecUsageUsage",
        "type": "record",
        "fields": [
            {"name": "r1", "type": {
                "name": "RecUsage",
                "type": "record",
                "fields": [
                    {
                        "name": "v1", "type": {
                            "name": "ns.Rec", "type": "record","fields": [{"name": "v", "type": "int"}]
                        }
                    },
                    {"name": "v2", "type": "ns.Rec"}
                ]
            }},
            {"name": "r2", "type": "RecUsage"}
        ]

    }"#;

    let schema_strs = [record_primitive, record_usage, record_usage_usage];

    for schema_str_perm in permutations(&schema_strs) {
        let schema_str_perm: Vec<&str> = schema_str_perm.iter().map(|s| **s).collect();
        let schemata = Schema::parse_list(&schema_str_perm)?;
        let ruu = schemata
            .iter()
            .find(|s| s.name().unwrap().to_string().as_str() == "RecUsageUsage")
            .unwrap();
        assert_eq!(
            ruu.independent_canonical_form(&schemata)?,
            Schema::parse_str(record_usage_usage_independent)?.canonical_form()
        );
    }
    Ok(())
}

#[test]
fn avro_rs_66_test_independent_canonical_form_missing_ref() -> TestResult {
    let record_primitive = r#"{
        "name": "Rec",
        "namespace": "ns",
        "type": "record",
        "fields": [
            {"name": "v", "type": "int"}
        ]
    }"#;

    let record_usage = r#"{
        "name": "RecUsage",
        "type": "record",
        "fields": [
            {"name": "v1", "type": "ns.Rec"}
        ]
    }"#;

    let schema_strs = [record_primitive, record_usage];
    let schemata = Schema::parse_list(schema_strs)?;
    assert!(matches!(
        schemata[1]
            .independent_canonical_form(&Vec::with_capacity(0))
            .map_err(Error::into_details), //NOTE - we're passing in an empty schemata
        Err(Details::SchemaResolutionError(..))
    ));
    Ok(())
}

#[test]
fn avro_rs_181_single_null_record() -> TestResult {
    let mut buff = Cursor::new(Vec::new());
    let schema = Schema::parse_str(r#""null""#)?;
    let mut writer = Writer::new(&schema, &mut buff)?;
    writer.append_value(Value::Null)?;
    writer.into_inner()?;
    buff.set_position(0);

    for val in Reader::new(buff)? {
        assert_eq!(Value::Null, val?);
    }

    Ok(())
}
