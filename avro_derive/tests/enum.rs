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

use apache_avro::reader::datum::GenericDatumReader;
use apache_avro::serde::AvroSchemaComponent;
use apache_avro::writer::datum::GenericDatumWriter;
use apache_avro::{AvroSchema, Reader, Schema, Writer};
use pretty_assertions::assert_eq;
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::collections::HashMap;

/// Takes in a type that implements the right combination of traits and runs it through a Serde Cycle and asserts the result is the same
#[expect(
    clippy::needless_pass_by_value,
    reason = "Significantly complicates the trait bounds"
)]
#[track_caller]
fn serde_assert<T>(obj: T)
where
    T: std::fmt::Debug + Serialize + DeserializeOwned + AvroSchema + PartialEq,
{
    assert_eq!(obj, serde(&obj));
}

#[track_caller]
fn serde<T>(obj: &T) -> T
where
    T: Serialize + DeserializeOwned + AvroSchema,
{
    de(&ser(obj))
}

#[track_caller]
fn ser<T>(obj: &T) -> Vec<u8>
where
    T: Serialize + AvroSchema,
{
    let schema = T::get_schema();
    GenericDatumWriter::builder(&schema)
        .build()
        .unwrap()
        .write_ser_to_vec(&obj)
        .unwrap()
}

#[track_caller]
fn de<T>(mut encoded: &[u8]) -> T
where
    T: DeserializeOwned + AvroSchema,
{
    assert!(!encoded.is_empty());
    let schema = T::get_schema();
    GenericDatumReader::builder(&schema)
        .build()
        .unwrap()
        .read_deser(&mut encoded)
        .unwrap()
}

#[test]
fn avro_rs_561_bare_union_untagged_empty_tuple_variant() {
    #[derive(Debug, Eq, PartialEq, AvroSchema, Serialize, Deserialize)]
    #[avro(repr = "bare_union")]
    #[serde(untagged)]
    enum C {
        A(),
    }

    serde_assert(C::A());
}

#[test]
fn avro_rs_561_bare_union_empty_tuple_variant() {
    #[derive(Debug, Eq, PartialEq, AvroSchema, Serialize, Deserialize)]
    #[avro(repr = "bare_union")]
    enum C {
        A(),
        B {},
    }

    serde_assert(C::A());
    serde_assert(C::B {});
}

#[test]
fn avro_rs_569_enum_repr_default() {
    #[derive(AvroSchema, Debug, Serialize, Deserialize, Clone, PartialEq)]
    enum Foo {
        A,
        B,
        #[serde(rename = "D")]
        C,
    }

    let schema = Schema::parse_str(
        r#"{
        "type": "enum",
        "name": "Foo",
        "symbols": ["A", "B", "D"]
    }"#,
    )
    .unwrap();

    assert_eq!(Foo::get_schema(), schema);
    serde_assert(Foo::A);
    serde_assert(Foo::B);
    serde_assert(Foo::C);
}

#[test]
fn avro_rs_569_enum_repr_enum() {
    #[derive(AvroSchema, Debug, Serialize, Deserialize, Clone, PartialEq)]
    #[avro(repr = "enum")]
    enum Foo {
        A,
        B,
        #[serde(rename = "D")]
        C,
    }

    let schema = Schema::parse_str(
        r#"{
        "type": "enum",
        "name": "Foo",
        "symbols": ["A", "B", "D"]
    }"#,
    )
    .unwrap();

    assert_eq!(Foo::get_schema(), schema);
    serde_assert(Foo::A);
    serde_assert(Foo::B);
    serde_assert(Foo::C);
}

#[test]
fn avro_rs_569_enum_repr_record_tag_content_plain() {
    #[derive(AvroSchema, Debug, Serialize, Deserialize, Clone, PartialEq)]
    #[avro(repr = "record_tag_content")]
    #[serde(tag = "type", content = "value")]
    enum Foo {
        A,
        B,
        #[serde(rename = "D")]
        C,
    }

    let schema = Schema::parse_str(
        r#"{
        "type": "record",
        "name": "Foo",
        "fields": [
            {
                "name": "type",
                "type": {
                    "type": "enum",
                    "name": "type",
                    "symbols": ["A", "B", "D"]
                }
            },
            {
                "name": "value",
                "type": [
                    "null"
                ]
            }
        ]
    }"#,
    )
    .unwrap();

    assert_eq!(Foo::get_schema(), schema);
    serde_assert(Foo::A);
    serde_assert(Foo::B);
    serde_assert(Foo::C);
}

#[test]
fn avro_rs_569_enum_repr_record_tag_content_tuple() {
    #[derive(AvroSchema, Debug, Serialize, Deserialize, Clone, PartialEq)]
    #[avro(repr = "record_tag_content")]
    #[serde(tag = "type", content = "value")]
    enum Foo {
        A,
        Alt {},
        B(String),
        #[serde(rename = "D")]
        C(
            String,
            #[serde(rename = "is_it_true", alias = "is_it_false")] bool,
        ),
    }

    let schema = Schema::parse_str(
        r#"{
        "type": "record",
        "name": "Foo",
        "fields": [
            {
                "name": "type",
                "type": {
                    "type": "enum",
                    "name": "type",
                    "symbols": ["A", "Alt", "B", "D"]
                }
            },
            {
                "name": "value",
                "type": [
                    "null",
                    {
                        "type": "record",
                        "name": "Alt",
                        "fields": []
                    },
                    "string",
                    {
                        "type": "record",
                        "name": "D",
                        "fields": [
                            { "name": "field_0", "type": "string" },
                            { "name": "is_it_true", "aliases": ["is_it_false"], "type": "boolean" }
                        ],
                        "org.apache.avro.rust.tuple": true
                    }
                ]
            }
        ]
    }"#,
    )
    .unwrap();

    assert_eq!(Foo::get_schema(), schema);
    serde_assert(Foo::A);
    serde_assert(Foo::Alt {});
    serde_assert(Foo::B("Something".to_string()));
    serde_assert(Foo::C("Something".to_string(), true));
}

#[test]
fn avro_rs_569_enum_repr_record_tag_content_struct() {
    #[derive(AvroSchema, Debug, Serialize, Deserialize, Clone, PartialEq)]
    #[avro(repr = "record_tag_content")]
    #[serde(tag = "type", content = "value")]
    enum Foo {
        A {},
        B {
            spam: String,
        },
        #[serde(rename = "D")]
        C {
            bar: String,
            #[serde(rename = "is_it_true", alias = "is_it_false")]
            other: bool,
        },
    }

    let schema = Schema::parse_str(
        r#"{
        "type": "record",
        "name": "Foo",
        "fields": [
            {
                "name": "type",
                "type": {
                    "type": "enum",
                    "name": "type",
                    "symbols": ["A", "B", "D"]
                }
            },
            {
                "name": "value",
                "type": [
                    {"type": "record", "name": "A", "fields": []},
                    {"type": "record", "name": "B", "fields": [{"name": "spam", "type": "string"}]},
                    {
                        "type": "record",
                        "name": "D",
                        "fields": [
                            { "name": "bar", "type": "string" },
                            { "name": "is_it_true", "aliases": ["is_it_false"], "type": "boolean" }
                        ]
                    }
                ]
            }
        ]
    }"#,
    )
    .unwrap();

    assert_eq!(Foo::get_schema(), schema);
    serde_assert(Foo::A {});
    serde_assert(Foo::B {
        spam: "Something".to_string(),
    });
    serde_assert(Foo::C {
        bar: "Something".to_string(),
        other: true,
    });
}

#[test]
fn avro_rs_569_enum_repr_bare_union_plain() {
    #[derive(AvroSchema, Debug, Serialize, Deserialize, Clone, PartialEq)]
    #[avro(repr = "bare_union")]
    #[serde(untagged)]
    enum Foo {
        A,
    }

    let schema = Schema::parse_str(r#"["null"]"#).unwrap();

    assert_eq!(Foo::get_schema(), schema);
    serde_assert(Foo::A);
}

#[test]
fn avro_rs_569_enum_repr_bare_union_tuple() {
    #[derive(AvroSchema, Debug, Serialize, Deserialize, Clone, PartialEq)]
    #[avro(repr = "bare_union")]
    #[serde(untagged)]
    enum Foo {
        B(String),
        #[serde(rename = "D")]
        C(
            String,
            #[serde(rename = "is_it_true", alias = "is_it_false")] bool,
        ),
    }

    let schema = Schema::parse_str(
        r#"[
        "string",
        {
            "type": "record",
            "name": "D",
            "fields": [
                { "name": "field_0", "type": "string" },
                { "name": "is_it_true", "aliases": ["is_it_false"], "type": "boolean" }
            ],
            "org.apache.avro.rust.tuple": true
        }
    ]"#,
    )
    .unwrap();

    assert_eq!(Foo::get_schema(), schema);
    serde_assert(Foo::B("Something".to_string()));
    serde_assert(Foo::C("Something".to_string(), true));
}

#[test]
fn avro_rs_569_enum_repr_record_internally_tagged_plain() {
    #[derive(AvroSchema, Debug, Serialize, Deserialize, Clone, PartialEq)]
    #[avro(repr = "record_internally_tagged")]
    #[serde(tag = "type")]
    enum Foo {
        A,
        B,
        #[serde(rename = "D")]
        C,
    }

    let schema = Schema::parse_str(
        r#"{
        "type": "record",
        "name": "Foo",
        "fields": [
            {
                "name": "type",
                "type": "string"
            }
        ]
    }"#,
    )
    .unwrap();

    assert_eq!(Foo::get_schema(), schema);
    serde_assert(Foo::A);
    serde_assert(Foo::B);
    serde_assert(Foo::C);
}

#[test]
#[should_panic(
    expected = "Newtype variant type must implement `get_record_fields` for internally tagged enums"
)]
fn avro_rs_569_enum_repr_record_internally_tagged_tuple_no_get_record_fields() {
    #[derive(AvroSchema, Debug, Serialize, Deserialize, Clone, PartialEq)]
    #[avro(repr = "record_internally_tagged")]
    #[serde(tag = "type")]
    enum Foo {
        B(String),
    }

    let _ = Foo::get_schema();
}

#[test]
fn avro_rs_569_enum_repr_record_internally_tagged_tuple() {
    #[derive(AvroSchema, Debug, Serialize, Deserialize, Clone, PartialEq)]
    #[avro(repr = "record_internally_tagged")]
    #[serde(tag = "type")]
    enum Foo {
        B(Bar),
    }

    #[derive(AvroSchema, Debug, Serialize, Deserialize, Clone, PartialEq)]
    struct Bar {
        spam: String,
    }

    let schema = Schema::parse_str(
        r#"{
        "type": "record",
        "name": "Foo",
        "fields": [
            {
                "name": "type",
                "type": "string"
            },
            {
                "name": "spam",
                "type": "string"
            }
        ]
    }"#,
    )
    .unwrap();

    assert_eq!(Foo::get_schema(), schema);
    serde_assert(Foo::B(Bar {
        spam: "Something".to_string(),
    }));
}

#[test]
fn avro_rs_569_enum_repr_record_internally_tagged_struct() {
    #[derive(AvroSchema, Debug, Serialize, Deserialize, Clone, PartialEq)]
    #[avro(repr = "record_internally_tagged")]
    #[serde(tag = "type")]
    enum Foo {
        A {},
        B {
            #[avro(default = r#""spam""#)]
            spam: String,
        },
        #[serde(rename = "D")]
        C {
            #[avro(default = r#""bar""#)]
            bar: String,
            #[serde(rename = "is_it_true", alias = "is_it_false")]
            #[avro(default = "true")]
            other: bool,
        },
    }

    let schema = Schema::parse_str(
        r#"{
        "type": "record",
        "name": "Foo",
        "fields": [
            {
                "name": "type",
                "type": "string"
            },
            {
                "name": "spam",
                "type": "string"
            },
            {
                "name": "bar",
                "type": "string"
            },
            {
                "name": "is_it_true",
                "aliases": ["is_it_false"],
                "type": "boolean"
            }
        ]
    }"#,
    )
    .unwrap();

    assert_eq!(Foo::get_schema(), schema);
    serde_assert(Foo::A {});
    serde_assert(Foo::B {
        spam: "Something".to_string(),
    });
    serde_assert(Foo::C {
        bar: "Something".to_string(),
        other: true,
    });
}

#[test]
#[should_panic(expected = "Missing default for skipped field 'spam' of schema")]
fn avro_rs_569_enum_repr_record_internally_tagged_struct_no_defaults() {
    #[derive(AvroSchema, Debug, Serialize, Deserialize, Clone, PartialEq)]
    #[avro(repr = "record_internally_tagged")]
    #[serde(tag = "type")]
    enum Foo {
        A {},
        B {
            spam: String,
        },
        #[serde(rename = "D")]
        C {
            bar: String,
            #[serde(rename = "is_it_true", alias = "is_it_false")]
            other: bool,
        },
    }

    serde_assert(Foo::A {});
}

#[test]
fn avro_rs_569_enum_repr_union_of_records_plain() {
    #[derive(AvroSchema, Debug, Serialize, Deserialize, Clone, PartialEq)]
    #[avro(repr = "union_of_records")]
    enum Foo {
        A,
        B,
        #[serde(rename = "D")]
        C,
    }

    let schema = Schema::parse_str(
        r#"[
        {"type": "record", "name": "A", "fields": []},
        {"type": "record", "name": "B", "fields": []},
        {"type": "record", "name": "D", "fields": []}
    ]"#,
    )
    .unwrap();

    assert_eq!(Foo::get_schema(), schema);
    serde_assert(Foo::A);
    serde_assert(Foo::B);
    serde_assert(Foo::C);
}

#[test]
fn avro_rs_569_enum_repr_union_of_records_tuple() {
    #[derive(AvroSchema, Debug, Serialize, Deserialize, Clone, PartialEq)]
    #[avro(repr = "union_of_records")]
    enum Foo {
        A(),
        B(String),
        #[serde(rename = "D")]
        C(
            String,
            #[serde(rename = "is_it_true", alias = "is_it_false")] bool,
        ),
    }

    let schema = Schema::parse_str(
        r#"[
        {"type": "record", "name": "A", "fields": [], "org.apache.avro.rust.tuple": true},
        {"type": "record", "name": "B", "fields": [{
            "name": "field_0", "type": "string"
        }], "org.apache.avro.rust.tuple": true, "org.apache.avro.rust.union_of_records": true },
        {"type": "record", "name": "D", "fields": [
            {"name": "field_0", "type": "string"},
            {"name": "is_it_true", "aliases": ["is_it_false"], "type": "boolean"}
        ], "org.apache.avro.rust.tuple": true}
    ]"#,
    )
    .unwrap();

    assert_eq!(Foo::get_schema(), schema);
    serde_assert(Foo::A());
    serde_assert(Foo::B("Something".to_string()));
    serde_assert(Foo::C("Something".to_string(), true));
}

#[test]
fn avro_rs_569_enum_repr_union_of_records_struct() {
    #[derive(AvroSchema, Debug, Serialize, Deserialize, Clone, PartialEq)]
    #[avro(repr = "union_of_records")]
    enum Foo {
        A {},
        B {
            spam: String,
        },
        #[serde(rename = "D")]
        C {
            bar: String,
            #[serde(rename = "is_it_true", alias = "is_it_false")]
            other: bool,
        },
    }

    let schema = Schema::parse_str(
        r#"[
        {"type": "record", "name": "A", "fields": []},
        {"type": "record", "name": "B", "fields": [{
            "name": "spam", "type": "string"
        }]},
        {"type": "record", "name": "D", "fields": [
            {"name": "bar", "type": "string"},
            {"name": "is_it_true", "aliases": ["is_it_false"], "type": "boolean"}
        ]}
    ]"#,
    )
    .unwrap();

    assert_eq!(Foo::get_schema(), schema);
    serde_assert(Foo::A {});
    serde_assert(Foo::B {
        spam: "Something".to_string(),
    });
    serde_assert(Foo::C {
        bar: "Something".to_string(),
        other: true,
    });
}

#[test]
fn avro_rs_569_enum_repr_bare_union_without_untagged_plain() {
    #[derive(AvroSchema, Debug, Serialize, Deserialize, Clone, PartialEq)]
    #[avro(repr = "bare_union")]
    enum Foo {
        A,
    }

    let schema = Schema::parse_str(r#"["null"]"#).unwrap();

    assert_eq!(Foo::get_schema(), schema);
    serde_assert(Foo::A);
}

#[test]
fn avro_rs_569_enum_repr_bare_union_without_untagged_tuple() {
    #[derive(AvroSchema, Debug, Serialize, Deserialize, Clone, PartialEq)]
    #[avro(repr = "bare_union")]
    enum Foo {
        B(String),
        #[serde(rename = "D")]
        C(
            String,
            #[serde(rename = "is_it_true", alias = "is_it_false")] bool,
        ),
    }

    let schema = Schema::parse_str(
        r#"[
        "string",
        {
            "type": "record",
            "name": "D",
            "fields": [
                { "name": "field_0", "type": "string" },
                { "name": "is_it_true", "aliases": ["is_it_false"], "type": "boolean" }
            ],
            "org.apache.avro.rust.tuple": true
        }
    ]"#,
    )
    .unwrap();

    assert_eq!(Foo::get_schema(), schema);
    serde_assert(Foo::B("Something".to_string()));
    serde_assert(Foo::C("Something".to_string(), true));
}

#[test]
fn avro_rs_569_enum_repr_bare_union_without_untagged_tuple_same_len() {
    #[derive(AvroSchema, Debug, Serialize, Deserialize, Clone, PartialEq)]
    #[avro(repr = "bare_union")]
    enum Foo {
        A(String, String),
        B(i32, i32),
    }

    let schema = Schema::parse_str(
        r#"[
        {
            "type": "record",
            "name": "A",
            "fields": [
                { "name": "field_0", "type": "string" },
                { "name": "field_1", "type": "string" }
            ],
            "org.apache.avro.rust.tuple": true
        },
        {
            "type": "record",
            "name": "B",
            "fields": [
                { "name": "field_0", "type": "int" },
                { "name": "field_1", "type": "int" }
            ],
            "org.apache.avro.rust.tuple": true
        }
    ]"#,
    )
    .unwrap();

    assert_eq!(Foo::get_schema(), schema);
    serde_assert(Foo::A("32".to_string(), "64".to_string()));
    serde_assert(Foo::B(32, 64));
}

#[test]
fn avro_rs_569_enum_repr_bare_union_without_untagged_tuple_and_struct_same_len() {
    #[derive(AvroSchema, Debug, Serialize, Deserialize, Clone, PartialEq)]
    #[avro(repr = "bare_union")]
    enum Foo {
        A { a: String, b: String },
        B(i32, i32),
    }

    let schema = Schema::parse_str(
        r#"[
        {
            "type": "record",
            "name": "A",
            "fields": [
                { "name": "a", "type": "string" },
                { "name": "b", "type": "string" }
            ]
        },
        {
            "type": "record",
            "name": "B",
            "fields": [
                { "name": "field_0", "type": "int" },
                { "name": "field_1", "type": "int" }
            ],
            "org.apache.avro.rust.tuple": true
        }
    ]"#,
    )
    .unwrap();

    assert_eq!(Foo::get_schema(), schema);
    serde_assert(Foo::A {
        a: "32".to_string(),
        b: "64".to_string(),
    });
    serde_assert(Foo::B(32, 64));
}

/// An enum with every kind of variant, represented as a union of records
#[derive(Debug, Clone, PartialEq, AvroSchema, Serialize, Deserialize)]
enum Data {
    Empty,
    Number(i32),
    Pair(i32, String),
    Point { x: i32, y: i32 },
}

impl Data {
    fn all() -> [Data; 4] {
        [
            Data::Empty,
            Data::Number(42),
            Data::Pair(1, "one".to_string()),
            Data::Point { x: 3, y: -4 },
        ]
    }
}

#[test]
fn avro_rs_812_union_of_records_used_twice() {
    #[derive(Debug, PartialEq, AvroSchema, Serialize, Deserialize)]
    #[serde(rename = "Two")]
    struct Two {
        a: Data,
        b: Data,
    }

    let schema = Schema::parse_str(
        r#"{
        "type": "record",
        "name": "Two",
        "fields": [
            {
                "name": "a",
                "type": [
                    {"type": "record", "name": "Empty", "fields": []},
                    {
                        "type": "record",
                        "name": "Number",
                        "org.apache.avro.rust.tuple": true,
                        "org.apache.avro.rust.union_of_records": true,
                        "fields": [{"name": "field_0", "type": "int"}]
                    },
                    {
                        "type": "record",
                        "name": "Pair",
                        "org.apache.avro.rust.tuple": true,
                        "fields": [
                            {"name": "field_0", "type": "int"},
                            {"name": "field_1", "type": "string"}
                        ]
                    },
                    {
                        "type": "record",
                        "name": "Point",
                        "fields": [
                            {"name": "x", "type": "int"},
                            {"name": "y", "type": "int"}
                        ]
                    }
                ]
            },
            {"name": "b", "type": ["Empty", "Number", "Pair", "Point"]}
        ]
    }"#,
    )
    .unwrap();
    // Compare the JSON, as `Schema::eq` sees a reference and a definition as equal
    assert_eq!(
        serde_json::to_value(Two::get_schema()).unwrap(),
        serde_json::to_value(&schema).unwrap()
    );

    for a in Data::all() {
        for b in Data::all() {
            serde_assert(Two { a: a.clone(), b });
        }
    }
}

#[test]
fn avro_rs_812_union_of_records_used_twice_in_file() {
    #[derive(Debug, PartialEq, AvroSchema, Serialize, Deserialize)]
    struct Two {
        a: Data,
        b: Data,
    }

    let schema = Two::get_schema();
    let value = Two {
        a: Data::Number(1),
        b: Data::Point { x: 2, y: 3 },
    };
    let mut writer = Writer::new(&schema, Vec::new()).unwrap();
    writer.append_ser(&value).unwrap();
    let file = writer.into_inner().unwrap();

    let reader = Reader::new(&file[..]).unwrap();
    assert_eq!(reader.writer_schema(), &schema);
    let values: Vec<Two> = reader.into_deser_iter().map(Result::unwrap).collect();
    assert_eq!(values, [value]);
}

#[test]
fn avro_rs_812_union_of_records_used_in_containers() {
    #[derive(Debug, PartialEq, AvroSchema, Serialize, Deserialize)]
    struct Inner {
        data: Data,
    }

    #[derive(Debug, PartialEq, AvroSchema, Serialize, Deserialize)]
    struct Containers {
        list: Vec<Data>,
        map: HashMap<String, Data>,
        boxed: Box<Data>,
        array: [Data; 2],
        inner: Inner,
        optional_inner: Option<Inner>,
    }

    serde_assert(Containers {
        list: Data::all().into(),
        map: HashMap::from([("key".to_string(), Data::Number(1))]),
        boxed: Box::new(Data::Empty),
        array: [Data::Number(2), Data::Pair(3, "three".to_string())],
        inner: Inner { data: Data::Empty },
        optional_inner: Some(Inner {
            data: Data::Point { x: 4, y: 5 },
        }),
    });
}

#[test]
fn avro_rs_812_union_of_records_recursive() {
    #[derive(Debug, PartialEq, AvroSchema, Serialize, Deserialize)]
    enum Tree {
        // The recursive variant is first, so `Leaf` is defined inside of `Node`
        Node { left: Box<Tree>, right: Box<Tree> },
        Leaf(i32),
    }

    serde_assert(Tree::Node {
        left: Box::new(Tree::Leaf(1)),
        right: Box::new(Tree::Node {
            left: Box::new(Tree::Leaf(2)),
            right: Box::new(Tree::Leaf(3)),
        }),
    });
}

#[test]
fn avro_rs_812_union_of_records_in_namespaces() {
    #[derive(Debug, PartialEq, AvroSchema, Serialize, Deserialize)]
    #[avro(namespace = "first")]
    struct First {
        a: Data,
        b: Data,
    }

    #[derive(Debug, PartialEq, AvroSchema, Serialize, Deserialize)]
    #[avro(namespace = "second")]
    struct Second {
        a: Data,
        b: Data,
    }

    #[derive(Debug, PartialEq, AvroSchema, Serialize, Deserialize)]
    struct Both {
        first: First,
        second: Second,
    }

    // `first.Number` and `second.Number` are different schemas, so both need a definition
    let json = serde_json::to_value(Both::get_schema()).unwrap();
    for (index, namespace) in ["first", "second"].into_iter().enumerate() {
        let fields = &json["fields"][index]["type"]["fields"];
        assert!(fields[0]["type"][1].is_object());
        assert_eq!(fields[1]["type"][1], format!("{namespace}.Number"));
    }

    serde_assert(Both {
        first: First {
            a: Data::Number(1),
            b: Data::Number(2),
        },
        second: Second {
            a: Data::Empty,
            b: Data::Point { x: 3, y: 4 },
        },
    });
}

#[test]
fn avro_rs_812_bare_union_used_twice() {
    #[derive(Debug, PartialEq, AvroSchema, Serialize, Deserialize)]
    #[avro(repr = "bare_union")]
    enum Bare {
        Null,
        Number(i32),
        Point { x: i32, y: i32 },
        // Recursive through a record
        Nested { inner: Vec<Bare> },
    }

    #[derive(Debug, PartialEq, AvroSchema, Serialize, Deserialize)]
    #[avro(repr = "bare_union")]
    #[serde(untagged)]
    enum Untagged {
        Null,
        Text(String),
        Size(i32, i32),
    }

    #[derive(Debug, PartialEq, AvroSchema, Serialize, Deserialize)]
    struct Two {
        a: Bare,
        b: Bare,
        c: Untagged,
        d: Untagged,
        e: Untagged,
    }

    serde_assert(Two {
        a: Bare::Nested {
            inner: vec![Bare::Number(1), Bare::Null],
        },
        b: Bare::Point { x: 2, y: 3 },
        c: Untagged::Null,
        d: Untagged::Text("text".to_string()),
        e: Untagged::Size(4, 5),
    });
}

#[test]
fn avro_rs_812_bare_union_recursive() {
    #[derive(Debug, PartialEq, AvroSchema, Serialize, Deserialize)]
    struct Node {
        children: Vec<Tree>,
    }

    #[derive(Debug, PartialEq, AvroSchema, Serialize, Deserialize)]
    #[avro(repr = "bare_union")]
    enum Tree {
        Leaf(i32),
        Node(Node),
    }

    serde_assert(Tree::Node(Node {
        children: vec![
            Tree::Leaf(1),
            Tree::Node(Node {
                children: vec![Tree::Leaf(2)],
            }),
        ],
    }));

    // There is no named schema between `Json` and the nested `Json`, so this can't be written in Avro.
    // It should be an error and not a stack overflow.
    #[derive(AvroSchema)]
    #[avro(repr = "bare_union")]
    #[expect(dead_code, reason = "Only the schema is used")]
    enum Json {
        Number(i64),
        Array(Vec<Json>),
        Object(HashMap<String, Json>),
    }

    let error = Writer::new(&Json::get_schema(), Vec::new()).err().unwrap();
    assert_eq!(error.to_string(), "Unresolved schema reference: Json");
}

#[test]
fn avro_rs_812_record_tag_content_flattened_twice() {
    #[derive(AvroSchema, Serialize)]
    #[serde(tag = "kind", content = "value")]
    enum Tagged {
        Number(i32),
        Point { x: i32, y: i32 },
    }

    #[derive(AvroSchema, Serialize)]
    struct A {
        #[serde(flatten)]
        tagged: Tagged,
    }

    #[derive(AvroSchema, Serialize)]
    struct B {
        #[serde(flatten)]
        tagged: Tagged,
    }

    #[derive(AvroSchema, Serialize)]
    struct Two {
        a: A,
        b: B,
        c: Tagged,
    }

    let json = serde_json::to_value(Two::get_schema()).unwrap();
    assert_eq!(json["fields"][1]["type"]["fields"][0]["type"], "kind");

    // Only check writing, reading back a flattened enum with a tag and content fails in Serde
    let encoded = ser(&Two {
        a: A {
            tagged: Tagged::Number(1),
        },
        b: B {
            tagged: Tagged::Point { x: 2, y: 3 },
        },
        c: Tagged::Number(4),
    });
    assert_eq!(encoded, [0, 0, 2, 2, 2, 4, 6, 0, 0, 8]);
}

#[test]
fn avro_rs_812_record_tag_content_flattened_recursive() {
    #[derive(AvroSchema, Serialize)]
    #[serde(tag = "kind", content = "value")]
    enum Tagged {
        Number(i32),
        Nested(Vec<Nested>),
    }

    #[derive(AvroSchema, Serialize)]
    struct Nested {
        #[serde(flatten)]
        tagged: Tagged,
    }

    // The outer `kind` is the first one in the schema, so that's where it must be defined
    let encoded = ser(&Tagged::Nested(vec![Nested {
        tagged: Tagged::Number(1),
    }]));
    assert_eq!(encoded, [2, 2, 2, 0, 0, 2, 0]);
}

#[test]
fn avro_rs_812_other_types_used_twice() {
    #[derive(Debug, PartialEq, AvroSchema, Serialize, Deserialize)]
    enum Plain {
        One,
        Two,
    }

    #[derive(Debug, PartialEq, AvroSchema, Serialize, Deserialize)]
    #[serde(tag = "kind", content = "value")]
    enum TagContent {
        Empty,
        Number(i32),
        Point { x: i32 },
    }

    #[derive(Debug, PartialEq, AvroSchema, Serialize, Deserialize)]
    #[serde(tag = "kind")]
    enum InternallyTagged {
        Point { x: i32 },
    }

    #[derive(Debug, PartialEq, AvroSchema, Serialize, Deserialize)]
    struct Generic<T: AvroSchemaComponent> {
        value: T,
    }

    #[derive(Debug, PartialEq, AvroSchema, Serialize, Deserialize)]
    struct Twice {
        plain: Plain,
        plains: Vec<Plain>,
        tag_content: TagContent,
        tag_contents: Vec<TagContent>,
        internally_tagged: InternallyTagged,
        internally_tagged_again: InternallyTagged,
        generic: Generic<i32>,
        generics: Option<Generic<i32>>,
        fixed: u64,
        fixed_again: u64,
    }

    serde_assert(Twice {
        plain: Plain::One,
        plains: vec![Plain::Two],
        tag_content: TagContent::Empty,
        tag_contents: vec![TagContent::Number(1), TagContent::Point { x: 2 }],
        internally_tagged: InternallyTagged::Point { x: 1 },
        internally_tagged_again: InternallyTagged::Point { x: 2 },
        generic: Generic { value: 3 },
        generics: Some(Generic { value: 4 }),
        fixed: 5,
        fixed_again: 6,
    });
}

/// A name that is used for two different schemas must stay an error, instead of becoming a reference
/// to the wrong schema.
#[test]
fn avro_rs_812_different_types_with_the_same_name() {
    #[track_caller]
    fn assert_duplicate<T: AvroSchema>(name: &str) {
        let schema = T::get_schema();
        let error = Writer::new(&schema, Vec::new())
            .err()
            .expect("The name is used for two different schemas");
        assert_eq!(
            error.to_string(),
            format!("Two named schema defined for same fullname: {name}.")
        );
    }

    #[derive(AvroSchema)]
    #[expect(dead_code, reason = "Only the schema is used")]
    enum Other {
        Number(String),
    }

    #[derive(AvroSchema)]
    #[expect(dead_code, reason = "Only the schema is used")]
    struct TwoEnums {
        a: Data,
        b: Other,
    }
    assert_duplicate::<TwoEnums>("Number");

    #[derive(AvroSchema)]
    #[expect(dead_code, reason = "Only the schema is used")]
    struct Circle {
        radius: i32,
    }

    #[derive(AvroSchema)]
    #[expect(dead_code, reason = "Only the schema is used")]
    enum Shape {
        Circle(Circle),
    }
    assert_duplicate::<Shape>("Circle");

    #[derive(AvroSchema)]
    #[expect(dead_code, reason = "Only the schema is used")]
    enum Generic<T: AvroSchemaComponent> {
        Value(T),
    }

    #[derive(AvroSchema)]
    #[expect(dead_code, reason = "Only the schema is used")]
    struct TwoGenerics {
        a: Generic<i32>,
        b: Generic<String>,
    }
    assert_duplicate::<TwoGenerics>("Value");
}
