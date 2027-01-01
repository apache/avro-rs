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
//! Fields that the reader's schema only knows under an alias.

use apache_avro::{
    AvroResult, Reader, Schema, Writer,
    reader::datum::GenericDatumReader,
    schema::{Name, RecordField, RecordSchema},
    types::Value,
    writer::datum::GenericDatumWriter,
};
use pretty_assertions::assert_eq;
use serde_json::{Value as Json, json};

fn record(name: &str, fields: &[Json]) -> Json {
    json!({"type": "record", "name": name, "fields": fields})
}

fn field(name: &str, schema: impl Into<Json>) -> Json {
    json!({"name": name, "type": schema.into()})
}

/// The field `new` with the alias `old`.
fn new(schema: impl Into<Json>) -> Json {
    json!({"name": "new", "type": schema.into(), "aliases": ["old"]})
}

fn new_or_0() -> Json {
    with(new("int"), "default", json!(0))
}

fn with(mut schema: Json, key: &str, value: Json) -> Json {
    schema[key] = value;
    schema
}

fn array(items: &Json) -> Json {
    json!({"type": "array", "items": items})
}

fn map(values: &Json) -> Json {
    json!({"type": "map", "values": values})
}

fn parse(schema: &Json) -> Schema {
    Schema::parse(schema.clone()).unwrap()
}

/// A record value.
fn rec<const N: usize>(fields: [(&str, Value); N]) -> Value {
    Value::Record(fields.map(|(name, value)| (name.to_string(), value)).into())
}

fn int(value: i32) -> Value {
    Value::Int(value)
}

fn variant(index: u32, value: Value) -> Value {
    Value::Union(index, Box::new(value))
}

fn in_map(value: Value) -> Value {
    Value::Map([("k".to_string(), value)].into())
}

fn write_datum(writer: &Schema, value: &Value) -> Vec<u8> {
    let writer = GenericDatumWriter::builder(writer).build().unwrap();
    writer.write_value_to_vec(value.clone()).unwrap()
}

fn read_datum(writer: &Schema, reader: &Schema, value: &Value) -> AvroResult<Value> {
    let datum = write_datum(writer, value);
    let mut rest = &datum[..];
    let reader = GenericDatumReader::builder(writer)
        .reader_schema(reader)
        .build()?;
    let value = reader.read_value(&mut rest)?;
    assert!(rest.is_empty(), "{rest:?} is left");
    Ok(value)
}

/// Reads the two values of a file.
fn read_file(file: &[u8], reader: &Schema) -> AvroResult<Value> {
    let file = Reader::builder(file).reader_schema(reader).build()?;
    let mut values = file.collect::<AvroResult<Vec<_>>>()?;
    assert_eq!(values.len(), 2);
    assert_eq!(values[0], values[1]);
    Ok(values.remove(0))
}

/// Read the value as a single datum, and from a file that has it twice.
fn read(writer: &Json, reader: &Json, value: &Value) -> [AvroResult<Value>; 2] {
    let (writer, reader) = (parse(writer), parse(reader));
    let mut file = Writer::new(&writer, Vec::new()).unwrap();
    file.append_value(value.clone()).unwrap();
    file.append_value(value.clone()).unwrap();
    let file = file.into_inner().unwrap();
    let header = Reader::builder(&file[..])
        .reader_schema(&reader)
        .build()
        .unwrap();
    assert_eq!(
        header.writer_schema().canonical_form(),
        writer.canonical_form()
    );
    [
        read_datum(&writer, &reader, value),
        read_file(&file, &reader),
    ]
}

#[track_caller]
fn check(writer: &Json, reader: &Json, value: &Value, expected: &Value) {
    for value in read(writer, reader, value) {
        assert_eq!(value.unwrap(), *expected);
    }
}

#[track_caller]
fn check_error(result: AvroResult<Value>, expected: &str) {
    assert_eq!(result.unwrap_err().to_string(), expected);
}

/// A file with a header that `Writer` can't write, as it leaves out an empty namespace.
///
/// It has two values that are written as `datum`.
fn file_by_hand(schema: &Json, datum: &[u8]) -> Vec<u8> {
    let schema = schema.to_string();
    let len = schema.len() * 2;
    let marker = [1; 16];
    let mut file = b"Obj\x01\x02\x16avro.schema".to_vec();
    file.extend([(len % 128) as u8 | 128, u8::try_from(len / 128).unwrap()]);
    file.extend(schema.as_bytes());
    file.push(0);
    file.extend(marker);
    file.extend([4, u8::try_from(datum.len() * 4).unwrap()]);
    file.extend(datum);
    file.extend(datum);
    file.extend(marker);
    file
}

#[test]
fn avro_rs_801_renamed_field() {
    let writer = record("T", &[field("id", "int"), field("old", "int")]);
    let old = rec([("id", int(9)), ("old", int(7))]);
    let cases = [
        (new("int"), int(7)),
        (with(new("long"), "default", json!(0)), Value::Long(7)),
    ];
    for (new, value) in cases {
        let reader = record("T", &[new, field("id", "int")]);
        let expected = rec([("new", value), ("id", int(9))]);
        check(&writer, &reader, &old, &expected);

        let nullable = json!(["null", reader]);
        let in_union = variant(1, expected.clone());
        check(&writer, &nullable, &old, &in_union);
        let written = variant(1, old.clone());
        check(&json!(["null", writer]), &nullable, &written, &in_union);

        let [written, items] = [&old, &expected].map(|value| Value::Array(vec![value.clone()]));
        check(&array(&writer), &array(&reader), &written, &items);
        check(
            &map(&writer),
            &map(&reader),
            &in_map(old.clone()),
            &in_map(expected.clone()),
        );

        let nested = |inner: &Json| record("O", &[field("a", json!(["null", inner]))]);
        let [written, expected] = [&old, &expected].map(|v| rec([("a", variant(1, v.clone()))]));
        check(&nested(&writer), &nested(&reader), &written, &expected);
    }
}

#[test]
fn avro_rs_801_second_use_of_a_record() {
    let outer = |inner: Json| record("O", &[field("a", inner), field("b", "T")]);
    let writer = outer(record("T", &[field("p", "int"), field("old", "int")]));
    let written = |p, old| rec([("p", int(p)), ("old", int(old))]);
    let old = rec([("a", written(1, 2)), ("b", written(3, 4))]);

    let reader = outer(record("T", &[field("p", "int"), new("int")]));
    let both = |p, new| rec([("p", int(p)), ("new", int(new))]);
    check(
        &writer,
        &reader,
        &old,
        &rec([("a", both(1, 2)), ("b", both(3, 4))]),
    );

    // The reader has other fields
    let reader = outer(record("T", &[new("int")]));
    let only = |new| rec([("new", int(new))]);
    check(
        &writer,
        &reader,
        &old,
        &rec([("a", only(2)), ("b", only(4))]),
    );

    // In a file, a reference is looked up in the reader's schema. That doesn't have this name
    let reader = with(record("N", &[new("int")]), "aliases", json!(["T"]));
    let reader = record("O", &[field("a", reader), field("b", "N")]);
    let [datum, file] = read(&writer, &reader, &old);
    assert_eq!(datum.unwrap(), rec([("a", only(2)), ("b", only(4))]));
    check_error(file, "Unresolved schema reference: T");
}

#[test]
fn avro_rs_801_recursive_record() {
    let writer = record(
        "T",
        &[field("id", "int"), field("old", json!(["null", "T"]))],
    );
    let new = with(new(json!(["null", "T"])), "default", json!(null));
    let reader = record("T", &[new, field("id", "int")]);
    let old = |id, old| rec([("id", int(id)), ("old", old)]);
    let expected = |new, id| rec([("new", new), ("id", int(id))]);
    let null = || variant(0, Value::Null);
    check(
        &writer,
        &reader,
        &old(1, variant(1, old(2, variant(1, old(3, null()))))),
        &expected(variant(1, expected(variant(1, expected(null(), 3)), 2)), 1),
    );
}

#[test]
fn avro_rs_801_record_with_another_name() {
    let old = rec([("old", int(7))]);
    for (written, name, aliases, expected) in [
        ("A", "N", json!(["A"]), 7),
        ("a.A", "a.N", json!(["A"]), 7),
        ("a.A", "N", json!(["a.A"]), 7),
        ("A", "p.N", json!([".A"]), 7),
        // The alias of the field is for another record
        ("A", "N", json!([]), 0),
        ("a.A", "b.A", json!([]), 0),
        ("a.A", "b.N", json!(["A"]), 0),
        ("p.A", "p.N", json!([".A"]), 0),
    ] {
        let writer = record(written, &[field("old", "int")]);
        let reader = with(record(name, &[new_or_0()]), "aliases", aliases);
        check(&writer, &reader, &old, &rec([("new", int(expected))]));
    }

    // Two records have the alias
    let reader = |name| with(record(name, &[new_or_0()]), "aliases", json!(["A"]));
    let writer = record("O", &[field("a", record("A", &[field("old", "int")]))]);
    let y = with(
        field("y", json!(["null", reader("Y")])),
        "default",
        json!(null),
    );
    let reader = record("O", &[field("a", reader("X")), y]);
    let expected = rec([
        ("a", rec([("new", int(0))])),
        ("y", variant(0, Value::Null)),
    ]);
    check(&writer, &reader, &rec([("a", old)]), &expected);
}

#[test]
fn avro_rs_801_name_is_not_clear() {
    let names = |names: &[&str]| {
        let fields: Vec<_> = names.iter().map(|name| field(name, "int")).collect();
        record("T", &fields)
    };
    // The field has its own name too
    let reader = record("T", &[new_or_0()]);
    let written = rec([("old", int(7)), ("new", int(11))]);
    check(
        &names(&["old", "new"]),
        &reader,
        &written,
        &rec([("new", int(11))]),
    );

    // Two aliases of the field
    let reader = record("T", &[with(new_or_0(), "aliases", json!(["old", "older"]))]);
    let written = rec([("older", int(7))]);
    check(
        &names(&["older"]),
        &reader,
        &written,
        &rec([("new", int(7))]),
    );
    let written = rec([("old", int(7)), ("older", int(8))]);
    check(
        &names(&["old", "older"]),
        &reader,
        &written,
        &rec([("new", int(0))]),
    );
}

#[test]
fn avro_rs_801_renamed_field_has_to_fit() {
    let writer = record("T", &[field("old", "int")]);
    let reader = record("T", &[with(new("string"), "default", json!("d"))]);
    for result in read(&writer, &reader, &rec([("old", int(7))])) {
        check_error(
            result,
            "Expected Value::String, Value::Bytes or Value::Fixed, got: Int(7)",
        );
    }
}

#[test]
fn avro_rs_801_no_new_names_with_two_records_in_a_union() {
    let id = || field("id", "int");
    let old = rec([("id", int(9)), ("old", int(7))]);
    let expected = rec([("id", int(9)), ("new", int(0))]);
    let writer = record("T", &[id(), field("old", "int")]);
    let reader = record("T", &[id(), new_or_0()]);
    let other = record("Other", &[field("new", "int")]);

    // With the new name this would be the other record, without the id
    let union = json!([other, reader]);
    let in_union = variant(1, expected.clone());
    check(&writer, &union, &old, &in_union);
    let [written, items] = [&old, &in_union].map(|value| Value::Array(vec![value.clone()]));
    check(&array(&writer), &array(&union), &written, &items);
    check(
        &map(&writer),
        &map(&union),
        &in_map(old.clone()),
        &in_map(in_union.clone()),
    );

    // A map can be read as a record
    let fits = record("R", &[field("k", other.clone())]);
    let with_map = json!([fits, map(&reader)]);
    let in_union = variant(1, in_map(expected.clone()));
    check(&map(&writer), &with_map, &in_map(old.clone()), &in_union);

    // The union has references
    let nullable = |name: &str, schema: &Json| {
        with(field(name, json!(["null", schema])), "default", json!(null))
    };
    let union = field("a", json!(["Other", "T"]));
    let reader = record("O", &[nullable("x", &other), nullable("y", &reader), union]);
    let writer = record("O", &[field("a", writer)]);
    let null = || variant(0, Value::Null);
    let expected = rec([("x", null()), ("y", null()), ("a", variant(1, expected))]);
    check(&writer, &reader, &rec([("a", old)]), &expected);
}

#[test]
fn avro_rs_801_nothing_changes_without_a_renamed_field() {
    let id = [field("id", "int")];
    let nine = rec([("id", int(9))]);
    let with_alias = |schema, alias: &str| with(schema, "aliases", json!([alias]));

    // Only the records have aliases
    let writer = record("A", &[field("v", record("a.T", &id))]);
    let v = json!([record("b.T", &id), record("a.T", &[])]);
    let reader = json!(["null", with_alias(record("B", &[field("v", v)]), "A")]);
    let expected = variant(1, rec([("v", variant(0, nine.clone()))]));
    check(&writer, &reader, &rec([("v", nine)]), &expected);

    // An alias that nothing was written with, in nested records and arrays
    let nested = |x: Json| {
        let c = record("C", &[x]);
        let b = record("B", &[field("c", c)]);
        array(&record("A", &[field("b", b)]))
    };
    let x = field("x", array(&array(&json!("int"))));
    let nullable = field(
        "x",
        json!(["null", array(&json!(["null", array(&json!("int"))]))]),
    );
    let value = |x| {
        let c = rec([("x", x)]);
        Value::Array(vec![rec([("b", rec([("c", c)]))])])
    };
    let expected = value(variant(1, Value::Array(vec![])));
    let reader = nested(with_alias(nullable, "unused"));
    check(&nested(x), &reader, &value(Value::Array(vec![])), &expected);

    // The second use of the record in a file still has the reader's definition
    let outer = |t: Json| record("O", &[field("a", t), field("b", "T")]);
    let writer = parse(&outer(record("T", &[field("p", "int"), field("x", "int")])));
    let reader = parse(&outer(record(
        "T",
        &[with_alias(field("x", "int"), "unused")],
    )));
    let t = |p, x| rec([("p", int(p)), ("x", int(x))]);
    let mut file = Writer::new(&writer, Vec::new()).unwrap();
    file.append_value(rec([("a", t(1, 2)), ("b", t(3, 4))]))
        .unwrap();
    let file = file.into_inner().unwrap();
    let mut file = Reader::builder(&file[..])
        .reader_schema(&reader)
        .build()
        .unwrap();
    let x = |x| rec([("x", int(x))]);
    assert_eq!(
        file.next().unwrap().unwrap(),
        rec([("a", x(2)), ("b", x(3))])
    );
}

#[test]
fn avro_rs_801_explicit_schemata() {
    let read = |writer: &str,
                writer_schemata: &[&str],
                reader: &str,
                reader_schemata: &[&str],
                datum: &[u8]| {
        let parse = |root: &str, others: &[&str]| {
            let (root, others) = Schema::parse_str_with_list(root, others).unwrap();
            [vec![root], others].concat()
        };
        let writers = parse(writer, writer_schemata);
        let readers = parse(reader, reader_schemata);
        let mut rest = datum;
        let result = GenericDatumReader::builder(&writers[0])
            .writer_schemata(writers.iter().rev().collect())?
            .reader_schema(&readers[0])
            // The root isn't here
            .reader_schemata(readers[1..].iter().collect())?
            .build()?
            .read_value(&mut rest);
        assert!(result.is_err() || rest.is_empty());
        result
    };
    let q = record("X", &[field("q", "int")]).to_string();
    let outer = |i: Json| record("O", &[field("a", i), field("b", "X")]).to_string();

    // The record with the alias is defined in the root
    let writer = outer(record("I", &[field("old", "int")]));
    let reader = outer(record("I", &[new_or_0()]));
    let result = read(&writer, &[&q], &reader, &[&q], &[14, 18]);
    let expected = rec([("a", rec([("new", int(7))])), ("b", rec([("q", int(9))]))]);
    assert_eq!(result.unwrap(), expected);

    // It is defined outside of the root
    let writer = outer(json!("I"));
    let i = record("I", &[field("old", "int")]).to_string();
    let i_new = record("I", &[new_or_0()]).to_string();
    let result = read(&writer, &[&i, &q], &writer, &[&i_new, &q], &[14, 18]);
    assert_eq!(result.unwrap(), expected);
}

#[test]
fn avro_rs_801_unused_schemata() {
    // `E` is given, but it isn't written. And `T` isn't given
    let e = parse(&record("E", &[field("old", "int")]));
    let t = record("T", &[field("x", "int")]);
    let writer = parse(&record("O", &[field("a", t), field("b", "T")]));
    let extra = field("extra", json!(["null", record("E", &[new("int")])]));
    let reader = parse(&record("O", &[with(extra, "default", json!(null))]));

    let result = GenericDatumReader::builder(&writer)
        .writer_schemata(vec![&e])
        .unwrap()
        .reader_schema(&reader)
        .build()
        .unwrap()
        .read_value(&mut &[14, 16][..]);
    check_error(result, "Unresolved schema reference: T");

    let mut file = Writer::new(&writer, Vec::new()).unwrap();
    let x = |x| rec([("x", int(x))]);
    file.append_value(rec([("a", x(7)), ("b", x(8))])).unwrap();
    let file = file.into_inner().unwrap();
    let mut file = Reader::builder(&file[..])
        .reader_schema(&reader)
        .schemata(vec![&e])
        .build()
        .unwrap();
    check_error(file.next().unwrap(), "Unresolved schema reference: T");
}

#[test]
fn avro_rs_801_same_name_in_another_namespace() {
    let x = |default: bool| {
        let x = field("x", "int");
        if default {
            with(x, "default", json!(0))
        } else {
            x
        }
    };
    let no_namespace = |schema: Json| with(schema, "namespace", json!(""));

    // The reference is for the `T` without a namespace
    let outer = |first: Json, more: &[Json], default: bool| {
        let group = record(
            "G",
            &[field("a", record("T", &[x(default)])), field("b", "T")],
        );
        let last = [field("group", no_namespace(group)), field("tail", "int")];
        record("p.O", &[&[first], more, &last].concat())
    };
    let other = field("other", record("p.T", &[]));
    let writer = outer(field("old", "int"), &[other], false);
    let reader = parse(&outer(new_or_0(), &[], true));
    let group = rec([("a", rec([("x", int(2))])), ("b", rec([("x", int(9))]))]);
    let expected = rec([("new", int(0)), ("group", group), ("tail", int(11))]);
    let file = file_by_hand(&writer, &[14, 4, 18, 22]);
    assert_eq!(read_file(&file, &reader).unwrap(), expected);

    // Another record has no namespace, but its name isn't used twice
    let t = record("p.T", &[field("p", "int"), field("old", "int")]);
    let z = no_namespace(record("Z", &[field("z", "int")]));
    let writer = record(
        "p.O",
        &[field("z", z), field("a", t.clone()), field("b", "p.T")],
    );
    let fields = [field("a", record("p.T", &[new("int")])), field("b", "p.T")];
    let reader = parse(&record("p.O", &fields));
    let new = |new| rec([("new", int(new))]);
    let file = file_by_hand(&writer, &[2, 4, 6, 8, 10]);
    let expected = rec([("a", new(3)), ("b", new(5))]);
    assert_eq!(read_file(&file, &reader).unwrap(), expected);

    // With the name used twice, the field isn't found, as if there was no alias
    let z = no_namespace(record("T", &[field("z", "int")]));
    let writer = record("p.O", &[field("z", z), field("a", t), field("b", "p.T")]);
    let file = file_by_hand(&writer, &[2, 4, 6, 8, 10]);
    check_error(
        read_file(&file, &reader),
        "Missing field in record: \"new\"",
    );
}

/// A schema that isn't parsed, so the names don't have the namespace around them.
fn built(name: &str, fields: Vec<(&str, Schema)>) -> Schema {
    let fields = fields.into_iter().map(|(name, schema)| {
        let field = RecordField::builder().schema(schema);
        match name.strip_suffix("=0") {
            Some("new") => {
                let field = field.name("new").aliases(vec!["old".to_string()]);
                field.default(json!(0)).build()
            }
            Some(name) => field.name(name).default(json!(0)).build(),
            None => field.name(name).build(),
        }
    });
    let record = RecordSchema::builder()
        .name(Name::new(name).unwrap())
        .fields(fields.collect())
        .build();
    Schema::Record(record.unwrap())
}

fn reference(name: &str) -> Schema {
    let name = Name::new(name).unwrap();
    Schema::Ref { name }
}

#[test]
fn avro_rs_801_same_name_in_a_built_schema() {
    // The second `T` is `p.T`
    let item = built("p.C", vec![("item", built("T", vec![]))]);
    let writer = built(
        "O",
        vec![
            ("old", Schema::Int),
            ("a", built("T", vec![("x", Schema::Int)])),
            ("c", item),
            ("b", reference("T")),
            ("tail", Schema::Int),
        ],
    );
    let reader = built(
        "O",
        vec![
            ("new=0", Schema::Int),
            ("a", built("T", vec![("x=0", Schema::Int)])),
            ("b", reference("T")),
            ("tail", Schema::Int),
        ],
    );
    let x = |x| rec([("x", int(x))]);
    let written = rec([
        ("old", int(7)),
        ("a", x(2)),
        ("c", rec([("item", rec([]))])),
        ("b", x(9)),
        ("tail", int(11)),
    ]);
    let expected = rec([("new", int(0)), ("a", x(2)), ("b", x(9)), ("tail", int(11))]);
    assert_eq!(read_datum(&writer, &reader, &written).unwrap(), expected);
}

#[test]
fn avro_rs_801_same_name_of_a_reference_in_a_union() {
    // `Other` is the record `p.Other` in the union
    let t = |field| built("p.T", vec![("id", Schema::Int), (field, Schema::Int)]);
    let writer = built("p.O", vec![("u", t("old"))]);
    let union = Schema::union(vec![reference("Other"), t("new=0")]).unwrap();
    let reader = built("p.O", vec![("u", union)]);
    let symbols = json!({"type": "enum", "name": "Other", "symbols": ["X"]});
    let schemata = [
        parse(&symbols),
        built("p.Other", vec![("new", Schema::Int)]),
    ];
    let value = GenericDatumReader::builder(&writer)
        .reader_schema(&reader)
        .reader_schemata(vec![&schemata[0], &schemata[1], &reader])
        .unwrap()
        .build()
        .unwrap()
        .read_value(&mut &[18, 14][..])
        .unwrap();
    let t = rec([("id", int(9)), ("new", int(0))]);
    assert_eq!(value, rec([("u", variant(1, t))]));
}

#[test]
fn avro_rs_801_changed_fields_of_a_parsed_schema() {
    let writer = parse(&record("T", &[field("keep", "int"), field("extra", "int")]));
    let written = rec([("keep", int(7)), ("extra", int(9))]);
    let discard = with(field("discard", "int"), "default", json!(0));
    let keep = with(field("keep", "int"), "aliases", json!(["unused"]));
    let keep = with(keep, "default", json!(0));
    let reader = parse(&record("T", &[discard, keep]));
    let change = |change: fn(&mut Vec<RecordField>)| {
        let Schema::Record(mut record) = reader.clone() else {
            unreachable!("It is a record");
        };
        // The table in `lookup` is wrong then
        change(&mut record.fields);
        Schema::Record(record)
    };

    let removed = change(|fields| drop(fields.remove(0)));
    let value = read_datum(&writer, &removed, &written).unwrap();
    assert_eq!(value, rec([("keep", int(7))]));

    let swapped = change(|fields| fields.swap(0, 1));
    let value = read_datum(&writer, &swapped, &written).unwrap();
    assert_eq!(value, rec([("keep", int(7)), ("discard", int(0))]));
}
