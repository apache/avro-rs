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

//! The aliases of the fields in the reader's schema.

use std::{
    borrow::Borrow,
    collections::{HashMap, HashSet},
    ptr,
};

use crate::schema::{Name, Names, RecordSchema, Schema};

/// Rename the fields of the writer's schema that the reader's schema has under another name.
///
/// The [specification] defines aliases as a change of the writer's schema. Fields are decoded in
/// their order, so this only changes the names in the decoded value.
///
/// Nothing is renamed if it isn't clear which record a name or a value is for:
/// - A name has more than one namespace in the schemas.
/// - The reader's schema has a union with more than one record or map. A value takes the first of
///   them that fits, and with new names that could be another one.
///
/// Returns the schema and the names to decode with, or `None` if nothing is renamed.
///
/// [specification]: https://avro.apache.org/docs/++version++/specification/#aliases
pub(super) fn rename_fields<W: Borrow<Schema>, R: Borrow<Schema>>(
    writer: &Schema,
    writer_names: &HashMap<Name, W>,
    reader: &Schema,
    reader_names: &HashMap<Name, R>,
) -> Option<(Schema, Names)> {
    let mut read = Definitions::default();
    read.add(reader, reader_names);
    let mut fields = read.records.values().flat_map(|record| &record.fields);
    if fields.all(|field| field.aliases.is_empty()) || read.is_unclear {
        return None;
    }
    let mut records: HashMap<String, Option<&RecordSchema>> = HashMap::new();
    for record in read.records.values() {
        for alias in record.aliases.iter().flatten() {
            let is_new = !records.contains_key(&alias.fullname(None));
            records.insert(alias.fullname(None), is_new.then_some(record));
        }
    }
    for (name, record) in &read.records {
        records.insert(name.fullname(None), Some(record));
    }

    let mut written = Definitions::default();
    written.add(writer, writer_names);
    let mut in_writer = written.records.values();
    if !in_writer.any(|record| !new_names(record, &records).is_empty()) {
        return None;
    }

    // The names of the types that are given, but not used
    for schema in reader_names.values() {
        read.add(schema.borrow(), reader_names);
    }
    for schema in writer_names.values() {
        written.add(schema.borrow(), writer_names);
    }
    let keys = writer_names.keys().chain(reader_names.keys());
    let mut names: HashSet<String> = keys.map(|name| name.fullname(None)).collect();
    names.extend(read.names.into_iter().chain(written.names));
    let short_names: HashSet<_> = names.iter().map(|name| name.rsplit('.').next()).collect();
    if short_names.len() < names.len() {
        return None;
    }

    let mut writer = writer.clone();
    rename(&mut writer, &records);
    let mut names = Names::with_capacity(writer_names.len());
    for (name, schema) in writer_names {
        let mut schema = schema.borrow().clone();
        rename(&mut schema, &records);
        names.insert(name.clone(), schema);
    }
    Some((writer, names))
}

/// Replace the definitions in `names` with the ones that are in the schema.
pub(super) fn replace_definitions(schema: &Schema, names: &mut Names) {
    let mut todo = vec![schema];
    while let Some(schema) = todo.pop() {
        if let Some(name) = schema.name()
            && !matches!(schema, Schema::Ref { .. })
            && let Some(definition) = names.get_mut(name)
        {
            definition.clone_from(schema);
        }
        todo.extend(children(schema));
    }
}

/// The schemas that are directly in this one.
fn children(schema: &Schema) -> Vec<&Schema> {
    match schema {
        Schema::Array(array) => vec![&array.items],
        Schema::Map(map) => vec![&map.types],
        Schema::Union(union) => union.variants().iter().collect(),
        Schema::Record(record) => record.fields.iter().map(|field| &field.schema).collect(),
        _ => vec![],
    }
}

/// What a schema has in it. References are followed, and every record is only looked at once.
#[derive(Default)]
struct Definitions<'s> {
    records: HashMap<&'s Name, &'s RecordSchema>,
    /// The full names and the aliases of all types.
    names: HashSet<String>,
    /// There is a union with more than one record or map, or a record with two definitions.
    is_unclear: bool,
}

impl<'s> Definitions<'s> {
    fn add<S: Borrow<Schema>>(&mut self, schema: &'s Schema, definitions: &'s HashMap<Name, S>) {
        // These are lists and not a recursion, as references can be a long chain. References are last,
        // so that a definition in the schema itself is found before a given one.
        let (mut todo, mut references) = (vec![schema], vec![]);
        while let Some(schema) = todo.pop().or_else(|| references.pop()) {
            self.names
                .extend(schema.name().map(|name| name.fullname(None)));
            let aliases = schema.aliases().into_iter().flatten();
            self.names.extend(aliases.map(|alias| alias.fullname(None)));
            match schema {
                Schema::Ref { name } => {
                    references.extend(definitions.get(name).map(Borrow::borrow));
                }
                Schema::Record(record) => {
                    if let Some(known) = self.records.get(&record.name) {
                        let is_same = ptr::eq(*known, record) || known.fields == record.fields;
                        self.is_unclear |= !is_same;
                        continue;
                    }
                    self.records.insert(&record.name, record);
                }
                Schema::Union(union) => {
                    let is_record = |variant: &&Schema| match variant {
                        Schema::Ref { name } => {
                            let definition = definitions.get(name).map(Borrow::borrow);
                            matches!(definition, None | Some(Schema::Record(_)))
                        }
                        variant => matches!(variant, Schema::Record(_) | Schema::Map(_)),
                    };
                    self.is_unclear |= union.variants().iter().filter(is_record).count() > 1;
                }
                _ => {}
            }
            todo.extend(children(schema));
        }
    }
}

fn rename(schema: &mut Schema, records: &HashMap<String, Option<&RecordSchema>>) {
    match schema {
        Schema::Array(array) => rename(&mut array.items, records),
        Schema::Map(map) => rename(&mut map.types, records),
        Schema::Union(union) => {
            for variant in &mut union.schemas {
                rename(variant, records);
            }
        }
        Schema::Record(record) => {
            for (position, name) in new_names(record, records) {
                record.fields[position].name = name;
            }
            for field in &mut record.fields {
                rename(&mut field.schema, records);
            }
        }
        _ => {}
    }
}

/// The positions and the new names of the fields in a record of the writer.
fn new_names(
    writer: &RecordSchema,
    records: &HashMap<String, Option<&RecordSchema>>,
) -> Vec<(usize, String)> {
    let Some(Some(reader)) = records.get(&writer.name.fullname(None)) else {
        return vec![];
    };
    let own_names: HashSet<_> = reader.fields.iter().map(|field| &field.name).collect();
    let mut aliases = HashMap::new();
    for field in &reader.fields {
        for alias in &field.aliases {
            let is_new = !aliases.contains_key(alias) && !own_names.contains(alias);
            aliases.insert(alias, is_new.then_some(&field.name));
        }
    }
    let mut positions = HashMap::new();
    for (position, field) in writer.fields.iter().enumerate() {
        let new_name = aliases.get(&field.name).copied().flatten();
        let name = new_name.unwrap_or(&field.name);
        // Nothing says which one it is if more than one was written
        let is_new = !positions.contains_key(name);
        positions.insert(name, (is_new && new_name.is_some()).then_some(position));
    }
    let positions = positions.into_iter();
    positions
        .filter_map(|(name, position)| Some((position?, name.clone())))
        .collect()
}
