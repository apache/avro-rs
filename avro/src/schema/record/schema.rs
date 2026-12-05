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

use crate::AvroResult;
use crate::error::Details;
use crate::schema::{Aliases, Documentation, Name, RecordField};
use log::warn;
use serde_json::Value;
use std::collections::BTreeMap;
use std::fmt::{Debug, Formatter};

/// A description of a Record schema.
#[derive(bon::Builder, Clone)]
pub struct RecordSchema {
    /// The name of the schema
    pub name: Name,
    /// The aliases of the schema
    #[builder(default)]
    pub aliases: Aliases,
    /// The documentation of the schema
    #[builder(default)]
    pub doc: Documentation,
    /// The set of fields of the schema
    #[builder(default, setters(vis = "", name = fields_internal))]
    pub fields: Vec<RecordField>,
    /// The `lookup` table maps the name of every field, and every alias that refers to exactly
    /// one field, to the position of the field in `fields`.
    ///
    /// A field name always maps to its own field. An alias that is the name of another field, or
    /// an alias of several fields, is ambiguous and left out. This holds for schemas created by
    /// the parser or the builder. The builder's `build()` panics if two fields have the same name.
    #[builder(default, setters(vis = "", name = lookup_internal))]
    pub lookup: BTreeMap<String, usize>,
    /// The custom attributes of the schema
    #[builder(default)]
    pub attributes: BTreeMap<String, Value>,
}

impl Debug for RecordSchema {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let mut debug = f.debug_struct("RecordSchema");
        debug.field("name", &self.name);
        if let Some(aliases) = &self.aliases {
            debug.field("default", aliases);
        }
        if let Some(doc) = &self.doc {
            debug.field("doc", doc);
        }
        debug.field("fields", &self.fields);
        if !self.attributes.is_empty() {
            debug.field("attributes", &self.attributes);
        }
        if self.aliases.is_none() || self.doc.is_none() || self.attributes.is_empty() {
            debug.finish_non_exhaustive()
        } else {
            debug.finish()
        }
    }
}

impl<S: record_schema_builder::State> RecordSchemaBuilder<S> {
    /// Try to set a Name from the given string.
    pub fn try_name<T>(
        self,
        name: T,
    ) -> Result<RecordSchemaBuilder<record_schema_builder::SetName<S>>, <T as TryInto<Name>>::Error>
    where
        <S as record_schema_builder::State>::Name: record_schema_builder::IsUnset,
        T: TryInto<Name>,
    {
        let name = name.try_into()?;
        Ok(self.name(name))
    }

    /// The set of fields of the schema
    pub fn fields(
        self,
        fields: Vec<RecordField>,
    ) -> AvroResult<
        RecordSchemaBuilder<record_schema_builder::SetLookup<record_schema_builder::SetFields<S>>>,
    >
    where
        <S as record_schema_builder::State>::Fields: record_schema_builder::IsUnset,
        <S as record_schema_builder::State>::Lookup: record_schema_builder::IsUnset,
    {
        let (fields, lookup) = check_fields_and_calculate_lookup_table(fields, false)?;
        Ok(self.fields_internal(fields).lookup_internal(lookup))
    }

    /// The set of fields of the schema.
    ///
    /// Accepts some non-conforming behavior required for compatibility with some SDKs.
    pub fn fields_relaxed(
        self,
        fields: Vec<RecordField>,
    ) -> AvroResult<
        RecordSchemaBuilder<record_schema_builder::SetLookup<record_schema_builder::SetFields<S>>>,
    >
    where
        <S as record_schema_builder::State>::Fields: record_schema_builder::IsUnset,
        <S as record_schema_builder::State>::Lookup: record_schema_builder::IsUnset,
    {
        let (fields, lookup) = check_fields_and_calculate_lookup_table(fields, true)?;
        Ok(self.fields_internal(fields).lookup_internal(lookup))
    }
}

/// Check the field of a record and calculate the lookup table.
///
/// When it encounters a duplicate field name it will return a `Details::FieldNameDuplicate` error.
///
/// In `relaxed` mode it will ignore duplicate aliases and remove them from the field. In the normal
/// mode it will return a `Details::FieldAliasDuplicate`.
pub fn check_fields_and_calculate_lookup_table(
    mut fields: Vec<RecordField>,
    relaxed: bool,
) -> AvroResult<(Vec<RecordField>, BTreeMap<String, usize>)> {
    let mut lookup = BTreeMap::new();
    for (position, field) in fields.iter().enumerate() {
        if let Some(duplicate) = lookup.insert(field.name.clone(), position) {
            return Err(Details::FieldNameDuplicate {
                name: field.name.clone(),
                first_position: duplicate,
                second_position: position,
            }
            .into());
        }
    }

    if relaxed {
        for (position, field) in fields.iter_mut().enumerate() {
            field.aliases.retain(|alias| {
                if let Some(duplicate) = lookup.insert(alias.clone(), position) {
                    // Keep the first occurrence in the map
                    *lookup.get_mut(alias).expect("Key exists") = duplicate;
                    warn!(
                        "Ignored the alias `{alias}` of field `{}` because it is the name of another field",
                        field.name
                    );
                    // Remove this alias from the field
                    false
                } else {
                    true
                }
            });
        }
    } else {
        for (position, field) in fields.iter().enumerate() {
            for alias in &field.aliases {
                if let Some(duplicate) = lookup.insert(alias.clone(), position) {
                    return Err(Details::FieldAliasDuplicate {
                        name: alias.clone(),
                        first_position: duplicate,
                        second_position: position,
                    }
                    .into());
                }
            }
        }
    }

    Ok((fields, lookup))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Schema;
    use apache_avro_test_helper::TestResult;
    use pretty_assertions::assert_eq;

    #[test]
    fn avro_rs_403_record_schema_builder_no_fields() -> TestResult {
        let name = Name::new("TestRecord")?;

        let record_schema = RecordSchema::builder().name(name.clone()).build();

        assert_eq!(record_schema.name, name);
        assert_eq!(record_schema.aliases, None);
        assert_eq!(record_schema.doc, None);
        assert_eq!(record_schema.fields.len(), 0);
        assert_eq!(record_schema.lookup.len(), 0);
        assert_eq!(record_schema.attributes.len(), 0);

        Ok(())
    }

    #[test]
    fn avro_rs_403_record_schema_builder_no_fields_with_aliases() -> TestResult {
        let name = Name::new("TestRecord")?;

        let record_schema = RecordSchema::builder()
            .name(name.clone())
            .aliases(Some(vec!["alias_1".try_into()?]))
            .build();

        assert_eq!(record_schema.name, name);
        assert_eq!(record_schema.aliases, Some(vec!["alias_1".try_into()?]));
        assert_eq!(record_schema.doc, None);
        assert_eq!(record_schema.fields.len(), 0);
        assert_eq!(record_schema.lookup.len(), 0);
        assert_eq!(record_schema.attributes.len(), 0);

        Ok(())
    }

    #[test]
    fn avro_rs_403_record_schema_builder_no_fields_with_doc() -> TestResult {
        let name = Name::new("TestRecord")?;

        let record_schema = RecordSchema::builder()
            .name(name.clone())
            .doc(Some("some_doc".into()))
            .build();

        assert_eq!(record_schema.name, name);
        assert_eq!(record_schema.aliases, None);
        assert_eq!(record_schema.doc, Some("some_doc".into()));
        assert_eq!(record_schema.fields.len(), 0);
        assert_eq!(record_schema.lookup.len(), 0);
        assert_eq!(record_schema.attributes.len(), 0);

        Ok(())
    }

    #[test]
    fn avro_rs_403_record_schema_builder_no_fields_with_attributes() -> TestResult {
        let name = Name::new("TestRecord")?;
        let attrs: BTreeMap<String, Value> = [
            ("bool_key".into(), Value::Bool(true)),
            ("key_2".into(), Value::String("value_2".into())),
        ]
        .into_iter()
        .collect();

        let record_schema = RecordSchema::builder()
            .name(name.clone())
            .attributes(attrs.clone())
            .build();

        assert_eq!(record_schema.name, name);
        assert_eq!(record_schema.aliases, None);
        assert_eq!(record_schema.doc, None);
        assert_eq!(record_schema.fields.len(), 0);
        assert_eq!(record_schema.lookup.len(), 0);
        assert_eq!(record_schema.attributes, attrs);

        Ok(())
    }

    #[test]
    fn avro_rs_403_record_schema_builder_with_fields() -> TestResult {
        let name = Name::new("TestRecord")?;
        let fields = vec![
            RecordField::builder()
                .name("field1_null")
                .schema(Schema::Null)
                .build(),
            RecordField::builder()
                .name("field2_bool")
                .schema(Schema::Boolean)
                .build(),
        ];

        let record_schema = RecordSchema::builder()
            .name(name.clone())
            .fields(fields.clone())?
            .build();

        let expected_lookup: BTreeMap<String, usize> =
            [("field1_null".into(), 0), ("field2_bool".into(), 1)]
                .iter()
                .cloned()
                .collect();

        assert_eq!(record_schema.name, name);
        assert_eq!(record_schema.aliases, None);
        assert_eq!(record_schema.doc, None);
        assert_eq!(record_schema.fields, fields);
        assert_eq!(record_schema.lookup, expected_lookup);
        assert_eq!(record_schema.attributes.len(), 0);

        Ok(())
    }

    #[test]
    fn avro_rs_752_record_schema_builder_with_duplicate_field_alias() -> TestResult {
        let fields = vec![
            RecordField::builder()
                .name("a")
                .schema(Schema::Int)
                .aliases(vec![
                    "old".to_string(),
                    "shared".to_string(),
                    "old".to_string(),
                ])
                .build(),
        ];

        let Err(error) = RecordSchema::builder()
            .name(Name::new("TestRecord")?)
            .fields(fields)
        else {
            panic!("Expected an error");
        };

        assert_eq!(
            error.to_string(),
            "Duplicate field alias 'old' at position 0 and 0"
        );

        Ok(())
    }

    #[test]
    fn avro_rs_752_record_schema_builder_field_alias_conflicts_other_field_name() -> TestResult {
        let fields = vec![
            RecordField::builder().name("a").schema(Schema::Int).build(),
            RecordField::builder()
                .name("b")
                .schema(Schema::Int)
                .aliases(vec!["a".to_string()])
                .build(),
        ];

        let Err(error) = RecordSchema::builder()
            .name(Name::new("TestRecord")?)
            .fields(fields)
        else {
            panic!("Expected an error");
        };

        assert_eq!(
            error.to_string(),
            "Duplicate field alias 'a' at position 0 and 1"
        );

        Ok(())
    }

    #[test]
    fn avro_rs_752_record_schema_builder_with_field_aliases_relaxed() -> TestResult {
        let fields = vec![
            RecordField::builder()
                .name("a")
                .schema(Schema::Int)
                .aliases(vec![
                    "old".to_string(),
                    "shared".to_string(),
                    "old".to_string(),
                ])
                .build(),
            RecordField::builder()
                .name("b")
                .schema(Schema::Int)
                .aliases(vec!["a".to_string(), "shared".to_string()])
                .build(),
        ];

        let record_schema = RecordSchema::builder()
            .name(Name::new("TestRecord")?)
            .fields_relaxed(fields)?
            .build();

        assert_eq!(
            record_schema.lookup,
            BTreeMap::from([
                ("a".to_string(), 0),
                ("old".to_string(), 0),
                ("shared".to_string(), 0),
                ("b".to_string(), 1),
            ])
        );

        assert_eq!(
            record_schema.fields,
            vec![
                RecordField::builder()
                    .name("a")
                    .schema(Schema::Int)
                    .aliases(vec!["old".to_string(), "shared".to_string(),])
                    .build(),
                RecordField::builder()
                    .name("b")
                    .schema(Schema::Int)
                    .aliases(Vec::new())
                    .build(),
            ]
        );

        Ok(())
    }

    #[test]
    fn avro_rs_752_built_and_parsed_record_schema_have_the_same_lookup_for_relaxed() -> TestResult {
        let Schema::Record(parsed) = Schema::parse_str_relaxed(
            r#"{
            "type": "record",
            "name": "R",
            "fields": [
                {"name": "y", "type": "long", "aliases": ["x", "old"]},
                {"name": "x", "type": "int", "aliases": ["old"]}
            ]
        }"#,
        )?
        else {
            panic!("Expected a record schema!");
        };

        let built = RecordSchema::builder()
            .name(parsed.name.clone())
            .fields_relaxed(parsed.fields.clone())?
            .build();

        assert_eq!(built.lookup, parsed.lookup);

        Ok(())
    }

    #[test]
    fn avro_rs_419_name_into() -> TestResult {
        let schema = RecordSchema::builder().try_name("str_slice")?.build();
        assert_eq!(schema.name, "str_slice".try_into()?);

        let schema = RecordSchema::builder()
            .try_name("String".to_string())?
            .build();
        assert_eq!(schema.name, "String".try_into()?);

        Ok(())
    }
}
