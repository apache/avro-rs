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

//! Logic handling the intermediate representation of Avro values.
use crate::schema::{InnerDecimalSchema, NamespaceRef, UuidSchema};
use crate::{
    AvroResult, Error,
    bigdecimal::{deserialize_big_decimal, serialize_big_decimal},
    decimal::Decimal,
    duration::Duration,
    error::Details,
    schema::{
        DecimalSchema, EnumSchema, FixedSchema, Name, Precision, RecordField, RecordSchema,
        ResolvedSchema, Scale, Schema, SchemaKind, UnionSchema,
    },
    util::decode_recursion_limit,
};
use bigdecimal::BigDecimal;
use log::{debug, error};
use serde_json::{Number, Value as JsonValue};
use std::fmt::Formatter;
use std::{
    borrow::Borrow,
    cell::Cell,
    collections::{BTreeMap, HashMap},
    fmt::Debug,
    hash::BuildHasher,
    str::FromStr,
};
use strum::IntoDiscriminant;
use uuid::Uuid;

/// Compute the maximum decimal value precision of a byte array of length `len` could hold.
fn max_prec_for_len(len: usize) -> Result<usize, Error> {
    let len = i32::try_from(len).map_err(|e| Details::ConvertLengthToI32(e, len))?;
    Ok((2.0_f64.powi(8 * len - 1) - 1.0).log10().floor() as usize)
}

/// A valid Avro value.
///
/// More information about Avro values can be found in the [Avro
/// Specification](https://avro.apache.org/docs/++version++/specification/#schema-declaration)
#[derive(Clone, Debug, PartialEq, strum::EnumDiscriminants)]
#[strum_discriminants(name(ValueKind))]
pub enum Value {
    /// A `null` Avro value.
    Null,
    /// A `boolean` Avro value.
    Boolean(bool),
    /// A `int` Avro value.
    Int(i32),
    /// A `long` Avro value.
    Long(i64),
    /// A `float` Avro value.
    Float(f32),
    /// A `double` Avro value.
    Double(f64),
    /// A `bytes` Avro value.
    Bytes(Vec<u8>),
    /// A `string` Avro value.
    String(String),
    /// A `fixed` Avro value.
    /// The size of the fixed value is represented as a `usize`.
    Fixed(usize, Vec<u8>),
    /// An `enum` Avro value.
    ///
    /// An Enum is represented by a symbol and its position in the symbols list
    /// of its corresponding schema.
    /// This allows schema-less encoding, as well as schema resolution while
    /// reading values.
    Enum(u32, String),
    /// An `union` Avro value.
    ///
    /// A Union is represented by the value it holds and its position in the type list
    /// of its corresponding schema
    /// This allows schema-less encoding, as well as schema resolution while
    /// reading values.
    Union(u32, Box<Value>),
    /// An `array` Avro value.
    Array(Vec<Value>),
    /// A `map` Avro value.
    Map(HashMap<String, Value>),
    /// A `record` Avro value.
    ///
    /// A Record is represented by a vector of (`<record name>`, `value`).
    /// This allows schema-less encoding.
    ///
    /// See [Record](types.Record) for a more user-friendly support.
    Record(Vec<(String, Value)>),
    /// A date value.
    ///
    /// Serialized and deserialized as `i32` directly. Can only be deserialized properly with a
    /// schema.
    Date(i32),
    /// An Avro Decimal value. Bytes are in big-endian order, per the Avro spec.
    Decimal(Decimal),
    /// An Avro Decimal value.
    BigDecimal(BigDecimal),
    /// Time in milliseconds.
    TimeMillis(i32),
    /// Time in microseconds.
    TimeMicros(i64),
    /// Timestamp in milliseconds.
    TimestampMillis(i64),
    /// Timestamp in microseconds.
    TimestampMicros(i64),
    /// Timestamp in nanoseconds.
    TimestampNanos(i64),
    /// Local timestamp in milliseconds.
    LocalTimestampMillis(i64),
    /// Local timestamp in microseconds.
    LocalTimestampMicros(i64),
    /// Local timestamp in nanoseconds.
    LocalTimestampNanos(i64),
    /// Avro Duration. An amount of time defined by months, days and milliseconds.
    Duration(Duration),
    /// Universally unique identifier.
    Uuid(Uuid),
}

macro_rules! to_value(
    ($type:ty, $variant_constructor:expr) => (
        impl From<$type> for Value {
            fn from(value: $type) -> Self {
                $variant_constructor(value)
            }
        }
    );
);

to_value!(bool, Value::Boolean);
to_value!(i32, Value::Int);
to_value!(i64, Value::Long);
to_value!(f32, Value::Float);
to_value!(f64, Value::Double);
to_value!(String, Value::String);
to_value!(Vec<u8>, Value::Bytes);
to_value!(Uuid, Value::Uuid);
to_value!(Decimal, Value::Decimal);
to_value!(BigDecimal, Value::BigDecimal);
to_value!(Duration, Value::Duration);

impl From<()> for Value {
    fn from(_: ()) -> Self {
        Self::Null
    }
}

impl TryFrom<usize> for Value {
    type Error = Error;

    fn try_from(value: usize) -> Result<Self, Self::Error> {
        Ok(i64::try_from(value)
            .map_err(|e| Details::ConvertUsizeToI64(e, value))?
            .into())
    }
}

impl From<&str> for Value {
    fn from(value: &str) -> Self {
        Self::String(value.to_owned())
    }
}

impl From<&[u8]> for Value {
    fn from(value: &[u8]) -> Self {
        Self::Bytes(value.to_owned())
    }
}

impl<T> From<Option<T>> for Value
where
    T: Into<Self>,
{
    fn from(value: Option<T>) -> Self {
        // FIXME: this is incorrect in case first type in union is not "none"
        Self::Union(
            value.is_some() as u32,
            Box::new(value.map_or(Self::Null, Into::into)),
        )
    }
}

impl<K, V, S> From<HashMap<K, V, S>> for Value
where
    K: Into<String>,
    V: Into<Self>,
    S: BuildHasher,
{
    fn from(value: HashMap<K, V, S>) -> Self {
        Self::Map(
            value
                .into_iter()
                .map(|(key, value)| (key.into(), value.into()))
                .collect(),
        )
    }
}

/// Utility interface to build `Value::Record` objects.
#[derive(Debug, Clone)]
pub struct Record<'a> {
    /// List of fields contained in the record.
    /// Ordered according to the fields in the schema given to create this
    /// `Record` object. Any unset field defaults to `Value::Null`.
    pub fields: Vec<(String, Value)>,
    schema_lookup: &'a BTreeMap<String, usize>,
}

impl Record<'_> {
    /// Create a `Record` given a `Schema`.
    ///
    /// If the `Schema` is not a `Schema::Record` variant, `None` will be returned.
    pub fn new(schema: &Schema) -> Option<Record<'_>> {
        match *schema {
            Schema::Record(RecordSchema {
                fields: ref schema_fields,
                lookup: ref schema_lookup,
                ..
            }) => {
                let mut fields = Vec::with_capacity(schema_fields.len());
                for schema_field in schema_fields.iter() {
                    fields.push((schema_field.name.clone(), Value::Null));
                }

                Some(Record {
                    fields,
                    schema_lookup,
                })
            }
            _ => None,
        }
    }

    /// Add a field to the `Record`.
    ///
    // TODO: This should return an error at least panic
    /// **NOTE**: If the field name does not exist in the schema, the value is silently dropped.
    pub fn put<V>(&mut self, field: &str, value: V)
    where
        V: Into<Value>,
    {
        if let Some(&position) = self.schema_lookup.get(field) {
            self.fields[position].1 = value.into();
        }
    }

    /// Get the value for a given field name.
    ///
    /// Returns `None` if the field is not present in the schema
    pub fn get(&self, field: &str) -> Option<&Value> {
        self.schema_lookup
            .get(field)
            .map(|&position| &self.fields[position].1)
    }
}

impl<'a> From<Record<'a>> for Value {
    fn from(value: Record<'a>) -> Self {
        Self::Record(value.fields)
    }
}

impl TryFrom<JsonValue> for Value {
    type Error = Error;

    fn try_from(value: JsonValue) -> Result<Self, Self::Error> {
        match value {
            JsonValue::Null => Ok(Self::Null),
            JsonValue::Bool(b) => Ok(b.into()),
            JsonValue::Number(ref n) if n.is_i64() => {
                let n = n.as_i64().unwrap();
                if n >= i32::MIN as i64 && n <= i32::MAX as i64 {
                    Ok(Value::Int(n as i32))
                } else {
                    Ok(Value::Long(n))
                }
            }
            JsonValue::Number(ref n) if n.is_f64() => Ok(Value::Double(n.as_f64().unwrap())),
            JsonValue::Number(n) => Err(Details::JsonNumberTooLarge(n).into()),
            JsonValue::String(s) => Ok(s.into()),
            JsonValue::Array(items) => {
                let items = items
                    .into_iter()
                    .map(Value::try_from)
                    .collect::<Result<Vec<_>, _>>()?;
                Ok(Value::Array(items))
            }
            JsonValue::Object(items) => {
                let items = items
                    .into_iter()
                    .map(|(key, value)| Value::try_from(value).map(|v| (key, v)))
                    .collect::<Result<HashMap<_, _>, _>>()?;
                Ok(Value::Map(items))
            }
        }
    }
}

/// Convert Avro values to Json values
impl TryFrom<Value> for JsonValue {
    type Error = crate::error::Error;
    fn try_from(value: Value) -> AvroResult<Self> {
        match value {
            Value::Null => Ok(Self::Null),
            Value::Boolean(b) => Ok(Self::Bool(b)),
            Value::Int(i) => Ok(Self::Number(i.into())),
            Value::Long(l) => Ok(Self::Number(l.into())),
            Value::Float(f) => Number::from_f64(f.into())
                .map(Self::Number)
                .ok_or_else(|| Details::ConvertF64ToJson(f.into()).into()),
            Value::Double(d) => Number::from_f64(d)
                .map(Self::Number)
                .ok_or_else(|| Details::ConvertF64ToJson(d).into()),
            Value::Bytes(bytes) => Ok(Self::Array(bytes.into_iter().map(|b| b.into()).collect())),
            Value::String(s) => Ok(Self::String(s)),
            Value::Fixed(_size, items) => {
                Ok(Self::Array(items.into_iter().map(|v| v.into()).collect()))
            }
            Value::Enum(_i, s) => Ok(Self::String(s)),
            Value::Union(_i, b) => Self::try_from(*b),
            Value::Array(items) => items
                .into_iter()
                .map(Self::try_from)
                .collect::<Result<Vec<_>, _>>()
                .map(Self::Array),
            Value::Map(items) => items
                .into_iter()
                .map(|(key, value)| Self::try_from(value).map(|v| (key, v)))
                .collect::<Result<Vec<_>, _>>()
                .map(|v| Self::Object(v.into_iter().collect())),
            Value::Record(items) => items
                .into_iter()
                .map(|(key, value)| Self::try_from(value).map(|v| (key, v)))
                .collect::<Result<Vec<_>, _>>()
                .map(|v| Self::Object(v.into_iter().collect())),
            Value::Date(d) => Ok(Self::Number(d.into())),
            Value::Decimal(ref d) => <Vec<u8>>::try_from(d)
                .map(|vec| Self::Array(vec.into_iter().map(|v| v.into()).collect())),
            Value::BigDecimal(ref bg) => {
                let vec1: Vec<u8> = serialize_big_decimal(bg)?;
                Ok(Self::Array(vec1.into_iter().map(|b| b.into()).collect()))
            }
            Value::TimeMillis(t) => Ok(Self::Number(t.into())),
            Value::TimeMicros(t) => Ok(Self::Number(t.into())),
            Value::TimestampMillis(t) => Ok(Self::Number(t.into())),
            Value::TimestampMicros(t) => Ok(Self::Number(t.into())),
            Value::TimestampNanos(t) => Ok(Self::Number(t.into())),
            Value::LocalTimestampMillis(t) => Ok(Self::Number(t.into())),
            Value::LocalTimestampMicros(t) => Ok(Self::Number(t.into())),
            Value::LocalTimestampNanos(t) => Ok(Self::Number(t.into())),
            Value::Duration(d) => Ok(Self::Array(
                <[u8; 12]>::from(d).iter().map(|&v| v.into()).collect(),
            )),
            Value::Uuid(uuid) => Ok(Self::String(uuid.as_hyphenated().to_string())),
        }
    }
}

pub(crate) enum ValuePath<'a> {
    Start,
    Value(&'a Value, &'a ValuePath<'a>),
    Index(usize, &'a ValuePath<'a>),
    Key(&'a str, &'a ValuePath<'a>),
    Field(&'a str, &'a ValuePath<'a>),
}

impl<'a> std::fmt::Display for ValuePath<'a> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            ValuePath::Start => {}
            ValuePath::Value(value, prev) => {
                prev.fmt(f)?;
                match value {
                    Value::Null => write!(f, "Null")?,
                    Value::Boolean(_) => write!(f, "Boolean")?,
                    Value::Int(_) => write!(f, "Int")?,
                    Value::Long(_) => write!(f, "Long")?,
                    Value::Float(_) => write!(f, "Float")?,
                    Value::Double(_) => write!(f, "Double")?,
                    Value::Bytes(_) => write!(f, "Bytes")?,
                    Value::String(_) => write!(f, "String")?,
                    Value::Fixed(_, _) => write!(f, "Fixed")?,
                    Value::Enum(_, _) => write!(f, "Enum")?,
                    Value::Union(_, _) => write!(f, "Union")?,
                    Value::Array(_) => write!(f, "Array")?,
                    Value::Map(_) => write!(f, "Map")?,
                    Value::Record(_) => write!(f, "Record")?,
                    Value::Date(_) => write!(f, "Date")?,
                    Value::Decimal(_) => write!(f, "Decimal")?,
                    Value::BigDecimal(_) => write!(f, "BigDecimal")?,
                    Value::TimeMillis(_) => write!(f, "TimeMillis")?,
                    Value::TimeMicros(_) => write!(f, "TimeMicros")?,
                    Value::TimestampMillis(_) => write!(f, "TimestampMillis")?,
                    Value::TimestampMicros(_) => write!(f, "TimestampMicros")?,
                    Value::TimestampNanos(_) => write!(f, "TimestampNanos")?,
                    Value::LocalTimestampMillis(_) => write!(f, "LocalTimestampMillis")?,
                    Value::LocalTimestampMicros(_) => write!(f, "LocalTimestampMicros")?,
                    Value::LocalTimestampNanos(_) => write!(f, "LocalTimestampNanos")?,
                    Value::Duration(_) => write!(f, "Duration")?,
                    Value::Uuid(_) => write!(f, "Uuid")?,
                }
            }
            ValuePath::Index(index, prev) => {
                prev.fmt(f)?;
                write!(f, "[{index}].")?;
            }
            ValuePath::Key(key, prev) => {
                prev.fmt(f)?;
                write!(f, r#"["{key}"]."#)?;
            }
            ValuePath::Field(field, prev) => {
                prev.fmt(f)?;
                write!(f, ".{field}.")?;
            }
        }
        Ok(())
    }
}

pub(crate) enum SchemaPath<'a> {
    Start,
    Schema(&'a Schema, &'a SchemaPath<'a>),
    Index(usize, &'a SchemaPath<'a>),
    Field(&'a str, &'a SchemaPath<'a>),
}

impl<'a> std::fmt::Display for SchemaPath<'a> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        self.fmt_inner(f).map(|_| ())
    }
}

impl<'a> SchemaPath<'a> {
    fn fmt_inner(&self, f: &mut Formatter<'_>) -> Result<NamespaceRef<'_>, std::fmt::Error> {
        match self {
            SchemaPath::Start => Ok(None),
            SchemaPath::Schema(schema, prev) => {
                let enclosing_namespace = prev.fmt_inner(f)?;
                match schema {
                    Schema::Null => write!(f, "Null")?,
                    Schema::Boolean => write!(f, "Boolean")?,
                    Schema::Int => write!(f, "Int")?,
                    Schema::Long => write!(f, "Long")?,
                    Schema::Float => write!(f, "Float")?,
                    Schema::Double => write!(f, "Double")?,
                    Schema::Bytes => write!(f, "Bytes")?,
                    Schema::String => write!(f, "String")?,
                    Schema::Array(_) => write!(f, "Array")?,
                    Schema::Map(_) => write!(f, "Map")?,
                    Schema::Union(_) => write!(f, "Union")?,
                    Schema::Record(_) => write!(f, "Record")?,
                    Schema::Enum(_) => write!(f, "Enum")?,
                    Schema::Fixed(_) => write!(f, "Fixed")?,
                    Schema::Decimal(DecimalSchema {
                        inner: InnerDecimalSchema::Fixed(_),
                        ..
                    }) => write!(f, "Decimal(Fixed)")?,
                    Schema::Decimal(DecimalSchema {
                        inner: InnerDecimalSchema::Bytes,
                        ..
                    }) => write!(f, "Decimal(Bytes)")?,
                    Schema::BigDecimal => write!(f, "BigDecimal")?,
                    Schema::Uuid(UuidSchema::Fixed(_)) => write!(f, "Uuid(Fixed)")?,
                    Schema::Uuid(UuidSchema::Bytes) => write!(f, "Uuid(Bytes)")?,
                    Schema::Uuid(UuidSchema::String) => write!(f, "Uuid(String)")?,
                    Schema::Date => write!(f, "Date")?,
                    Schema::TimeMillis => write!(f, "TimeMillis")?,
                    Schema::TimeMicros => write!(f, "TimeMicros")?,
                    Schema::TimestampMillis => write!(f, "TimestampMillis")?,
                    Schema::TimestampMicros => write!(f, "TimestampMicros")?,
                    Schema::TimestampNanos => write!(f, "TimestampNanos")?,
                    Schema::LocalTimestampMillis => write!(f, "LocalTimestampMillis")?,
                    Schema::LocalTimestampMicros => write!(f, "LocalTimestampMicros")?,
                    Schema::LocalTimestampNanos => write!(f, "LocalTimestampNanos")?,
                    Schema::Duration(_) => write!(f, "Duration")?,
                    Schema::Ref { .. } => write!(f, "&")?,
                }

                if schema.discriminant() != SchemaKind::Ref
                    && let Some(name) = schema.name()
                {
                    if name.namespace().is_none() || name.namespace() == enclosing_namespace {
                        write!(f, "{{{}}}", name.name())?;
                        Ok(enclosing_namespace)
                    } else {
                        write!(f, "{{{name}}}")?;
                        Ok(name.namespace())
                    }
                } else {
                    Ok(enclosing_namespace)
                }
            }
            SchemaPath::Index(index, prev) => {
                let enclosing_namespace = prev.fmt_inner(f)?;
                write!(f, "[{index}].")?;
                Ok(enclosing_namespace)
            }
            SchemaPath::Field(field, prev) => {
                let enclosing_namespace = prev.fmt_inner(f)?;
                write!(f, ".{field}.")?;
                Ok(enclosing_namespace)
            }
        }
    }
}

/// How schema resolution treats the aliases of a reader's record fields.
#[derive(Clone, Copy)]
pub(crate) enum FieldAliases<'a> {
    /// Only field names count. The flag is set if the value has a missing field under an alias.
    Ignore(&'a Cell<bool>),
    /// Aliases count. Used to see whether a union variant takes a value with them.
    Probe,
    /// Aliases count, and a union prefers the variant which matches without them.
    Apply,
}

impl Value {
    /// Validate the value against the given [`Schema`].
    ///
    /// Note: This will first build a reference map from the schema (see [`ResolvedSchema`]). If this
    /// function is called more than once for the same schema, it is recommended to use
    /// [`validate_with_names`](Self::validate_with_names) instead.
    ///
    /// See the [Avro specification](https://avro.apache.org/docs/++version++/specification)
    /// for the full set of rules of schema validation.
    pub fn validate(&self, schema: &Schema) -> AvroResult<()> {
        let rs = ResolvedSchema::new(schema)?;
        match self.validate_internal(
            schema,
            rs.get_names(),
            None,
            &ValuePath::Start,
            &SchemaPath::Start,
        ) {
            Some(reason) => Err(Details::InvalidValueForSchema(reason).into()),
            None => Ok(()),
        }
    }

    /// Validate the value against the given schemata.
    ///
    /// Note: This will first build a reference map from the schema (see [`ResolvedSchema`]). If this
    /// function is called more than once for the same schema, it is recommended to use
    /// [`validate_with_names`](Self::validate_with_names) instead.
    ///
    /// See the [Avro specification](https://avro.apache.org/docs/++version++/specification)
    /// for the full set of rules of schema validation.
    pub fn validate_schemata(&self, schemata: &[&Schema]) -> AvroResult<()> {
        let rs = ResolvedSchema::try_from(schemata.to_vec())?;
        let schemata_len = schemata.len();
        let mut errors = Vec::with_capacity(schemata_len);
        let found = schemata.iter().enumerate().any(|(index, schema)| {
            match self.validate_internal(
                schema,
                rs.get_names(),
                None,
                &ValuePath::Start,
                &SchemaPath::Index(index, &SchemaPath::Start),
            ) {
                Some(reason) => {
                    errors.push(reason);
                    false
                }
                None => true,
            }
        });

        if found {
            Ok(())
        } else {
            Err(Details::InvalidValueForAllSchemas(errors).into())
        }
    }

    /// Validate the value against the given schema using `names` to resolve any references.
    ///
    /// See the [Avro specification](https://avro.apache.org/docs/++version++/specification)
    /// for the full set of rules of schema validation.
    pub fn validate_with_names<S: Borrow<Schema> + Debug>(
        &self,
        schema: &Schema,
        names: &HashMap<Name, S>,
    ) -> AvroResult<()> {
        match self.validate_internal(schema, names, None, &ValuePath::Start, &SchemaPath::Start) {
            Some(reason) => Err(Details::InvalidValueForSchema(reason).into()),
            None => Ok(()),
        }
    }

    fn accumulate(accumulator: Option<String>, other: Option<String>) -> Option<String> {
        match (accumulator, other) {
            (None, None) => None,
            (None, s @ Some(_)) => s,
            (s @ Some(_), None) => s,
            (Some(reason1), Some(reason2)) => Some(format!("{reason1}\n{reason2}")),
        }
    }

    /// Validates the value against the provided schema.
    pub(crate) fn validate_internal<S: Borrow<Schema> + Debug>(
        &self,
        schema: &Schema,
        names: &HashMap<Name, S>,
        enclosing_namespace: NamespaceRef,
        value_path: &ValuePath,
        schema_path: &SchemaPath,
    ) -> Option<String> {
        match (self, schema) {
            (_, Schema::Ref { name }) => {
                let name = name.fully_qualified_name(enclosing_namespace);
                names.get(&name).map_or_else(
                    || {
                        Some(format!(
                            "Unresolved schema reference: '{:?}'. Parsed names: {:?}",
                            name,
                            names.keys()
                        ))
                    },
                    |s| {
                        self.validate_internal(
                            s.borrow(),
                            names,
                            name.namespace(),
                            value_path,
                            &SchemaPath::Schema(schema, schema_path),
                        )
                    },
                )
            }
            (&Value::Null, &Schema::Null) => None,
            (&Value::Boolean(_), &Schema::Boolean) => None,
            (&Value::Int(_), &Schema::Int) => None,
            (&Value::Int(_), &Schema::Date) => None,
            (&Value::Int(_), &Schema::TimeMillis) => None,
            (&Value::Int(_), &Schema::Long) => None,
            (&Value::Long(_), &Schema::Long) => None,
            (&Value::Long(_), &Schema::TimeMicros) => None,
            (&Value::Long(_), &Schema::TimestampMillis) => None,
            (&Value::Long(_), &Schema::TimestampMicros) => None,
            (&Value::Long(_), &Schema::LocalTimestampMillis) => None,
            (&Value::Long(_), &Schema::LocalTimestampMicros) => None,
            (&Value::TimestampMicros(_), &Schema::TimestampMicros) => None,
            (&Value::TimestampMillis(_), &Schema::TimestampMillis) => None,
            (&Value::TimestampNanos(_), &Schema::TimestampNanos) => None,
            (&Value::LocalTimestampMicros(_), &Schema::LocalTimestampMicros) => None,
            (&Value::LocalTimestampMillis(_), &Schema::LocalTimestampMillis) => None,
            (&Value::LocalTimestampNanos(_), &Schema::LocalTimestampNanos) => None,
            (&Value::TimeMicros(_), &Schema::TimeMicros) => None,
            (&Value::TimeMillis(_), &Schema::TimeMillis) => None,
            (&Value::Date(_), &Schema::Date) => None,
            (&Value::Decimal(_), &Schema::Decimal { .. }) => None,
            (&Value::BigDecimal(_), &Schema::BigDecimal) => None,
            (&Value::Duration(_), &Schema::Duration(_)) => None,
            (&Value::Uuid(_), &Schema::Uuid(_)) => None,
            (&Value::Float(_), &Schema::Float) => None,
            (&Value::Float(_), &Schema::Double) => None,
            (&Value::Double(_), &Schema::Double) => None,
            (&Value::Bytes(_), &Schema::Bytes) => None,
            (&Value::Bytes(_), &Schema::Decimal { .. }) => None,
            (Value::Bytes(bytes), &Schema::Uuid(UuidSchema::Bytes)) => {
                let value_path = ValuePath::Value(self, value_path);
                if bytes.len() != 16 {
                    Some(format!(
                        "Size of {value_path} ({}) is not the right length for {} (16)",
                        bytes.len(),
                        SchemaPath::Schema(schema, schema_path)
                    ))
                } else {
                    None
                }
            }
            (&Value::String(_), &Schema::String) => None,
            (Value::String(string), &Schema::Uuid(UuidSchema::String)) => {
                let value_path = ValuePath::Value(self, value_path);
                if string.len() < uuid::fmt::Simple::LENGTH || string.len() > uuid::fmt::Urn::LENGTH
                {
                    Some(format!(
                        "Size of {value_path} ({}) is not the right length for {} ({}..={})",
                        string.len(),
                        SchemaPath::Schema(schema, schema_path),
                        uuid::fmt::Simple::LENGTH,
                        uuid::fmt::Urn::LENGTH,
                    ))
                } else {
                    None
                }
            }
            (&Value::Fixed(n, _), &Schema::Fixed(FixedSchema { size, .. })) => {
                let value_path = ValuePath::Value(self, value_path);
                if n != size {
                    Some(format!(
                        "Size of {value_path} ({n}) is different than {} ({size})",
                        SchemaPath::Schema(schema, schema_path),
                    ))
                } else {
                    None
                }
            }
            (Value::Bytes(b), &Schema::Fixed(FixedSchema { size, .. })) => {
                let value_path = ValuePath::Value(self, value_path);
                if b.len() != size {
                    Some(format!(
                        "Size of {value_path} ({}) is different than {} ({})",
                        b.len(),
                        size,
                        SchemaPath::Schema(schema, schema_path),
                    ))
                } else {
                    None
                }
            }
            (Value::Fixed(n, bytes), Schema::Duration(_)) => {
                let value_path = ValuePath::Value(self, value_path);
                if *n != 12 {
                    Some(format!(
                        "Size of {value_path} ({n}) must be exactly 12 for {}",
                        SchemaPath::Schema(schema, schema_path),
                    ))
                } else if bytes.len() != 12 {
                    Some(format!(
                        "Payload length of {value_path} ({}) must be exactly 12 for {}",
                        bytes.len(),
                        SchemaPath::Schema(schema, schema_path),
                    ))
                } else {
                    None
                }
            }
            (&Value::Fixed(n, _), Schema::Uuid(UuidSchema::Fixed(size, ..))) => {
                let value_path = ValuePath::Value(self, value_path);
                if size.size != 16 {
                    Some(format!(
                        "Invalid schema: {} must be exactly 16 not {}",
                        SchemaPath::Schema(schema, schema_path),
                        size.size,
                    ))
                } else if n != 16 {
                    Some(format!(
                        "Size of {value_path} ({n}) must be exactly 16 for {}",
                        SchemaPath::Schema(schema, schema_path),
                    ))
                } else {
                    None
                }
            }
            // TODO: check precision against n
            (&Value::Fixed(_n, _), &Schema::Decimal { .. }) => None,
            (Value::String(s), Schema::Enum(EnumSchema { symbols, .. })) => {
                let value_path = ValuePath::Value(self, value_path);
                if !symbols.contains(s) {
                    // By doing s:? we get an escaped string
                    Some(format!(
                        "{value_path}({s:?}) is not a symbol in {}",
                        SchemaPath::Schema(schema, schema_path),
                    ))
                } else {
                    None
                }
            }
            (
                &Value::Enum(i, ref s),
                Schema::Enum(EnumSchema {
                    symbols, default, ..
                }),
            ) => {
                let value_path = ValuePath::Value(self, value_path);
                symbols
                    .get(i as usize)
                    .map(|ref symbol| {
                        if symbol != &s {
                            Some(format!("{value_path}({s:?}) does not exist at {i} in {}",
                                         SchemaPath::Schema(schema, schema_path),))
                        } else {
                            None
                        }
                    })
                    .unwrap_or_else(|| match default {
                        Some(_) => None,
                        None => Some(format!("{value_path}({s:?}) is at position {i} but that position does not exist in {}",
                                             SchemaPath::Schema(schema, schema_path),)),
                    })
            }
            (&Value::Union(i, ref value), Schema::Union(inner)) => {
                let value_path = ValuePath::Value(self, value_path);
                let schema_path = SchemaPath::Schema(schema, schema_path);
                inner
                    .variants()
                    .get(i as usize)
                    .map(|schema| {
                        value.validate_internal(
                            schema,
                            names,
                            enclosing_namespace,
                            &ValuePath::Index(i as usize, &value_path),
                            &SchemaPath::Index(i as usize, &schema_path),
                        )
                    })
                    .unwrap_or_else(|| {
                        Some(format!(
                            "{} is at position {i} but that position does not exist in {schema_path}",
                            ValuePath::Value(value, &ValuePath::Index(i as usize, &value_path)),
                        ))
                    })
            }
            (v, Schema::Union(inner)) => {
                match inner.find_schema_with_known_schemata(v, Some(names), enclosing_namespace) {
                    Some(_) => None,
                    None => Some(format!(
                        "Could not find type matching {} in {}",
                        ValuePath::Value(v, value_path),
                        SchemaPath::Schema(schema, schema_path),
                    )),
                }
            }
            (Value::Array(items), Schema::Array(inner)) => {
                let value_path = ValuePath::Value(self, value_path);
                let schema_path = SchemaPath::Schema(schema, schema_path);
                items.iter().enumerate().fold(None, |acc, (index, item)| {
                    Value::accumulate(
                        acc,
                        item.validate_internal(
                            &inner.items,
                            names,
                            enclosing_namespace,
                            &ValuePath::Index(index, &value_path),
                            &SchemaPath::Index(index, &schema_path),
                        ),
                    )
                })
            }
            (Value::Map(items), Schema::Map(inner)) => {
                let value_path = ValuePath::Value(self, value_path);
                let schema_path = SchemaPath::Schema(schema, schema_path);
                items.iter().fold(None, |acc, (key, value)| {
                    Value::accumulate(
                        acc,
                        value.validate_internal(
                            &inner.types,
                            names,
                            enclosing_namespace,
                            &ValuePath::Key(key, &value_path),
                            &schema_path,
                        ),
                    )
                })
            }
            (
                Value::Record(record_fields),
                Schema::Record(RecordSchema {
                    fields,
                    lookup,
                    name,
                    ..
                }),
            ) => {
                let value_path = ValuePath::Value(self, value_path);
                let schema_path = SchemaPath::Schema(schema, schema_path);
                let non_nullable_fields_count =
                    fields.iter().filter(|&rf| !rf.is_nullable()).count();

                // If the record contains fewer fields as required fields by the schema, it is invalid.
                if record_fields.len() < non_nullable_fields_count {
                    return Some(format!(
                        "{value_path} has {} fields which doesn't match {schema_path} ({} non-nullable fields)",
                        record_fields.len(),
                        non_nullable_fields_count
                    ));
                } else if record_fields.len() > fields.len() {
                    return Some(format!(
                        "{value_path} has {} fields which is greater than {schema_path} ({} fields)",
                        record_fields.len(),
                        fields.len(),
                    ));
                }

                record_fields
                    .iter()
                    .fold(None, |acc, (field_name, record_field)| {
                        let record_namespace = name.namespace().or(enclosing_namespace);
                        match lookup.get(field_name) {
                            Some(idx) => {
                                let field = &fields[*idx];
                                Value::accumulate(
                                    acc,
                                    record_field.validate_internal(
                                        &field.schema,
                                        names,
                                        record_namespace,
                                        &ValuePath::Field(&field.name, &value_path),
                                        &SchemaPath::Field(&field.name, &schema_path),
                                    ),
                                )
                            }
                            None => Value::accumulate(
                                acc,
                                Some(format!("{value_path} has a field '{field_name}' but that does not exist in {schema_path}")),
                            ),
                        }
                    })
            }
            (Value::Map(items), Schema::Record(RecordSchema { fields, .. })) => {
                let value_path = ValuePath::Value(self, value_path);
                let schema_path = SchemaPath::Schema(schema, schema_path);
                fields.iter().fold(None, |acc, field| {
                    if let Some(item) = items.get(&field.name) {
                        // ValuePath is a Key, because the Value is a Map not a Record
                        let res = item.validate_internal(
                            &field.schema,
                            names,
                            enclosing_namespace,
                            &ValuePath::Key(&field.name, &value_path),
                            &SchemaPath::Field(&field.name, &schema_path),
                        );
                        Value::accumulate(acc, res)
                    } else if !field.is_nullable() {
                        Value::accumulate(
                            acc,
                            Some(format!(
                                "{} is not a key in {value_path}",
                                SchemaPath::Field(&field.name, &schema_path),
                            )),
                        )
                    } else {
                        acc
                    }
                })
            }
            (_, _) => {
                let value_path = ValuePath::Value(self, value_path);
                let schema_path = SchemaPath::Schema(schema, schema_path);
                Some(format!(
                    "Unsupported value-schema combination! Value: {value_path}, schema: {schema_path}"
                ))
            }
        }
    }

    /// Resolve this value into a new schema.
    ///
    /// Note: This will first build a reference map from the schema (see [`ResolvedSchema`]). If this
    /// function is called more than once for the same schema, it is recommended to use
    /// [`resolve_with_names`](Self::resolve_with_names) instead.
    ///
    /// See [Schema Resolution](https://avro.apache.org/docs/++version++/specification/#schema-resolution)
    /// in the Avro specification for the full set of rules of schema resolution.
    pub fn resolve(self, schema: &Schema) -> AvroResult<Self> {
        self.resolve_schemata(schema, Vec::with_capacity(0))
    }

    /// Resolve this value into a new schema using `schemata` to resolve any references.
    ///
    /// `schemata` must contain all referenced schemas in `schema`, including references to parts of
    /// `schema` itself.
    ///
    /// Note: This will first build a reference map from the schema (see [`ResolvedSchema`]). If this
    /// function is called more than once for the same schema, it is recommended to use
    /// [`resolve_with_names`](Self::resolve_with_names) instead.
    ///
    /// See [Schema Resolution](https://avro.apache.org/docs/++version++/specification/#schema-resolution)
    /// in the Avro specification for the full set of rules of schema resolution.
    pub fn resolve_schemata(self, schema: &Schema, schemata: Vec<&Schema>) -> AvroResult<Self> {
        let rs = if schemata.is_empty() {
            ResolvedSchema::try_from(schema)?
        } else {
            ResolvedSchema::try_from(schemata)?
        };
        self.resolve_internal(schema, rs.get_names(), None, None, FieldAliases::Apply)
    }

    /// Resolve this value into a new schema using `names` to resolve any references.
    ///
    /// See [Schema Resolution](https://avro.apache.org/docs/++version++/specification/#schema-resolution)
    /// in the Avro specification for the full set of rules of schema resolution.
    ///
    /// # Example
    /// ```
    /// # use apache_avro::{types::Value, Error, Schema, schema::ResolvedSchema};
    /// # let values: [Value; 0] = [];
    /// # let schema = Schema::Null;
    /// let resolved_schema = ResolvedSchema::new(&schema)?;
    ///
    /// for value in values {
    ///     let resolved = value.resolve_with_names(&schema, resolved_schema.get_names())?;
    ///     // Do something with the resolved value
    /// }
    /// # Ok::<(), Error>(())
    /// ```
    pub fn resolve_with_names<S: Borrow<Schema> + Debug>(
        self,
        schema: &Schema,
        names: &HashMap<Name, S>,
    ) -> AvroResult<Self> {
        self.resolve_internal(schema, names, None, None, FieldAliases::Apply)
    }

    pub(crate) fn resolve_internal<S: Borrow<Schema> + Debug>(
        self,
        schema: &Schema,
        names: &HashMap<Name, S>,
        enclosing_namespace: NamespaceRef,
        field_default: Option<&JsonValue>,
        aliases: FieldAliases,
    ) -> AvroResult<Self> {
        self.resolve_internal_depth(
            schema,
            names,
            enclosing_namespace,
            field_default,
            aliases,
            0,
        )
    }

    fn resolve_internal_depth<S: Borrow<Schema> + Debug>(
        mut self,
        schema: &Schema,
        names: &HashMap<Name, S>,
        enclosing_namespace: NamespaceRef,
        field_default: Option<&JsonValue>,
        aliases: FieldAliases,
        depth: usize,
    ) -> AvroResult<Self> {
        // Resolution recurses over both the value and the (possibly
        // attacker-supplied) schema; bound the depth so hostile input yields
        // an error instead of exhausting the stack.
        let depth = depth + 1;
        let maximum = decode_recursion_limit();
        if depth > maximum {
            return Err(Details::DecodeRecursionLimit { maximum }.into());
        }
        // Check if this schema is a union, and if the reader schema is not.
        if SchemaKind::from(&self) == SchemaKind::Union
            && SchemaKind::from(schema) != SchemaKind::Union
        {
            // Pull out the Union, and attempt to resolve against it.
            let v = match self {
                Value::Union(_i, b) => *b,
                _ => unreachable!(),
            };
            self = v;
        }
        match schema {
            Schema::Ref { name } => {
                let name = name.fully_qualified_name(enclosing_namespace);

                if let Some(resolved) = names.get(&name) {
                    debug!("Resolved {name:?}");
                    self.resolve_internal_depth(
                        resolved.borrow(),
                        names,
                        name.namespace(),
                        field_default,
                        aliases,
                        depth,
                    )
                } else {
                    error!("Failed to resolve schema {name:?}");
                    Err(Details::SchemaResolutionError(name.into_owned()).into())
                }
            }
            Schema::Null => self.resolve_null(),
            Schema::Boolean => self.resolve_boolean(),
            Schema::Int => self.resolve_int(),
            Schema::Long => self.resolve_long(),
            Schema::Float => self.resolve_float(),
            Schema::Double => self.resolve_double(),
            Schema::Bytes => self.resolve_bytes(),
            Schema::String => self.resolve_string(),
            Schema::Fixed(FixedSchema { size, .. }) => self.resolve_fixed(*size),
            Schema::Union(inner) => self.resolve_union(
                inner,
                names,
                enclosing_namespace,
                field_default,
                aliases,
                depth,
            ),
            Schema::Enum(EnumSchema {
                symbols, default, ..
            }) => self.resolve_enum(symbols, default.as_deref()),
            Schema::Array(inner) => {
                self.resolve_array(&inner.items, names, enclosing_namespace, aliases, depth)
            }
            Schema::Map(inner) => {
                self.resolve_map(&inner.types, names, enclosing_namespace, aliases, depth)
            }
            Schema::Record(RecordSchema { fields, name, .. }) => self.resolve_record(
                fields,
                names,
                name.namespace().or(enclosing_namespace),
                aliases,
                depth,
            ),
            Schema::Decimal(DecimalSchema {
                scale,
                precision,
                inner,
            }) => self.resolve_decimal(*precision, *scale, inner),
            Schema::BigDecimal => self.resolve_bigdecimal(),
            Schema::Date => self.resolve_date(),
            Schema::TimeMillis => self.resolve_time_millis(),
            Schema::TimeMicros => self.resolve_time_micros(),
            Schema::TimestampMillis => self.resolve_timestamp_millis(),
            Schema::TimestampMicros => self.resolve_timestamp_micros(),
            Schema::TimestampNanos => self.resolve_timestamp_nanos(),
            Schema::LocalTimestampMillis => self.resolve_local_timestamp_millis(),
            Schema::LocalTimestampMicros => self.resolve_local_timestamp_micros(),
            Schema::LocalTimestampNanos => self.resolve_local_timestamp_nanos(),
            Schema::Duration(_) => self.resolve_duration(),
            Schema::Uuid(inner) => self.resolve_uuid(inner),
        }
    }

    fn resolve_uuid(self, inner: &UuidSchema) -> Result<Self, Error> {
        let value = match (self, inner) {
            (uuid @ Value::Uuid(_), _) => uuid,
            (Value::String(ref string), UuidSchema::String) => {
                Value::Uuid(Uuid::from_str(string).map_err(Details::ConvertStrToUuid)?)
            }
            (Value::Bytes(ref bytes), UuidSchema::Bytes) => {
                Value::Uuid(Uuid::from_slice(bytes).map_err(Details::ConvertSliceToUuid)?)
            }
            (Value::Fixed(n, ref bytes), UuidSchema::Fixed(_)) => {
                if n != 16 {
                    return Err(Details::ConvertFixedToUuid(n).into());
                }
                Value::Uuid(Uuid::from_slice(bytes).map_err(Details::ConvertSliceToUuid)?)
            }
            (Value::String(string), UuidSchema::Fixed(fixed)) => {
                if fixed.size != 16 {
                    return Err(Details::ConvertFixedToUuid(fixed.size).into());
                }
                return Value::String(string).resolve_fixed(16)?.resolve_uuid(inner);
            }
            (other, _) => return Err(Details::GetUuid(other).into()),
        };
        Ok(value)
    }

    fn resolve_bigdecimal(self) -> Result<Self, Error> {
        Ok(match self {
            bg @ Value::BigDecimal(_) => bg,
            Value::Bytes(b) => Value::BigDecimal(deserialize_big_decimal(&b)?),
            other => return Err(Details::GetBigDecimal(other).into()),
        })
    }

    fn resolve_duration(self) -> Result<Self, Error> {
        Ok(match self {
            duration @ Value::Duration { .. } => duration,
            Value::Fixed(size, bytes) => {
                if size != 12 {
                    return Err(Details::GetDurationFixedBytes(size).into());
                }

                let bytes: [u8; 12] = bytes
                    .as_slice()
                    .try_into()
                    .map_err(|_| Details::GetDurationFixedBytes(bytes.len()))?;

                Value::Duration(Duration::from(bytes))
            }
            other => return Err(Details::ResolveDuration(other).into()),
        })
    }

    fn resolve_decimal(
        self,
        precision: Precision,
        scale: Scale,
        inner: &InnerDecimalSchema,
    ) -> Result<Self, Error> {
        if scale > precision.get() {
            return Err(Details::GetScaleAndPrecision { scale, precision }.into());
        }
        match inner {
            &InnerDecimalSchema::Fixed(FixedSchema { size, .. }) => {
                if max_prec_for_len(size)? < precision.get() {
                    return Err(Details::GetScaleWithFixedSize { size, precision }.into());
                }
            }
            InnerDecimalSchema::Bytes => (),
        };
        // A value can be shorter than the precision allows (2.56 in a `decimal(5, 2)` takes two
        // bytes), but it can't have more digits.
        let check_digits = |num: Decimal| {
            let digits = num.digits();
            if digits > precision.get() {
                Err(Details::ComparePrecisionAndDigits { precision, digits }.into())
            } else {
                Ok(Value::Decimal(num))
            }
        };
        match self {
            Value::Decimal(num) => check_digits(num),
            Value::Fixed(_, bytes) | Value::Bytes(bytes) => check_digits(Decimal::new(bytes)?),

            // Per spec §Records, a decimal value can be encoded as a JSON string
            // whose codepoints (0-255) map directly to byte values. This applies
            // to defaults and any other String → Decimal resolution. No precision
            // check is performed — the bytes only need to be valid, not fit the
            // declared precision.
            Value::String(s) => {
                let bytes = s
                    .chars()
                    .map(|c| {
                        let cp = c as u32;
                        if cp > 0xFF {
                            Err(Details::ResolveDecimal(Value::String(s.clone())).into())
                        } else {
                            Ok(cp as u8)
                        }
                    })
                    .collect::<Result<Vec<u8>, Error>>()?;
                Ok(Value::Decimal(Decimal::new(bytes)?))
            }
            other => Err(Details::ResolveDecimal(other).into()),
        }
    }

    fn resolve_date(self) -> Result<Self, Error> {
        match self {
            Value::Date(d) | Value::Int(d) => Ok(Value::Date(d)),
            other => Err(Details::GetDate(other).into()),
        }
    }

    fn resolve_time_millis(self) -> Result<Self, Error> {
        match self {
            Value::TimeMillis(t) | Value::Int(t) => Ok(Value::TimeMillis(t)),
            other => Err(Details::GetTimeMillis(other).into()),
        }
    }

    fn resolve_time_micros(self) -> Result<Self, Error> {
        match self {
            Value::TimeMicros(t) | Value::Long(t) => Ok(Value::TimeMicros(t)),
            Value::Int(t) => Ok(Value::TimeMicros(i64::from(t))),
            other => Err(Details::GetTimeMicros(other).into()),
        }
    }

    fn resolve_timestamp_millis(self) -> Result<Self, Error> {
        match self {
            Value::TimestampMillis(ts) | Value::Long(ts) => Ok(Value::TimestampMillis(ts)),
            Value::Int(ts) => Ok(Value::TimestampMillis(i64::from(ts))),
            other => Err(Details::GetTimestampMillis(other).into()),
        }
    }

    fn resolve_timestamp_micros(self) -> Result<Self, Error> {
        match self {
            Value::TimestampMicros(ts) | Value::Long(ts) => Ok(Value::TimestampMicros(ts)),
            Value::Int(ts) => Ok(Value::TimestampMicros(i64::from(ts))),
            other => Err(Details::GetTimestampMicros(other).into()),
        }
    }

    fn resolve_timestamp_nanos(self) -> Result<Self, Error> {
        match self {
            Value::TimestampNanos(ts) | Value::Long(ts) => Ok(Value::TimestampNanos(ts)),
            Value::Int(ts) => Ok(Value::TimestampNanos(i64::from(ts))),
            other => Err(Details::GetTimestampNanos(other).into()),
        }
    }

    fn resolve_local_timestamp_millis(self) -> Result<Self, Error> {
        match self {
            Value::LocalTimestampMillis(ts) | Value::Long(ts) => {
                Ok(Value::LocalTimestampMillis(ts))
            }
            Value::Int(ts) => Ok(Value::LocalTimestampMillis(i64::from(ts))),
            other => Err(Details::GetLocalTimestampMillis(other).into()),
        }
    }

    fn resolve_local_timestamp_micros(self) -> Result<Self, Error> {
        match self {
            Value::LocalTimestampMicros(ts) | Value::Long(ts) => {
                Ok(Value::LocalTimestampMicros(ts))
            }
            Value::Int(ts) => Ok(Value::LocalTimestampMicros(i64::from(ts))),
            other => Err(Details::GetLocalTimestampMicros(other).into()),
        }
    }

    fn resolve_local_timestamp_nanos(self) -> Result<Self, Error> {
        match self {
            Value::LocalTimestampNanos(ts) | Value::Long(ts) => Ok(Value::LocalTimestampNanos(ts)),
            Value::Int(ts) => Ok(Value::LocalTimestampNanos(i64::from(ts))),
            other => Err(Details::GetLocalTimestampNanos(other).into()),
        }
    }

    fn resolve_null(self) -> Result<Self, Error> {
        match self {
            Value::Null => Ok(Value::Null),
            other => Err(Details::GetNull(other).into()),
        }
    }

    fn resolve_boolean(self) -> Result<Self, Error> {
        match self {
            Value::Boolean(b) => Ok(Value::Boolean(b)),
            other => Err(Details::GetBoolean(other).into()),
        }
    }

    fn resolve_int(self) -> Result<Self, Error> {
        match self {
            Value::Int(n) => Ok(Value::Int(n)),
            Value::Long(n) => {
                let n = i32::try_from(n).map_err(|e| Details::ZagI32(e, n))?;
                Ok(Value::Int(n))
            }
            other => Err(Details::GetInt(other).into()),
        }
    }

    fn resolve_long(self) -> Result<Self, Error> {
        match self {
            Value::Int(n) => Ok(Value::Long(i64::from(n))),
            Value::Long(n) => Ok(Value::Long(n)),
            other => Err(Details::GetLong(other).into()),
        }
    }

    fn resolve_float(self) -> Result<Self, Error> {
        match self {
            Value::Int(n) => Ok(Value::Float(n as f32)),
            Value::Long(n) => Ok(Value::Float(n as f32)),
            Value::Float(x) => Ok(Value::Float(x)),
            Value::Double(x) => Ok(Value::Float(x as f32)),
            Value::String(ref x) => match Self::parse_special_float(x) {
                Some(f) => Ok(Value::Float(f)),
                None => Err(Details::GetFloat(self).into()),
            },
            other => Err(Details::GetFloat(other).into()),
        }
    }

    fn resolve_double(self) -> Result<Self, Error> {
        match self {
            Value::Int(n) => Ok(Value::Double(f64::from(n))),
            Value::Long(n) => Ok(Value::Double(n as f64)),
            Value::Float(x) => Ok(Value::Double(f64::from(x))),
            Value::Double(x) => Ok(Value::Double(x)),
            Value::String(ref x) => match Self::parse_special_float(x) {
                Some(f) => Ok(Value::Double(f64::from(f))),
                None => Err(Details::GetDouble(self).into()),
            },
            other => Err(Details::GetDouble(other).into()),
        }
    }

    /// IEEE 754 NaN and infinities are not valid JSON numbers.
    /// So they are represented in JSON as strings.
    fn parse_special_float(value: &str) -> Option<f32> {
        match value {
            "NaN" => Some(f32::NAN),
            "INF" | "Infinity" => Some(f32::INFINITY),
            "-INF" | "-Infinity" => Some(f32::NEG_INFINITY),
            _ => None,
        }
    }

    fn resolve_bytes(self) -> Result<Self, Error> {
        match self {
            Value::Bytes(bytes) => Ok(Value::Bytes(bytes)),
            Value::String(s) => Ok(Value::Bytes(s.into_bytes())),
            Value::Array(items) => Ok(Value::Bytes(
                items
                    .into_iter()
                    .map(Value::try_u8)
                    .collect::<Result<Vec<_>, _>>()?,
            )),
            other => Err(Details::GetBytes(other).into()),
        }
    }

    fn resolve_string(self) -> Result<Self, Error> {
        match self {
            Value::String(s) => Ok(Value::String(s)),
            Value::Bytes(bytes) | Value::Fixed(_, bytes) => Ok(Value::String(
                String::from_utf8(bytes).map_err(Details::ConvertToUtf8)?,
            )),
            other => Err(Details::GetString(other).into()),
        }
    }

    fn resolve_fixed(self, size: usize) -> Result<Self, Error> {
        match self {
            Value::Fixed(n, bytes) => {
                if n == size {
                    Ok(Value::Fixed(n, bytes))
                } else {
                    Err(Details::CompareFixedSizes { size, n }.into())
                }
            }
            // The spec says a fixed value can be encoded as a JSON string
            // whose codepoints (0-255) map directly to byte values. This applies
            // to defaults and any other String to Fixed resolution.
            Value::String(s) => {
                let bytes = s
                    .chars()
                    .map(|c| {
                        let cp = c as u32;
                        if cp > 0xFF {
                            Err(Details::ResolveFixed(Value::String(s.clone())).into())
                        } else {
                            Ok(cp as u8)
                        }
                    })
                    .collect::<Result<Vec<u8>, Error>>()?;
                if bytes.len() == size {
                    Ok(Value::Fixed(size, bytes))
                } else {
                    let n = bytes.len();
                    Err(Details::CompareFixedSizes { size, n }.into())
                }
            }
            Value::Bytes(s) => {
                if s.len() == size {
                    Ok(Value::Fixed(size, s))
                } else {
                    Err(Details::CompareFixedSizes { size, n: s.len() }.into())
                }
            }
            other => Err(Details::GetStringForFixed(other).into()),
        }
    }

    pub(crate) fn resolve_enum(
        self,
        symbols: &[String],
        enum_default: Option<&str>,
    ) -> Result<Self, Error> {
        let validate_symbol = |symbol: String, symbols: &[String]| {
            if let Some(index) = symbols.iter().position(|item| item == &symbol) {
                Ok(Value::Enum(index as u32, symbol))
            } else {
                match enum_default {
                    Some(default) => {
                        if let Some(index) = symbols.iter().position(|item| item == default) {
                            Ok(Value::Enum(index as u32, default.to_string()))
                        } else {
                            Err(Details::GetEnumDefault {
                                symbol,
                                symbols: symbols.into(),
                            }
                            .into())
                        }
                    }
                    _ => Err(Details::GetEnumDefault {
                        symbol,
                        symbols: symbols.into(),
                    }
                    .into()),
                }
            }
        };

        match self {
            Value::Enum(_raw_index, s) => validate_symbol(s, symbols),
            Value::String(s) => validate_symbol(s, symbols),
            other => Err(Details::GetEnum(other).into()),
        }
    }

    fn resolve_union<S: Borrow<Schema> + Debug>(
        self,
        schema: &UnionSchema,
        names: &HashMap<Name, S>,
        enclosing_namespace: NamespaceRef,
        field_default: Option<&JsonValue>,
        aliases: FieldAliases,
        depth: usize,
    ) -> Result<Self, Error> {
        let v = match self {
            // Both are unions case.
            Value::Union(_i, v) => *v,
            // Reader is a union, but writer is not.
            v => v,
        };
        let find = |aliases: FieldAliases| {
            schema.find_variant(&v, Some(names), enclosing_namespace, aliases)
        };
        let found = if let FieldAliases::Apply = aliases {
            // Keep the variant that matches without field aliases, if it also takes the value
            // with them. The retry probes, so nested unions don't retry inside of it.
            let passed_over = Cell::new(false);
            let found = find(FieldAliases::Ignore(&passed_over));
            let takes_value = |variant: &Schema| {
                let namespace = variant.namespace().or(enclosing_namespace);
                let value = v.clone();
                value
                    .resolve_internal(variant, names, namespace, None, FieldAliases::Probe)
                    .is_ok()
            };
            if !passed_over.get() || found.is_some_and(|(_, variant)| takes_value(variant)) {
                found
            } else {
                find(FieldAliases::Probe).or(found)
            }
        } else {
            find(aliases)
        };
        let (i, inner) = found.ok_or_else(|| Details::FindUnionVariant {
            schema: schema.clone(),
            value: v.clone(),
        })?;

        Ok(Value::Union(
            i as u32,
            Box::new(v.resolve_internal_depth(
                inner,
                names,
                enclosing_namespace,
                field_default,
                aliases,
                depth,
            )?),
        ))
    }

    fn resolve_array<S: Borrow<Schema> + Debug>(
        self,
        schema: &Schema,
        names: &HashMap<Name, S>,
        enclosing_namespace: NamespaceRef,
        aliases: FieldAliases,
        depth: usize,
    ) -> Result<Self, Error> {
        match self {
            Value::Array(items) => Ok(Value::Array(
                items
                    .into_iter()
                    .map(|item| {
                        item.resolve_internal_depth(
                            schema,
                            names,
                            enclosing_namespace,
                            None,
                            aliases,
                            depth,
                        )
                    })
                    .collect::<Result<_, _>>()?,
            )),
            other => Err(Details::GetArray {
                expected: schema.into(),
                other,
            }
            .into()),
        }
    }

    fn resolve_map<S: Borrow<Schema> + Debug>(
        self,
        schema: &Schema,
        names: &HashMap<Name, S>,
        enclosing_namespace: NamespaceRef,
        aliases: FieldAliases,
        depth: usize,
    ) -> Result<Self, Error> {
        match self {
            Value::Map(items) => Ok(Value::Map(
                items
                    .into_iter()
                    .map(|(key, value)| {
                        value
                            .resolve_internal_depth(
                                schema,
                                names,
                                enclosing_namespace,
                                None,
                                aliases,
                                depth,
                            )
                            .map(|value| (key, value))
                    })
                    .collect::<Result<_, _>>()?,
            )),
            other => Err(Details::GetMap {
                expected: schema.into(),
                other,
            }
            .into()),
        }
    }

    fn resolve_record<S: Borrow<Schema> + Debug>(
        self,
        fields: &[RecordField],
        names: &HashMap<Name, S>,
        enclosing_namespace: NamespaceRef,
        aliases: FieldAliases,
        depth: usize,
    ) -> Result<Self, Error> {
        let mut items = match self {
            Value::Map(items) => Ok(items),
            Value::Record(fields) => Ok(fields.into_iter().collect::<HashMap<_, _>>()),
            other => Err(Error::new(Details::GetRecord {
                expected: fields
                    .iter()
                    .map(|field| (field.name.clone(), field.schema.clone().into()))
                    .collect(),
                other,
            })),
        }?;

        let new_fields = fields
            .iter()
            .map(|field| {
                // The field may have been written under one of the aliases of the reader's field
                let written = items.remove(&field.name).or_else(|| match aliases {
                    FieldAliases::Ignore(passed_over) => {
                        if field.aliases.iter().any(|alias| items.contains_key(alias)) {
                            passed_over.set(true);
                        }
                        None
                    }
                    _ => field.aliases.iter().find_map(|alias| items.remove(alias)),
                });
                // Defaults are part of the reader's schema, so field aliases don't apply to them
                let unused = Cell::new(false);
                let aliases = match written {
                    Some(_) => aliases,
                    None => FieldAliases::Ignore(&unused),
                };
                let value = match written {
                    Some(value) => value,
                    None => match field.default {
                        Some(ref value) => match field.schema {
                            Schema::Enum(EnumSchema {
                                ref symbols,
                                ref default,
                                ..
                            }) => Value::try_from(value.clone())?
                                .resolve_enum(symbols, default.as_deref())?,
                            Schema::Union(ref union_schema) => {
                                let first = &union_schema.variants()[0];
                                // NOTE: this match exists only to optimize null defaults for large
                                // backward-compatible schemas with many nullable fields
                                match first {
                                    Schema::Null => Value::Union(0, Box::new(Value::Null)),
                                    _ => Value::Union(
                                        0,
                                        Box::new(
                                            Value::try_from(value.clone())?
                                                .resolve_internal_depth(
                                                    first,
                                                    names,
                                                    enclosing_namespace,
                                                    field.default.as_ref(),
                                                    aliases,
                                                    depth,
                                                )?,
                                        ),
                                    ),
                                }
                            }
                            _ => Value::try_from(value.clone())?,
                        },
                        None => {
                            return Err(Details::GetField(field.name.clone()).into());
                        }
                    },
                };
                value
                    .resolve_internal_depth(
                        &field.schema,
                        names,
                        enclosing_namespace,
                        field.default.as_ref(),
                        aliases,
                        depth,
                    )
                    .map(|value| (field.name.clone(), value))
            })
            .collect::<Result<Vec<_>, _>>()?;

        Ok(Value::Record(new_fields))
    }

    fn try_u8(self) -> AvroResult<u8> {
        let int = self.resolve(&Schema::Int)?;
        if let Value::Int(n) = int
            && n >= 0
            && n <= i32::from(u8::MAX)
        {
            return Ok(n as u8);
        }

        Err(Details::GetU8(int).into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        duration::{Days, Millis, Months},
        error::Details,
        to_value,
    };
    use apache_avro_test_helper::TestResult;
    use num_bigint::BigInt;
    use pretty_assertions::assert_eq;
    use serde_json::json;
    use std::num::NonZero;

    #[test]
    fn avro_3809_validate_nested_records_with_implicit_namespace() -> TestResult {
        let schema = Schema::parse_str(
            r#"{
            "name": "record_name",
            "namespace": "space",
            "type": "record",
            "fields": [
              {
                "name": "outer_field_1",
                "type": {
                  "type": "record",
                  "name": "middle_record_name",
                  "namespace": "middle_namespace",
                  "fields": [
                    {
                      "name": "middle_field_1",
                      "type": {
                        "type": "record",
                        "name": "inner_record_name",
                        "fields": [
                          { "name": "inner_field_1", "type": "double" }
                        ]
                      }
                    },
                    { "name": "middle_field_2", "type": "inner_record_name" }
                  ]
                }
              }
            ]
          }"#,
        )?;
        let value = Value::Record(vec![(
            "outer_field_1".into(),
            Value::Record(vec![
                (
                    "middle_field_1".into(),
                    Value::Record(vec![("inner_field_1".into(), Value::Double(1.2f64))]),
                ),
                (
                    "middle_field_2".into(),
                    Value::Record(vec![("inner_field_1".into(), Value::Double(1.6f64))]),
                ),
            ]),
        )]);

        value.validate(&schema)?;
        Ok(())
    }

    #[test]
    fn validate() -> TestResult {
        let value_schema_valid = vec![
            (Value::Int(42), Schema::Int, None),
            (Value::Int(43), Schema::Long, None),
            (Value::Float(43.2), Schema::Float, None),
            (Value::Float(45.9), Schema::Double, None),
            (
                Value::Int(42),
                Schema::Boolean,
                Some("Unsupported value-schema combination! Value: Int, schema: Boolean"),
            ),
            (
                Value::Union(0, Box::new(Value::Null)),
                Schema::Union(UnionSchema::new(vec![Schema::Null, Schema::Int])?),
                None,
            ),
            (
                Value::Union(1, Box::new(Value::Int(42))),
                Schema::Union(UnionSchema::new(vec![Schema::Null, Schema::Int])?),
                None,
            ),
            (
                Value::Union(0, Box::new(Value::Null)),
                Schema::Union(UnionSchema::new(vec![Schema::Double, Schema::Int])?),
                Some(
                    "Unsupported value-schema combination! Value: Union[0].Null, schema: Union[0].Double",
                ),
            ),
            (
                Value::Union(3, Box::new(Value::Int(42))),
                Schema::Union(UnionSchema::new(vec![
                    Schema::Null,
                    Schema::Double,
                    Schema::String,
                    Schema::Int,
                ])?),
                None,
            ),
            (
                Value::Union(1, Box::new(Value::Long(42i64))),
                Schema::Union(UnionSchema::new(vec![
                    Schema::Null,
                    Schema::TimestampMillis,
                ])?),
                None,
            ),
            (
                Value::Union(2, Box::new(Value::Long(1_i64))),
                Schema::Union(UnionSchema::new(vec![Schema::Null, Schema::Int])?),
                Some("Union[2].Long is at position 2 but that position does not exist in Union"),
            ),
            (
                Value::Array(vec![Value::Long(42i64)]),
                Schema::array(Schema::Long).build(),
                None,
            ),
            (
                Value::Array(vec![Value::Boolean(true)]),
                Schema::array(Schema::Long).build(),
                Some(
                    "Unsupported value-schema combination! Value: Array[0].Boolean, schema: Array[0].Long",
                ),
            ),
            (
                Value::Array(vec![Value::Long(42), Value::Boolean(true)]),
                Schema::array(Schema::Long).build(),
                Some(
                    "Unsupported value-schema combination! Value: Array[1].Boolean, schema: Array[1].Long",
                ),
            ),
            (
                Value::Record(vec![]),
                Schema::Null,
                Some("Unsupported value-schema combination! Value: Record, schema: Null"),
            ),
            (
                Value::Fixed(12, vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]),
                Schema::Duration(FixedSchema {
                    name: Name::try_from("TestName")?,
                    aliases: None,
                    doc: None,
                    size: 12,
                    attributes: BTreeMap::new(),
                }),
                None,
            ),
            (
                Value::Fixed(11, vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]),
                Schema::Duration(FixedSchema {
                    name: Name::try_from("TestName")?,
                    aliases: None,
                    doc: None,
                    size: 12,
                    attributes: BTreeMap::new(),
                }),
                Some("Size of Fixed (11) must be exactly 12 for Duration{TestName}"),
            ),
            (
                Value::Record(vec![("unknown_field_name".to_string(), Value::Null)]),
                Schema::Record(RecordSchema {
                    name: Name::new("record_name")?,
                    aliases: None,
                    doc: None,
                    fields: vec![
                        RecordField::builder()
                            .name("field_name".to_string())
                            .schema(Schema::Int)
                            .build(),
                    ],
                    lookup: Default::default(),
                    attributes: Default::default(),
                }),
                Some(
                    "Record has a field 'unknown_field_name' but that does not exist in Record{record_name}",
                ),
            ),
            (
                Value::Record(vec![("field_name".to_string(), Value::Null)]),
                Schema::Record(RecordSchema {
                    name: Name::new("record_name")?,
                    aliases: None,
                    doc: None,
                    fields: vec![
                        RecordField::builder()
                            .name("field_name".to_string())
                            .schema(Schema::Ref {
                                name: Name::new("missing")?,
                            })
                            .build(),
                    ],
                    lookup: [("field_name".to_string(), 0)].iter().cloned().collect(),
                    attributes: Default::default(),
                }),
                Some(
                    r#"Unresolved schema reference: 'Name { name: "missing", .. }'. Parsed names: []"#,
                ),
            ),
        ];

        for (value, schema, expected_err_message) in value_schema_valid.into_iter() {
            let err_message = value.validate_internal::<Schema>(
                &schema,
                &HashMap::default(),
                None,
                &ValuePath::Start,
                &SchemaPath::Start,
            );
            assert_eq!(err_message.as_deref(), expected_err_message);
        }

        Ok(())
    }

    #[test]
    fn validate_fixed() -> TestResult {
        let schema = Schema::Fixed(FixedSchema {
            size: 4,
            name: Name::new("some_fixed")?,
            aliases: None,
            doc: None,
            attributes: Default::default(),
        });

        Value::Fixed(4, vec![0, 0, 0, 0]).validate(&schema)?;
        let value = Value::Fixed(5, vec![0, 0, 0, 0, 0]);
        assert_eq!(
            value.validate(&schema).unwrap_err().to_string(),
            "The value is invalid for the given schema: Size of Fixed (5) is different than Fixed{some_fixed} (4)"
        );
        assert_eq!(
            value.validate(&schema).unwrap_err().to_string(),
            "The value is invalid for the given schema: Size of Fixed (5) is different than Fixed{some_fixed} (4)"
        );

        Value::Bytes(vec![0, 0, 0, 0]).validate(&schema)?;
        let value = Value::Bytes(vec![0, 0, 0, 0, 0]);
        assert_eq!(
            value.validate(&schema).unwrap_err().to_string(),
            "The value is invalid for the given schema: Size of Bytes (5) is different than 4 (Fixed{some_fixed})"
        );

        Ok(())
    }

    #[test]
    fn validate_enum() -> TestResult {
        let schema = Schema::Enum(EnumSchema {
            name: Name::new("some_enum")?,
            aliases: None,
            doc: None,
            symbols: vec![
                "spades".to_string(),
                "hearts".to_string(),
                "diamonds".to_string(),
                "clubs".to_string(),
            ],
            default: None,
            attributes: Default::default(),
        });

        Value::Enum(0, "spades".to_string()).validate(&schema)?;
        Value::String("spades".to_string()).validate(&schema)?;

        let value = Value::Enum(1, "spades".to_string());
        assert_eq!(
            value.validate(&schema).unwrap_err().to_string(),
            r#"The value is invalid for the given schema: Enum("spades") does not exist at 1 in Enum{some_enum}"#
        );

        let value = Value::Enum(1000, "spades".to_string());
        assert_eq!(
            value.validate(&schema).unwrap_err().to_string(),
            r#"The value is invalid for the given schema: Enum("spades") is at position 1000 but that position does not exist in Enum{some_enum}"#
        );

        let value = Value::String("lorem".to_string());
        assert_eq!(
            value.validate(&schema).unwrap_err().to_string(),
            r#"The value is invalid for the given schema: String("lorem") is not a symbol in Enum{some_enum}"#
        );

        let other_schema = Schema::Enum(EnumSchema {
            name: Name::new("some_other_enum")?,
            aliases: None,
            doc: None,
            symbols: vec![
                "hearts".to_string(),
                "diamonds".to_string(),
                "clubs".to_string(),
                "spades".to_string(),
            ],
            default: None,
            attributes: Default::default(),
        });

        let value = Value::Enum(0, "spades".to_string());
        assert_eq!(
            value.validate(&other_schema).unwrap_err().to_string(),
            r#"The value is invalid for the given schema: Enum("spades") does not exist at 0 in Enum{some_other_enum}"#
        );

        Ok(())
    }

    #[test]
    fn validate_record() -> TestResult {
        // {
        //    "type": "record",
        //    "fields": [
        //      {"type": "long", "name": "a"},
        //      {"type": "string", "name": "b"},
        //      {
        //          "type": ["null", "int"]
        //          "name": "c",
        //          "default": null
        //      }
        //    ]
        // }
        let schema = Schema::Record(RecordSchema {
            name: Name::new("some_record")?,
            aliases: None,
            doc: None,
            fields: vec![
                RecordField::builder()
                    .name("a".to_string())
                    .schema(Schema::Long)
                    .build(),
                RecordField::builder()
                    .name("b".to_string())
                    .schema(Schema::String)
                    .build(),
                RecordField::builder()
                    .name("c".to_string())
                    .default(JsonValue::Null)
                    .schema(Schema::Union(UnionSchema::new(vec![
                        Schema::Null,
                        Schema::Int,
                    ])?))
                    .build(),
            ],
            lookup: [
                ("a".to_string(), 0),
                ("b".to_string(), 1),
                ("c".to_string(), 2),
            ]
            .iter()
            .cloned()
            .collect(),
            attributes: Default::default(),
        });

        Value::Record(vec![
            ("a".to_string(), Value::Long(42i64)),
            ("b".to_string(), Value::String("foo".to_string())),
        ])
        .validate(&schema)?;

        let value = Value::Record(vec![
            ("b".to_string(), Value::String("foo".to_string())),
            ("a".to_string(), Value::Long(42i64)),
        ]);
        value.validate(&schema)?;

        let value = Value::Record(vec![
            ("a".to_string(), Value::Boolean(false)),
            ("b".to_string(), Value::String("foo".to_string())),
        ]);
        assert_eq!(
            value.validate(&schema).unwrap_err().to_string(),
            "The value is invalid for the given schema: Unsupported value-schema combination! Value: Record.a.Boolean, schema: Record{some_record}.a.Long"
        );

        let value = Value::Record(vec![
            ("a".to_string(), Value::Long(42i64)),
            ("c".to_string(), Value::String("foo".to_string())),
        ]);
        assert_eq!(
            value.validate(&schema).unwrap_err().to_string(),
            "The value is invalid for the given schema: Could not find type matching Record.c.String in Record{some_record}.c.Union",
        );

        let value = Value::Record(vec![
            ("a".to_string(), Value::Long(42i64)),
            ("d".to_string(), Value::String("foo".to_string())),
        ]);
        assert_eq!(
            value.validate(&schema).unwrap_err().to_string(),
            "The value is invalid for the given schema: Record has a field 'd' but that does not exist in Record{some_record}",
        );

        let value = Value::Record(vec![
            ("a".to_string(), Value::Long(42i64)),
            ("b".to_string(), Value::String("foo".to_string())),
            ("c".to_string(), Value::Null),
            ("d".to_string(), Value::Null),
        ]);
        assert_eq!(
            value.validate(&schema).unwrap_err().to_string(),
            "The value is invalid for the given schema: Record has 4 fields which is greater than Record{some_record} (3 fields)",
        );

        Value::Map(
            vec![
                ("a".to_string(), Value::Long(42i64)),
                ("b".to_string(), Value::String("foo".to_string())),
            ]
            .into_iter()
            .collect(),
        )
        .validate(&schema)?;

        assert_eq!(
            Value::Map(
                vec![("d".to_string(), Value::Long(123_i64)),]
                    .into_iter()
                    .collect()
            )
            .validate(&schema)
            .unwrap_err()
            .to_string(),
            "The value is invalid for the given schema: Record{some_record}.a. is not a key in Map\nRecord{some_record}.b. is not a key in Map",
        );

        let union_schema = Schema::Union(UnionSchema::new(vec![Schema::Null, schema])?);

        Value::Union(
            1,
            Box::new(Value::Record(vec![
                ("a".to_string(), Value::Long(42i64)),
                ("b".to_string(), Value::String("foo".to_string())),
            ])),
        )
        .validate(&union_schema)?;

        Value::Union(
            1,
            Box::new(Value::Map(
                vec![
                    ("a".to_string(), Value::Long(42i64)),
                    ("b".to_string(), Value::String("foo".to_string())),
                ]
                .into_iter()
                .collect(),
            )),
        )
        .validate(&union_schema)?;

        Ok(())
    }

    #[test]
    fn resolve_bytes_ok() -> TestResult {
        let value = Value::Array(vec![Value::Int(0), Value::Int(42)]);
        assert_eq!(
            value.resolve(&Schema::Bytes)?,
            Value::Bytes(vec![0u8, 42u8])
        );

        Ok(())
    }

    #[test]
    fn resolve_string_from_bytes() -> TestResult {
        let value = Value::Bytes(vec![97, 98, 99]);
        assert_eq!(
            value.resolve(&Schema::String)?,
            Value::String("abc".to_string())
        );

        Ok(())
    }

    #[test]
    fn resolve_string_from_fixed() -> TestResult {
        let value = Value::Fixed(3, vec![97, 98, 99]);
        assert_eq!(
            value.resolve(&Schema::String)?,
            Value::String("abc".to_string())
        );

        Ok(())
    }

    #[test]
    fn resolve_bytes_failure() {
        let value = Value::Array(vec![Value::Int(2000), Value::Int(-42)]);
        assert_eq!(
            value.resolve(&Schema::Bytes).unwrap_err().to_string(),
            "Unable to convert to u8, got Int(2000)"
        );
    }

    #[test]
    fn resolve_decimal_bytes() -> TestResult {
        let value = Value::Decimal(Decimal::new([1, 2, 3, 4, 5])?);
        value.clone().resolve(&Schema::Decimal(DecimalSchema {
            precision: NonZero::new(10).unwrap(),
            scale: 4,
            inner: InnerDecimalSchema::Bytes,
        }))?;
        assert_eq!(
            value.resolve(&Schema::String).unwrap_err().to_string(),
            "Expected Value::String, Value::Bytes or Value::Fixed, got: Decimal(Decimal { value: 4328719365, len: 5 })"
        );

        Ok(())
    }

    #[test]
    fn avro_rs_580_resolve_decimal_from_string_default() -> TestResult {
        let value = Value::String("\u{0000}".to_string());
        let resolved = value.resolve(&Schema::Decimal(DecimalSchema {
            precision: NonZero::new(10).unwrap(),
            scale: 4,
            inner: InnerDecimalSchema::Bytes,
        }))?;
        assert_eq!(resolved, Value::Decimal(Decimal::new([0u8])?));

        let mut all_bytes_str = String::new();
        for b in 0u8..=255u8 {
            all_bytes_str.push(char::from_u32(b as u32).unwrap());
        }
        let resolved = Value::String(all_bytes_str).resolve(&Schema::Decimal(DecimalSchema {
            precision: NonZero::new(10).unwrap(),
            scale: 0,
            inner: InnerDecimalSchema::Bytes,
        }))?;
        assert_eq!(
            resolved,
            Value::Decimal(Decimal::new((0u8..=255u8).collect::<Vec<_>>())?)
        );

        let value = Value::String("\u{0100}".to_string());
        assert_eq!(
            value
                .resolve(&Schema::Decimal(DecimalSchema {
                    precision: NonZero::new(10).unwrap(),
                    scale: 4,
                    inner: InnerDecimalSchema::Bytes,
                }))
                .unwrap_err()
                .to_string(),
            r#"Expected Value::Decimal, Value::Bytes, Value::Fixed or Value::String, got: String("Ā")"#
        );

        Ok(())
    }

    #[test]
    fn avro_rs_580_parse_schema_with_nullable_decimal_string_default() -> TestResult {
        let schema_json = r#"{
            "type": "record",
            "name": "NullableDecimal",
            "fields": [
                {
                    "name": "amount",
                    "type": [
                        {
                            "type": "bytes",
                            "scale": 4,
                            "precision": 10,
                            "logicalType": "decimal"
                        },
                        "null"
                    ],
                    "default": "\u0000"
                }
            ]
        }"#;
        Schema::parse_str(schema_json)?;
        Ok(())
    }

    #[test]
    fn avro_rs_717_resolve_decimal_value_shorter_than_precision() -> TestResult {
        // 2.56 as a decimal(5, 2) is 256, which takes two bytes
        let schema = Schema::Decimal(DecimalSchema {
            precision: NonZero::new(5).unwrap(),
            scale: 2,
            inner: InnerDecimalSchema::Bytes,
        });
        let expected = Value::Decimal(Decimal::new([1, 0])?);
        assert_eq!(expected.clone().resolve(&schema)?, expected);
        assert_eq!(Value::Bytes(vec![1, 0]).resolve(&schema)?, expected);

        Ok(())
    }

    #[test]
    fn avro_rs_717_resolve_decimal_value_with_more_digits_than_precision() -> TestResult {
        // decimal(5, 2) holds at most 5 digits: 0.00, 999.99 and -999.99, but not 1000.00,
        // -1000.00 or 1234.56
        let precision = 5;
        let schema = Schema::Decimal(DecimalSchema {
            precision: NonZero::new(precision).unwrap(),
            scale: 2,
            inner: InnerDecimalSchema::Bytes,
        });
        for (unscaled, digits) in [
            (0, 1),
            (99999, 5),
            (-99999, 5),
            (100000, 6),
            (-100000, 6),
            (123456, 6),
        ] {
            let bytes = BigInt::from(unscaled).to_signed_bytes_be();
            let expected = Value::Decimal(Decimal::new(&bytes)?);
            for value in [expected.clone(), Value::Bytes(bytes)] {
                let resolved = value.resolve(&schema);
                if digits <= precision {
                    assert_eq!(resolved?, expected);
                } else {
                    assert_eq!(
                        resolved.unwrap_err().to_string(),
                        format!(
                            "Precision {precision} too small to hold a decimal value with {digits} digits"
                        )
                    );
                }
            }
        }

        Ok(())
    }

    #[test]
    fn resolve_decimal_invalid_scale() {
        let value = Value::Decimal(Decimal::new([1, 2]).unwrap());
        assert_eq!(
            value
                .resolve(&Schema::Decimal(DecimalSchema {
                    precision: NonZero::new(2).unwrap(),
                    scale: 3,
                    inner: InnerDecimalSchema::Bytes,
                }))
                .unwrap_err()
                .to_string(),
            "Scale 3 is greater than precision 2"
        );
    }

    #[test]
    fn resolve_decimal_invalid_precision_for_length() {
        let value = Value::Decimal(Decimal::new((1u8..=8u8).rev().collect::<Vec<_>>()).unwrap());
        assert_eq!(
            value
                .resolve(&Schema::Decimal(DecimalSchema {
                    precision: NonZero::new(1).unwrap(),
                    scale: 0,
                    inner: InnerDecimalSchema::Bytes,
                }))
                .unwrap_err()
                .to_string(),
            "Precision 1 too small to hold a decimal value with 18 digits"
        );
    }

    #[test]
    fn resolve_decimal_fixed() {
        let value = Value::Decimal(Decimal::new([1, 2, 3, 4, 5]).unwrap());
        value
            .clone()
            .resolve(&Schema::Decimal(DecimalSchema {
                precision: NonZero::new(10).unwrap(),
                scale: 1,
                inner: InnerDecimalSchema::Fixed(FixedSchema {
                    name: Name::new("decimal").unwrap(),
                    aliases: None,
                    size: 20,
                    doc: None,
                    attributes: Default::default(),
                }),
            }))
            .unwrap();
        assert_eq!(
            value.resolve(&Schema::String).unwrap_err().to_string(),
            "Expected Value::String, Value::Bytes or Value::Fixed, got: Decimal(Decimal { value: 4328719365, len: 5 })"
        );
    }

    #[test]
    fn resolve_date() {
        let value = Value::Date(2345);
        value.clone().resolve(&Schema::Date).unwrap();
        assert_eq!(
            value.resolve(&Schema::String).unwrap_err().to_string(),
            "Expected Value::String, Value::Bytes or Value::Fixed, got: Date(2345)"
        );
    }

    #[test]
    fn resolve_time_millis() {
        let value = Value::TimeMillis(10);
        value.clone().resolve(&Schema::TimeMillis).unwrap();
        assert_eq!(
            value.resolve(&Schema::TimeMicros).unwrap_err().to_string(),
            "Expected Value::TimeMicros, Value::Long or Value::Int, got: TimeMillis(10)"
        );
    }

    #[test]
    fn resolve_time_micros() {
        let value = Value::TimeMicros(10);
        value.clone().resolve(&Schema::TimeMicros).unwrap();
        assert_eq!(
            value.resolve(&Schema::TimeMillis).unwrap_err().to_string(),
            "Expected Value::TimeMillis or Value::Int, got: TimeMicros(10)"
        );
    }

    #[test]
    fn resolve_timestamp_millis() {
        let value = Value::TimestampMillis(10);
        value.clone().resolve(&Schema::TimestampMillis).unwrap();
        assert_eq!(
            value.resolve(&Schema::Float).unwrap_err().to_string(),
            r#"Expected Value::Float, Value::Double, Value::Int, Value::Long or Value::String ("NaN", "INF", "Infinity", "-INF" or "-Infinity"), got: TimestampMillis(10)"#
        );

        let value = Value::Float(10.0f32);
        assert_eq!(
            value
                .resolve(&Schema::TimestampMillis)
                .unwrap_err()
                .to_string(),
            "Expected Value::TimestampMillis, Value::Long or Value::Int, got: Float(10.0)"
        );
    }

    #[test]
    fn resolve_timestamp_micros() {
        let value = Value::TimestampMicros(10);
        value.clone().resolve(&Schema::TimestampMicros).unwrap();
        assert_eq!(
            value.resolve(&Schema::Int).unwrap_err().to_string(),
            "Expected Value::Int, got: TimestampMicros(10)"
        );

        let value = Value::Double(10.0);
        assert_eq!(
            value
                .resolve(&Schema::TimestampMicros)
                .unwrap_err()
                .to_string(),
            "Expected Value::TimestampMicros, Value::Long or Value::Int, got: Double(10.0)"
        );
    }

    #[test]
    fn test_avro_3914_resolve_timestamp_nanos() {
        let value = Value::TimestampNanos(10);
        value.clone().resolve(&Schema::TimestampNanos).unwrap();
        assert_eq!(
            value.resolve(&Schema::Int).unwrap_err().to_string(),
            "Expected Value::Int, got: TimestampNanos(10)"
        );

        let value = Value::Double(10.0);
        assert_eq!(
            value
                .resolve(&Schema::TimestampNanos)
                .unwrap_err()
                .to_string(),
            "Expected Value::TimestampNanos, Value::Long or Value::Int, got: Double(10.0)"
        );
    }

    #[test]
    fn test_avro_3853_resolve_timestamp_millis() {
        let value = Value::LocalTimestampMillis(10);
        value
            .clone()
            .resolve(&Schema::LocalTimestampMillis)
            .unwrap();
        assert_eq!(
            value.resolve(&Schema::Float).unwrap_err().to_string(),
            r#"Expected Value::Float, Value::Double, Value::Int, Value::Long or Value::String ("NaN", "INF", "Infinity", "-INF" or "-Infinity"), got: LocalTimestampMillis(10)"#
        );

        let value = Value::Float(10.0f32);
        assert_eq!(
            value
                .resolve(&Schema::LocalTimestampMillis)
                .unwrap_err()
                .to_string(),
            "Expected Value::LocalTimestampMillis, Value::Long or Value::Int, got: Float(10.0)"
        );
    }

    #[test]
    fn test_avro_3853_resolve_timestamp_micros() {
        let value = Value::LocalTimestampMicros(10);
        value
            .clone()
            .resolve(&Schema::LocalTimestampMicros)
            .unwrap();
        assert_eq!(
            value.resolve(&Schema::Int).unwrap_err().to_string(),
            "Expected Value::Int, got: LocalTimestampMicros(10)"
        );

        let value = Value::Double(10.0);
        assert_eq!(
            value
                .resolve(&Schema::LocalTimestampMicros)
                .unwrap_err()
                .to_string(),
            "Expected Value::LocalTimestampMicros, Value::Long or Value::Int, got: Double(10.0)"
        );
    }

    #[test]
    fn test_avro_3916_resolve_timestamp_nanos() {
        let value = Value::LocalTimestampNanos(10);
        value.clone().resolve(&Schema::LocalTimestampNanos).unwrap();
        assert_eq!(
            value.resolve(&Schema::Int).unwrap_err().to_string(),
            "Expected Value::Int, got: LocalTimestampNanos(10)"
        );

        let value = Value::Double(10.0);
        assert_eq!(
            value
                .resolve(&Schema::LocalTimestampNanos)
                .unwrap_err()
                .to_string(),
            "Expected Value::LocalTimestampNanos, Value::Long or Value::Int, got: Double(10.0)"
        );
    }

    #[test]
    fn resolve_duration() {
        let value = Value::Duration(Duration::new(
            Months::new(10),
            Days::new(5),
            Millis::new(3000),
        ));
        value
            .clone()
            .resolve(&Schema::Duration(FixedSchema {
                name: Name::try_from("TestName").expect("Name is valid"),
                aliases: None,
                doc: None,
                size: 12,
                attributes: BTreeMap::new(),
            }))
            .unwrap();
        assert_eq!(
            value
                .resolve(&Schema::TimestampMicros)
                .unwrap_err()
                .to_string(),
            "Expected Value::TimestampMicros, Value::Long or Value::Int, got: Duration(Duration { months: Months(10), days: Days(5), millis: Millis(3000) })"
        );
        assert_eq!(
            Value::Long(1i64)
                .resolve(&Schema::Duration(FixedSchema {
                    name: Name::try_from("TestName").expect("Name is valid"),
                    aliases: None,
                    doc: None,
                    size: 12,
                    attributes: BTreeMap::new()
                }))
                .unwrap_err()
                .to_string(),
            "Expected Value::Duration or Value::Fixed(12), got: Long(1)"
        );
    }

    #[test]
    fn resolve_uuid() -> TestResult {
        let value = Value::Uuid(Uuid::parse_str("1481531d-ccc9-46d9-a56f-5b67459c0537")?);
        value.clone().resolve(&Schema::Uuid(UuidSchema::String))?;
        value.clone().resolve(&Schema::Uuid(UuidSchema::Bytes))?;
        value
            .clone()
            .resolve(&Schema::Uuid(UuidSchema::Fixed(FixedSchema {
                name: Name::new("some_name")?,
                aliases: None,
                doc: None,
                size: 16,
                attributes: Default::default(),
            })))?;
        assert_eq!(
            value
                .resolve(&Schema::TimestampMicros)
                .unwrap_err()
                .to_string(),
            "Expected Value::TimestampMicros, Value::Long or Value::Int, got: Uuid(1481531d-ccc9-46d9-a56f-5b67459c0537)"
        );

        Ok(())
    }

    #[test]
    fn avro_3678_resolve_float_to_double() {
        let value = Value::Float(2345.1);
        value.resolve(&Schema::Double).unwrap();
    }

    #[test]
    fn test_avro_3621_resolve_to_nullable_union() -> TestResult {
        let schema = Schema::parse_str(
            r#"{
            "type": "record",
            "name": "root",
            "fields": [
                {
                    "name": "event",
                    "type": [
                        "null",
                        {
                            "type": "record",
                            "name": "event",
                            "fields": [
                                {
                                    "name": "amount",
                                    "type": "int"
                                },
                                {
                                    "name": "size",
                                    "type": [
                                        "null",
                                        "int"
                                    ],
                                    "default": null
                                }
                            ]
                        }
                    ],
                    "default": null
                }
            ]
        }"#,
        )?;

        let value = Value::Record(vec![(
            "event".to_string(),
            Value::Record(vec![("amount".to_string(), Value::Int(200))]),
        )]);
        value.resolve(&schema)?;

        let value = Value::Record(vec![(
            "event".to_string(),
            Value::Record(vec![("size".to_string(), Value::Int(1))]),
        )]);
        assert_eq!(
            value.resolve(&schema).unwrap_err().to_string(),
            r#"Could not find matching type in UnionSchema { schemas: [Null, Record(RecordSchema { name: Name { name: "event", .. }, fields: [RecordField { name: "amount", schema: Int, .. }, RecordField { name: "size", default: Null, schema: Union(UnionSchema { schemas: [Null, Int] }), .. }], .. })] } for Record([("size", Int(1))])"#
        );

        Ok(())
    }

    #[test]
    fn json_from_avro() -> TestResult {
        assert_eq!(JsonValue::try_from(Value::Null)?, JsonValue::Null);
        assert_eq!(
            JsonValue::try_from(Value::Boolean(true))?,
            JsonValue::Bool(true)
        );
        assert_eq!(
            JsonValue::try_from(Value::Int(1))?,
            JsonValue::Number(1.into())
        );
        assert_eq!(
            JsonValue::try_from(Value::Long(1))?,
            JsonValue::Number(1.into())
        );
        assert_eq!(
            JsonValue::try_from(Value::Float(1.0))?,
            JsonValue::Number(Number::from_f64(1.0).unwrap())
        );
        assert_eq!(
            JsonValue::try_from(Value::Double(1.0))?,
            JsonValue::Number(Number::from_f64(1.0).unwrap())
        );
        assert_eq!(
            JsonValue::try_from(Value::Bytes(vec![1, 2, 3]))?,
            JsonValue::Array(vec![
                JsonValue::Number(1.into()),
                JsonValue::Number(2.into()),
                JsonValue::Number(3.into())
            ])
        );
        assert_eq!(
            JsonValue::try_from(Value::String("test".into()))?,
            JsonValue::String("test".into())
        );
        assert_eq!(
            JsonValue::try_from(Value::Fixed(3, vec![1, 2, 3]))?,
            JsonValue::Array(vec![
                JsonValue::Number(1.into()),
                JsonValue::Number(2.into()),
                JsonValue::Number(3.into())
            ])
        );
        assert_eq!(
            JsonValue::try_from(Value::Enum(1, "test_enum".into()))?,
            JsonValue::String("test_enum".into())
        );
        assert_eq!(
            JsonValue::try_from(Value::Union(1, Box::new(Value::String("test_enum".into()))))?,
            JsonValue::String("test_enum".into())
        );
        assert_eq!(
            JsonValue::try_from(Value::Array(vec![
                Value::Int(1),
                Value::Int(2),
                Value::Int(3)
            ]))?,
            JsonValue::Array(vec![
                JsonValue::Number(1.into()),
                JsonValue::Number(2.into()),
                JsonValue::Number(3.into())
            ])
        );
        assert_eq!(
            JsonValue::try_from(Value::Map(
                vec![
                    ("v1".to_string(), Value::Int(1)),
                    ("v2".to_string(), Value::Int(2)),
                    ("v3".to_string(), Value::Int(3))
                ]
                .into_iter()
                .collect()
            ))?,
            JsonValue::Object(
                vec![
                    ("v1".to_string(), JsonValue::Number(1.into())),
                    ("v2".to_string(), JsonValue::Number(2.into())),
                    ("v3".to_string(), JsonValue::Number(3.into()))
                ]
                .into_iter()
                .collect()
            )
        );
        assert_eq!(
            JsonValue::try_from(Value::Record(vec![
                ("v1".to_string(), Value::Int(1)),
                ("v2".to_string(), Value::Int(2)),
                ("v3".to_string(), Value::Int(3))
            ]))?,
            JsonValue::Object(
                vec![
                    ("v1".to_string(), JsonValue::Number(1.into())),
                    ("v2".to_string(), JsonValue::Number(2.into())),
                    ("v3".to_string(), JsonValue::Number(3.into()))
                ]
                .into_iter()
                .collect()
            )
        );
        assert_eq!(
            JsonValue::try_from(Value::Date(1))?,
            JsonValue::Number(1.into())
        );
        assert_eq!(
            JsonValue::try_from(Value::Decimal(Decimal::new([1, 2, 3])?))?,
            JsonValue::Array(vec![
                JsonValue::Number(1.into()),
                JsonValue::Number(2.into()),
                JsonValue::Number(3.into())
            ])
        );
        assert_eq!(
            JsonValue::try_from(Value::TimeMillis(1))?,
            JsonValue::Number(1.into())
        );
        assert_eq!(
            JsonValue::try_from(Value::TimeMicros(1))?,
            JsonValue::Number(1.into())
        );
        assert_eq!(
            JsonValue::try_from(Value::TimestampMillis(1))?,
            JsonValue::Number(1.into())
        );
        assert_eq!(
            JsonValue::try_from(Value::TimestampMicros(1))?,
            JsonValue::Number(1.into())
        );
        assert_eq!(
            JsonValue::try_from(Value::TimestampNanos(1))?,
            JsonValue::Number(1.into())
        );
        assert_eq!(
            JsonValue::try_from(Value::LocalTimestampMillis(1))?,
            JsonValue::Number(1.into())
        );
        assert_eq!(
            JsonValue::try_from(Value::LocalTimestampMicros(1))?,
            JsonValue::Number(1.into())
        );
        assert_eq!(
            JsonValue::try_from(Value::LocalTimestampNanos(1))?,
            JsonValue::Number(1.into())
        );
        assert_eq!(
            JsonValue::try_from(Value::Duration(
                [
                    1u8, 2u8, 3u8, 4u8, 5u8, 6u8, 7u8, 8u8, 9u8, 10u8, 11u8, 12u8
                ]
                .into()
            ))?,
            JsonValue::Array(vec![
                JsonValue::Number(1.into()),
                JsonValue::Number(2.into()),
                JsonValue::Number(3.into()),
                JsonValue::Number(4.into()),
                JsonValue::Number(5.into()),
                JsonValue::Number(6.into()),
                JsonValue::Number(7.into()),
                JsonValue::Number(8.into()),
                JsonValue::Number(9.into()),
                JsonValue::Number(10.into()),
                JsonValue::Number(11.into()),
                JsonValue::Number(12.into()),
            ])
        );
        assert_eq!(
            JsonValue::try_from(Value::Uuid(Uuid::parse_str(
                "936DA01F-9ABD-4D9D-80C7-02AF85C822A8"
            )?))?,
            JsonValue::String("936da01f-9abd-4d9d-80c7-02af85c822a8".into())
        );

        Ok(())
    }

    #[test]
    fn test_avro_3433_recursive_resolves_record() -> TestResult {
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
        )?;

        let inner_value1 = Value::Record(vec![("z".into(), Value::Int(3))]);
        let inner_value2 = Value::Record(vec![("z".into(), Value::Int(6))]);
        let outer = Value::Record(vec![("a".into(), inner_value1), ("b".into(), inner_value2)]);
        outer
            .resolve(&schema)
            .expect("Record definition defined in one field must be available in other field");

        Ok(())
    }

    #[test]
    fn test_avro_3433_recursive_resolves_array() -> TestResult {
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
        )?;

        let inner_value1 = Value::Record(vec![("z".into(), Value::Int(3))]);
        let inner_value2 = Value::Record(vec![("z".into(), Value::Int(6))]);
        let outer_value = Value::Record(vec![
            ("a".into(), Value::Array(vec![inner_value1])),
            (
                "b".into(),
                Value::Map(vec![("akey".into(), inner_value2)].into_iter().collect()),
            ),
        ]);
        outer_value
            .resolve(&schema)
            .expect("Record defined in array definition must be resolvable from map");

        Ok(())
    }

    #[test]
    fn test_avro_3433_recursive_resolves_map() -> TestResult {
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
        )?;

        let inner_value1 = Value::Record(vec![("z".into(), Value::Int(3))]);
        let inner_value2 = Value::Record(vec![("z".into(), Value::Int(6))]);
        let outer_value = Value::Record(vec![
            ("a".into(), inner_value1),
            (
                "b".into(),
                Value::Map(vec![("akey".into(), inner_value2)].into_iter().collect()),
            ),
        ]);
        outer_value
            .resolve(&schema)
            .expect("Record defined in record field must be resolvable from map field");

        Ok(())
    }

    #[test]
    fn test_avro_3433_recursive_resolves_record_wrapper() -> TestResult {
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
        )?;

        let inner_value1 = Value::Record(vec![("z".into(), Value::Int(3))]);
        let inner_value2 = Value::Record(vec![(
            "j".into(),
            Value::Record(vec![("z".into(), Value::Int(6))]),
        )]);
        let outer_value =
            Value::Record(vec![("a".into(), inner_value1), ("b".into(), inner_value2)]);
        outer_value.resolve(&schema).expect("Record schema defined in field must be resolvable in Record schema defined in other field");

        Ok(())
    }

    #[test]
    fn test_avro_3433_recursive_resolves_map_and_array() -> TestResult {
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
        )?;

        let inner_value1 = Value::Record(vec![("z".into(), Value::Int(3))]);
        let inner_value2 = Value::Record(vec![("z".into(), Value::Int(6))]);
        let outer_value = Value::Record(vec![
            (
                "a".into(),
                Value::Map(vec![("akey".into(), inner_value2)].into_iter().collect()),
            ),
            ("b".into(), Value::Array(vec![inner_value1])),
        ]);
        outer_value
            .resolve(&schema)
            .expect("Record defined in map definition must be resolvable from array");

        Ok(())
    }

    #[test]
    fn test_avro_3433_recursive_resolves_union() -> TestResult {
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
        )?;

        let inner_value1 = Value::Record(vec![("z".into(), Value::Int(3))]);
        let inner_value2 = Value::Record(vec![("z".into(), Value::Int(6))]);
        let outer1 = Value::Record(vec![
            ("a".into(), inner_value1),
            ("b".into(), inner_value2.clone()),
        ]);
        outer1
            .resolve(&schema)
            .expect("Record definition defined in union must be resolved in other field");
        let outer2 = Value::Record(vec![("a".into(), Value::Null), ("b".into(), inner_value2)]);
        outer2
            .resolve(&schema)
            .expect("Record definition defined in union must be resolved in other field");

        Ok(())
    }

    #[test]
    fn test_avro_3461_test_multi_level_resolve_outer_namespace() -> TestResult {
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
        let schema = Schema::parse_str(schema)?;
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

        outer_record_variation_1
            .resolve(&schema)
            .expect("Should be able to resolve value to the schema that is it's definition");
        outer_record_variation_2
            .resolve(&schema)
            .expect("Should be able to resolve value to the schema that is it's definition");
        outer_record_variation_3
            .resolve(&schema)
            .expect("Should be able to resolve value to the schema that is it's definition");

        Ok(())
    }

    #[test]
    fn test_avro_3461_test_multi_level_resolve_middle_namespace() -> TestResult {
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
        let schema = Schema::parse_str(schema)?;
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

        outer_record_variation_1
            .resolve(&schema)
            .expect("Should be able to resolve value to the schema that is it's definition");
        outer_record_variation_2
            .resolve(&schema)
            .expect("Should be able to resolve value to the schema that is it's definition");
        outer_record_variation_3
            .resolve(&schema)
            .expect("Should be able to resolve value to the schema that is it's definition");

        Ok(())
    }

    #[test]
    fn test_avro_3461_test_multi_level_resolve_inner_namespace() -> TestResult {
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
        let schema = Schema::parse_str(schema)?;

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

        outer_record_variation_1
            .resolve(&schema)
            .expect("Should be able to resolve value to the schema that is it's definition");
        outer_record_variation_2
            .resolve(&schema)
            .expect("Should be able to resolve value to the schema that is it's definition");
        outer_record_variation_3
            .resolve(&schema)
            .expect("Should be able to resolve value to the schema that is it's definition");

        Ok(())
    }

    #[test]
    fn test_avro_3460_validation_with_refs() -> TestResult {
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
        )?;

        let inner_value_right = Value::Record(vec![("z".into(), Value::Int(3))]);
        let inner_value_wrong1 = Value::Record(vec![("z".into(), Value::Null)]);
        let inner_value_wrong2 = Value::Record(vec![("a".into(), Value::String("testing".into()))]);
        let outer1 = Value::Record(vec![
            ("a".into(), inner_value_right.clone()),
            ("b".into(), inner_value_wrong1),
        ]);

        let outer2 = Value::Record(vec![
            ("a".into(), inner_value_right),
            ("b".into(), inner_value_wrong2),
        ]);

        assert_eq!(
            outer1.validate(&schema).unwrap_err().to_string(),
            "The value is invalid for the given schema: Unsupported value-schema combination! Value: Record.b.Record.z.Null, schema: Record{TestStruct}.b.&Record{Inner}.z.Int",
        );
        assert_eq!(
            outer2.validate(&schema).unwrap_err().to_string(),
            "The value is invalid for the given schema: Record.b.Record has a field 'a' but that does not exist in Record{TestStruct}.b.&Record{Inner}"
        );

        Ok(())
    }

    #[test]
    fn test_avro_3460_validation_with_refs_real_struct() -> TestResult {
        use serde::Serialize;

        #[derive(Serialize, Clone)]
        struct TestInner {
            z: i32,
        }

        #[derive(Serialize)]
        struct TestRefSchemaStruct1 {
            a: TestInner,
            b: String, // could be literally anything
        }

        #[derive(Serialize)]
        struct TestRefSchemaStruct2 {
            a: TestInner,
            b: i32, // could be literally anything
        }

        #[derive(Serialize)]
        struct TestRefSchemaStruct3 {
            a: TestInner,
            b: Option<TestInner>, // could be literally anything
        }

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
        )?;

        let test_inner = TestInner { z: 3 };
        let test_outer1 = TestRefSchemaStruct1 {
            a: test_inner.clone(),
            b: "testing".into(),
        };
        let test_outer2 = TestRefSchemaStruct2 {
            a: test_inner.clone(),
            b: 24,
        };
        let test_outer3 = TestRefSchemaStruct3 {
            a: test_inner,
            b: None,
        };

        let test_outer1: Value = to_value(test_outer1)?;
        let test_outer2: Value = to_value(test_outer2)?;
        let test_outer3: Value = to_value(test_outer3)?;

        assert_eq!(
            test_outer1.validate(&schema).unwrap_err().to_string(),
            "The value is invalid for the given schema: Unsupported value-schema combination! Value: Record.b.String, schema: Record{TestStruct}.b.&Record{Inner}"
        );
        assert_eq!(
            test_outer2.validate(&schema).unwrap_err().to_string(),
            "The value is invalid for the given schema: Unsupported value-schema combination! Value: Record.b.Int, schema: Record{TestStruct}.b.&Record{Inner}"
        );
        assert_eq!(
            test_outer3.validate(&schema).unwrap_err().to_string(),
            "The value is invalid for the given schema: Unsupported value-schema combination! Value: Record.b.Union, schema: Record{TestStruct}.b.&Record{Inner}"
        );

        Ok(())
    }

    fn avro_3674_with_or_without_namespace(with_namespace: bool) -> TestResult {
        use serde::Serialize;

        let schema_str = r#"
        {
            "type": "record",
            "name": "NamespacedMessage",
            [NAMESPACE]
            "fields": [
                {
                    "name": "field_a",
                    "type": {
                        "type": "record",
                        "name": "NestedMessage",
                        "fields": [
                            {
                                "name": "enum_a",
                                "type": {
                                "type": "enum",
                                "name": "EnumType",
                                "symbols": ["SYMBOL_1", "SYMBOL_2"],
                                "default": "SYMBOL_1"
                                }
                            },
                            {
                                "name": "enum_b",
                                "type": "EnumType"
                            }
                        ]
                    }
                }
            ]
        }
        "#;
        let schema_str = schema_str.replace(
            "[NAMESPACE]",
            if with_namespace {
                r#""namespace": "com.domain","#
            } else {
                ""
            },
        );

        let schema = Schema::parse_str(&schema_str)?;

        #[derive(Serialize)]
        enum EnumType {
            #[serde(rename = "SYMBOL_1")]
            Symbol1,
            #[serde(rename = "SYMBOL_2")]
            Symbol2,
        }

        #[derive(Serialize)]
        struct FieldA {
            enum_a: EnumType,
            enum_b: EnumType,
        }

        #[derive(Serialize)]
        struct NamespacedMessage {
            field_a: FieldA,
        }

        let msg = NamespacedMessage {
            field_a: FieldA {
                enum_a: EnumType::Symbol2,
                enum_b: EnumType::Symbol1,
            },
        };

        let test_value: Value = to_value(msg)?;
        test_value.validate(&schema)?;
        test_value.resolve(&schema)?;

        Ok(())
    }

    #[test]
    fn test_avro_3674_validate_no_namespace_resolution() -> TestResult {
        avro_3674_with_or_without_namespace(false)
    }

    #[test]
    fn test_avro_3674_validate_with_namespace_resolution() -> TestResult {
        avro_3674_with_or_without_namespace(true)
    }

    fn avro_3688_schema_resolution_panic(set_field_b: bool) -> TestResult {
        use serde::{Deserialize, Serialize};

        let schema_str = r#"{
            "type": "record",
            "name": "Message",
            "fields": [
                {
                    "name": "field_a",
                    "type": [
                        "null",
                        {
                            "name": "Inner",
                            "type": "record",
                            "fields": [
                                {
                                    "name": "inner_a",
                                    "type": "string"
                                }
                            ]
                        }
                    ],
                    "default": null
                },
                {
                    "name": "field_b",
                    "type": [
                        "null",
                        "Inner"
                    ],
                    "default": null
                }
            ]
        }"#;

        #[derive(Serialize, Deserialize)]
        struct Inner {
            inner_a: String,
        }

        #[derive(Serialize, Deserialize)]
        struct Message {
            field_a: Option<Inner>,
            field_b: Option<Inner>,
        }

        let schema = Schema::parse_str(schema_str)?;

        let msg = Message {
            field_a: Some(Inner {
                inner_a: "foo".to_string(),
            }),
            field_b: if set_field_b {
                Some(Inner {
                    inner_a: "bar".to_string(),
                })
            } else {
                None
            },
        };

        let test_value: Value = to_value(msg)?;
        test_value.validate(&schema)?;
        test_value.resolve(&schema)?;

        Ok(())
    }

    #[test]
    fn test_avro_3688_field_b_not_set() -> TestResult {
        avro_3688_schema_resolution_panic(false)
    }

    #[test]
    fn test_avro_3688_field_b_set() -> TestResult {
        avro_3688_schema_resolution_panic(true)
    }

    #[test]
    fn test_avro_3764_use_resolve_schemata() -> TestResult {
        let referenced_schema =
            r#"{"name": "enumForReference", "type": "enum", "symbols": ["A", "B"]}"#;
        let main_schema = r#"{"name": "recordWithReference", "type": "record", "fields": [{"name": "reference", "type": "enumForReference"}]}"#;

        let value: serde_json::Value = serde_json::from_str(
            r#"
            {
                "reference": "A"
            }
        "#,
        )?;

        let avro_value = Value::try_from(value)?;

        let schemas = Schema::parse_list([main_schema, referenced_schema])?;

        let main_schema = schemas.first().unwrap();
        let schemata: Vec<_> = schemas.iter().skip(1).collect();

        avro_value.clone().resolve_schemata(main_schema, schemata)?;

        assert_eq!(
            avro_value.resolve(main_schema).unwrap_err().to_string(),
            "Unresolved schema reference: enumForReference"
        );

        Ok(())
    }

    #[test]
    fn test_avro_3767_union_resolve_complex_refs() -> TestResult {
        let referenced_enum =
            r#"{"name": "enumForReference", "type": "enum", "symbols": ["A", "B"]}"#;
        let referenced_record = r#"{"name": "recordForReference", "type": "record", "fields": [{"name": "refInRecord", "type": "enumForReference"}]}"#;
        let main_schema = r#"{"name": "recordWithReference", "type": "record", "fields": [{"name": "reference", "type": ["null", "recordForReference"]}]}"#;

        let value: serde_json::Value = serde_json::from_str(
            r#"
            {
                "reference": {
                    "refInRecord": "A"
                }
            }
        "#,
        )?;

        let avro_value = Value::try_from(value)?;

        let schemata = Schema::parse_list([referenced_enum, referenced_record, main_schema])?;

        let main_schema = schemata.last().unwrap();
        let other_schemata: Vec<&Schema> = schemata.iter().take(2).collect();

        let resolve_result = avro_value.resolve_schemata(main_schema, other_schemata)?;

        let schemata_ref = schemata.iter().collect::<Vec<_>>();
        resolve_result.validate_schemata(&schemata_ref)?;

        Ok(())
    }

    #[test]
    fn test_avro_3782_incorrect_decimal_resolving() -> TestResult {
        let schema = r#"{"name": "decimalSchema", "logicalType": "decimal", "type": "fixed", "precision": 8, "scale": 0, "size": 8}"#;

        let avro_value = Value::Decimal(Decimal::new(
            BigInt::from(12345678u32).to_signed_bytes_be(),
        )?);
        let schema = Schema::parse_str(schema)?;
        avro_value.resolve(&schema)?;

        Ok(())
    }

    #[test]
    fn test_avro_3779_bigdecimal_resolving() -> TestResult {
        let schema =
            r#"{"name": "bigDecimalSchema", "logicalType": "big-decimal", "type": "bytes" }"#;

        let avro_value = Value::BigDecimal(BigDecimal::from(12345678u32));
        let schema = Schema::parse_str(schema)?;
        avro_value.resolve(&schema)?;

        Ok(())
    }

    #[test]
    fn test_avro_3892_resolve_fixed_from_bytes() -> TestResult {
        let value = Value::Bytes(vec![97, 98, 99]);
        assert_eq!(
            value.resolve(&Schema::Fixed(FixedSchema {
                name: "test".try_into()?,
                aliases: None,
                doc: None,
                size: 3,
                attributes: Default::default()
            }))?,
            Value::Fixed(3, vec![97, 98, 99])
        );

        let value = Value::Bytes(vec![97, 99]);
        assert_eq!(
            value
                .resolve(&Schema::Fixed(FixedSchema {
                    name: "test".try_into()?,
                    aliases: None,
                    doc: None,
                    size: 3,
                    attributes: Default::default()
                }))
                .unwrap_err()
                .to_string(),
            "Fixed size mismatch, expected: 3, got: 2"
        );

        let value = Value::Bytes(vec![97, 98, 99, 100]);
        assert_eq!(
            value
                .resolve(&Schema::Fixed(FixedSchema {
                    name: "test".try_into()?,
                    aliases: None,
                    doc: None,
                    size: 3,
                    attributes: Default::default()
                }))
                .unwrap_err()
                .to_string(),
            "Fixed size mismatch, expected: 3, got: 4"
        );

        Ok(())
    }

    #[test]
    fn avro_rs_700_resolve_fixed_from_string_checks_size() -> TestResult {
        let fixed = |size| {
            Ok::<_, Error>(Schema::Fixed(FixedSchema {
                name: "test".try_into()?,
                aliases: None,
                doc: None,
                size,
                attributes: Default::default(),
            }))
        };

        assert_eq!(
            Value::String("abc".into()).resolve(&fixed(3)?)?,
            Value::Fixed(3, vec![97, 98, 99])
        );

        assert_eq!(
            Value::String("ab".into())
                .resolve(&fixed(3)?)
                .unwrap_err()
                .to_string(),
            "Fixed size mismatch, expected: 3, got: 2"
        );

        assert_eq!(
            Value::String("abcd".into())
                .resolve(&fixed(3)?)
                .unwrap_err()
                .to_string(),
            "Fixed size mismatch, expected: 3, got: 4"
        );

        // Codepoints 0-255 map to one byte each, they are not UTF-8 encoded.
        assert_eq!(
            Value::String("\u{ff}\u{ff}\u{ff}".into()).resolve(&fixed(3)?)?,
            Value::Fixed(3, vec![0xFF, 0xFF, 0xFF])
        );

        assert_eq!(
            Value::String("\u{100}".into())
                .resolve(&fixed(1)?)
                .unwrap_err()
                .to_string(),
            "String codepoints must be in the range 0-255 to resolve to Fixed, got: String(\"Ā\")"
        );

        Ok(())
    }

    #[test]
    fn avro_rs_700_resolve_fixed_default_from_schema_checks_size() -> TestResult {
        let schema = |default: &str| {
            Schema::parse_str(&format!(
                r#"{{"type": "record", "name": "r", "fields": [
                     {{"name": "a", "type": {{"type": "fixed", "name": "f", "size": 4}},
                      "default": "{default}"}}
                   ]}}"#
            ))
        };

        // A default whose size does not match the fixed size is not a valid schema.
        assert!(schema("abcdefghij").is_err());
        assert!(schema("ab").is_err());

        let schema = schema("abcd")?;
        assert_eq!(
            Value::Record(vec![]).resolve(&schema)?,
            Value::Record(vec![("a".into(), Value::Fixed(4, vec![97, 98, 99, 100]))])
        );

        Ok(())
    }

    #[test]
    fn avro_3928_from_serde_value_to_types_value() -> TestResult {
        assert_eq!(Value::try_from(serde_json::Value::Null)?, Value::Null);
        assert_eq!(Value::try_from(json!(true))?, Value::Boolean(true));
        assert_eq!(Value::try_from(json!(false))?, Value::Boolean(false));
        assert_eq!(Value::try_from(json!(0))?, Value::Int(0));
        assert_eq!(Value::try_from(json!(i32::MIN))?, Value::Int(i32::MIN));
        assert_eq!(Value::try_from(json!(i32::MAX))?, Value::Int(i32::MAX));
        assert_eq!(
            Value::try_from(json!(i32::MIN as i64 - 1))?,
            Value::Long(i32::MIN as i64 - 1)
        );
        assert_eq!(
            Value::try_from(json!(i32::MAX as i64 + 1))?,
            Value::Long(i32::MAX as i64 + 1)
        );
        assert_eq!(Value::try_from(json!(1.23))?, Value::Double(1.23));
        assert_eq!(Value::try_from(json!(-1.23))?, Value::Double(-1.23));
        assert_eq!(
            Value::try_from(json!(u64::MIN))?,
            Value::Int(u64::MIN as i32)
        );
        assert_eq!(
            Value::try_from(json!("some text"))?,
            Value::String("some text".into())
        );
        assert_eq!(
            Value::try_from(json!(["text1", "text2", "text3"]))?,
            Value::Array(vec![
                Value::String("text1".into()),
                Value::String("text2".into()),
                Value::String("text3".into())
            ])
        );
        assert_eq!(
            Value::try_from(json!({"key1": "value1", "key2": "value2"}))?,
            Value::Map(
                vec![
                    ("key1".into(), Value::String("value1".into())),
                    ("key2".into(), Value::String("value2".into()))
                ]
                .into_iter()
                .collect()
            )
        );
        Ok(())
    }

    #[test]
    fn avro_4024_resolve_double_from_unknown_string_err() -> TestResult {
        let schema = Schema::parse_str(r#"{"type": "double"}"#)?;
        let value = Value::String("unknown".to_owned());
        match value.resolve(&schema).map_err(Error::into_details) {
            Err(err @ Details::GetDouble(_)) => {
                assert_eq!(
                    format!("{err:?}"),
                    r#"Expected Value::Double, Value::Float, Value::Int, Value::Long or Value::String ("NaN", "INF", "Infinity", "-INF" or "-Infinity"), got: String("unknown")"#
                );
            }
            other => {
                panic!("Expected Details::GetDouble, got {other:?}");
            }
        }
        Ok(())
    }

    #[test]
    fn avro_4024_resolve_float_from_unknown_string_err() -> TestResult {
        let schema = Schema::parse_str(r#"{"type": "float"}"#)?;
        let value = Value::String("unknown".to_owned());
        match value.resolve(&schema).map_err(Error::into_details) {
            Err(err @ Details::GetFloat(_)) => {
                assert_eq!(
                    format!("{err:?}"),
                    r#"Expected Value::Float, Value::Double, Value::Int, Value::Long or Value::String ("NaN", "INF", "Infinity", "-INF" or "-Infinity"), got: String("unknown")"#
                );
            }
            other => {
                panic!("Expected Details::GetFloat, got {other:?}");
            }
        }
        Ok(())
    }

    #[test]
    fn avro_4029_resolve_from_unsupported_err() -> TestResult {
        let data: Vec<(&str, Value, &str)> = vec![
            (
                r#"{ "name": "NAME", "type": "int" }"#,
                Value::Float(123_f32),
                "Expected Value::Int, got: Float(123.0)",
            ),
            (
                r#"{ "name": "NAME", "type": "fixed", "size": 3 }"#,
                Value::Float(123_f32),
                "String expected for fixed, got: Float(123.0)",
            ),
            (
                r#"{ "name": "NAME", "type": "bytes" }"#,
                Value::Float(123_f32),
                "Expected Value::Bytes, got: Float(123.0)",
            ),
            (
                r#"{ "name": "NAME", "type": "string", "logicalType": "uuid" }"#,
                Value::String("abc-1234".into()),
                "Failed to convert &str to UUID: invalid group count: expected 5, found 2",
            ),
            (
                r#"{ "name": "NAME", "type": "string", "logicalType": "uuid" }"#,
                Value::Float(123_f32),
                "Expected Value::Uuid, got: Float(123.0)",
            ),
            (
                r#"{ "name": "NAME", "type": "bytes", "logicalType": "big-decimal" }"#,
                Value::Float(123_f32),
                "Expected Value::BigDecimal, got: Float(123.0)",
            ),
            (
                r#"{ "name": "NAME", "type": "fixed", "size": 12, "logicalType": "duration" }"#,
                Value::Float(123_f32),
                "Expected Value::Duration or Value::Fixed(12), got: Float(123.0)",
            ),
            (
                r#"{ "name": "NAME", "type": "bytes", "logicalType": "decimal", "precision": 4, "scale": 3 }"#,
                Value::Float(123_f32),
                "Expected Value::Decimal, Value::Bytes, Value::Fixed or Value::String, got: Float(123.0)",
            ),
            (
                r#"{ "name": "NAME", "type": "bytes" }"#,
                Value::Array(vec![Value::Long(256_i64)]),
                "Unable to convert to u8, got Int(256)",
            ),
            (
                r#"{ "name": "NAME", "type": "int", "logicalType": "date" }"#,
                Value::Float(123_f32),
                "Expected Value::Date or Value::Int, got: Float(123.0)",
            ),
            (
                r#"{ "name": "NAME", "type": "int", "logicalType": "time-millis" }"#,
                Value::Float(123_f32),
                "Expected Value::TimeMillis or Value::Int, got: Float(123.0)",
            ),
            (
                r#"{ "name": "NAME", "type": "long", "logicalType": "time-micros" }"#,
                Value::Float(123_f32),
                "Expected Value::TimeMicros, Value::Long or Value::Int, got: Float(123.0)",
            ),
            (
                r#"{ "name": "NAME", "type": "long", "logicalType": "timestamp-millis" }"#,
                Value::Float(123_f32),
                "Expected Value::TimestampMillis, Value::Long or Value::Int, got: Float(123.0)",
            ),
            (
                r#"{ "name": "NAME", "type": "long", "logicalType": "timestamp-micros" }"#,
                Value::Float(123_f32),
                "Expected Value::TimestampMicros, Value::Long or Value::Int, got: Float(123.0)",
            ),
            (
                r#"{ "name": "NAME", "type": "long", "logicalType": "timestamp-nanos" }"#,
                Value::Float(123_f32),
                "Expected Value::TimestampNanos, Value::Long or Value::Int, got: Float(123.0)",
            ),
            (
                r#"{ "name": "NAME", "type": "long", "logicalType": "local-timestamp-millis" }"#,
                Value::Float(123_f32),
                "Expected Value::LocalTimestampMillis, Value::Long or Value::Int, got: Float(123.0)",
            ),
            (
                r#"{ "name": "NAME", "type": "long", "logicalType": "local-timestamp-micros" }"#,
                Value::Float(123_f32),
                "Expected Value::LocalTimestampMicros, Value::Long or Value::Int, got: Float(123.0)",
            ),
            (
                r#"{ "name": "NAME", "type": "long", "logicalType": "local-timestamp-nanos" }"#,
                Value::Float(123_f32),
                "Expected Value::LocalTimestampNanos, Value::Long or Value::Int, got: Float(123.0)",
            ),
            (
                r#"{ "name": "NAME", "type": "null" }"#,
                Value::Float(123_f32),
                "Expected Value::Null, got: Float(123.0)",
            ),
            (
                r#"{ "name": "NAME", "type": "boolean" }"#,
                Value::Float(123_f32),
                "Expected Value::Boolean, got: Float(123.0)",
            ),
            (
                r#"{ "name": "NAME", "type": "int" }"#,
                Value::Float(123_f32),
                "Expected Value::Int, got: Float(123.0)",
            ),
            (
                r#"{ "name": "NAME", "type": "long" }"#,
                Value::Float(123_f32),
                "Expected Value::Long or Value::Int, got: Float(123.0)",
            ),
            (
                r#"{ "name": "NAME", "type": "float" }"#,
                Value::Boolean(false),
                r#"Expected Value::Float, Value::Double, Value::Int, Value::Long or Value::String ("NaN", "INF", "Infinity", "-INF" or "-Infinity"), got: Boolean(false)"#,
            ),
            (
                r#"{ "name": "NAME", "type": "double" }"#,
                Value::Boolean(false),
                r#"Expected Value::Double, Value::Float, Value::Int, Value::Long or Value::String ("NaN", "INF", "Infinity", "-INF" or "-Infinity"), got: Boolean(false)"#,
            ),
            (
                r#"{ "name": "NAME", "type": "string" }"#,
                Value::Boolean(false),
                "Expected Value::String, Value::Bytes or Value::Fixed, got: Boolean(false)",
            ),
            (
                r#"{ "name": "NAME", "type": "enum", "symbols": ["one", "two"] }"#,
                Value::Boolean(false),
                "Expected Value::Enum, got: Boolean(false)",
            ),
        ];

        for (schema_str, value, expected_error) in data {
            let schema = Schema::parse_str(schema_str)?;
            match value.resolve(&schema) {
                Err(error) => {
                    assert_eq!(format!("{error}"), expected_error);
                }
                other => {
                    panic!("Expected '{expected_error}', got {other:?}");
                }
            }
        }
        Ok(())
    }

    #[test]
    fn avro_rs_130_get_from_record() -> TestResult {
        let schema = r#"
        {
            "type": "record",
            "name": "NamespacedMessage",
            "namespace": "space",
            "fields": [
                {
                    "name": "foo",
                    "type": "string"
                },
                {
                    "name": "bar",
                    "type": "long"
                }
            ]
        }
        "#;

        let schema = Schema::parse_str(schema)?;
        let mut record = Record::new(&schema).unwrap();
        record.put("foo", "hello");
        record.put("bar", 123_i64);

        assert_eq!(
            record.get("foo").unwrap(),
            &Value::String("hello".to_string())
        );
        assert_eq!(record.get("bar").unwrap(), &Value::Long(123));

        // also make sure it doesn't fail but return None for non-existing field
        assert_eq!(record.get("baz"), None);

        Ok(())
    }

    #[test]
    fn avro_rs_392_resolve_long_to_int() {
        // Values that are valid as in i32 should work
        let value = Value::Long(0);
        value.resolve(&Schema::Int).unwrap();
        // Values that are outside the i32 range should not
        let value = Value::Long(i64::MAX);
        assert!(matches!(
            value.resolve(&Schema::Int).unwrap_err().details(),
            Details::ZagI32(_, _)
        ));
    }

    #[test]
    fn avro_rs_450_serde_json_number_u64_max() {
        assert_eq!(
            Value::try_from(json!(u64::MAX))
                .unwrap_err()
                .into_details()
                .to_string(),
            "JSON number 18446744073709551615 could not be converted into an Avro value as it's too large"
        );
    }

    #[test]
    fn avro_rs_763_validate_and_resolve_duration_from_fixed() -> TestResult {
        let schema = Schema::Duration(FixedSchema {
            name: Name::try_from("Fixed")?,
            aliases: None,
            doc: None,
            size: 12,
            attributes: BTreeMap::new(),
        });

        let bytes: [u8; 12] = [1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0];
        let value = Value::Fixed(12, bytes.to_vec());
        value.validate(&schema)?;
        assert_eq!(
            value.resolve(&schema)?,
            Value::Duration(Duration::from(bytes))
        );

        for (size, len) in [(12, 11), (12, 13), (11, 12)] {
            let value = Value::Fixed(size, vec![0; len]);
            assert!(value.validate(&schema).is_err());
            assert!(value.resolve(&schema).is_err());
        }
        Ok(())
    }

    #[test]
    fn avro_rs_771_resolve_uuid_fixed_from_string_uses_one_byte_for_latin1() -> TestResult {
        let schema = Schema::Uuid(UuidSchema::Fixed(FixedSchema {
            name: Name::try_from("Fixed_uuid")?,
            aliases: None,
            doc: None,
            size: 16,
            attributes: Default::default(),
        }));

        assert_eq!(
            Value::String("\u{ff}".repeat(16)).resolve(&schema)?,
            Value::Uuid(Uuid::max())
        );
        assert!(Value::String("\u{ff}".repeat(8)).resolve(&schema).is_err());
        assert!(Value::String("👹👹👹👹".into()).resolve(&schema).is_err());

        let schema_bad_size = Schema::Uuid(UuidSchema::Fixed(FixedSchema {
            name: Name::try_from("Fixed_uuid_with_bad_size")?,
            aliases: None,
            doc: None,
            size: 10,
            attributes: Default::default(),
        }));
        assert!(
            Value::String("x".repeat(16))
                .resolve(&schema_bad_size)
                .is_err()
        );

        Ok(())
    }

    /// Writes `value`, then reads it back with each of the two readers
    fn avro_rs_801_assert_reads(
        writer: &str,
        reader: &str,
        value: Value,
        expected: &Value,
    ) -> TestResult {
        use crate::{Reader, Writer, reader::datum, writer::datum::GenericDatumWriter};
        let (writer, reader) = (Schema::parse_str(writer)?, Schema::parse_str(reader)?);
        let mut file = Writer::new(&writer, Vec::new())?;
        file.append_value(value.clone())?;
        let file = file.into_inner()?;
        let mut from_file = Reader::builder(&file[..]).reader_schema(&reader).build()?;
        assert_eq!(&from_file.next().unwrap()?, expected);
        let datum = GenericDatumWriter::builder(&writer)
            .build()?
            .write_value_to_vec(value)?;
        let datum_reader = datum::GenericDatumReader::builder(&writer).reader_schema(&reader);
        assert_eq!(
            &datum_reader.build()?.read_value(&mut &datum[..])?,
            expected
        );
        Ok(())
    }

    fn avro_rs_801_record(name: &str, field: &str) -> String {
        format!(r#"{{"type":"record","name":"{name}","fields":[{field}]}}"#)
    }

    fn avro_rs_801_value(field: &str) -> Value {
        Value::Record(vec![(field.into(), Value::Int(7))])
    }

    #[test]
    fn avro_rs_801_field_aliases_apply_when_reading() -> TestResult {
        let record = avro_rs_801_record;
        let old = record("A", r#"{"name":"old","type":"int"}"#);
        let new = record("N", r#"{"name":"new","type":"int","aliases":["old"]}"#);
        let value = avro_rs_801_value;
        let second = |v: Value| Value::Union(1, Box::new(v));

        // a renamed field takes the written value, also in a union
        let with_default = record(
            "N",
            r#"{"name":"new","type":"int","aliases":["old"],"default":0}"#,
        );
        avro_rs_801_assert_reads(&old, &with_default, value("old"), &value("new"))?;
        avro_rs_801_assert_reads(&old, &new, value("old"), &value("new"))?;
        let reader = format!(r#"["null",{new}]"#);
        avro_rs_801_assert_reads(&old, &reader, value("old"), &second(value("new")))?;

        // a record and a map that matched before still do
        let reader = format!("[{new},{old}]");
        avro_rs_801_assert_reads(&old, &reader, value("old"), &second(value("old")))?;
        let map = r#"{"type":"map","values":"int"}"#;
        let seven = Value::Map([("old".to_string(), Value::Int(7))].into());
        let reader = format!("[{new},{map}]");
        avro_rs_801_assert_reads(map, &reader, seven.clone(), &second(seven))?;

        // also if the alias is in a nested record
        let outer = |name, inner: &str| record(name, &format!(r#"{{"name":"c","type":{inner}}}"#));
        let reader = format!("[{},{}]", outer("X", &new), outer("Y", &old));
        let nested = Value::Record(vec![("c".into(), value("old"))]);
        let expected = second(nested.clone());
        avro_rs_801_assert_reads(&outer("W", &old), &reader, nested, &expected)
    }

    #[test]
    fn avro_rs_801_union_goes_on_if_a_variant_cannot_take_the_aliased_value() -> TestResult {
        let record = avro_rs_801_record;
        let old = record("M", r#"{"name":"old","type":"int"}"#);
        let text = record(
            "N",
            r#"{"name":"new","type":"string","aliases":["old"],"default":"d"}"#,
        );
        let value = avro_rs_801_value("old");
        let expected = Value::Union(1, Box::new(value.clone()));
        avro_rs_801_assert_reads(&old, &format!("[{text},{old}]"), value, &expected)
    }

    #[test]
    fn avro_rs_801_field_aliases_do_not_apply_when_writing() -> TestResult {
        use crate::writer::datum::GenericDatumWriter;
        let schema = avro_rs_801_record("N", r#"{"name":"new","type":"double","aliases":["old"]}"#);
        let schema = Schema::parse_str(&format!(r#"["null",{schema}]"#))?;
        let value = avro_rs_801_value("old");
        assert!(value.validate(&schema).is_err());
        let writer = GenericDatumWriter::builder(&schema).build()?;
        assert!(writer.write_value_to_vec(value).is_err());
        Ok(())
    }

    #[test]
    fn avro_rs_801_field_aliases_do_not_apply_to_defaults() -> TestResult {
        let outer = |inner: &str| {
            let inner = avro_rs_801_record("N", inner);
            avro_rs_801_record(
                "O",
                &format!(r#"{{"name":"f","type":{inner},"default":{{"old":1}}}}"#),
            )
        };
        let reader = outer(r#"{"name":"new","type":"int","aliases":["old"],"default":0}"#);
        let inner = Value::Record(vec![("new".into(), Value::Int(0))]);
        let expected = Value::Record(vec![("f".into(), inner)]);
        let writer = avro_rs_801_record("O", "");
        avro_rs_801_assert_reads(&writer, &reader, Value::Record(vec![]), &expected)?;

        let no_default = outer(r#"{"name":"new","type":"int","aliases":["old"]}"#);
        assert!(Schema::parse_str(&no_default).is_err());
        Ok(())
    }
}
