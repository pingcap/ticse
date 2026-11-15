// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! JSON-compatible comparison values with explicit whole-setting boundaries.
//! Unlike `serde_json::to_value`, this preserves `CONFIG_ATOMIC_MARKER` while
//! traversing objects. Arrays are already atomic, so their elements use
//! ordinary JSON serialization.

use std::collections::BTreeMap;

use serde::{Serialize, Serializer, ser};
use serde_json::{Error, Value, value::Serializer as JsonSerializer};
use tikv_util::config::CONFIG_ATOMIC_MARKER;

/// A comparison object or an indivisible JSON value. Do not log its contents.
#[derive(PartialEq)]
pub enum ComparisonValue {
    Object(BTreeMap<String, ComparisonValue>),
    Atomic(Value),
}

impl ComparisonValue {
    fn from_json(value: Value) -> Self {
        match value {
            Value::Object(fields) => Self::Object(
                fields
                    .into_iter()
                    .map(|(key, value)| (key, Self::from_json(value)))
                    .collect(),
            ),
            value => Self::Atomic(value),
        }
    }

    fn matches_json(&self, value: &Value) -> bool {
        match (self, value) {
            (Self::Atomic(old), new) => old == new,
            (Self::Object(old), Value::Object(new)) => {
                old.len() == new.len()
                    && old
                        .iter()
                        .all(|(key, value)| new.get(key).is_some_and(|new| value.matches_json(new)))
            }
            _ => false,
        }
    }
}

impl Serialize for ComparisonValue {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Object(fields) => fields.serialize(serializer),
            Self::Atomic(value) => value.serialize(serializer),
        }
    }
}

/// Serializes without redaction, retaining field annotations for comparison.
/// Callers must discard serializer diagnostics, which can contain config data.
pub fn to_value<T: ?Sized + Serialize>(value: &T) -> Result<ComparisonValue, Error> {
    value.serialize(ComparisonSerializer)
}

struct ComparisonSerializer;

// Keep JSON's numeric precision, non-finite handling, and scalar encodings.
macro_rules! forward_json {
    ($($method:ident($($arg:ident: $ty:ty),*)),* $(,)?) => {
        $(
            fn $method(self, $($arg: $ty),*) -> Result<Self::Ok, Self::Error> {
                JsonSerializer.$method($($arg),*).map(ComparisonValue::from_json)
            }
        )*
    };
}

impl Serializer for ComparisonSerializer {
    type Ok = ComparisonValue;
    type Error = Error;
    type SerializeSeq = AtomicSequence<<JsonSerializer as Serializer>::SerializeSeq>;
    type SerializeTuple = AtomicSequence<<JsonSerializer as Serializer>::SerializeTuple>;
    type SerializeTupleStruct =
        AtomicSequence<<JsonSerializer as Serializer>::SerializeTupleStruct>;
    type SerializeTupleVariant =
        AtomicSequence<<JsonSerializer as Serializer>::SerializeTupleVariant>;
    type SerializeMap = ObjectSerializer;
    type SerializeStruct = StructSerializer;
    type SerializeStructVariant = ObjectSerializer;

    forward_json! {
        serialize_bool(value: bool),
        serialize_i8(value: i8),
        serialize_i16(value: i16),
        serialize_i32(value: i32),
        serialize_i64(value: i64),
        serialize_i128(value: i128),
        serialize_u8(value: u8),
        serialize_u16(value: u16),
        serialize_u32(value: u32),
        serialize_u64(value: u64),
        serialize_u128(value: u128),
        serialize_f32(value: f32),
        serialize_f64(value: f64),
        serialize_char(value: char),
        serialize_str(value: &str),
        serialize_bytes(value: &[u8]),
        serialize_none(),
        serialize_unit(),
        serialize_unit_struct(name: &'static str),
        serialize_unit_variant(name: &'static str, index: u32, variant: &'static str),
    }

    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> Result<Self::Ok, Self::Error> {
        value.serialize(self)
    }

    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        name: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        if name == CONFIG_ATOMIC_MARKER {
            serde_json::to_value(value).map(ComparisonValue::Atomic)
        } else {
            value.serialize(self)
        }
    }

    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<Self::Ok, Self::Error> {
        let mut fields = BTreeMap::new();
        fields.insert(variant.to_owned(), value.serialize(self)?);
        Ok(ComparisonValue::Object(fields))
    }

    fn serialize_seq(self, len: Option<usize>) -> Result<Self::SerializeSeq, Self::Error> {
        JsonSerializer.serialize_seq(len).map(AtomicSequence)
    }

    fn serialize_tuple(self, len: usize) -> Result<Self::SerializeTuple, Self::Error> {
        JsonSerializer.serialize_tuple(len).map(AtomicSequence)
    }

    fn serialize_tuple_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleStruct, Self::Error> {
        JsonSerializer
            .serialize_tuple_struct(name, len)
            .map(AtomicSequence)
    }

    fn serialize_tuple_variant(
        self,
        name: &'static str,
        index: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self::SerializeTupleVariant, Self::Error> {
        JsonSerializer
            .serialize_tuple_variant(name, index, variant, len)
            .map(AtomicSequence)
    }

    fn serialize_map(self, _len: Option<usize>) -> Result<Self::SerializeMap, Self::Error> {
        Ok(ObjectSerializer::default())
    }

    fn serialize_struct(
        self,
        name: &'static str,
        len: usize,
    ) -> Result<Self::SerializeStruct, Self::Error> {
        Ok(StructSerializer {
            json: JsonSerializer.serialize_struct(name, len)?,
            fields: BTreeMap::new(),
        })
    }

    fn serialize_struct_variant(
        self,
        _name: &'static str,
        _index: u32,
        variant: &'static str,
        _len: usize,
    ) -> Result<Self::SerializeStructVariant, Self::Error> {
        Ok(ObjectSerializer {
            variant: Some(variant),
            ..ObjectSerializer::default()
        })
    }
}

struct AtomicSequence<S>(S);

// Arrays are compared as whole settings, including arrays of structs. Delegate
// their elements to JSON instead of retaining unnecessary comparison metadata.
macro_rules! impl_atomic_sequence {
    ($trait:ident, $method:ident) => {
        impl<S: ser::$trait<Ok = Value, Error = Error>> ser::$trait for AtomicSequence<S> {
            type Ok = ComparisonValue;
            type Error = Error;

            fn $method<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
                self.0.$method(value)
            }

            fn end(self) -> Result<Self::Ok, Self::Error> {
                // Tuple variants have an outer object containing the atomic array.
                self.0.end().map(ComparisonValue::from_json)
            }
        }
    };
}

impl_atomic_sequence!(SerializeSeq, serialize_element);
impl_atomic_sequence!(SerializeTuple, serialize_element);
impl_atomic_sequence!(SerializeTupleStruct, serialize_field);
impl_atomic_sequence!(SerializeTupleVariant, serialize_field);

#[derive(Default)]
struct ObjectSerializer {
    fields: BTreeMap<String, ComparisonValue>,
    next_key: Option<String>,
    variant: Option<&'static str>,
}

impl ObjectSerializer {
    fn finish(self) -> ComparisonValue {
        let value = ComparisonValue::Object(self.fields);
        match self.variant {
            Some(variant) => {
                let mut fields = BTreeMap::new();
                fields.insert(variant.to_owned(), value);
                ComparisonValue::Object(fields)
            }
            None => value,
        }
    }
}

impl ser::SerializeMap for ObjectSerializer {
    type Ok = ComparisonValue;
    type Error = Error;

    fn serialize_key<T: ?Sized + Serialize>(&mut self, key: &T) -> Result<(), Self::Error> {
        // Use JSON's key serializer, including its conversion of numeric keys
        // and rejection of keys that cannot be represented as JSON strings.
        let mut map = JsonSerializer.serialize_map(Some(1))?;
        map.serialize_entry(key, &())?;
        let Value::Object(fields) = map.end()? else {
            unreachable!("JSON map serializer must produce an object");
        };
        self.next_key = fields.into_iter().next().map(|(key, _)| key);
        Ok(())
    }

    fn serialize_value<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), Self::Error> {
        let key = self
            .next_key
            .take()
            .ok_or_else(|| <Error as ser::Error>::custom("missing map key"))?;
        self.fields
            .insert(key, value.serialize(ComparisonSerializer)?);
        Ok(())
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        Ok(self.finish())
    }
}

struct StructSerializer {
    json: <JsonSerializer as Serializer>::SerializeStruct,
    fields: BTreeMap<String, ComparisonValue>,
}

impl ser::SerializeStruct for StructSerializer {
    type Ok = ComparisonValue;
    type Error = Error;

    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Self::Error> {
        let value = value.serialize(ComparisonSerializer)?;
        ser::SerializeStruct::serialize_field(&mut self.json, key, &value)?;
        self.fields.insert(key.to_owned(), value);
        Ok(())
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        let json = ser::SerializeStruct::end(self.json)?;
        // JSON uses special struct encodings for arbitrary-precision numbers
        // and raw values. Preserve its output without depending on private
        // struct names, retaining annotations only for matching object fields.
        match json {
            Value::Object(fields) => {
                let mut annotated = self.fields;
                Ok(ComparisonValue::Object(
                    fields
                        .into_iter()
                        .map(|(key, value)| {
                            let value = match annotated.remove(&key) {
                                Some(node) if node.matches_json(&value) => node,
                                _ => ComparisonValue::from_json(value),
                            };
                            (key, value)
                        })
                        .collect(),
                ))
            }
            value => Ok(ComparisonValue::from_json(value)),
        }
    }
}

impl ser::SerializeStructVariant for ObjectSerializer {
    type Ok = ComparisonValue;
    type Error = Error;

    fn serialize_field<T: ?Sized + Serialize>(
        &mut self,
        key: &'static str,
        value: &T,
    ) -> Result<(), Self::Error> {
        self.fields
            .insert(key.to_owned(), value.serialize(ComparisonSerializer)?);
        Ok(())
    }

    fn end(self) -> Result<Self::Ok, Self::Error> {
        Ok(self.finish())
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    fn changed_fields<T: Serialize>(old: &T, new: &T) -> Vec<String> {
        let mut fields = BTreeSet::new();
        super::super::compare_values(
            &to_value(old).unwrap(),
            &to_value(new).unwrap(),
            "",
            &mut fields,
        );
        fields.into_iter().collect()
    }

    #[derive(Clone, Default, Serialize)]
    struct Settings {
        #[serde(
            rename = "private-map",
            skip_serializing_if = "BTreeMap::is_empty",
            serialize_with = "tikv_util::config::serialize_atomic"
        )]
        atomic: BTreeMap<String, String>,
        ordinary: BTreeMap<String, String>,
    }

    #[test]
    fn test_atomic_annotation_survives_flatten_optional_and_newtype_wrappers() {
        #[derive(Serialize)]
        struct Wrapper<T>(T);

        #[derive(Serialize)]
        struct Nested {
            #[serde(rename = "renamed-section")]
            section: Option<Wrapper<Settings>>,
        }

        #[derive(Serialize)]
        struct Root {
            #[serde(flatten)]
            nested: Nested,
        }

        let wrap = |settings| Root {
            nested: Nested {
                section: Some(Wrapper(settings)),
            },
        };
        let old = wrap(Settings::default());
        let mut settings = Settings::default();
        settings
            .atomic
            .insert("private-key".into(), "secret".into());
        settings
            .ordinary
            .insert("visible-key".into(), "value".into());
        let new = wrap(settings.clone());
        let expected = [
            "renamed-section.ordinary.visible-key",
            "renamed-section.private-map",
        ];
        assert_eq!(changed_fields(&old, &new), expected);
        assert_eq!(changed_fields(&new, &old), expected);
        assert!(changed_fields(&new, &new).is_empty());
        settings
            .atomic
            .insert("private-key".into(), "edited".into());
        assert_eq!(
            changed_fields(&new, &wrap(settings)),
            ["renamed-section.private-map"]
        );
    }

    #[test]
    fn test_atomic_annotation_does_not_change_array_comparison_boundaries() {
        #[derive(Serialize)]
        struct Root {
            items: Vec<Settings>,
        }

        let old = Root {
            items: vec![Settings::default()],
        };
        let mut settings = Settings::default();
        settings
            .atomic
            .insert("private-key".into(), "secret".into());
        let new = Root {
            items: vec![settings],
        };
        assert_eq!(changed_fields(&old, &new), ["items"]);
    }

    #[test]
    fn test_marker_is_a_newtype_name_not_a_map_key() {
        let old = BTreeMap::<String, String>::new();
        let mut new = old.clone();
        new.insert(CONFIG_ATOMIC_MARKER.into(), "ordinary-value".into());
        assert_eq!(changed_fields(&old, &new), [CONFIG_ATOMIC_MARKER]);
    }

    #[test]
    fn test_comparison_preserves_json_representation() {
        #[derive(Serialize)]
        enum Variant {
            Unit,
            Newtype(Settings),
            Tuple(i32, Settings),
            Struct { settings: Settings },
        }

        #[derive(Serialize)]
        struct TupleStruct(u8, bool);

        #[derive(Serialize)]
        struct Values {
            signed: i128,
            unsigned: u128,
            float: f32,
            non_finite: f64,
            character: char,
            unit: (),
            tuple: (i8, i16, i32, i64, u8, u16, u32, u64),
            tuple_struct: TupleStruct,
            optional: Option<Settings>,
            numeric_keys: BTreeMap<i32, String>,
            variants: Vec<Variant>,
            raw: Box<serde_json::value::RawValue>,
            arbitrary: Value,
        }

        let mut numeric_keys = BTreeMap::new();
        numeric_keys.insert(-7, "value".into());
        let values = Values {
            signed: i128::MIN,
            unsigned: u128::MAX,
            float: 0.1,
            non_finite: f64::INFINITY,
            character: '界',
            unit: (),
            tuple: (-1, -2, -3, -4, 1, 2, 3, 4),
            tuple_struct: TupleStruct(7, true),
            optional: Some(Settings::default()),
            numeric_keys,
            variants: vec![
                Variant::Unit,
                Variant::Newtype(Settings::default()),
                Variant::Tuple(7, Settings::default()),
                Variant::Struct {
                    settings: Settings::default(),
                },
            ],
            raw: serde_json::value::RawValue::from_string(r#"{"raw-key": [1, 2]}"#.into()).unwrap(),
            arbitrary: serde_json::from_str("1234567890123456789012345678901234567890").unwrap(),
        };
        let comparison = to_value(&values).unwrap();
        assert!(comparison.matches_json(&serde_json::to_value(&values).unwrap()));
        // Exercise enum serializers outside an array, where comparison descends.
        for variant in &values.variants {
            assert!(
                to_value(variant)
                    .unwrap()
                    .matches_json(&serde_json::to_value(variant).unwrap())
            );
        }
    }

    #[test]
    fn test_comparison_rejects_invalid_json_map_keys() {
        let mut values = BTreeMap::new();
        values.insert(vec![1, 2], "value");
        serde_json::to_value(&values).unwrap_err();
        to_value(&values)
            .err()
            .expect("invalid JSON map keys must fail");
    }
}
