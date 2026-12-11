//! Best-effort request schema inference from `serde::Deserialize`.
//!
//! The handler macro only has a Rust type path, not the type definition. This
//! deserializer walks the type's `Deserialize` implementation with placeholder
//! values and records struct fields into `registry::Value`.

use serde::{
    Deserialize,
    de::{
        DeserializeSeed, Deserializer, EnumAccess, MapAccess, SeqAccess, VariantAccess, Visitor,
        value::{Error, StrDeserializer},
    },
};

use super::Value;

/// Infers a schema, falling back to a type-only value if the type cannot be
/// represented by the placeholder deserializer.
#[must_use]
pub fn value_of<T: for<'de> Deserialize<'de>>() -> Value {
    let type_name = std::any::type_name::<T>();
    let short_name = type_name.rsplit("::").next().unwrap_or(type_name);
    let fallback = Value::new(short_name, short_name);
    let mut deserializer = SchemaDeserializer::new(fallback.clone());
    match T::deserialize(&mut deserializer) {
        Ok(_) => deserializer.value,
        Err(_) => fallback,
    }
}

struct SchemaDeserializer {
    value: Value,
    preserve_name: bool,
}

impl SchemaDeserializer {
    fn new(value: Value) -> Self {
        Self {
            value,
            preserve_name: false,
        }
    }

    fn field(value: Value) -> Self {
        Self {
            value,
            preserve_name: true,
        }
    }

    fn kind(&mut self, kind: &str) {
        self.value.kind = kind.to_owned();
    }

    fn name(&mut self, name: &str) {
        if !self.preserve_name {
            self.value.name = name.to_owned();
        }
    }
}

macro_rules! primitive {
    ($name:ident, $kind:literal, $visit:ident, $value:expr) => {
        fn $name<V>(self, visitor: V) -> Result<V::Value, Self::Error>
        where
            V: Visitor<'de>,
        {
            self.kind($kind);
            visitor.$visit($value)
        }
    };
}

impl<'de> Deserializer<'de> for &mut SchemaDeserializer {
    type Error = Error;

    fn deserialize_any<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        self.kind("unknown");
        visitor.visit_unit()
    }

    primitive!(deserialize_bool, "bool", visit_bool, false);
    primitive!(deserialize_i8, "int", visit_i8, 0);
    primitive!(deserialize_i16, "int", visit_i16, 0);
    primitive!(deserialize_i32, "int", visit_i32, 0);
    primitive!(deserialize_i64, "int", visit_i64, 0);
    primitive!(deserialize_i128, "int", visit_i128, 0);
    primitive!(deserialize_u8, "int", visit_u8, 0);
    primitive!(deserialize_u16, "int", visit_u16, 0);
    primitive!(deserialize_u32, "int", visit_u32, 0);
    primitive!(deserialize_u64, "int", visit_u64, 0);
    primitive!(deserialize_u128, "int", visit_u128, 0);
    primitive!(deserialize_f32, "float", visit_f32, 0.0);
    primitive!(deserialize_f64, "float", visit_f64, 0.0);
    primitive!(deserialize_char, "string", visit_char, '\0');
    primitive!(deserialize_str, "string", visit_str, "");
    primitive!(deserialize_string, "string", visit_string, String::new());

    fn deserialize_bytes<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        self.kind("bytes");
        visitor.visit_bytes(&[])
    }

    fn deserialize_byte_buf<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        self.kind("bytes");
        visitor.visit_byte_buf(Vec::new())
    }

    fn deserialize_option<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        self.kind("option");
        visitor.visit_some(self)
    }

    fn deserialize_unit<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        self.kind("unit");
        visitor.visit_unit()
    }

    fn deserialize_unit_struct<V>(
        self,
        _name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        self.kind("unit");
        visitor.visit_unit()
    }

    fn deserialize_newtype_struct<V>(
        self,
        name: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        self.name(name);
        self.kind(name);
        visitor.visit_newtype_struct(self)
    }

    fn deserialize_seq<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        self.kind("array");
        let mut access = SchemaSeqAccess {
            first: true,
            values: Vec::new(),
        };
        let result = visitor.visit_seq(&mut access);
        self.value.values = access.values;
        result
    }

    fn deserialize_tuple<V>(self, len: usize, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        let _ = len;
        self.deserialize_seq(visitor)
    }

    fn deserialize_tuple_struct<V>(
        self,
        _name: &'static str,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        self.deserialize_tuple(len, visitor)
    }

    fn deserialize_map<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        self.kind("map");
        let mut access = SchemaMapAccess {
            fields: Vec::new(),
            index: 0,
            values: Vec::new(),
        };
        let result = visitor.visit_map(&mut access);
        self.value.values = access.values;
        result
    }

    fn deserialize_struct<V>(
        self,
        name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        self.name(name);
        self.kind(name);
        let mut access = SchemaMapAccess {
            fields: fields.to_vec(),
            index: 0,
            values: Vec::new(),
        };
        let result = visitor.visit_map(&mut access);
        self.value.values = access.values;
        result
    }

    fn deserialize_enum<V>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        self.name(name);
        self.kind(name);
        visitor.visit_enum(SchemaEnumAccess {
            variant: variants.first().copied().unwrap_or(""),
        })
    }

    fn deserialize_identifier<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        self.kind("string");
        visitor.visit_str("")
    }

    fn deserialize_ignored_any<V>(self, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        self.kind("ignored");
        visitor.visit_unit()
    }

    fn is_human_readable(&self) -> bool {
        true
    }
}

struct SchemaMapAccess {
    fields: Vec<&'static str>,
    index: usize,
    values: Vec<Value>,
}

impl<'de> MapAccess<'de> for &mut SchemaMapAccess {
    type Error = Error;

    fn next_key_seed<K>(&mut self, seed: K) -> Result<Option<K::Value>, Self::Error>
    where
        K: DeserializeSeed<'de>,
    {
        let Some(field) = self.fields.get(self.index).copied() else {
            return Ok(None);
        };
        self.index += 1;
        seed.deserialize(StrDeserializer::new(field)).map(Some)
    }

    fn next_value_seed<V>(&mut self, seed: V) -> Result<V::Value, Self::Error>
    where
        V: DeserializeSeed<'de>,
    {
        let field = self
            .fields
            .get(self.index.saturating_sub(1))
            .copied()
            .unwrap_or("");
        let mut deserializer = SchemaDeserializer::field(Value::new(field, "unknown"));
        let value = seed.deserialize(&mut deserializer)?;
        self.values.push(deserializer.value);
        Ok(value)
    }
}

struct SchemaSeqAccess {
    first: bool,
    values: Vec<Value>,
}

impl<'de> SeqAccess<'de> for &mut SchemaSeqAccess {
    type Error = Error;

    fn next_element_seed<T>(&mut self, seed: T) -> Result<Option<T::Value>, Self::Error>
    where
        T: DeserializeSeed<'de>,
    {
        if !self.first {
            return Ok(None);
        }
        self.first = false;
        let mut deserializer = SchemaDeserializer::new(Value::new("", "unknown"));
        let value = seed.deserialize(&mut deserializer)?;
        self.values.push(deserializer.value);
        Ok(Some(value))
    }
}

struct SchemaEnumAccess {
    variant: &'static str,
}

impl<'de> EnumAccess<'de> for SchemaEnumAccess {
    type Error = Error;
    type Variant = SchemaVariantAccess;

    fn variant_seed<V>(self, seed: V) -> Result<(V::Value, Self::Variant), Self::Error>
    where
        V: DeserializeSeed<'de>,
    {
        let variant = seed.deserialize(StrDeserializer::new(self.variant))?;
        Ok((variant, SchemaVariantAccess))
    }
}

struct SchemaVariantAccess;

impl<'de> VariantAccess<'de> for SchemaVariantAccess {
    type Error = Error;

    fn unit_variant(self) -> Result<(), Self::Error> {
        Ok(())
    }

    fn newtype_variant_seed<T>(self, seed: T) -> Result<T::Value, Self::Error>
    where
        T: DeserializeSeed<'de>,
    {
        let mut deserializer = SchemaDeserializer::new(Value::new("", "unknown"));
        seed.deserialize(&mut deserializer)
    }

    fn tuple_variant<V>(self, _len: usize, visitor: V) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        visitor.visit_unit()
    }

    fn struct_variant<V>(
        self,
        _fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error>
    where
        V: Visitor<'de>,
    {
        visitor.visit_unit()
    }
}
