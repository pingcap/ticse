// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashSet;

use anyhow::{Result, bail};
use tantivy::schema::{Field, FieldType, IndexRecordOption, Schema};

pub const SINGLE_TEXT_FIELD: Field = Field::from_field_id(0);

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum PhysicalFieldType {
    Text { enable_bm25: bool },
    Bytes,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct SingleFieldLayout {
    field: Field,
    field_name: String,
    physical_type: PhysicalFieldType,
}

pub type FieldLayout = SingleFieldLayout;

impl Default for SingleFieldLayout {
    fn default() -> Self {
        Self::legacy_body()
    }
}

impl SingleFieldLayout {
    pub fn new(field_name: impl Into<String>) -> Self {
        Self::new_with_field(SINGLE_TEXT_FIELD, field_name)
    }

    pub fn new_with_field(field: Field, field_name: impl Into<String>) -> Self {
        Self::new_text_with_field(field, field_name, true)
    }

    pub fn new_text_with_field(
        field: Field,
        field_name: impl Into<String>,
        enable_bm25: bool,
    ) -> Self {
        Self::new_physical(field, field_name, PhysicalFieldType::Text { enable_bm25 })
    }

    pub fn new_bytes_with_field(field: Field, field_name: impl Into<String>) -> Self {
        Self::new_physical(field, field_name, PhysicalFieldType::Bytes)
    }

    fn new_physical(
        field: Field,
        field_name: impl Into<String>,
        physical_type: PhysicalFieldType,
    ) -> Self {
        let field_name = field_name.into();
        assert!(!field_name.is_empty());
        Self {
            field,
            field_name,
            physical_type,
        }
    }

    pub fn legacy_body() -> Self {
        Self::new("body")
    }

    #[inline]
    pub fn field(&self) -> Field {
        self.field
    }

    #[inline]
    pub fn field_name(&self) -> &str {
        &self.field_name
    }

    #[inline]
    pub fn physical_type(&self) -> PhysicalFieldType {
        self.physical_type
    }

    #[inline]
    pub fn is_text(&self) -> bool {
        matches!(self.physical_type, PhysicalFieldType::Text { .. })
    }

    #[inline]
    pub fn is_bytes(&self) -> bool {
        self.physical_type == PhysicalFieldType::Bytes
    }

    #[inline]
    pub fn enable_bm25(&self) -> bool {
        matches!(
            self.physical_type,
            PhysicalFieldType::Text { enable_bm25: true }
        )
    }

    pub fn validate_schema(&self, schema: &Schema) -> Result<()> {
        let field = schema.get_field(self.field_name())?;
        if field != self.field() {
            bail!(
                "unexpected field id for field layout {:?}, expected {}, got {}",
                self.field_name(),
                self.field().field_id(),
                field.field_id()
            );
        }
        let field_type = schema.get_field_entry(field).field_type();
        match (self.physical_type, field_type) {
            (PhysicalFieldType::Text { enable_bm25 }, FieldType::Str(options)) => {
                let indexing = options.get_indexing_options().ok_or_else(|| {
                    anyhow::anyhow!("FTS text field {:?} is not indexed", self.field_name())
                })?;
                let expected_record = if enable_bm25 {
                    IndexRecordOption::WithFreqsAndPositions
                } else {
                    IndexRecordOption::Basic
                };
                if indexing.fieldnorms() != enable_bm25
                    || indexing.index_option() != expected_record
                {
                    bail!(
                        "unexpected text index options for field {:?}, expected bm25={}, got fieldnorms={} and record={:?}",
                        self.field_name(),
                        enable_bm25,
                        indexing.fieldnorms(),
                        indexing.index_option()
                    );
                }
            }
            (PhysicalFieldType::Bytes, FieldType::Bytes(options)) if options.is_indexed() => {}
            (expected, actual) => {
                bail!(
                    "unexpected physical type for field {:?}, expected {:?}, got {:?}",
                    self.field_name(),
                    expected,
                    actual
                );
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IndexLayout {
    fields: Vec<SingleFieldLayout>,
}

impl Default for IndexLayout {
    fn default() -> Self {
        Self::legacy_body()
    }
}

impl IndexLayout {
    pub fn legacy_body() -> Self {
        Self::from_field_names(["body"])
    }

    /// Builds an index layout where iterator order defines Tantivy field ids.
    ///
    /// Callers must pass field names in the exact physical schema order used
    /// when the index is written.
    pub fn from_field_names<I, S>(field_names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let fields = field_names
            .into_iter()
            .enumerate()
            .map(|(field_id, field_name)| {
                SingleFieldLayout::new_with_field(Field::from_field_id(field_id as u32), field_name)
            })
            .collect::<Vec<_>>();
        Self::new(fields)
    }

    pub fn new(fields: Vec<SingleFieldLayout>) -> Self {
        assert!(!fields.is_empty());
        let mut field_names = HashSet::with_capacity(fields.len());
        for (field_id, field) in fields.iter().enumerate() {
            assert_eq!(field.field(), Field::from_field_id(field_id as u32));
            assert!(field_names.insert(field.field_name().to_string()));
        }
        Self { fields }
    }

    #[inline]
    pub fn fields(&self) -> &[SingleFieldLayout] {
        &self.fields
    }

    pub fn text_fields(&self) -> impl Iterator<Item = &SingleFieldLayout> {
        self.fields.iter().filter(|field| field.is_text())
    }

    pub fn bytes_fields(&self) -> impl Iterator<Item = &SingleFieldLayout> {
        self.fields.iter().filter(|field| field.is_bytes())
    }

    #[inline]
    pub fn first_field(&self) -> &SingleFieldLayout {
        &self.fields[0]
    }

    pub fn first_text_field(&self) -> Option<&SingleFieldLayout> {
        self.text_fields().next()
    }

    pub fn field_by_name(&self, field_name: &str) -> Option<SingleFieldLayout> {
        self.fields
            .iter()
            .find(|field| field.field_name() == field_name)
            .cloned()
    }

    pub fn text_field_by_name(&self, field_name: &str) -> Option<SingleFieldLayout> {
        self.fields
            .iter()
            .find(|field| field.field_name() == field_name && field.is_text())
            .cloned()
    }

    pub fn field_by_id(&self, field_id: usize) -> Option<SingleFieldLayout> {
        self.fields.get(field_id).cloned()
    }

    pub fn validate_schema(&self, schema: &Schema) -> Result<()> {
        if schema.num_fields() != self.fields.len() {
            bail!(
                "unexpected number of fields in tantivy index schema, expected {}, got {}",
                self.fields.len(),
                schema.num_fields()
            );
        }
        for field in &self.fields {
            field.validate_schema(schema)?;
        }
        Ok(())
    }
}

pub fn validate_single_text_schema(schema: &Schema) -> Result<()> {
    IndexLayout::legacy_body().validate_schema(schema)
}
