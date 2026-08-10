// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Iceberg field IDs and the minimal Arrow lowering required for writes.

use std::sync::Arc;

use arrow_array::{Array, RecordBatch, RecordBatchOptions};
use arrow_cast::{CastOptions, cast_with_options};
use arrow_schema::{DataType, Field, FieldRef, Schema, SchemaRef, TimeUnit};
use iceberg::{
    TableCreation,
    arrow::arrow_schema_to_schema,
    spec::{
        Schema as IcebergSpecSchema, TableMetadata as IcebergSpecTableMetadata,
        TableMetadataBuilder as IcebergSpecTableMetadataBuilder,
    },
};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;

use crate::{ErrorKind, Result, ResultContext};

/// Arrow write schema and derived Iceberg schema for one sink.
#[derive(Debug)]
pub(crate) struct IcebergSinkSchema {
    canonical_arrow_schema: SchemaRef,
    write_arrow_schema: SchemaRef,
    iceberg_schema: IcebergSpecSchema,
}

impl IcebergSinkSchema {
    pub(crate) fn new(canonical_arrow_schema: SchemaRef) -> Result<Self> {
        let write_arrow_schema = Arc::new(build_write_schema(&canonical_arrow_schema)?);
        let iceberg_arrow_schema = iceberg_schema_view(&write_arrow_schema);
        let iceberg_schema = arrow_schema_to_schema(&iceberg_arrow_schema)
            .with_context("failed to derive Iceberg schema from Arrow schema")?;
        Ok(Self {
            canonical_arrow_schema,
            write_arrow_schema,
            iceberg_schema,
        })
    }

    pub(crate) fn write_arrow_schema(&self) -> SchemaRef {
        self.write_arrow_schema.clone()
    }

    pub(crate) fn lower_batch(&self, batch: &RecordBatch) -> Result<RecordBatch> {
        if batch.schema().as_ref() != self.canonical_arrow_schema.as_ref() {
            return Err(ErrorKind::IncompatibleIcebergBatches {
                reason: "record batch does not use the table's canonical Arrow schema".to_owned(),
            }
            .into());
        }

        let options = CastOptions {
            safe: false,
            ..Default::default()
        };
        let arrays = batch
            .columns()
            .iter()
            .zip(self.write_arrow_schema.fields())
            .map(|(array, field)| {
                // Strict equality lets arrow-cast attach nested field IDs.
                if array.data_type() == field.data_type() {
                    Ok(array.clone())
                } else {
                    cast_with_options(array.as_ref(), field.data_type(), &options).with_context(
                        format_args!(
                            "failed to lower Arrow column {} from {:?} to {:?} for Iceberg",
                            field.name(),
                            array.data_type(),
                            field.data_type()
                        ),
                    )
                }
            })
            .collect::<Result<Vec<_>>>()?;

        let options = RecordBatchOptions::new().with_row_count(Some(batch.num_rows()));
        RecordBatch::try_new_with_options(self.write_arrow_schema(), arrays, &options)
            .with_context("failed to build Iceberg Arrow record batch")
    }

    pub(crate) fn build_table_metadata(
        &self,
        table_name: &str,
        table_location: impl Into<String>,
    ) -> Result<IcebergSpecTableMetadata> {
        let table_location = table_location.into();
        if table_location.is_empty() {
            return Err(ErrorKind::EmptyIcebergValue {
                name: "iceberg table location",
            }
            .into());
        }

        let creation = TableCreation::builder()
            .name(table_name.to_owned())
            .location(table_location)
            .schema(self.iceberg_schema.clone())
            .build();
        IcebergSpecTableMetadataBuilder::from_table_creation(creation)
            .with_context(format_args!(
                "failed to start Iceberg table metadata builder for {table_name}"
            ))?
            .build()
            .map(|result| result.metadata)
            .with_context(format_args!(
                "failed to build Iceberg table metadata for {table_name}"
            ))
    }
}

fn build_write_schema(schema: &Schema) -> Result<Schema> {
    let mut next_id = 1_i64;
    let fields = schema
        .fields()
        .iter()
        .map(|field| write_field(field, &mut next_id).map(Arc::new))
        .collect::<Result<Vec<FieldRef>>>()?;
    Ok(Schema::new_with_metadata(fields, schema.metadata().clone()))
}

fn write_field(field: &Field, next_id: &mut i64) -> Result<Field> {
    let field_id = i32::try_from(*next_id).with_context(format_args!(
        "too many Iceberg fields to assign an ID for {}",
        field.name()
    ))?;
    *next_id = next_id
        .checked_add(1)
        .ok_or_else(|| ErrorKind::RawMessage("Iceberg field ID counter overflowed".to_owned()))?;

    let data_type = match field.data_type() {
        DataType::UInt8 | DataType::UInt16 => DataType::Int32,
        DataType::UInt32 => DataType::Int64,
        DataType::UInt64 => DataType::Decimal128(20, 0),
        DataType::Duration(TimeUnit::Nanosecond) => DataType::Int64,
        DataType::List(element) => DataType::List(Arc::new(write_field(element, next_id)?)),
        DataType::FixedSizeList(element, size) => {
            DataType::FixedSizeList(Arc::new(write_field(element, next_id)?), *size)
        }
        data_type => data_type.clone(),
    };
    let mut metadata = field.metadata().clone();
    metadata.insert(PARQUET_FIELD_ID_META_KEY.to_owned(), field_id.to_string());
    Ok(field
        .clone()
        .with_data_type(data_type)
        .with_metadata(metadata))
}

fn iceberg_schema_view(schema: &Schema) -> Schema {
    let fields = schema
        .fields()
        .iter()
        .map(|field| match field.data_type() {
            // parquet-arrow writes dictionaries as their value type, but
            // iceberg-rust 0.4 cannot derive a schema from Dictionary.
            DataType::Dictionary(_, value) => Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_data_type(value.as_ref().clone()),
            ),
            _ => field.clone(),
        })
        .collect::<Vec<FieldRef>>();
    Schema::new_with_metadata(fields, schema.metadata().clone())
}

#[cfg(test)]
mod tests {
    use arrow_array::{
        ArrayRef, Decimal128Array, FixedSizeListArray, Float32Array, ListArray, StringArray,
        UInt64Array,
        builder::{
            FixedSizeListBuilder, Float32Builder, ListBuilder, StringBuilder,
            StringDictionaryBuilder,
        },
        types::UInt16Type,
    };

    use super::*;
    use crate::parquet_files::encode_record_batch_as_parquet_bytes;

    #[test]
    fn builds_writable_batch_with_minimal_lowering() {
        let canonical_schema = Arc::new(Schema::new(vec![
            Field::new("unsigned", DataType::UInt64, false),
            Field::new(
                "enum",
                DataType::Dictionary(Box::new(DataType::UInt16), Box::new(DataType::Utf8)),
                false,
            ),
            Field::new(
                "set",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, false))),
                false,
            ),
            Field::new(
                "vector",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, false)), 3),
                false,
            ),
        ]));

        let unsigned = Arc::new(UInt64Array::from(vec![0, u64::MAX])) as ArrayRef;
        let mut enum_builder = StringDictionaryBuilder::<UInt16Type>::new();
        enum_builder.append("small").unwrap();
        enum_builder.append("large").unwrap();
        let enums = Arc::new(enum_builder.finish()) as ArrayRef;
        let mut set_builder = ListBuilder::new(StringBuilder::new())
            .with_field(Arc::new(Field::new("item", DataType::Utf8, false)));
        set_builder.values().append_value("first");
        set_builder.append(true);
        set_builder.values().append_value("second");
        set_builder.append(true);
        let sets = Arc::new(set_builder.finish()) as ArrayRef;
        let mut vector_builder = FixedSizeListBuilder::new(Float32Builder::new(), 3)
            .with_field(Arc::new(Field::new("item", DataType::Float32, false)));
        vector_builder.values().append_slice(&[1.0, 2.0, 3.0]);
        vector_builder.append(true);
        vector_builder.values().append_slice(&[4.0, 5.0, 6.0]);
        vector_builder.append(true);
        let vectors = Arc::new(vector_builder.finish()) as ArrayRef;
        let canonical_batch = RecordBatch::try_new(
            canonical_schema.clone(),
            vec![unsigned, enums, sets, vectors],
        )
        .unwrap();

        let sink_schema = IcebergSinkSchema::new(canonical_schema).unwrap();
        let lowered = sink_schema.lower_batch(&canonical_batch).unwrap();

        encode_record_batch_as_parquet_bytes(&lowered, "test", "types").unwrap();

        assert_eq!(lowered.schema(), sink_schema.write_arrow_schema());
        assert_eq!(
            lowered
                .column(0)
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .unwrap()
                .values(),
            &[0, u64::MAX as i128]
        );
        assert!(Arc::ptr_eq(canonical_batch.column(1), lowered.column(1)));
        let sets = lowered
            .column(2)
            .as_any()
            .downcast_ref::<ListArray>()
            .unwrap();
        assert_eq!(
            sets.values()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .map(Option::unwrap)
                .collect::<Vec<_>>(),
            ["first", "second"]
        );
        let vectors = lowered
            .column(3)
            .as_any()
            .downcast_ref::<FixedSizeListArray>()
            .unwrap();
        assert_eq!(
            vectors
                .values()
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap()
                .values(),
            &[1.0, 2.0, 3.0, 4.0, 5.0, 6.0]
        );

        let fields = lowered.schema();
        assert_eq!(field_id(fields.field(0)), "1");
        assert_eq!(field_id(fields.field(1)), "2");
        assert_eq!(field_id(fields.field(2)), "3");
        let DataType::List(element) = fields.field(2).data_type() else {
            panic!("set is not a list")
        };
        assert_eq!(field_id(element), "4");
        assert_eq!(field_id(fields.field(3)), "5");
        let DataType::FixedSizeList(element, 3) = fields.field(3).data_type() else {
            panic!("vector is not a fixed-size list")
        };
        assert_eq!(field_id(element), "6");
        for (array, field) in lowered.columns().iter().zip(fields.fields()) {
            assert_eq!(array.data_type(), field.data_type());
        }
    }

    fn field_id(field: &Field) -> &str {
        field
            .metadata()
            .get(PARQUET_FIELD_ID_META_KEY)
            .expect("write field has an Iceberg ID")
    }
}
