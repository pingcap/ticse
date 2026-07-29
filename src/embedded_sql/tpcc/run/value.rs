// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Owned typed values, descriptor-bound rows, and bounded TPCC results.
//!
//! This module converts protocol values before execution, reuses the U6 row
//! codec as the only durable row format, and validates a complete result before
//! it can reach the protocol writer. It intentionally owns no transaction,
//! Storage, PD, routing, or remote-execution capability.

// Production integration is intentionally deferred to later U7 steps.
#![allow(dead_code)]

use std::{
    convert::TryFrom,
    fmt::{self, Debug, Formatter},
    str::{self, FromStr},
};

use opensrv_mysql::ValueInner;
use tidb_query_datatype::{
    codec::mysql::{Decimal, Res as DecimalResult, RoundMode, Time},
    expr::EvalContext,
};

use super::{
    inventory::{
        MAX_TPCC_RUN_PARAMETERS, ParameterDescriptor, ParameterLayout, ParameterType,
        ResultMetadata, ResultType,
    },
    plan::{BoundCatalogDependency, BoundColumn, BoundPrimaryHandle, LocalTpccPlan},
};
use crate::{
    embedded_sql::{
        error::{Error, Result},
        executor::ParameterValue,
        types::{ErrorClass, RowErrorKind},
    },
    storage::table_group_codec::{
        self, ColumnDescriptor, ColumnType, Datum, RowHandle, decode_row_handle, decode_row_value,
        encode_key_datums, encode_row_value,
    },
};

#[derive(Clone, Eq, PartialEq)]
pub(crate) struct TypedParameter(Datum);

impl TypedParameter {
    pub(crate) fn datum(&self) -> &Datum {
        &self.0
    }
}

impl Debug for TypedParameter {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("TypedParameter")
            .field(&self.0)
            .finish()
    }
}

#[derive(Clone, Eq, PartialEq)]
pub(crate) struct TypedParameters {
    layout: ParameterLayout,
    values: Box<[TypedParameter]>,
    retained_bytes: u64,
}

impl TypedParameters {
    /// Owns and validates one exact wire parameter vector before execution.
    pub(crate) fn own<'a>(
        layout: ParameterLayout,
        values: impl IntoIterator<Item = ValueInner<'a>>,
        maximum_bytes: u64,
    ) -> Result<Self> {
        let parameter_count = layout.len();
        if parameter_count > MAX_TPCC_RUN_PARAMETERS {
            return Err(resource_limit());
        }

        let mut input = values.into_iter();
        let mut owned = Vec::with_capacity(parameter_count);
        let mut retained_bytes = 0_u64;
        for index in 0..parameter_count {
            let descriptor = layout.parameter(index).ok_or(Error::RuntimeInvariant)?;
            let value = input.next().ok_or_else(invalid_parameter)?;
            let (value, value_bytes) = own_parameter(descriptor, value)?;
            let next_bytes = retained_bytes
                .checked_add(value_bytes)
                .ok_or_else(resource_limit)?;
            if next_bytes > maximum_bytes {
                return Err(resource_limit());
            }
            retained_bytes = next_bytes;
            owned.push(value);
        }
        if input.next().is_some() {
            return Err(invalid_parameter());
        }

        Ok(Self {
            layout,
            values: owned.into_boxed_slice(),
            retained_bytes,
        })
    }

    pub(crate) fn own_parameter_values(
        layout: ParameterLayout,
        values: &[ParameterValue],
        maximum_bytes: u64,
    ) -> Result<Self> {
        Self::own(
            layout,
            values.iter().map(|value| match value {
                ParameterValue::Bytes(value) => ValueInner::Bytes(value),
                ParameterValue::Signed(value) => ValueInner::Int(*value),
                ParameterValue::Unsigned(value) => ValueInner::UInt(*value),
                ParameterValue::Double(value) => ValueInner::Double(*value),
                ParameterValue::Datetime(value) => ValueInner::Datetime(value),
                ParameterValue::Null => ValueInner::NULL,
            }),
            maximum_bytes,
        )
    }

    pub(crate) fn layout(&self) -> ParameterLayout {
        self.layout
    }

    pub(crate) fn values(&self) -> &[TypedParameter] {
        &self.values
    }

    pub(crate) fn retained_bytes(&self) -> u64 {
        self.retained_bytes
    }
}

impl Debug for TypedParameters {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TypedParameters")
            .field("value_count", &self.values.len())
            .field("retained_bytes", &self.retained_bytes)
            .finish()
    }
}

fn own_parameter(
    descriptor: ParameterDescriptor,
    value: ValueInner<'_>,
) -> Result<(TypedParameter, u64)> {
    if matches!(value, ValueInner::NULL) {
        return if descriptor.nullable {
            Ok((TypedParameter(Datum::Null), 0))
        } else {
            Err(invalid_parameter())
        };
    }

    let retained_bytes = descriptor.parameter_type.maximum_encoded_bytes();
    let datum = match descriptor.parameter_type {
        ParameterType::SignedInt { minimum, maximum } => {
            let value = match value {
                ValueInner::Int(value) => value,
                ValueInner::UInt(value) => i64::try_from(value).map_err(|_| invalid_parameter())?,
                _ => return Err(invalid_parameter()),
            };
            if !(minimum..=maximum).contains(&value) {
                return Err(invalid_parameter());
            }
            Datum::Int(value)
        }
        ParameterType::Decimal { precision, scale } => {
            Datum::Decimal(own_decimal(value, precision, scale)?)
        }
        ParameterType::DateTime => Datum::DateTime(own_datetime(value)?),
        ParameterType::Text { maximum_bytes } => {
            let ValueInner::Bytes(value) = value else {
                return Err(invalid_parameter());
            };
            if value.len() > usize::from(maximum_bytes) {
                return Err(resource_limit());
            }
            if !value.is_ascii() {
                return Err(invalid_parameter());
            }
            return Ok((
                TypedParameter(Datum::Bytes(value.to_vec())),
                u64::try_from(value.len()).map_err(|_| resource_limit())?,
            ));
        }
    };
    validate_parameter_datum(descriptor, &datum)?;
    Ok((TypedParameter(datum), retained_bytes))
}

fn own_decimal(value: ValueInner<'_>, precision: u8, scale: u8) -> Result<Decimal> {
    let maximum_integer_digits = precision
        .checked_sub(scale)
        .filter(|_| precision != 0)
        .ok_or(Error::RuntimeInvariant)?;
    let value = match value {
        ValueInner::Bytes(value) => {
            if value.len() > usize::try_from(u64::from(precision) + 2).unwrap_or(usize::MAX) {
                return Err(resource_limit());
            }
            let text = str::from_utf8(value).map_err(|_| invalid_parameter())?;
            let parsed = Decimal::from_str(text).map_err(|_| invalid_parameter())?;
            if parsed.to_string().as_bytes() != value {
                return Err(invalid_parameter());
            }
            parsed
        }
        ValueInner::Int(value) => Decimal::from(value),
        ValueInner::UInt(value) => Decimal::from(value),
        ValueInner::Double(value) if value.is_finite() => {
            Decimal::from_f64(value).map_err(|_| invalid_parameter())?
        }
        _ => return Err(invalid_parameter()),
    };

    let value = match value.round(scale as i8, RoundMode::HalfEven) {
        DecimalResult::Ok(value) => value,
        DecimalResult::Truncated(_) | DecimalResult::Overflow(_) => {
            return Err(invalid_parameter());
        }
    };
    let (value_precision, value_scale) = value.prec_and_frac();
    let integer_digits = value_precision.saturating_sub(value_scale);
    if value_scale != scale || integer_digits > maximum_integer_digits {
        return Err(invalid_parameter());
    }
    Ok(value)
}

fn own_datetime(value: ValueInner<'_>) -> Result<Time> {
    let text = match value {
        ValueInner::Bytes(value) => str::from_utf8(value)
            .map_err(|_| invalid_parameter())?
            .to_owned(),
        ValueInner::Datetime(_) => value
            .into_naive_datetime()
            .map_err(|_| invalid_parameter())?
            .to_string(),
        _ => return Err(invalid_parameter()),
    };
    if text.len() != 19 {
        return Err(invalid_parameter());
    }
    let time = Time::parse_datetime(&mut EvalContext::default(), &text, 0, false)
        .map_err(|_| invalid_parameter())?;
    if time.to_string() != text {
        return Err(invalid_parameter());
    }
    Ok(time)
}

fn validate_parameter_datum(descriptor: ParameterDescriptor, value: &Datum) -> Result<()> {
    let column_type = match descriptor.parameter_type {
        ParameterType::SignedInt { .. } => ColumnType::int(),
        ParameterType::Decimal { precision, scale } => {
            ColumnType::decimal(precision, scale).map_err(|_| Error::RuntimeInvariant)?
        }
        ParameterType::DateTime => ColumnType::datetime(),
        ParameterType::Text { maximum_bytes } => {
            ColumnType::varchar(usize::from(maximum_bytes)).map_err(|_| Error::RuntimeInvariant)?
        }
    };
    let column = ColumnDescriptor::new(1, column_type, descriptor.nullable)
        .map_err(|_| Error::RuntimeInvariant)?;
    encode_key_datums(&[column], std::slice::from_ref(value))
        .map(|_| ())
        .map_err(|_| invalid_parameter())
}

#[derive(Clone, Eq, PartialEq)]
pub(crate) struct DecodedRow {
    handle: RowHandle,
    values: Box<[Datum]>,
}

impl DecodedRow {
    pub(crate) fn decode(
        dependency: &BoundCatalogDependency,
        encoded_handle: &[u8],
        encoded_value: &[u8],
    ) -> Result<Self> {
        let hidden_history = matches!(
            dependency.primary_handle,
            BoundPrimaryHandle::HiddenHistory { .. }
        );
        let handle = decode_row_handle(&dependency.primary_columns, hidden_history, encoded_handle)
            .map_err(|_| corrupt_row())?;
        let values = decode_row_value(
            dependency.versions.schema,
            &dependency.row_columns,
            encoded_value,
        )
        .map_err(|_| corrupt_row())?
        .into_boxed_slice();
        validate_handle(dependency, &handle, &values)?;
        Ok(Self { handle, values })
    }

    pub(crate) fn decode_optional(
        dependency: &BoundCatalogDependency,
        encoded: Option<(&[u8], &[u8])>,
    ) -> Result<Option<Self>> {
        encoded
            .map(|(handle, value)| Self::decode(dependency, handle, value))
            .transpose()
    }

    pub(crate) fn from_values(
        dependency: &BoundCatalogDependency,
        handle: RowHandle,
        values: Vec<Datum>,
    ) -> Result<Self> {
        validate_handle(dependency, &handle, &values)?;
        encode_row_value(dependency.versions.schema, &dependency.row_columns, &values)
            .map_err(map_output_codec_error)?;
        Ok(Self {
            handle,
            values: values.into_boxed_slice(),
        })
    }

    pub(crate) fn handle(&self) -> &RowHandle {
        &self.handle
    }

    pub(crate) fn values(&self) -> &[Datum] {
        &self.values
    }

    pub(crate) fn value<'a>(
        &'a self,
        dependency: &BoundCatalogDependency,
        column: BoundColumn,
    ) -> Result<&'a Datum> {
        let index = usize::from(
            column
                .ordinal
                .checked_sub(1)
                .ok_or(Error::RuntimeInvariant)?,
        );
        if dependency
            .row_columns
            .get(index)
            .is_none_or(|descriptor| descriptor.column_id() != column.object_id)
        {
            return Err(Error::RuntimeInvariant);
        }
        self.values.get(index).ok_or(Error::RuntimeInvariant)
    }

    pub(crate) fn encode_value(&self, dependency: &BoundCatalogDependency) -> Result<Vec<u8>> {
        validate_handle(dependency, &self.handle, &self.values)?;
        encode_row_value(
            dependency.versions.schema,
            &dependency.row_columns,
            &self.values,
        )
        .map_err(map_output_codec_error)
    }
}

impl Debug for DecodedRow {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("DecodedRow")
            .field("handle", &self.handle)
            .field("value_count", &self.values.len())
            .finish()
    }
}

fn validate_handle(
    dependency: &BoundCatalogDependency,
    handle: &RowHandle,
    values: &[Datum],
) -> Result<()> {
    if values.len() != dependency.row_columns.len() {
        return Err(corrupt_row());
    }
    let value_for = |column_id: u64| {
        dependency
            .row_columns
            .iter()
            .position(|column| column.column_id() == column_id)
            .and_then(|index| values.get(index))
    };
    let valid = match (&dependency.primary_handle, handle) {
        (BoundPrimaryHandle::Clustered { column_ids }, RowHandle::Clustered(handle_values)) => {
            column_ids.len() == handle_values.len()
                && column_ids
                    .iter()
                    .zip(handle_values)
                    .all(|(column_id, handle_value)| value_for(*column_id) == Some(handle_value))
        }
        (
            BoundPrimaryHandle::HiddenHistory {
                warehouse_column_id,
                district_column_id,
            },
            RowHandle::HiddenHistory {
                warehouse_id,
                district_id,
                ..
            },
        ) => {
            value_for(*warehouse_column_id) == Some(&Datum::Int(*warehouse_id))
                && value_for(*district_column_id) == Some(&Datum::Int(*district_id))
        }
        _ => false,
    };
    if valid { Ok(()) } else { Err(corrupt_row()) }
}

pub(crate) struct ResultBuilder {
    metadata: ResultMetadata,
    maximum_rows: usize,
    maximum_bytes: u64,
    rows: Vec<Box<[Datum]>>,
    retained_bytes: u64,
}

impl ResultBuilder {
    pub(crate) fn new(plan: &LocalTpccPlan) -> Result<Self> {
        let metadata = plan.result();
        if metadata.columns.is_empty() || metadata.maximum_rows == 0 {
            return Err(Error::RuntimeInvariant);
        }
        let bounds = plan.bounds();
        Self::with_bounds(
            metadata,
            usize::from(bounds.maximum_result_rows),
            bounds.maximum_result_bytes,
        )
    }

    fn with_bounds(
        metadata: ResultMetadata,
        maximum_rows: usize,
        maximum_bytes: u64,
    ) -> Result<Self> {
        if metadata.columns.is_empty()
            || maximum_rows != usize::from(metadata.maximum_rows)
            || maximum_bytes > metadata.maximum_encoded_bytes()
        {
            return Err(Error::RuntimeInvariant);
        }
        Ok(Self {
            metadata,
            maximum_rows,
            maximum_bytes,
            rows: Vec::new(),
            retained_bytes: 0,
        })
    }

    pub(crate) fn push(&mut self, row: Vec<Datum>) -> Result<()> {
        if self.rows.len() >= self.maximum_rows || row.len() != self.metadata.columns.len() {
            return Err(Error::LocalTransactionInvariant);
        }
        let row_bytes = self.metadata.columns.iter().zip(&row).try_fold(
            0_u64,
            |bytes, (descriptor, value)| {
                let value_bytes = validate_result_value(*descriptor, value)?;
                bytes
                    .checked_add(value_bytes)
                    .ok_or(Error::LocalTransactionInvariant)
            },
        )?;
        let retained_bytes = self
            .retained_bytes
            .checked_add(row_bytes)
            .ok_or(Error::LocalTransactionInvariant)?;
        if retained_bytes > self.maximum_bytes {
            return Err(Error::LocalTransactionInvariant);
        }
        self.retained_bytes = retained_bytes;
        self.rows.push(row.into_boxed_slice());
        Ok(())
    }

    pub(crate) fn finish(self) -> TypedQueryResult {
        TypedQueryResult {
            affected_rows: 0,
            metadata: self.metadata,
            rows: self.rows.into_boxed_slice(),
            retained_bytes: self.retained_bytes,
        }
    }
}

#[derive(Clone, Eq, PartialEq)]
pub(crate) struct TypedQueryResult {
    affected_rows: u64,
    metadata: ResultMetadata,
    rows: Box<[Box<[Datum]>]>,
    retained_bytes: u64,
}

impl TypedQueryResult {
    pub(crate) fn affected(plan: &LocalTpccPlan, affected_rows: u64) -> Result<Self> {
        if !plan.result().columns.is_empty()
            || affected_rows > u64::from(plan.mutation().maximum_rows())
        {
            return Err(Error::LocalTransactionInvariant);
        }
        Ok(Self {
            affected_rows,
            metadata: plan.result(),
            rows: Box::default(),
            retained_bytes: 0,
        })
    }

    pub(crate) fn affected_rows(&self) -> u64 {
        self.affected_rows
    }

    pub(crate) fn metadata(&self) -> ResultMetadata {
        self.metadata
    }

    pub(crate) fn rows(&self) -> &[Box<[Datum]>] {
        &self.rows
    }

    pub(crate) fn retained_bytes(&self) -> u64 {
        self.retained_bytes
    }
}

impl Debug for TypedQueryResult {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TypedQueryResult")
            .field("affected_rows", &self.affected_rows)
            .field("column_count", &self.metadata.columns.len())
            .field("row_count", &self.rows.len())
            .field("retained_bytes", &self.retained_bytes)
            .finish()
    }
}

fn validate_result_value(
    descriptor: super::inventory::ResultColumnDescriptor,
    value: &Datum,
) -> Result<u64> {
    if matches!(value, Datum::Null) {
        return if descriptor.nullable {
            Ok(0)
        } else {
            Err(Error::LocalTransactionInvariant)
        };
    }

    let (column_type, encoded_bytes) = match (descriptor.result_type, value) {
        (ResultType::SignedInt, Datum::Int(_)) => (ColumnType::int(), 8),
        (ResultType::Decimal { precision, scale }, Datum::Decimal(value)) => (
            ColumnType::decimal(precision, scale).map_err(|_| Error::RuntimeInvariant)?,
            u64::try_from(value.to_string().len()).map_err(|_| Error::LocalTransactionInvariant)?,
        ),
        (ResultType::DateTime, Datum::DateTime(_)) => (ColumnType::datetime(), 19),
        (ResultType::Text { maximum_bytes }, Datum::Bytes(value)) if value.is_ascii() => (
            ColumnType::varchar(usize::from(maximum_bytes)).map_err(|_| Error::RuntimeInvariant)?,
            u64::try_from(value.len()).map_err(|_| Error::LocalTransactionInvariant)?,
        ),
        _ => return Err(Error::LocalTransactionInvariant),
    };
    let column = ColumnDescriptor::new(1, column_type, descriptor.nullable)
        .map_err(|_| Error::RuntimeInvariant)?;
    encode_key_datums(&[column], std::slice::from_ref(value))
        .map_err(|_| Error::LocalTransactionInvariant)?;
    if encoded_bytes > descriptor.result_type.maximum_encoded_bytes() {
        return Err(Error::LocalTransactionInvariant);
    }
    Ok(encoded_bytes)
}

fn map_output_codec_error(error: table_group_codec::Error) -> Error {
    let kind = match error {
        table_group_codec::Error::EncodedLengthOverflow
        | table_group_codec::Error::KeyTooLong
        | table_group_codec::Error::ValueTooLong => RowErrorKind::ResourceLimit,
        _ => RowErrorKind::InvalidValue,
    };
    Error::Row { kind }
}

fn invalid_parameter() -> Error {
    Error::InvalidInput {
        class: ErrorClass::InvalidParameter,
    }
}

fn resource_limit() -> Error {
    Error::InvalidInput {
        class: ErrorClass::ResourceLimit,
    }
}

fn corrupt_row() -> Error {
    Error::Row {
        kind: RowErrorKind::CorruptValue,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::{
        embedded_sql::{
            catalog::snapshot::CatalogSnapshot,
            tpcc::{
                run::inventory::{
                    NewOrderLineCount, ParameterType, RepeatedParameterGroup, TpccRunStatementId,
                },
                schema::TPCC_TABLES,
            },
            types::ErrorClass,
        },
        storage::table_group_codec::{encode_row_handle, encode_row_value},
    };

    fn catalog() -> Arc<CatalogSnapshot> {
        CatalogSnapshot::for_test_with_sequential_table_versions(
            &TPCC_TABLES.iter().collect::<Vec<_>>(),
        )
    }

    fn plan(id: TpccRunStatementId) -> LocalTpccPlan {
        LocalTpccPlan::compile(id, catalog()).unwrap()
    }

    fn decimal(value: &str) -> Decimal {
        Decimal::from_str(value).unwrap()
    }

    fn datetime(value: &str) -> Time {
        Time::parse_datetime(&mut EvalContext::default(), value, 0, false).unwrap()
    }

    fn assert_parameter_error(result: Result<TypedParameters>) {
        assert_eq!(result.unwrap_err().class(), ErrorClass::InvalidParameter);
    }

    #[test]
    fn owns_all_wire_types_with_exact_rounding_and_bounds() {
        let decimal_layout = TpccRunStatementId::PaymentUpdateWarehouse
            .descriptor()
            .parameters;
        let parameters = TypedParameters::own(
            decimal_layout,
            [ValueInner::Bytes(b"1.015"), ValueInner::UInt(1)],
            1024,
        )
        .unwrap();
        assert_eq!(
            parameters.values()[0].datum(),
            &Datum::Decimal(decimal("1.02"))
        );
        assert_eq!(parameters.values()[1].datum(), &Datum::Int(1));

        let datetime_layout = TpccRunStatementId::NewOrderInsertOrder
            .descriptor()
            .parameters;
        let binary_datetime = [0xea, 0x07, 7, 27, 8, 9, 10];
        let parameters = TypedParameters::own(
            datetime_layout,
            [
                ValueInner::Int(11),
                ValueInner::Int(2),
                ValueInner::Int(1),
                ValueInner::Int(7),
                ValueInner::Datetime(&binary_datetime),
                ValueInner::Int(5),
                ValueInner::Int(1),
            ],
            1024,
        )
        .unwrap();
        assert_eq!(
            parameters.values()[4].datum(),
            &Datum::DateTime(datetime("2026-07-27 08:09:10"))
        );

        let text_layout = TpccRunStatementId::PaymentSelectCustomersByLastName
            .descriptor()
            .parameters;
        let parameters = TypedParameters::own(
            text_layout,
            [
                ValueInner::Int(1),
                ValueInner::Int(2),
                ValueInner::Bytes(b"BARBARBAR"),
            ],
            1024,
        )
        .unwrap();
        assert_eq!(
            parameters.values()[2].datum(),
            &Datum::Bytes(b"BARBARBAR".to_vec())
        );
        assert!(!format!("{parameters:?}").contains("BARBARBAR"));
    }

    #[test]
    fn owns_go_tpc_delivery_sum_amount_as_double() {
        let layout = TpccRunStatementId::DeliveryUpdateCustomer
            .descriptor()
            .parameters;
        assert_eq!(
            layout.parameter(0).unwrap().parameter_type,
            ParameterType::Decimal {
                precision: 16,
                scale: 2,
            }
        );
        let parameters = TypedParameters::own(
            layout,
            [
                ValueInner::Double(50_000.00),
                ValueInner::Int(1),
                ValueInner::Int(1),
                ValueInner::Int(1),
            ],
            1024,
        )
        .unwrap();

        assert_eq!(
            parameters.values()[0].datum(),
            &Datum::Decimal(decimal("50000.00"))
        );
    }

    #[test]
    fn rejects_decimal_datetime_text_and_null_near_misses() {
        static DECIMAL_PARAMETERS: [ParameterDescriptor; 1] = [ParameterDescriptor {
            role: "decimal",
            parameter_type: ParameterType::Decimal {
                precision: 6,
                scale: 2,
            },
            nullable: false,
        }];
        let decimal_layout = ParameterLayout {
            prefix: &DECIMAL_PARAMETERS,
            repeated: None,
        };
        for value in [
            ValueInner::Bytes(b"01.00"),
            ValueInner::Bytes(b"9999.995"),
            ValueInner::Double(f64::NAN),
            ValueInner::Double(f64::INFINITY),
        ] {
            assert_parameter_error(TypedParameters::own(decimal_layout, [value], 1024));
        }
        assert_eq!(
            TypedParameters::own(decimal_layout, [ValueInner::Double(1.005)], 1024)
                .unwrap()
                .values()[0]
                .datum(),
            &Datum::Decimal(decimal("1.01"))
        );

        static INVALID_DECIMAL_PARAMETERS: [ParameterDescriptor; 1] = [ParameterDescriptor {
            role: "decimal",
            parameter_type: ParameterType::Decimal {
                precision: 1,
                scale: 2,
            },
            nullable: false,
        }];
        let invalid_decimal_layout = ParameterLayout {
            prefix: &INVALID_DECIMAL_PARAMETERS,
            repeated: None,
        };
        assert!(matches!(
            TypedParameters::own(invalid_decimal_layout, [ValueInner::Int(1)], 1024),
            Err(Error::RuntimeInvariant)
        ));

        static DATETIME_PARAMETERS: [ParameterDescriptor; 1] = [ParameterDescriptor {
            role: "datetime",
            parameter_type: ParameterType::DateTime,
            nullable: false,
        }];
        let datetime_layout = ParameterLayout {
            prefix: &DATETIME_PARAMETERS,
            repeated: None,
        };
        for value in [
            ValueInner::Bytes(b"2026-02-30 00:00:00"),
            ValueInner::Bytes(b"2026-07-27T00:00:00"),
            ValueInner::Datetime(&[0xea, 0x07, 2, 30, 0, 0, 0]),
            ValueInner::Datetime(&[0xea, 0x07, 7, 27, 0, 0, 0, 1, 0, 0, 0]),
        ] {
            assert_parameter_error(TypedParameters::own(datetime_layout, [value], 1024));
        }

        static TEXT_PARAMETERS: [ParameterDescriptor; 1] = [ParameterDescriptor {
            role: "text",
            parameter_type: ParameterType::Text { maximum_bytes: 2 },
            nullable: false,
        }];
        let text_layout = ParameterLayout {
            prefix: &TEXT_PARAMETERS,
            repeated: None,
        };
        assert_parameter_error(TypedParameters::own(
            text_layout,
            [ValueInner::Bytes(&[0xff])],
            1024,
        ));
        assert_eq!(
            TypedParameters::own(text_layout, [ValueInner::Bytes(b"abc")], 1024)
                .unwrap_err()
                .class(),
            ErrorClass::ResourceLimit
        );
        assert_parameter_error(TypedParameters::own(text_layout, [ValueInner::NULL], 1024));

        static NULLABLE_TEXT_PARAMETERS: [ParameterDescriptor; 1] = [ParameterDescriptor {
            role: "text",
            parameter_type: ParameterType::Text { maximum_bytes: 2 },
            nullable: true,
        }];
        let nullable_layout = ParameterLayout {
            prefix: &NULLABLE_TEXT_PARAMETERS,
            repeated: None,
        };
        assert_eq!(
            TypedParameters::own(nullable_layout, [ValueInner::NULL], 1024)
                .unwrap()
                .values()[0]
                .datum(),
            &Datum::Null
        );
    }

    #[test]
    fn retains_exactly_135_parameters_and_rejects_136_before_ownership() {
        let layout = TpccRunStatementId::NewOrderInsertOrderLines(NewOrderLineCount::MAX)
            .descriptor()
            .parameters;
        let mut values = Vec::new();
        for _ in 0..15 {
            values.extend([
                ValueInner::Int(1),
                ValueInner::Int(1),
                ValueInner::Int(1),
                ValueInner::Int(1),
                ValueInner::Int(1),
                ValueInner::Int(1),
                ValueInner::Int(1),
                ValueInner::Bytes(b"1.00"),
                ValueInner::Bytes(b"123456789012345678901234"),
            ]);
        }
        let parameters = TypedParameters::own(layout, values, 1024 * 1024).unwrap();
        assert_eq!(parameters.values().len(), MAX_TPCC_RUN_PARAMETERS);
        assert_eq!(parameters.retained_bytes(), layout.maximum_encoded_bytes());

        static ONE: [ParameterDescriptor; 1] = [ParameterDescriptor {
            role: "integer",
            parameter_type: ParameterType::SignedInt {
                minimum: 0,
                maximum: 1,
            },
            nullable: false,
        }];
        let too_many = ParameterLayout {
            prefix: &[],
            repeated: Some(RepeatedParameterGroup {
                parameters: &ONE,
                repetitions: 136,
            }),
        };
        assert_eq!(
            TypedParameters::own(
                too_many,
                std::iter::repeat_n(ValueInner::Int(1), 136),
                u64::MAX
            )
            .unwrap_err()
            .class(),
            ErrorClass::ResourceLimit
        );
    }

    fn handle_for(dependency: &BoundCatalogDependency, values: &[Datum]) -> RowHandle {
        let handle_values = dependency
            .primary_columns
            .iter()
            .map(|primary| {
                let index = dependency
                    .row_columns
                    .iter()
                    .position(|column| column.column_id() == primary.column_id())
                    .unwrap();
                values[index].clone()
            })
            .collect();
        RowHandle::clustered(handle_values).unwrap()
    }

    #[test]
    fn descriptor_bound_rows_round_trip_null_missing_and_corruption() {
        let plan = plan(TpccRunStatementId::NewOrderInsertOrder);
        let dependency = &plan.dependencies()[0];
        let mut values = dependency
            .row_columns
            .iter()
            .map(|column| match column.column_type().tag() {
                table_group_codec::ColumnTypeTag::Int => Datum::Int(1),
                table_group_codec::ColumnTypeTag::Decimal => {
                    let scale = column.column_type().scale().unwrap();
                    let value = Decimal::zero()
                        .round(scale as i8, RoundMode::HalfEven)
                        .unwrap();
                    Datum::Decimal(value)
                }
                table_group_codec::ColumnTypeTag::DateTime => {
                    Datum::DateTime(datetime("2026-07-27 08:09:10"))
                }
                table_group_codec::ColumnTypeTag::Char
                | table_group_codec::ColumnTypeTag::VarChar => Datum::Bytes(b"x".to_vec()),
            })
            .collect::<Vec<_>>();
        let nullable = dependency
            .row_columns
            .iter()
            .position(|column| column.nullable())
            .unwrap();
        values[nullable] = Datum::Null;
        let handle = handle_for(dependency, &values);
        let encoded_handle = encode_row_handle(&dependency.primary_columns, &handle).unwrap();
        let encoded_value =
            encode_row_value(dependency.versions.schema, &dependency.row_columns, &values).unwrap();

        let row = DecodedRow::decode(dependency, &encoded_handle, &encoded_value).unwrap();
        assert_eq!(row.handle(), &handle);
        assert_eq!(row.values(), values);
        assert_eq!(row.encode_value(dependency).unwrap(), encoded_value);
        assert!(
            DecodedRow::decode_optional(dependency, None)
                .unwrap()
                .is_none()
        );

        let mut trailing = encoded_value.clone();
        trailing.push(0);
        assert_eq!(
            DecodedRow::decode(dependency, &encoded_handle, &trailing)
                .unwrap_err()
                .class(),
            ErrorClass::LocalTransaction
        );

        let mut wrong_values = values.clone();
        let primary_index = dependency
            .row_columns
            .iter()
            .position(|column| column.column_id() == dependency.primary_columns[0].column_id())
            .unwrap();
        wrong_values[primary_index] = Datum::Int(2);
        let wrong_value = encode_row_value(
            dependency.versions.schema,
            &dependency.row_columns,
            &wrong_values,
        )
        .unwrap();
        DecodedRow::decode(dependency, &encoded_handle, &wrong_value).unwrap_err();
        assert!(!format!("{row:?}").contains("2026"));
    }

    #[test]
    fn result_builder_validates_metadata_rows_bytes_null_and_affected_rows() {
        let select = plan(TpccRunStatementId::NewOrderSelectCustomerWarehouse);
        let mut builder = ResultBuilder::new(&select).unwrap();
        builder
            .push(vec![
                Datum::Decimal(decimal("0.1000")),
                Datum::Bytes(b"BARBARBAR".to_vec()),
                Datum::Bytes(b"GC".to_vec()),
                Datum::Decimal(decimal("0.0700")),
            ])
            .unwrap();
        let result = builder.finish();
        assert_eq!(result.rows().len(), 1);
        assert!(result.metadata() == select.result());
        assert!(result.retained_bytes() > 0);
        assert!(!format!("{result:?}").contains("BARBARBAR"));

        let mut wrong_width = ResultBuilder::new(&select).unwrap();
        wrong_width.push(vec![Datum::Null]).unwrap_err();

        let mut wrong_type = ResultBuilder::new(&select).unwrap();
        wrong_type
            .push(vec![
                Datum::Int(1),
                Datum::Bytes(b"x".to_vec()),
                Datum::Bytes(b"x".to_vec()),
                Datum::Decimal(decimal("0.0700")),
            ])
            .unwrap_err();

        let point = plan(TpccRunStatementId::DeliverySelectNewOrderForUpdate);
        let mut non_nullable = ResultBuilder::new(&point).unwrap();
        non_nullable.push(vec![Datum::Null]).unwrap_err();
        assert!(
            ResultBuilder::new(&point)
                .unwrap()
                .finish()
                .rows()
                .is_empty()
        );

        let date = plan(TpccRunStatementId::OrderStatusSelectLatestOrder);
        ResultBuilder::new(&date)
            .unwrap()
            .push(vec![Datum::Int(1), Datum::Null, Datum::Null])
            .unwrap();

        let text = plan(TpccRunStatementId::PaymentSelectCustomerData);
        ResultBuilder::new(&text)
            .unwrap()
            .push(vec![Datum::Bytes(vec![b'x'; 501])])
            .unwrap_err();

        let count = plan(TpccRunStatementId::PaymentSelectCustomersByLastName);
        let mut maximum = ResultBuilder::new(&count).unwrap();
        for value in 0..count.result().maximum_rows {
            maximum.push(vec![Datum::Int(i64::from(value))]).unwrap();
        }
        maximum.push(vec![Datum::Int(1)]).unwrap_err();

        let mut byte_overflow = ResultBuilder::with_bounds(select.result(), 1, 1).unwrap();
        byte_overflow
            .push(vec![
                Datum::Decimal(decimal("0.1000")),
                Datum::Bytes(b"x".to_vec()),
                Datum::Bytes(b"x".to_vec()),
                Datum::Decimal(decimal("0.0700")),
            ])
            .unwrap_err();

        let insert = plan(TpccRunStatementId::NewOrderInsertOrder);
        assert_eq!(
            TypedQueryResult::affected(&insert, 1)
                .unwrap()
                .affected_rows(),
            1
        );
        TypedQueryResult::affected(&insert, 2).unwrap_err();
        TypedQueryResult::affected(&select, 0).unwrap_err();
    }
}
