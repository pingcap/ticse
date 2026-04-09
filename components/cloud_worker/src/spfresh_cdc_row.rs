// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! CDC row parsing helpers for SPFresh incremental maintenance.
//!
//! The parser accepts only final committed TiCDC row events and converts them
//! into `RowChange` plus zero-copy slices for the extracted vector payloads.

use bytes::Bytes;
use kvproto::cdcpb::{EventLogType, EventRow, EventRowOpType};
use thiserror::Error;
use tidb_query_datatype::codec::datum;

use crate::spfresh_incremental::{RowChange, RowChangeOp};

/// Parsed CDC row ready for buffering plus payload slices kept for future
/// reuse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ParsedRowDelta {
    /// Change record passed to the incremental updater buffer.
    pub change: RowChange,
    /// Zero-copy slice of the new row's vector payload, if any.
    pub new_vector_payload: Option<Bytes>,
    /// Zero-copy slice of the old row's vector payload, if any.
    pub old_vector_payload: Option<Bytes>,
}

/// Parse failures for CDC row decoding.
#[derive(Debug, Error)]
pub(crate) enum ParseError {
    #[error("cdc row key is outside the observed row prefix")]
    KeyOutsideObservedPrefix,
    #[error("cdc row has unsupported op type: {0:?}")]
    UnsupportedOpType(EventRowOpType),
    #[error("failed to decode {field}: {reason}")]
    RowDecode { field: &'static str, reason: String },
    #[error("{field} payload is not a slice of the source row bytes")]
    PayloadOutOfBounds { field: &'static str },
}

/// Returns whether the CDC row log type represents a final committed row.
///
/// TiKV/TiCDC may surface final row images as either `COMMIT` or `COMMITTED`.
/// Non-final types (`PREWRITE`, `ROLLBACK`, `INITIALIZED`) are ignored here so
/// later stages only buffer stable row images.
pub(crate) fn is_final_committed_log_type(log_type: EventLogType) -> bool {
    matches!(log_type, EventLogType::Commit | EventLogType::Committed)
}

/// Parses one CDC row event into a bufferable `RowChange`.
///
/// Only final `COMMIT`/`COMMITTED` rows are accepted. Other log types are not
/// yet final row images and therefore return `Ok(None)`.
pub(crate) fn parse_cdc_row_event(
    row: EventRow,
    row_prefix: &[u8],
    vector_column_id: i64,
) -> Result<Option<ParsedRowDelta>, ParseError> {
    if !is_final_committed_log_type(row.get_type()) {
        return Ok(None);
    }

    let commit_ts = row.get_commit_ts();
    let op_type = row.get_op_type();
    let row_key = Bytes::from(row.key);
    let Some(handle_suffix) = row_key.as_ref().strip_prefix(row_prefix) else {
        return Err(ParseError::KeyOutsideObservedPrefix);
    };
    let handle_start = row_key.len() - handle_suffix.len();
    let handle_bytes = row_key.slice(handle_start..);

    let new_row_value = normalize_row_value(row.value);
    let old_row_value = normalize_row_value(row.old_value);
    let new_vector_payload =
        extract_payload_bytes(new_row_value.as_ref(), vector_column_id, "value")?;
    let old_vector_payload =
        extract_payload_bytes(old_row_value.as_ref(), vector_column_id, "old_value")?;

    let change_op = match op_type {
        EventRowOpType::Put => {
            // TiCDC's `old_value` contract distinguishes insert from update for
            // committed PUT rows. If the old row image is absent, we treat this
            // as an insert and defer correctness of that contract to the CDC
            // pipeline gate described in the design doc.
            if old_row_value.is_some() {
                RowChangeOp::Update
            } else {
                RowChangeOp::Insert
            }
        }
        EventRowOpType::Delete => RowChangeOp::Delete,
        other => return Err(ParseError::UnsupportedOpType(other)),
    };

    Ok(Some(ParsedRowDelta {
        change: RowChange {
            commit_ts,
            op_type: change_op,
            row_key,
            handle_bytes,
            new_row_value,
            old_row_value,
        },
        new_vector_payload,
        old_vector_payload,
    }))
}

fn normalize_row_value(row_value: Vec<u8>) -> Option<Bytes> {
    if row_value.is_empty() || (row_value.len() == 1 && row_value[0] == datum::NIL_FLAG) {
        None
    } else {
        Some(Bytes::from(row_value))
    }
}

fn extract_payload_bytes(
    row_value: Option<&Bytes>,
    vector_column_id: i64,
    field: &'static str,
) -> Result<Option<Bytes>, ParseError> {
    let Some(row_value) = row_value else {
        return Ok(None);
    };
    let payload =
        spfresh::tikv_row_vector::extract_vector_payload(row_value.as_ref(), vector_column_id)
            .map_err(|reason| ParseError::RowDecode { field, reason })?;
    let Some(payload) = payload else {
        return Ok(None);
    };
    slice_bytes(row_value, payload, field).map(Some)
}

fn slice_bytes(bytes: &Bytes, payload: &[u8], field: &'static str) -> Result<Bytes, ParseError> {
    let payload_start = payload.as_ptr() as usize;
    let bytes_start = bytes.as_ptr() as usize;
    let start = payload_start
        .checked_sub(bytes_start)
        .ok_or(ParseError::PayloadOutOfBounds { field })?;
    let end = start
        .checked_add(payload.len())
        .ok_or(ParseError::PayloadOutOfBounds { field })?;
    if end > bytes.len() {
        return Err(ParseError::PayloadOutOfBounds { field });
    }
    Ok(bytes.slice(start..end))
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use kvproto::cdcpb::{EventLogType, EventRow, EventRowOpType};
    use tidb_query_datatype::codec::{
        datum,
        datum_codec::{ColumnIdDatumEncoder, EvaluableDatumEncoder},
        mysql::VectorFloat32,
    };

    use super::parse_cdc_row_event;
    use crate::spfresh_incremental::RowChangeOp;

    const TEST_VECTOR_COLUMN_ID: i64 = 1;

    fn encode_row_v1_vector_value(vector: &[f32]) -> Vec<u8> {
        let mut row = Vec::new();
        row.write_column_id_datum(TEST_VECTOR_COLUMN_ID)
            .expect("write column id");
        row.write_evaluable_datum_vector_float32(VectorFloat32::copy_from_f32(vector).as_ref())
            .expect("write vector datum");
        row
    }

    fn encode_row_v1_null_vector_value() -> Vec<u8> {
        let mut row = Vec::new();
        row.write_column_id_datum(TEST_VECTOR_COLUMN_ID)
            .expect("write column id");
        row.write_evaluable_datum_null().expect("write null datum");
        row
    }

    fn committed_row(
        op_type: EventRowOpType,
        key: &[u8],
        value: Vec<u8>,
        old_value: Vec<u8>,
    ) -> EventRow {
        let mut row = EventRow::default();
        row.set_type(EventLogType::Committed);
        row.set_op_type(op_type);
        row.set_commit_ts(88);
        row.key = key.to_vec();
        row.value = value;
        row.old_value = old_value;
        row
    }

    #[test]
    fn test_parse_committed_put_extracts_handle_suffix_and_payload() {
        let row_prefix = b"tprefix";
        let handle = b"handle";
        let key = [row_prefix.as_slice(), handle.as_slice()].concat();
        let value = encode_row_v1_vector_value(&[1.0, 2.0]);
        let row = committed_row(
            EventRowOpType::Put,
            &key,
            value.clone(),
            vec![datum::NIL_FLAG],
        );

        let parsed = parse_cdc_row_event(row, row_prefix, TEST_VECTOR_COLUMN_ID)
            .expect("parse should succeed")
            .expect("committed put should be parsed");

        assert_eq!(parsed.change.commit_ts, 88);
        assert_eq!(parsed.change.op_type, RowChangeOp::Insert);
        assert_eq!(parsed.change.row_key, Bytes::from(key));
        assert_eq!(parsed.change.handle_bytes, Bytes::from_static(b"handle"));
        assert_eq!(parsed.change.old_row_value, None);
        assert_eq!(
            parsed.change.new_row_value,
            Some(Bytes::from(value.clone()))
        );
        assert_eq!(
            parsed.new_vector_payload.unwrap().to_vec(),
            expected_payload(&value)
        );
        assert_eq!(parsed.old_vector_payload, None);
    }

    #[test]
    fn test_parse_committed_delete_uses_old_value_payload() {
        let row_prefix = b"tprefix";
        let handle = b"handle";
        let key = [row_prefix.as_slice(), handle.as_slice()].concat();
        let old_value = encode_row_v1_vector_value(&[3.0]);
        let row = committed_row(EventRowOpType::Delete, &key, Vec::new(), old_value.clone());

        let parsed = parse_cdc_row_event(row, row_prefix, TEST_VECTOR_COLUMN_ID)
            .expect("parse should succeed")
            .expect("committed delete should be parsed");

        assert_eq!(parsed.change.op_type, RowChangeOp::Delete);
        assert_eq!(parsed.change.new_row_value, None);
        assert_eq!(
            parsed.change.old_row_value,
            Some(Bytes::from(old_value.clone()))
        );
        assert_eq!(
            parsed.old_vector_payload.unwrap().to_vec(),
            expected_payload(&old_value)
        );
        assert_eq!(parsed.new_vector_payload, None);
    }

    #[test]
    fn test_parse_put_with_old_row_and_missing_vector_becomes_update() {
        let row_prefix = b"tprefix";
        let key = [row_prefix.as_slice(), b"h".as_slice()].concat();
        let value = encode_row_v1_vector_value(&[9.0]);
        let old_value = encode_row_v1_null_vector_value();
        let row = committed_row(EventRowOpType::Put, &key, value, old_value.clone());

        let parsed = parse_cdc_row_event(row, row_prefix, TEST_VECTOR_COLUMN_ID)
            .expect("parse should succeed")
            .expect("committed update should be parsed");

        assert_eq!(parsed.change.op_type, RowChangeOp::Update);
        assert_eq!(parsed.change.old_row_value, Some(Bytes::from(old_value)));
        assert_eq!(parsed.old_vector_payload, None);
    }

    #[test]
    fn test_parse_empty_or_nil_row_values_as_missing() {
        let row_prefix = b"tprefix";
        let key = [row_prefix.as_slice(), b"h".as_slice()].concat();
        let row = committed_row(EventRowOpType::Put, &key, Vec::new(), vec![datum::NIL_FLAG]);

        let parsed = parse_cdc_row_event(row, row_prefix, TEST_VECTOR_COLUMN_ID)
            .expect("parse should succeed")
            .expect("committed put should be parsed");

        assert_eq!(parsed.change.op_type, RowChangeOp::Insert);
        assert_eq!(parsed.change.new_row_value, None);
        assert_eq!(parsed.change.old_row_value, None);
        assert_eq!(parsed.new_vector_payload, None);
        assert_eq!(parsed.old_vector_payload, None);
    }

    #[test]
    fn test_parse_commit_put_is_treated_as_final_row() {
        let row_prefix = b"tprefix";
        let handle = b"handle";
        let key = [row_prefix.as_slice(), handle.as_slice()].concat();
        let value = encode_row_v1_vector_value(&[1.0, 2.0]);
        let mut row = committed_row(
            EventRowOpType::Put,
            &key,
            value.clone(),
            vec![datum::NIL_FLAG],
        );
        row.set_type(EventLogType::Commit);

        let parsed = parse_cdc_row_event(row, row_prefix, TEST_VECTOR_COLUMN_ID)
            .expect("parse should succeed")
            .expect("commit put should be parsed");

        assert_eq!(parsed.change.commit_ts, 88);
        assert_eq!(parsed.change.op_type, RowChangeOp::Insert);
        assert_eq!(parsed.change.row_key, Bytes::from(key));
        assert_eq!(parsed.change.handle_bytes, Bytes::from_static(b"handle"));
        assert_eq!(parsed.change.old_row_value, None);
        assert_eq!(
            parsed.change.new_row_value,
            Some(Bytes::from(value.clone()))
        );
        assert_eq!(
            parsed.new_vector_payload.unwrap().to_vec(),
            expected_payload(&value)
        );
        assert_eq!(parsed.old_vector_payload, None);
    }

    #[test]
    fn test_parse_ignores_non_committed_log_types() {
        for log_type in [
            EventLogType::Unknown,
            EventLogType::Prewrite,
            EventLogType::Rollback,
            EventLogType::Initialized,
        ] {
            let mut row = committed_row(
                EventRowOpType::Put,
                b"tprefixh",
                encode_row_v1_vector_value(&[1.0]),
                Vec::new(),
            );
            row.set_type(log_type);

            let parsed = parse_cdc_row_event(row, b"tprefix", TEST_VECTOR_COLUMN_ID)
                .expect("non-committed events should not hard fail");
            assert!(
                parsed.is_none(),
                "unexpected parse result for {:?}",
                log_type
            );
        }
    }

    fn expected_payload(row_value: &[u8]) -> Vec<u8> {
        spfresh::tikv_row_vector::extract_vector_payload(row_value, TEST_VECTOR_COLUMN_ID)
            .expect("extract payload")
            .expect("payload should exist")
            .to_vec()
    }
}
