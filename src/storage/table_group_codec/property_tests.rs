// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

#[cfg(not(debug_assertions))]
use std::{
    sync::{Arc, Barrier},
    time::{Duration, Instant},
};

use proptest::prelude::*;
use txn_types::{Key, TimeStamp};

use super::*;

proptest! {
    #[test]
    fn ordered_integer_and_binary_tuples_round_trip(
        left_int in any::<i64>(),
        right_int in any::<i64>(),
        left_bytes in prop::collection::vec(any::<u8>(), 0..=64),
        right_bytes in prop::collection::vec(any::<u8>(), 0..=64),
    ) {
        let int = ColumnDescriptor::new(1, ColumnType::int(), false).unwrap();
        let left = encode_key_datums(&[int], &[Datum::Int(left_int)]).unwrap();
        let right = encode_key_datums(&[int], &[Datum::Int(right_int)]).unwrap();
        prop_assert_eq!(left.cmp(&right), left_int.cmp(&right_int));
        prop_assert_eq!(
            decode_key_datums_exact(&[int], &left).unwrap(),
            vec![Datum::Int(left_int)]
        );

        let bytes = ColumnDescriptor::new(2, ColumnType::varchar(64).unwrap(), false).unwrap();
        let left = encode_key_datums(&[bytes], &[Datum::Bytes(left_bytes.clone())]).unwrap();
        let right = encode_key_datums(&[bytes], &[Datum::Bytes(right_bytes.clone())]).unwrap();
        prop_assert_eq!(left.cmp(&right), left_bytes.cmp(&right_bytes));
        prop_assert_eq!(
            decode_key_datums_exact(&[bytes], &left).unwrap(),
            vec![Datum::Bytes(left_bytes)]
        );
    }

    #[test]
    fn prefix_successor_contains_every_prefixed_key(
        prefix in prop::collection::vec(any::<u8>(), 1..=64),
        suffix in prop::collection::vec(any::<u8>(), 0..=64),
    ) {
        if prefix.iter().all(|byte| *byte == u8::MAX) {
            prop_assert_eq!(checked_prefix_end(&prefix), Err(Error::PrefixEndOverflow));
        } else {
            let end = checked_prefix_end(&prefix).unwrap();
            let mut member = prefix.clone();
            member.extend_from_slice(&suffix);
            prop_assert!(prefix < end);
            prop_assert!(member < end);
            prop_assert!(end.len() <= prefix.len());
        }
    }

    #[test]
    fn hidden_history_handles_round_trip_and_preserve_tuple_order(
        left in (1_i64..1_000_000, 1_i64..1_000, 1_u64..u64::MAX, 0_u16..=1023),
        right in (1_i64..1_000_000, 1_i64..1_000, 1_u64..u64::MAX, 0_u16..=1023),
    ) {
        let left_handle = RowHandle::hidden_history(
            left.0,
            left.1,
            TimeStamp::new(left.2),
            left.3,
        )
        .unwrap();
        let right_handle = RowHandle::hidden_history(
            right.0,
            right.1,
            TimeStamp::new(right.2),
            right.3,
        )
        .unwrap();
        let left_encoded = encode_row_handle(&[], &left_handle).unwrap();
        let right_encoded = encode_row_handle(&[], &right_handle).unwrap();
        prop_assert_eq!(left_encoded.cmp(&right_encoded), left.cmp(&right));
        prop_assert_eq!(
            decode_row_handle(&[], true, &left_encoded).unwrap(),
            left_handle
        );
        if left != right {
            prop_assert_ne!(left_encoded, right_encoded);
        }
    }

    #[test]
    fn compact_row_values_round_trip_schema_int_text_and_null(
        schema_version in 1_u64..u64::MAX,
        int_value in any::<i64>(),
        text_value in prop::option::of(prop::collection::vec(any::<u8>(), 0..=64)),
    ) {
        let columns = [
            ColumnDescriptor::new(1, ColumnType::int(), false).unwrap(),
            ColumnDescriptor::new(2, ColumnType::varchar(64).unwrap(), true).unwrap(),
        ];
        let values = vec![
            Datum::Int(int_value),
            text_value.map_or(Datum::Null, Datum::Bytes),
        ];
        let encoded = encode_row_value(schema_version, &columns, &values).unwrap();
        prop_assert_eq!(
            decode_row_value(schema_version, &columns, &encoded).unwrap(),
            values
        );
    }
}

#[test]
fn golden_layouts_and_ranges_cover_every_family() {
    let codec = TableGroupKeyCodec::new(7, 11).unwrap();
    let digest = [0x5a; 32];
    let row_handle = encode_key_datums(
        &[ColumnDescriptor::new(1, ColumnType::int(), false).unwrap()],
        &[Datum::Int(9)],
    )
    .unwrap();
    let index_suffix = encode_secondary_index_suffix(
        &[ColumnDescriptor::new(2, ColumnType::varchar(4).unwrap(), false).unwrap()],
        &[Datum::Bytes(b"name".to_vec())],
        &[ColumnDescriptor::new(1, ColumnType::int(), false).unwrap()],
        &RowHandle::clustered(vec![Datum::Int(9)]).unwrap(),
    )
    .unwrap();

    let root = codec.catalog_root_key().unwrap();
    let database = codec.catalog_database_key(u64::MAX).unwrap();
    let table = codec.catalog_table_bundle_key(17).unwrap();
    let operation = codec.catalog_ddl_operation_key(&digest).unwrap();
    let row = codec.row_key(17, u64::MAX, &row_handle).unwrap();
    let index = codec
        .secondary_index_key(17, u64::MAX, 19, &index_suffix)
        .unwrap();

    let common = codec.common_prefix();
    assert_eq!(
        raw(&root),
        [common.as_slice(), &[FAMILY_CATALOG, CATALOG_ROOT]].concat()
    );
    assert_eq!(
        raw(&database),
        [
            common.as_slice(),
            &[FAMILY_CATALOG, CATALOG_DATABASE],
            &u64::MAX.to_be_bytes(),
        ]
        .concat()
    );
    assert_eq!(
        raw(&table),
        [
            common.as_slice(),
            &[FAMILY_CATALOG, CATALOG_TABLE_BUNDLE],
            &17_u64.to_be_bytes(),
        ]
        .concat()
    );
    assert_eq!(
        raw(&operation),
        [
            common.as_slice(),
            &[FAMILY_CATALOG, CATALOG_DDL_OPERATION],
            digest.as_slice(),
        ]
        .concat()
    );

    assert_in_range(&root, &codec.catalog_range().unwrap());
    assert_in_range(&database, &codec.catalog_range().unwrap());
    assert_in_range(&table, &codec.catalog_range().unwrap());
    assert_in_range(&operation, &codec.catalog_range().unwrap());
    assert_in_range(&row, &codec.row_table_range(17, u64::MAX).unwrap());
    assert_in_range(
        &row,
        &codec
            .row_handle_prefix_range(17, u64::MAX, &row_handle)
            .unwrap(),
    );
    assert_in_range(
        &index,
        &codec.secondary_index_range(17, u64::MAX, 19).unwrap(),
    );
    assert_in_range(
        &index,
        &codec
            .secondary_index_value_prefix_range(17, u64::MAX, 19, &index_suffix)
            .unwrap(),
    );
    assert!(!contains(&codec.catalog_range().unwrap(), &row));
    assert!(!contains(
        &codec.row_table_range(17, u64::MAX).unwrap(),
        &index
    ));
}

#[test]
fn fragment_first_layout_is_contiguous_and_keeps_catalog_on_fragment_zero() {
    let codecs = (0..9)
        .map(|fragment_id| TableGroupKeyCodec::for_fragment(7, 11, fragment_id).unwrap())
        .collect::<Vec<_>>();
    let region_ranges = codecs
        .iter()
        .map(|codec| codec.fragment_region_range(9).unwrap())
        .collect::<Vec<_>>();

    for pair in region_ranges.windows(2) {
        assert_eq!(raw(pair[0].end()), raw(pair[1].start()));
    }
    for (fragment_id, codec) in codecs.iter().copied().enumerate() {
        let row = codec.row_key(17, 99, b"row").unwrap();
        let index = codec.secondary_index_key(17, 99, 19, b"index").unwrap();
        let range = &region_ranges[fragment_id];
        assert_in_range(&row, range);
        assert_in_range(&index, range);
        assert_eq!(
            codec.decode_owner(&row).unwrap().fragment_id(),
            fragment_id as u32
        );
        assert_eq!(
            codec.decode_owner(&index).unwrap().fragment_id(),
            fragment_id as u32
        );
        if fragment_id == 0 {
            assert_in_range(&codec.catalog_root_key().unwrap(), range);
        } else {
            assert_eq!(
                codec.catalog_root_key(),
                Err(Error::CatalogFragmentMismatch)
            );
            assert_eq!(codec.catalog_range(), Err(Error::CatalogFragmentMismatch));
        }
    }

    let fragment_zero = codecs[0].row_key(17, 99, b"row").unwrap();
    assert_eq!(
        codecs[1].decode_owner(&fragment_zero),
        Err(Error::FragmentMismatch)
    );
    assert_eq!(
        TableGroupKeyCodec::new(7, 11)
            .unwrap()
            .decode_owner(&fragment_zero),
        Err(Error::KeyLayoutMismatch)
    );
}

#[test]
fn malformed_and_cross_owner_keys_fail_closed() {
    let codec = TableGroupKeyCodec::new(1, 2).unwrap();
    let row = codec.row_key(3, 4, b"handle").unwrap();
    let row_raw = raw(&row);
    let fixed_length = row_raw.len() - b"handle".len();
    for length in 0..=fixed_length {
        codec
            .decode_owner(&Key::from_raw(&row_raw[..length]))
            .unwrap_err();
    }
    for length in fixed_length + 1..=row_raw.len() {
        codec
            .decode_owner(&Key::from_raw(&row_raw[..length]))
            .unwrap();
    }

    let mut wrong_magic = row_raw.clone();
    wrong_magic[KEYSPACE_PREFIX_LEN] ^= 1;
    assert_eq!(
        codec.decode_owner(&Key::from_raw(&wrong_magic)),
        Err(Error::MagicMismatch)
    );
    let mut wrong_version = row_raw.clone();
    wrong_version[KEYSPACE_PREFIX_LEN + MAGIC.len()] = FRAGMENTED_FORMAT_VERSION + 1;
    assert_eq!(
        codec.decode_owner(&Key::from_raw(&wrong_version)),
        Err(Error::UnsupportedVersion)
    );
    let mut zero_group = row_raw.clone();
    let group_offset = KEYSPACE_PREFIX_LEN + MAGIC.len() + 1;
    zero_group[group_offset..group_offset + 8].fill(0);
    assert_eq!(
        codec.decode_owner(&Key::from_raw(&zero_group)),
        Err(Error::ZeroTableGroupId)
    );
    assert_eq!(
        TableGroupKeyCodec::new(2, 2).unwrap().decode_owner(&row),
        Err(Error::KeyspaceMismatch)
    );
    assert_eq!(
        TableGroupKeyCodec::new(1, 3).unwrap().decode_owner(&row),
        Err(Error::TableGroupMismatch)
    );

    let mut unknown_catalog = codec.family_prefix(FAMILY_CATALOG);
    unknown_catalog.push(0xff);
    assert_eq!(
        codec.decode_owner(&Key::from_raw(&unknown_catalog)),
        Err(Error::UnknownCatalogSubtype)
    );
    let empty_row = codec.row_prefix(3, 4).unwrap();
    assert_eq!(
        codec.decode_owner(&Key::from_raw(&empty_row)),
        Err(Error::EmptyPayload)
    );
}

#[test]
fn diagnostics_redact_values_keys_and_identities() {
    let secret = b"secret-value-937";
    let datum = Datum::Bytes(secret.to_vec());
    assert!(!format!("{datum:?}").contains("secret"));
    let handle = RowHandle::clustered(vec![datum]).unwrap();
    assert!(!format!("{handle:?}").contains("secret"));

    let codec = TableGroupKeyCodec::new(937, 937).unwrap();
    assert!(!format!("{codec:?}").contains("937"));
    let key = codec.row_key(937, 937, secret).unwrap();
    let owner = codec.decode_owner(&key).unwrap();
    let diagnostics = format!("{owner:?}");
    assert!(!diagnostics.contains("secret"));
    assert!(!diagnostics.contains("937"));
    assert!(!format!("{:?}", codec.group_range().unwrap()).contains("937"));

    for error in all_errors() {
        let diagnostics = format!("{error:?}: {error}");
        assert!(!diagnostics.contains("secret"));
        assert!(!diagnostics.contains("937"));
    }
}

#[test]
#[cfg(not(debug_assertions))]
fn largest_tpcc_key_encode_and_owner_decode_meet_sixteen_caller_p99() {
    const CALLERS: usize = 16;
    const WARMUP_CALLS_PER_CALLER: usize = 128;
    const MEASURED_CALLS_PER_CALLER: usize = 2_000;

    let codec = TableGroupKeyCodec::new(0x00ff_ffff, u64::MAX).unwrap();
    let index_columns = [
        ColumnDescriptor::new(1, ColumnType::int(), false).unwrap(),
        ColumnDescriptor::new(2, ColumnType::int(), false).unwrap(),
        ColumnDescriptor::new(3, ColumnType::varchar(16).unwrap(), false).unwrap(),
        ColumnDescriptor::new(4, ColumnType::varchar(16).unwrap(), false).unwrap(),
    ];
    let primary_columns = [
        ColumnDescriptor::new(1, ColumnType::int(), false).unwrap(),
        ColumnDescriptor::new(2, ColumnType::int(), false).unwrap(),
        ColumnDescriptor::new(5, ColumnType::int(), false).unwrap(),
    ];
    let suffix = Arc::new(
        encode_secondary_index_suffix(
            &index_columns,
            &[
                Datum::Int(i64::MAX),
                Datum::Int(i64::MAX),
                Datum::Bytes(vec![b'z'; 16]),
                Datum::Bytes(vec![b'z'; 16]),
            ],
            &primary_columns,
            &RowHandle::clustered(vec![
                Datum::Int(i64::MAX),
                Datum::Int(i64::MAX),
                Datum::Int(i64::MAX),
            ])
            .unwrap(),
        )
        .unwrap(),
    );
    let barrier = Arc::new(Barrier::new(CALLERS));
    let handles = (0..CALLERS)
        .map(|_| {
            let barrier = barrier.clone();
            let suffix = suffix.clone();
            std::thread::spawn(move || {
                for _ in 0..WARMUP_CALLS_PER_CALLER {
                    let key = codec
                        .secondary_index_key(u64::MAX, u64::MAX, u64::MAX, &suffix)
                        .unwrap();
                    assert_eq!(
                        codec.decode_owner(&key).unwrap().kind().encoded_payload(),
                        Some(suffix.as_slice())
                    );
                }
                barrier.wait();
                let mut latencies = Vec::with_capacity(MEASURED_CALLS_PER_CALLER);
                for _ in 0..MEASURED_CALLS_PER_CALLER {
                    let started = Instant::now();
                    let key = codec
                        .secondary_index_key(u64::MAX, u64::MAX, u64::MAX, &suffix)
                        .unwrap();
                    let owner = codec.decode_owner(&key).unwrap();
                    let elapsed = started.elapsed();
                    assert_eq!(owner.kind().encoded_payload(), Some(suffix.as_slice()));
                    latencies.push(elapsed);
                }
                latencies
            })
        })
        .collect::<Vec<_>>();
    assert_eq!(handles.len(), CALLERS);

    let mut latencies = Vec::with_capacity(CALLERS * MEASURED_CALLS_PER_CALLER);
    for handle in handles {
        latencies.extend(handle.join().unwrap());
    }
    latencies.sort_unstable();
    let p99_index = (latencies.len() * 99).div_ceil(100) - 1;
    eprintln!(
        "largest TPCC key encode plus decode_owner P99 with {CALLERS} callers: {:?}",
        latencies[p99_index]
    );
    assert!(
        latencies[p99_index] <= Duration::from_micros(2),
        "largest TPCC key encode plus decode_owner P99 {:?} exceeds 2us",
        latencies[p99_index]
    );
}

fn raw(key: &Key) -> Vec<u8> {
    key.to_raw().unwrap()
}

fn contains(range: &KeyRange, key: &Key) -> bool {
    raw(range.start()) <= raw(key) && raw(key) < raw(range.end())
}

fn assert_in_range(key: &Key, range: &KeyRange) {
    assert!(contains(range, key));
}

fn all_errors() -> [Error; 40] {
    [
        Error::InvalidKeyspaceId,
        Error::InvalidTableGroupId,
        Error::InvalidFragmentCount,
        Error::InvalidEncodedKey,
        Error::KeyspaceMismatch,
        Error::TableGroupMismatch,
        Error::FragmentMismatch,
        Error::CatalogFragmentMismatch,
        Error::KeyLayoutMismatch,
        Error::MagicMismatch,
        Error::UnsupportedVersion,
        Error::UnknownFamily,
        Error::UnknownCatalogSubtype,
        Error::Truncated,
        Error::ZeroTableGroupId,
        Error::ZeroObjectId,
        Error::TrailingBytes,
        Error::EmptyPayload,
        Error::InvalidRange,
        Error::PrefixEndOverflow,
        Error::EncodedLengthOverflow,
        Error::KeyTooLong,
        Error::InvalidColumnDescriptor,
        Error::DuplicateColumnId,
        Error::ColumnOrder,
        Error::ColumnCountMismatch,
        Error::InvalidSchemaVersion,
        Error::SchemaVersionMismatch,
        Error::NullNotAllowed,
        Error::DatumTypeMismatch,
        Error::DecimalOutOfRange,
        Error::DateTimeOutOfRange,
        Error::TextTooLong,
        Error::MalformedValue,
        Error::UnsupportedValueVersion,
        Error::ValueTooLong,
        Error::NonCanonicalValue,
        Error::InvalidRowHandle,
        Error::CatalogJson,
        Error::CatalogVersionMismatch,
    ]
}
