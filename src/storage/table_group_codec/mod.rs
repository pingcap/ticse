// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Canonical versioned keys for one unsplittable Table Group.
//!
//! This is the only module that constructs or ownership-decodes U6 catalog,
//! row, and secondary-index keys. Callers provide typed payload encodings but
//! never parse the common prefix or fixed object identifiers themselves.

mod catalog;
mod error;
mod types;
mod value;

#[cfg(test)]
mod property_tests;

use std::fmt;

use api_version::{
    ApiV2,
    api_v2::KEYSPACE_PREFIX_LEN,
    table_group::{
        FRAGMENTED_TABLE_GROUP_KEY_VERSION, LEGACY_TABLE_GROUP_KEY_VERSION, TABLE_GROUP_KEY_MAGIC,
        TableGroupKeyLayout, TableGroupKeyLayoutError, TableGroupKeyspace,
    },
};
use txn_types::Key;

pub use self::{
    catalog::{
        CatalogRecord, MAX_CATALOG_RECORD_BYTES, decode_catalog_record, encode_catalog_record,
        public_catalog_manifest_digest,
    },
    error::{Error, Result},
    types::{CatalogKey, KeyFamily, KeyOwner, KeyOwnerKind, KeyRange},
    value::{
        ColumnDescriptor, ColumnType, ColumnTypeTag, Datum, MAX_ROW_VALUE_BYTES, RowHandle,
        compare_key_datums, decode_index_value, decode_key_datums_exact, decode_key_datums_prefix,
        decode_row_handle, decode_row_value, decode_secondary_index_suffix, encode_index_value,
        encode_key_datums, encode_row_handle, encode_row_value, encode_secondary_index_suffix,
    },
};

const MAGIC: &[u8; 2] = TABLE_GROUP_KEY_MAGIC;
const FORMAT_VERSION: u8 = LEGACY_TABLE_GROUP_KEY_VERSION;
const FRAGMENTED_FORMAT_VERSION: u8 = FRAGMENTED_TABLE_GROUP_KEY_VERSION;
const FAMILY_CATALOG: u8 = 0x00;
const FAMILY_ROW: u8 = 0x10;
const FAMILY_SECONDARY_INDEX: u8 = 0x20;
const CATALOG_ROOT: u8 = 0x00;
const CATALOG_DATABASE: u8 = 0x01;
const CATALOG_TABLE_BUNDLE: u8 = 0x02;
const CATALOG_DDL_OPERATION: u8 = 0x03;
const ROW_FIXED_PAYLOAD_LEN: usize = 8 + 8;
const INDEX_FIXED_PAYLOAD_LEN: usize = 8 + 8 + 8;

/// The format-wide upper bound for one raw outer transaction key.
pub const MAX_RAW_KEY_BYTES: usize = 8 * 1024;
const MAX_ENCODED_KEY_BYTES: usize = (MAX_RAW_KEY_BYTES / 8 + 1) * 9;

/// Stateless codec bound to one ApiV2 keyspace, Table Group, and key layout.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct TableGroupKeyCodec {
    keyspace: TableGroupKeyspace,
}

impl TableGroupKeyCodec {
    /// Creates a codec only when the keyspace round-trips through ApiV2 and
    /// the Table Group ID is positive.
    pub fn new(keyspace_id: u32, table_group_id: u64) -> Result<Self> {
        let keyspace =
            TableGroupKeyspace::legacy(keyspace_id, table_group_id).map_err(map_layout_error)?;
        Ok(Self { keyspace })
    }

    /// Creates a version-two codec for one zero-based fragment.
    ///
    /// Fragment identity is encoded before family, table, partition, and index
    /// identity, which keeps every family for one fragment in one contiguous
    /// Region range.
    pub fn for_fragment(keyspace_id: u32, table_group_id: u64, fragment_id: u32) -> Result<Self> {
        let keyspace = TableGroupKeyspace::fragmented(keyspace_id, table_group_id, fragment_id)
            .map_err(map_layout_error)?;
        Ok(Self { keyspace })
    }

    pub fn keyspace_id(self) -> u32 {
        self.keyspace.keyspace_id()
    }

    pub fn table_group_id(self) -> u64 {
        self.keyspace.table_group_id()
    }

    /// Returns zero for a legacy group or the encoded version-two fragment.
    pub fn fragment_id(self) -> u32 {
        self.keyspace.fragment_id()
    }

    /// Returns whether this codec emits the fragment-first version-two format.
    pub fn is_fragmented(self) -> bool {
        matches!(
            self.keyspace.layout(),
            TableGroupKeyLayout::Fragmented { .. }
        )
    }

    /// Returns the key for the singleton catalog root.
    pub fn catalog_root_key(self) -> Result<Key> {
        self.ensure_catalog_fragment()?;
        let mut raw = self.family_prefix(FAMILY_CATALOG);
        raw.push(CATALOG_ROOT);
        finish_key(raw)
    }

    /// Returns the key for one positive database object ID.
    pub fn catalog_database_key(self, database_id: u64) -> Result<Key> {
        self.ensure_catalog_fragment()?;
        require_object_id(database_id)?;
        let mut raw = self.family_prefix(FAMILY_CATALOG);
        raw.push(CATALOG_DATABASE);
        raw.extend_from_slice(&database_id.to_be_bytes());
        finish_key(raw)
    }

    /// Returns the key for one atomic table-and-index bundle.
    pub fn catalog_table_bundle_key(self, table_id: u64) -> Result<Key> {
        self.ensure_catalog_fragment()?;
        require_object_id(table_id)?;
        let mut raw = self.family_prefix(FAMILY_CATALOG);
        raw.push(CATALOG_TABLE_BUNDLE);
        raw.extend_from_slice(&table_id.to_be_bytes());
        finish_key(raw)
    }

    /// Returns the key for one fixed operation-token digest.
    pub fn catalog_ddl_operation_key(self, operation_digest: &[u8; 32]) -> Result<Key> {
        self.ensure_catalog_fragment()?;
        let mut raw = self.family_prefix(FAMILY_CATALOG);
        raw.push(CATALOG_DDL_OPERATION);
        raw.extend_from_slice(operation_digest);
        finish_key(raw)
    }

    /// Returns one row key from a positive table ID and non-empty typed handle.
    pub fn row_key(self, table_id: u64, partition_id: u64, encoded_handle: &[u8]) -> Result<Key> {
        require_object_id(table_id)?;
        require_payload(encoded_handle)?;
        let mut raw = self.row_prefix(table_id, partition_id)?;
        extend_checked(&mut raw, encoded_handle)?;
        finish_key(raw)
    }

    /// Returns one secondary-index key from positive table/index IDs and a
    /// non-empty typed index-values-plus-complete-handle suffix.
    pub fn secondary_index_key(
        self,
        table_id: u64,
        partition_id: u64,
        index_id: u64,
        encoded_values_and_handle: &[u8],
    ) -> Result<Key> {
        require_object_id(table_id)?;
        require_object_id(index_id)?;
        require_payload(encoded_values_and_handle)?;
        let mut raw = self.secondary_index_prefix(table_id, partition_id, index_id)?;
        extend_checked(&mut raw, encoded_values_and_handle)?;
        finish_key(raw)
    }

    /// Covers every key for this logical Table Group and physical format.
    ///
    /// A fragmented codec returns the range shared by all of its fragments.
    /// Use [`Self::fragment_range`] for a single Region-local key range.
    pub fn group_range(self) -> Result<KeyRange> {
        prefix_range(self.keyspace.group_prefix())
    }

    /// Covers every catalog, row, and index key for this exact fragment.
    pub fn fragment_range(self) -> Result<KeyRange> {
        prefix_range(self.common_prefix())
    }

    /// Returns the full raw transaction-key range assigned to this fragment's
    /// Region in a contiguous `fragment_count`-Region chain.
    pub fn fragment_region_range(self, fragment_count: u32) -> Result<KeyRange> {
        let (start, end) = self
            .keyspace
            .fragment_region_range(fragment_count)
            .map_err(map_layout_error)?;
        Ok(KeyRange::new(Key::from_raw(&start), Key::from_raw(&end)))
    }

    /// Covers every catalog record for this exact Table Group.
    pub fn catalog_range(self) -> Result<KeyRange> {
        self.ensure_catalog_fragment()?;
        prefix_range(self.family_prefix(FAMILY_CATALOG))
    }

    /// Covers every row for one table or table partition.
    pub fn row_table_range(self, table_id: u64, partition_id: u64) -> Result<KeyRange> {
        prefix_range(self.row_prefix(table_id, partition_id)?)
    }

    /// Covers rows sharing one non-empty typed handle prefix, such as a
    /// warehouse or district prefix.
    pub fn row_handle_prefix_range(
        self,
        table_id: u64,
        partition_id: u64,
        encoded_handle_prefix: &[u8],
    ) -> Result<KeyRange> {
        require_payload(encoded_handle_prefix)?;
        let mut prefix = self.row_prefix(table_id, partition_id)?;
        extend_checked(&mut prefix, encoded_handle_prefix)?;
        prefix_range(prefix)
    }

    /// Covers rows between two non-empty typed handle prefixes. The start is
    /// inclusive and the end is exclusive, so a clustered-handle window can
    /// be scanned without constructing Table Group key prefixes outside this
    /// codec.
    pub fn row_handle_range(
        self,
        table_id: u64,
        partition_id: u64,
        encoded_start_handle: &[u8],
        encoded_end_handle: &[u8],
    ) -> Result<KeyRange> {
        require_payload(encoded_start_handle)?;
        require_payload(encoded_end_handle)?;
        let mut start = self.row_prefix(table_id, partition_id)?;
        let mut end = start.clone();
        extend_checked(&mut start, encoded_start_handle)?;
        extend_checked(&mut end, encoded_end_handle)?;
        if start >= end {
            return Err(Error::InvalidRange);
        }
        Ok(KeyRange::new(Key::from_raw(&start), Key::from_raw(&end)))
    }

    /// Covers rows whose clustered handle begins with one warehouse ID.
    pub fn row_warehouse_range(
        self,
        table_id: u64,
        partition_id: u64,
        warehouse_column: ColumnDescriptor,
        warehouse_id: i64,
    ) -> Result<KeyRange> {
        let prefix = encode_key_datums(&[warehouse_column], &[Datum::Int(warehouse_id)])?;
        self.row_handle_prefix_range(table_id, partition_id, &prefix)
    }

    /// Covers rows whose clustered handle begins with one warehouse/district
    /// pair in that order.
    pub fn row_district_range(
        self,
        table_id: u64,
        partition_id: u64,
        warehouse_column: ColumnDescriptor,
        district_column: ColumnDescriptor,
        warehouse_id: i64,
        district_id: i64,
    ) -> Result<KeyRange> {
        let prefix = encode_key_datums(
            &[warehouse_column, district_column],
            &[Datum::Int(warehouse_id), Datum::Int(district_id)],
        )?;
        self.row_handle_prefix_range(table_id, partition_id, &prefix)
    }

    /// Covers every entry for one secondary index.
    pub fn secondary_index_range(
        self,
        table_id: u64,
        partition_id: u64,
        index_id: u64,
    ) -> Result<KeyRange> {
        prefix_range(self.secondary_index_prefix(table_id, partition_id, index_id)?)
    }

    /// Covers index entries sharing one non-empty typed index-value prefix.
    pub fn secondary_index_value_prefix_range(
        self,
        table_id: u64,
        partition_id: u64,
        index_id: u64,
        encoded_value_prefix: &[u8],
    ) -> Result<KeyRange> {
        require_payload(encoded_value_prefix)?;
        let mut prefix = self.secondary_index_prefix(table_id, partition_id, index_id)?;
        extend_checked(&mut prefix, encoded_value_prefix)?;
        prefix_range(prefix)
    }

    /// Decodes and validates complete ownership for one transaction key.
    ///
    /// This is the sole reverse path for the legacy and fragment-first formats.
    /// Variable row and index payloads remain opaque until descriptor-aware
    /// decoding.
    pub fn decode_owner(self, key: &Key) -> Result<KeyOwner> {
        if key.as_encoded().len() > MAX_ENCODED_KEY_BYTES {
            return Err(Error::KeyTooLong);
        }
        let raw = key.to_raw().map_err(|_| Error::InvalidEncodedKey)?;
        if raw.len() > MAX_RAW_KEY_BYTES {
            return Err(Error::KeyTooLong);
        }
        let keyspace_id =
            ApiV2::get_u32_keyspace_id_by_key(&raw).ok_or(Error::InvalidEncodedKey)?;
        if keyspace_id != self.keyspace_id() {
            return Err(Error::KeyspaceMismatch);
        }

        let mut cursor = Cursor::new(&raw[KEYSPACE_PREFIX_LEN..]);
        if cursor.take(MAGIC.len())? != MAGIC {
            return Err(Error::MagicMismatch);
        }
        let version = cursor.take_u8()?;
        let table_group_id = cursor.take_u64()?;
        if table_group_id == 0 {
            return Err(Error::ZeroTableGroupId);
        }
        if table_group_id != self.table_group_id() {
            return Err(Error::TableGroupMismatch);
        }

        let fragment_id = match (version, self.keyspace.layout()) {
            (FORMAT_VERSION, TableGroupKeyLayout::Legacy) => 0,
            (
                FRAGMENTED_FORMAT_VERSION,
                TableGroupKeyLayout::Fragmented {
                    fragment_id: expected,
                },
            ) => {
                let actual = cursor.take_u32()?;
                if actual != expected {
                    return Err(Error::FragmentMismatch);
                }
                actual
            }
            (FORMAT_VERSION | FRAGMENTED_FORMAT_VERSION, _) => {
                return Err(Error::KeyLayoutMismatch);
            }
            _ => return Err(Error::UnsupportedVersion),
        };

        let kind = match cursor.take_u8()? {
            FAMILY_CATALOG => {
                if fragment_id != 0 {
                    return Err(Error::CatalogFragmentMismatch);
                }
                decode_catalog(&mut cursor)?
            }
            FAMILY_ROW => decode_row(&mut cursor)?,
            FAMILY_SECONDARY_INDEX => decode_secondary_index(&mut cursor)?,
            _ => return Err(Error::UnknownFamily),
        };
        Ok(KeyOwner::new(
            keyspace_id,
            table_group_id,
            fragment_id,
            kind,
        ))
    }

    fn common_prefix(self) -> Vec<u8> {
        self.keyspace.fragment_prefix()
    }

    fn family_prefix(self, family: u8) -> Vec<u8> {
        let mut raw = self.common_prefix();
        raw.push(family);
        raw
    }

    fn row_prefix(self, table_id: u64, partition_id: u64) -> Result<Vec<u8>> {
        require_object_id(table_id)?;
        let mut raw = self.family_prefix(FAMILY_ROW);
        raw.reserve(ROW_FIXED_PAYLOAD_LEN);
        raw.extend_from_slice(&table_id.to_be_bytes());
        raw.extend_from_slice(&partition_id.to_be_bytes());
        Ok(raw)
    }

    fn secondary_index_prefix(
        self,
        table_id: u64,
        partition_id: u64,
        index_id: u64,
    ) -> Result<Vec<u8>> {
        require_object_id(table_id)?;
        require_object_id(index_id)?;
        let mut raw = self.family_prefix(FAMILY_SECONDARY_INDEX);
        raw.reserve(INDEX_FIXED_PAYLOAD_LEN);
        raw.extend_from_slice(&table_id.to_be_bytes());
        raw.extend_from_slice(&partition_id.to_be_bytes());
        raw.extend_from_slice(&index_id.to_be_bytes());
        Ok(raw)
    }

    fn ensure_catalog_fragment(self) -> Result<()> {
        if self.fragment_id() != 0 {
            return Err(Error::CatalogFragmentMismatch);
        }
        Ok(())
    }
}

impl fmt::Debug for TableGroupKeyCodec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TableGroupKeyCodec")
            .field("identity", &"<redacted>")
            .finish()
    }
}

fn decode_catalog(cursor: &mut Cursor<'_>) -> Result<KeyOwnerKind> {
    let key = match cursor.take_u8()? {
        CATALOG_ROOT => CatalogKey::Root,
        CATALOG_DATABASE => {
            let object_id = cursor.take_u64()?;
            require_object_id(object_id)?;
            CatalogKey::Database { object_id }
        }
        CATALOG_TABLE_BUNDLE => {
            let table_id = cursor.take_u64()?;
            require_object_id(table_id)?;
            CatalogKey::TableBundle { table_id }
        }
        CATALOG_DDL_OPERATION => {
            let mut operation_digest = [0; 32];
            operation_digest.copy_from_slice(cursor.take(32)?);
            CatalogKey::DdlOperation { operation_digest }
        }
        _ => return Err(Error::UnknownCatalogSubtype),
    };
    if !cursor.is_empty() {
        return Err(Error::TrailingBytes);
    }
    Ok(KeyOwnerKind::Catalog(key))
}

fn decode_row(cursor: &mut Cursor<'_>) -> Result<KeyOwnerKind> {
    let table_id = cursor.take_u64()?;
    require_object_id(table_id)?;
    let partition_id = cursor.take_u64()?;
    let encoded_handle = cursor.take_remaining();
    require_payload(&encoded_handle)?;
    Ok(KeyOwnerKind::Row {
        table_id,
        partition_id,
        encoded_handle,
    })
}

fn decode_secondary_index(cursor: &mut Cursor<'_>) -> Result<KeyOwnerKind> {
    let table_id = cursor.take_u64()?;
    require_object_id(table_id)?;
    let partition_id = cursor.take_u64()?;
    let index_id = cursor.take_u64()?;
    require_object_id(index_id)?;
    let encoded_values_and_handle = cursor.take_remaining();
    require_payload(&encoded_values_and_handle)?;
    Ok(KeyOwnerKind::SecondaryIndex {
        table_id,
        partition_id,
        index_id,
        encoded_values_and_handle,
    })
}

fn finish_key(raw: Vec<u8>) -> Result<Key> {
    if raw.len() > MAX_RAW_KEY_BYTES {
        return Err(Error::KeyTooLong);
    }
    Ok(Key::from_raw(&raw))
}

fn prefix_range(prefix: Vec<u8>) -> Result<KeyRange> {
    if prefix.len() > MAX_RAW_KEY_BYTES {
        return Err(Error::KeyTooLong);
    }
    let end = checked_prefix_end(&prefix)?;
    Ok(KeyRange::new(Key::from_raw(&prefix), Key::from_raw(&end)))
}

/// Returns the shortest exclusive lexicographic end for one non-empty prefix.
pub fn checked_prefix_end(prefix: &[u8]) -> Result<Vec<u8>> {
    if prefix.len() > MAX_RAW_KEY_BYTES {
        return Err(Error::KeyTooLong);
    }
    let mut end = prefix.to_vec();
    let Some(index) = end.iter().rposition(|byte| *byte != u8::MAX) else {
        return Err(Error::PrefixEndOverflow);
    };
    end[index] += 1;
    end.truncate(index + 1);
    Ok(end)
}

fn require_object_id(object_id: u64) -> Result<()> {
    if object_id == 0 {
        return Err(Error::ZeroObjectId);
    }
    Ok(())
}

fn require_payload(payload: &[u8]) -> Result<()> {
    if payload.is_empty() {
        return Err(Error::EmptyPayload);
    }
    Ok(())
}

fn extend_checked(target: &mut Vec<u8>, suffix: &[u8]) -> Result<()> {
    let length = target
        .len()
        .checked_add(suffix.len())
        .ok_or(Error::EncodedLengthOverflow)?;
    if length > MAX_RAW_KEY_BYTES {
        return Err(Error::KeyTooLong);
    }
    target.extend_from_slice(suffix);
    Ok(())
}

fn map_layout_error(error: TableGroupKeyLayoutError) -> Error {
    match error {
        TableGroupKeyLayoutError::InvalidKeyspaceId => Error::InvalidKeyspaceId,
        TableGroupKeyLayoutError::InvalidTableGroupId => Error::InvalidTableGroupId,
        TableGroupKeyLayoutError::InvalidFragmentCount
        | TableGroupKeyLayoutError::FragmentOutOfRange => Error::InvalidFragmentCount,
    }
}

struct Cursor<'a> {
    remaining: &'a [u8],
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { remaining: bytes }
    }

    fn take(&mut self, length: usize) -> Result<&'a [u8]> {
        if self.remaining.len() < length {
            return Err(Error::Truncated);
        }
        let (value, remaining) = self.remaining.split_at(length);
        self.remaining = remaining;
        Ok(value)
    }

    fn take_u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn take_u64(&mut self) -> Result<u64> {
        let mut bytes = [0; 8];
        bytes.copy_from_slice(self.take(8)?);
        Ok(u64::from_be_bytes(bytes))
    }

    fn take_u32(&mut self) -> Result<u32> {
        let mut bytes = [0; 4];
        bytes.copy_from_slice(self.take(4)?);
        Ok(u32::from_be_bytes(bytes))
    }

    fn take_remaining(&mut self) -> Vec<u8> {
        let value = self.remaining.to_vec();
        self.remaining = &[];
        value
    }

    fn is_empty(&self) -> bool {
        self.remaining.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw(key: &Key) -> Vec<u8> {
        key.to_raw().unwrap()
    }

    #[test]
    fn canonical_keys_round_trip_complete_ownership() {
        let codec = TableGroupKeyCodec::new(42, 99).unwrap();
        let digest = [7; 32];
        let cases = [
            codec.catalog_root_key().unwrap(),
            codec.catalog_database_key(10).unwrap(),
            codec.catalog_table_bundle_key(20).unwrap(),
            codec.catalog_ddl_operation_key(&digest).unwrap(),
            codec.row_key(20, 0, b"row-handle").unwrap(),
            codec
                .secondary_index_key(20, 0, 30, b"index-values-and-row-handle")
                .unwrap(),
        ];

        for key in &cases {
            let owner = codec.decode_owner(key).unwrap();
            assert_eq!(owner.keyspace_id(), 42);
            assert_eq!(owner.table_group_id(), 99);
            let diagnostics = format!("{owner:?}");
            assert!(!diagnostics.contains("row-handle"));
            assert!(!diagnostics.contains("99"));
        }

        let raw = raw(&cases[0]);
        assert_eq!(&raw[..KEYSPACE_PREFIX_LEN], &[b'x', 0, 0, 42]);
        assert_eq!(&raw[KEYSPACE_PREFIX_LEN..KEYSPACE_PREFIX_LEN + 2], b"TG");
        assert_eq!(raw[KEYSPACE_PREFIX_LEN + 2], FORMAT_VERSION);
    }

    #[test]
    fn catalog_decode_rejects_trailing_and_zero_object_bytes() {
        let codec = TableGroupKeyCodec::new(1, 2).unwrap();
        let mut trailing = raw(&codec.catalog_root_key().unwrap());
        trailing.push(1);
        assert_eq!(
            codec.decode_owner(&Key::from_raw(&trailing)),
            Err(Error::TrailingBytes)
        );

        let mut zero_database = codec.family_prefix(FAMILY_CATALOG);
        zero_database.push(CATALOG_DATABASE);
        zero_database.extend_from_slice(&0_u64.to_be_bytes());
        assert_eq!(
            codec.decode_owner(&Key::from_raw(&zero_database)),
            Err(Error::ZeroObjectId)
        );
    }

    #[test]
    fn foreign_and_unknown_prefixes_fail_closed() {
        let codec = TableGroupKeyCodec::new(1, 2).unwrap();
        let key = codec.row_key(3, 0, b"handle").unwrap();
        assert_eq!(
            TableGroupKeyCodec::new(2, 2).unwrap().decode_owner(&key),
            Err(Error::KeyspaceMismatch)
        );
        assert_eq!(
            TableGroupKeyCodec::new(1, 3).unwrap().decode_owner(&key),
            Err(Error::TableGroupMismatch)
        );

        let mut unknown_family = codec.common_prefix();
        unknown_family.push(0xff);
        assert_eq!(
            codec.decode_owner(&Key::from_raw(&unknown_family)),
            Err(Error::UnknownFamily)
        );
    }

    #[test]
    fn checked_ranges_cover_only_the_complete_prefix() {
        let codec = TableGroupKeyCodec::new(0x00ff_ffff, u64::MAX).unwrap();
        let range = codec.group_range().unwrap();
        assert_eq!(
            format!("{range:?}"),
            "KeyRange { start: \"<redacted>\", end: \"<redacted>\" }"
        );
        let start = raw(range.start());
        let end = raw(range.end());
        assert!(start < end);
        assert!(raw(&codec.catalog_root_key().unwrap()) < end);

        assert_eq!(checked_prefix_end(&[0x12, 0xff]).unwrap(), vec![0x13]);
        assert_eq!(checked_prefix_end(&[0xff]), Err(Error::PrefixEndOverflow));
    }

    #[test]
    fn typed_warehouse_and_district_ranges_cover_only_matching_handles() {
        let codec = TableGroupKeyCodec::new(1, 2).unwrap();
        let warehouse = ColumnDescriptor::new(10, ColumnType::int(), false).unwrap();
        let district = ColumnDescriptor::new(11, ColumnType::int(), false).unwrap();
        let warehouse_range = codec.row_warehouse_range(3, 0, warehouse, 7).unwrap();
        let district_range = codec
            .row_district_range(3, 0, warehouse, district, 7, 4)
            .unwrap();
        let matching = codec
            .row_key(
                3,
                0,
                &encode_key_datums(&[warehouse, district], &[Datum::Int(7), Datum::Int(4)])
                    .unwrap(),
            )
            .unwrap();
        let other_district = codec
            .row_key(
                3,
                0,
                &encode_key_datums(&[warehouse, district], &[Datum::Int(7), Datum::Int(5)])
                    .unwrap(),
            )
            .unwrap();
        let other_warehouse = codec
            .row_key(
                3,
                0,
                &encode_key_datums(&[warehouse, district], &[Datum::Int(8), Datum::Int(4)])
                    .unwrap(),
            )
            .unwrap();

        assert!(&matching >= warehouse_range.start() && &matching < warehouse_range.end());
        assert!(
            &other_district >= warehouse_range.start() && &other_district < warehouse_range.end()
        );
        assert!(&other_warehouse >= warehouse_range.end());
        assert!(&matching >= district_range.start() && &matching < district_range.end());
        assert!(&other_district >= district_range.end());
    }

    #[test]
    fn typed_handle_window_uses_inclusive_start_and_exclusive_end() {
        let codec = TableGroupKeyCodec::new(1, 2).unwrap();
        let warehouse = ColumnDescriptor::new(10, ColumnType::int(), false).unwrap();
        let district = ColumnDescriptor::new(11, ColumnType::int(), false).unwrap();
        let order = ColumnDescriptor::new(12, ColumnType::int(), false).unwrap();
        let line = ColumnDescriptor::new(13, ColumnType::int(), false).unwrap();
        let columns = [warehouse, district, order];
        let encoded = |order_id| {
            encode_key_datums(
                &columns,
                &[Datum::Int(7), Datum::Int(4), Datum::Int(order_id)],
            )
            .unwrap()
        };
        let range = codec
            .row_handle_range(3, 0, &encoded(21), &encoded(41))
            .unwrap();
        let row = |order_id, line_number| {
            let mut handle = encoded(order_id);
            handle.extend_from_slice(
                &encode_key_datums(&[line], &[Datum::Int(line_number)]).unwrap(),
            );
            codec.row_key(3, 0, &handle).unwrap()
        };

        assert!(&row(21, 1) >= range.start());
        assert!(&row(40, 15) < range.end());
        assert!(&row(20, 15) < range.start());
        assert!(&row(41, 1) >= range.end());
        assert_eq!(
            codec.row_handle_range(3, 0, &encoded(41), &encoded(21)),
            Err(Error::InvalidRange)
        );
        assert_eq!(
            codec.row_handle_range(3, 0, &encoded(21), &encoded(21)),
            Err(Error::InvalidRange)
        );
    }

    #[test]
    fn constructors_enforce_identity_payload_and_size_bounds() {
        assert_eq!(
            TableGroupKeyCodec::new(0x0100_0000, 1),
            Err(Error::InvalidKeyspaceId)
        );
        assert_eq!(
            TableGroupKeyCodec::new(1, 0),
            Err(Error::InvalidTableGroupId)
        );
        let codec = TableGroupKeyCodec::new(1, 2).unwrap();
        assert_eq!(codec.row_key(0, 0, b"x"), Err(Error::ZeroObjectId));
        assert_eq!(codec.row_key(3, 0, b""), Err(Error::EmptyPayload));
        assert_eq!(
            codec.row_key(3, 0, &vec![0; MAX_RAW_KEY_BYTES]),
            Err(Error::KeyTooLong)
        );
    }
}
