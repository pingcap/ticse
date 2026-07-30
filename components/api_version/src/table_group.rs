// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Shared API-v2 Table Group key prefixes and fragment Region boundaries.

use thiserror::Error;

use crate::ApiV2;

/// Prefix marker shared by every Table Group transaction key.
pub const TABLE_GROUP_KEY_MAGIC: &[u8; 2] = b"TG";
/// Key format used by legacy single-Region Table Groups.
pub const LEGACY_TABLE_GROUP_KEY_VERSION: u8 = 1;
/// Key format which orders fragment identity before every key family.
pub const FRAGMENTED_TABLE_GROUP_KEY_VERSION: u8 = 2;

/// Fixed validation failures for a Table Group physical key layout.
#[derive(Clone, Copy, Debug, Error, Eq, PartialEq)]
pub enum TableGroupKeyLayoutError {
    #[error("invalid API-v2 keyspace ID")]
    InvalidKeyspaceId,
    #[error("invalid Table Group ID")]
    InvalidTableGroupId,
    #[error("invalid Table Group fragment count")]
    InvalidFragmentCount,
    #[error("Table Group fragment is outside the configured fragment count")]
    FragmentOutOfRange,
}

/// The physical layout selected by one authoritative Table Group.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TableGroupKeyLayout {
    /// Version-one layout without an encoded fragment field.
    Legacy,
    /// Version-two layout with a zero-based fragment field.
    Fragmented { fragment_id: u32 },
}

/// Validated source of truth for Table Group prefixes and Region ranges.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TableGroupKeyspace {
    keyspace_id: u32,
    table_group_id: u64,
    layout: TableGroupKeyLayout,
}

impl TableGroupKeyspace {
    /// Creates a legacy single-Region layout whose normalized fragment is zero.
    pub fn legacy(keyspace_id: u32, table_group_id: u64) -> Result<Self, TableGroupKeyLayoutError> {
        Self::new(keyspace_id, table_group_id, TableGroupKeyLayout::Legacy)
    }

    /// Creates a version-two layout for one zero-based fragment.
    pub fn fragmented(
        keyspace_id: u32,
        table_group_id: u64,
        fragment_id: u32,
    ) -> Result<Self, TableGroupKeyLayoutError> {
        Self::new(
            keyspace_id,
            table_group_id,
            TableGroupKeyLayout::Fragmented { fragment_id },
        )
    }

    fn new(
        keyspace_id: u32,
        table_group_id: u64,
        layout: TableGroupKeyLayout,
    ) -> Result<Self, TableGroupKeyLayoutError> {
        let prefix = ApiV2::get_txn_keyspace_prefix(keyspace_id);
        if ApiV2::get_u32_keyspace_id_by_key(&prefix) != Some(keyspace_id) {
            return Err(TableGroupKeyLayoutError::InvalidKeyspaceId);
        }
        if table_group_id == 0 {
            return Err(TableGroupKeyLayoutError::InvalidTableGroupId);
        }
        Ok(Self {
            keyspace_id,
            table_group_id,
            layout,
        })
    }

    /// Returns the owning API-v2 keyspace.
    pub fn keyspace_id(self) -> u32 {
        self.keyspace_id
    }

    /// Returns the owning logical Table Group.
    pub fn table_group_id(self) -> u64 {
        self.table_group_id
    }

    /// Returns the selected physical layout.
    pub fn layout(self) -> TableGroupKeyLayout {
        self.layout
    }

    /// Returns zero for a legacy group or the encoded version-two fragment.
    pub fn fragment_id(self) -> u32 {
        match self.layout {
            TableGroupKeyLayout::Legacy => 0,
            TableGroupKeyLayout::Fragmented { fragment_id } => fragment_id,
        }
    }

    /// Returns the prefix common to every key in the logical group.
    pub fn group_prefix(self) -> Vec<u8> {
        let mut prefix = ApiV2::get_txn_keyspace_prefix(self.keyspace_id);
        prefix.extend_from_slice(TABLE_GROUP_KEY_MAGIC);
        prefix.push(match self.layout {
            TableGroupKeyLayout::Legacy => LEGACY_TABLE_GROUP_KEY_VERSION,
            TableGroupKeyLayout::Fragmented { .. } => FRAGMENTED_TABLE_GROUP_KEY_VERSION,
        });
        prefix.extend_from_slice(&self.table_group_id.to_be_bytes());
        prefix
    }

    /// Returns the exact prefix preceding all family and object identity.
    pub fn fragment_prefix(self) -> Vec<u8> {
        let mut prefix = self.group_prefix();
        if let TableGroupKeyLayout::Fragmented { fragment_id } = self.layout {
            prefix.extend_from_slice(&fragment_id.to_be_bytes());
        }
        prefix
    }

    /// Returns the exact raw outer range assigned to this fragment Region.
    ///
    /// Fragment zero starts at the transaction keyspace boundary and the last
    /// fragment ends at the keyspace boundary. Interior boundaries are the
    /// next fragment's physical prefix, so the Regions form one contiguous
    /// full-keyspace chain while every version-two key remains local.
    pub fn fragment_region_range(
        self,
        fragment_count: u32,
    ) -> Result<(Vec<u8>, Vec<u8>), TableGroupKeyLayoutError> {
        match self.layout {
            TableGroupKeyLayout::Legacy => {
                if fragment_count != 1 {
                    return Err(TableGroupKeyLayoutError::InvalidFragmentCount);
                }
                Ok(ApiV2::get_txn_keyspace_range(self.keyspace_id))
            }
            TableGroupKeyLayout::Fragmented { fragment_id } => {
                if fragment_count == 0 {
                    return Err(TableGroupKeyLayoutError::InvalidFragmentCount);
                }
                if fragment_id >= fragment_count {
                    return Err(TableGroupKeyLayoutError::FragmentOutOfRange);
                }
                let keyspace_range = ApiV2::get_txn_keyspace_range(self.keyspace_id);
                let start = if fragment_id == 0 {
                    keyspace_range.0
                } else {
                    self.fragment_prefix()
                };
                let end = if fragment_id + 1 == fragment_count {
                    keyspace_range.1
                } else {
                    Self::fragmented(self.keyspace_id, self.table_group_id, fragment_id + 1)?
                        .fragment_prefix()
                };
                Ok((start, end))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fragmented_prefix_orders_fragment_before_family_bytes() {
        let zero = TableGroupKeyspace::fragmented(7, 11, 0).unwrap();
        let one = TableGroupKeyspace::fragmented(7, 11, 1).unwrap();
        assert!(zero.fragment_prefix() < one.fragment_prefix());
        assert!(zero.fragment_prefix().starts_with(&zero.group_prefix()));
        assert_eq!(zero.fragment_prefix().len(), zero.group_prefix().len() + 4);
    }

    #[test]
    fn fragment_regions_form_one_contiguous_full_keyspace_chain() {
        let keyspace_range = ApiV2::get_txn_keyspace_range(7);
        let ranges = (0..9)
            .map(|fragment_id| {
                TableGroupKeyspace::fragmented(7, 11, fragment_id)
                    .unwrap()
                    .fragment_region_range(9)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        assert_eq!(ranges.first().unwrap().0, keyspace_range.0);
        assert_eq!(ranges.last().unwrap().1, keyspace_range.1);
        for pair in ranges.windows(2) {
            assert_eq!(pair[0].1, pair[1].0);
        }
    }

    #[test]
    fn legacy_range_is_normalized_to_fragment_zero() {
        let legacy = TableGroupKeyspace::legacy(7, 11).unwrap();
        assert_eq!(legacy.fragment_id(), 0);
        assert_eq!(
            legacy.fragment_region_range(1).unwrap(),
            ApiV2::get_txn_keyspace_range(7)
        );
        assert_eq!(
            legacy.fragment_region_range(2),
            Err(TableGroupKeyLayoutError::InvalidFragmentCount)
        );
    }
}
