// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::fmt;

use txn_types::Key;

/// The three durable key families owned by one Table Group.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyFamily {
    Catalog,
    Row,
    SecondaryIndex,
}

/// One fixed catalog-key identity.
#[derive(Clone, Eq, PartialEq)]
pub enum CatalogKey {
    Root,
    Database { object_id: u64 },
    TableBundle { table_id: u64 },
    DdlOperation { operation_digest: [u8; 32] },
}

impl CatalogKey {
    /// Returns the database object ID when this is a database key.
    pub fn database_id(&self) -> Option<u64> {
        match self {
            Self::Database { object_id } => Some(*object_id),
            _ => None,
        }
    }

    /// Returns the table object ID when this is a table-bundle key.
    pub fn table_id(&self) -> Option<u64> {
        match self {
            Self::TableBundle { table_id } => Some(*table_id),
            _ => None,
        }
    }

    /// Returns the fixed operation-token digest when this is an operation key.
    pub fn operation_digest(&self) -> Option<&[u8; 32]> {
        match self {
            Self::DdlOperation { operation_digest } => Some(operation_digest),
            _ => None,
        }
    }
}

impl fmt::Debug for CatalogKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Root => formatter.write_str("Root"),
            Self::Database { .. } => formatter.write_str("Database(<redacted>)"),
            Self::TableBundle { .. } => formatter.write_str("TableBundle(<redacted>)"),
            Self::DdlOperation { .. } => formatter.write_str("DdlOperation(<redacted>)"),
        }
    }
}

/// Family-specific ownership decoded from one complete transaction key.
#[derive(Clone, Eq, PartialEq)]
pub enum KeyOwnerKind {
    Catalog(CatalogKey),
    Row {
        table_id: u64,
        partition_id: u64,
        encoded_handle: Vec<u8>,
    },
    SecondaryIndex {
        table_id: u64,
        partition_id: u64,
        index_id: u64,
        encoded_values_and_handle: Vec<u8>,
    },
}

impl KeyOwnerKind {
    /// Returns the durable family containing this key.
    pub fn family(&self) -> KeyFamily {
        match self {
            Self::Catalog(_) => KeyFamily::Catalog,
            Self::Row { .. } => KeyFamily::Row,
            Self::SecondaryIndex { .. } => KeyFamily::SecondaryIndex,
        }
    }

    /// Returns the table ID for table bundles, rows, and index entries.
    pub fn table_id(&self) -> Option<u64> {
        match self {
            Self::Catalog(CatalogKey::TableBundle { table_id })
            | Self::Row { table_id, .. }
            | Self::SecondaryIndex { table_id, .. } => Some(*table_id),
            _ => None,
        }
    }

    /// Returns the row or index partition ID.
    pub fn partition_id(&self) -> Option<u64> {
        match self {
            Self::Row { partition_id, .. } | Self::SecondaryIndex { partition_id, .. } => {
                Some(*partition_id)
            }
            Self::Catalog(_) => None,
        }
    }

    /// Returns the secondary-index ID for an index entry.
    pub fn index_id(&self) -> Option<u64> {
        match self {
            Self::SecondaryIndex { index_id, .. } => Some(*index_id),
            _ => None,
        }
    }

    /// Returns the fixed catalog identity for a catalog key.
    pub fn catalog_key(&self) -> Option<&CatalogKey> {
        match self {
            Self::Catalog(key) => Some(key),
            _ => None,
        }
    }

    /// Returns the validated opaque row-handle or index-values-plus-handle
    /// suffix.
    pub fn encoded_payload(&self) -> Option<&[u8]> {
        match self {
            Self::Row { encoded_handle, .. } => Some(encoded_handle),
            Self::SecondaryIndex {
                encoded_values_and_handle,
                ..
            } => Some(encoded_values_and_handle),
            Self::Catalog(_) => None,
        }
    }
}

impl fmt::Debug for KeyOwnerKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Catalog(key) => formatter.debug_tuple("Catalog").field(key).finish(),
            Self::Row { encoded_handle, .. } => formatter
                .debug_struct("Row")
                .field("identity", &"<redacted>")
                .field("encoded_handle", &"<redacted>")
                .field("encoded_handle_len", &encoded_handle.len())
                .finish(),
            Self::SecondaryIndex {
                encoded_values_and_handle,
                ..
            } => formatter
                .debug_struct("SecondaryIndex")
                .field("identity", &"<redacted>")
                .field("encoded_values_and_handle", &"<redacted>")
                .field(
                    "encoded_values_and_handle_len",
                    &encoded_values_and_handle.len(),
                )
                .finish(),
        }
    }
}

/// Complete ownership of one Table Group key.
#[derive(Clone, Eq, PartialEq)]
pub struct KeyOwner {
    keyspace_id: u32,
    table_group_id: u64,
    fragment_id: u32,
    kind: KeyOwnerKind,
}

impl KeyOwner {
    pub(super) fn new(
        keyspace_id: u32,
        table_group_id: u64,
        fragment_id: u32,
        kind: KeyOwnerKind,
    ) -> Self {
        Self {
            keyspace_id,
            table_group_id,
            fragment_id,
            kind,
        }
    }

    /// Returns the ApiV2 keyspace ID decoded from the key.
    pub fn keyspace_id(&self) -> u32 {
        self.keyspace_id
    }

    /// Returns the positive Table Group ID decoded from the key.
    pub fn table_group_id(&self) -> u64 {
        self.table_group_id
    }

    /// Returns the zero-based fragment decoded from the key.
    ///
    /// Legacy single-Region keys are normalized to fragment zero.
    pub fn fragment_id(&self) -> u32 {
        self.fragment_id
    }

    /// Returns the decoded durable key family.
    pub fn family(&self) -> KeyFamily {
        self.kind.family()
    }

    /// Returns the complete family-specific ownership identity.
    pub fn kind(&self) -> &KeyOwnerKind {
        &self.kind
    }

    /// Consumes the owner and returns its checked family-specific identity.
    pub fn into_kind(self) -> KeyOwnerKind {
        self.kind
    }
}

impl fmt::Debug for KeyOwner {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KeyOwner")
            .field("identity", &"<redacted>")
            .field("kind", &self.kind)
            .finish()
    }
}

/// One non-empty raw-prefix range converted to transaction keys.
#[derive(Clone, Eq, PartialEq)]
pub struct KeyRange {
    start: Key,
    end: Key,
}

impl KeyRange {
    pub(super) fn new(start: Key, end: Key) -> Self {
        Self { start, end }
    }

    /// Returns the inclusive start transaction key.
    pub fn start(&self) -> &Key {
        &self.start
    }

    /// Returns the exclusive end transaction key.
    pub fn end(&self) -> &Key {
        &self.end
    }

    /// Consumes the range into inclusive-start and exclusive-end bounds.
    pub fn into_bounds(self) -> (Key, Key) {
        (self.start, self.end)
    }
}

impl fmt::Debug for KeyRange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KeyRange")
            .field("start", &"<redacted>")
            .field("end", &"<redacted>")
            .finish()
    }
}
