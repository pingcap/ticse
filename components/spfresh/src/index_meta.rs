// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

/// `IndexMetaItem` identifies per-index metadata records stored in the KV
/// space under the index prefix.
#[repr(u32)]
pub enum IndexMetaItem {
    /// Stores the max allocated partition ID for this index.
    MaxPartitionId = 0,
    /// Stores a serialized index config blob.
    ///
    /// This is primarily used by external components (e.g. `cloud_worker`
    /// `/vector_load`) to validate that an index is always initialized with the
    /// same dims/metric/options across restarts.
    IndexConfig = 1,
    // MaxInsertHandle = 2,
}
