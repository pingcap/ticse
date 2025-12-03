// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

/// IndexMeta is used to store some meta information of index.
#[repr(u32)]
pub enum IndexMetaItem {
    MaxPartitionId = 0,
    /// Stores a serialized index config blob.
    ///
    /// This is primarily used by external components (e.g. `cloud_worker`
    /// `/vector_load`) to validate that an index is always initialized with the
    /// same dims/metric/options across restarts.
    IndexConfig = 1,
    // MaxInsertHandle = 2,
}
