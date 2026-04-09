// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

/// `IndexMetaItem` identifies per-index metadata records stored in the KV
/// space under the index prefix.
///
/// The numeric IDs are persisted directly in TiKV key suffixes, so the enum is
/// append-only. We keep the retired `2` slot unused rather than reusing it,
/// which is the most stable choice across mixed-version deployments.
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
    /// Stores the latest base-table commit timestamp applied to the index.
    AppliedBaseTs = 3,
    /// Stores the incremental CDC lifecycle state for the index.
    IndexState = 4,
    /// Stores the current incremental CDC owner lease.
    IncrementalOwnerLease = 5,
}
