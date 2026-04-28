// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use prometheus_static_metric::*;

make_auto_flush_static_metric! {
    pub label_enum GcKeyMode {
        // The enum 'txn' contains both TiDB and TxnKV scenarios statistics,
        // as they have the same storage format, and use the same GC procedures.
        txn,
        raw,
    }

    pub label_enum GcKeysCF {
        default,
        lock,
        write,
    }

    pub label_enum GcKeysDetail {
        processed_keys,
        get,
        next,
        prev,
        seek,
        seek_for_prev,
        over_seek_bound,
        next_tombstone,
        prev_tombstone,
        seek_tombstone,
        seek_for_prev_tombstone,
        raw_value_tombstone,
        next_merged_next,
        seek_merged_next,
        next_merged_next_version,
        seek_merged_next_version,
        next_invisible_version,
        seek_invisible_version,
        next_merge_child_next,
        seek_merge_child_next,
        next_merge_child_next_version,
        seek_merge_child_next_version,
        next_leaf_next,
        seek_leaf_next,
        next_leaf_next_version,
        seek_leaf_next_version,
        next_table_next,
        seek_table_next,
        next_memtable_next,
        seek_memtable_next,
        next_txn_file_next,
        seek_txn_file_next,
        next_concat_table_switch,
        seek_concat_table_switch,
    }

    pub struct GcKeysCounterVec: LocalIntCounter {
        "key_mode" => GcKeyMode,
        "cf" => GcKeysCF,
        "tag" => GcKeysDetail,
    }
}
