// Copyright 2026 PingCAP, Inc.

//! Conservative metadata debt for one normal or captured initial flush.
//! Complete pending work, writable generations and checkpoint IO require
//! separate accounting before Full witness admission can accept owner IO.

use std::collections::HashSet;

use bytes::Bytes;
use kvenginepb::{ChangeSet, Properties};
use protobuf::Message;
use tikv_util::box_err;

use crate::{
    Error, NUM_CFS, Result, TXN_FILE_REF,
    flush::{FlushTask, build_initial_flush_metadata},
    is_property_need_flush,
    table::{SnapVersion, memtable::CfTable},
    util::TxnFileRefPropertyHelper,
};

// L0Create has uint64 id (11), uint32 size (6), and two bytes fields (6
// each, before their payload). Its repeated-message wrapper needs at most 6.
const L0_CREATE_WRAPPER_BYTES: u64 = 35;
// ChangeSet shard/id/sequence (3*11), its Flush wrapper (6), Flush version
// and max_ts (2*11), and Properties wrapper (6) need at most 67 bytes. RFStore
// also appends its fixed-width recovery-size property after KVEngine builds the
// quote. Keep one conservative envelope for that property's key/value and
// protobuf framing rather than coupling this crate to RFStore's private key.
const FLUSH_WRAPPER_BYTES: u64 = 256;
// A later RFStore RegionSize::attach adds a 24-byte key and 64-byte value:
// their protobuf fields need 26 + 66 bytes. Creating/growing Properties
// contributes at most two more bytes, growing Snapshot's length prefix at
// most one, and setting shard ID, shard version and sequence to u64::MAX can
// add at most 11 bytes each. Known growth is at most 128 bytes; reserve another
// 128 bytes for minor protocol additions. Update the boundary test in
// test_initial_flush_debt when RFStore adds new fields. Per-memtable
// NormalFlushDebt already reserves a full flush wrapper; this allowance also
// covers a task with no memtable output.
const INITIAL_FLUSH_SCALAR_ALLOWANCE_BYTES: u64 = 256;

/// Conservative metadata size for one captured initial-flush task. This only
/// quotes its own ChangeSet; it does not include worker queues or owner IO.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InitialFlushDebt {
    /// Maximum ChangeSet bytes, including later Raft and recovery-size
    /// metadata.
    pub change_set_bytes: u64,
    /// Maximum inherited and newly created L0 descriptors.
    pub l0_files: u64,
}

impl InitialFlushDebt {
    /// Check a built result while retaining the proven maximum 128-byte late
    /// metadata expansion inside the more conservative 256-byte allowance.
    pub(crate) fn covers_result(&self, encoded_bytes: u64) -> bool {
        encoded_bytes
            .checked_add(128)
            .is_some_and(|bytes| bytes <= self.change_set_bytes)
    }

    /// Include every inherited file, then bound each selected immutable
    /// memtable independently. Missing data or summary evidence is an error.
    pub(crate) fn capture(task: &FlushTask, ignore_columnar_table_load: bool) -> Result<Self> {
        let initial = task
            .initial
            .as_ref()
            .ok_or_else(|| -> Error { box_err!("initial flush debt requires an initial task") })?;
        if !initial.shard_data.unloaded_tbls.is_empty() {
            return Err(box_err!("initial flush debt has unloaded tables"));
        }
        let metadata = build_initial_flush_metadata(
            task,
            initial,
            &HashSet::new(),
            &HashSet::new(),
            ignore_columnar_table_load,
        )?;
        // Serializing the already assembled metadata gives the exact protobuf
        // size, including every variable-length inherited descriptor. There is
        // no DFS access. A serialization failure keeps the quote Unknown.
        let metadata_bytes = metadata
            .write_to_bytes()
            .map_err(|err| -> Error { box_err!("initial flush metadata encode: {}", err) })?
            .len() as u64;
        let mut change_set_bytes = metadata_bytes
            .checked_add(INITIAL_FLUSH_SCALAR_ALLOWANCE_BYTES)
            .ok_or_else(initial_overflow)?;
        let mut l0_files = metadata.get_initial_flush().l0_creates.len() as u64;
        for memtable in &initial.mem_tbls {
            let debt = NormalFlushDebt::capture_immutable(memtable)?;
            change_set_bytes = change_set_bytes
                .checked_add(debt.change_set_bytes)
                .ok_or_else(initial_overflow)?;
            if metadata.get_initial_flush().has_schema_meta()
                && !metadata.get_initial_flush().columnar_table_ids.is_empty()
                && !ignore_columnar_table_load
            {
                // Initial flush also appends one unconverted-L0 ID per new
                // file, unlike a normal flush. Each varint field uses <= 11 B.
                change_set_bytes = change_set_bytes
                    .checked_add(debt.l0_files.checked_mul(11).ok_or_else(initial_overflow)?)
                    .ok_or_else(initial_overflow)?;
            }
            l0_files = l0_files
                .checked_add(debt.l0_files)
                .ok_or_else(initial_overflow)?;
        }
        Ok(Self {
            change_set_bytes,
            l0_files,
        })
    }
}

fn initial_overflow() -> Error {
    box_err!("initial flush metadata debt overflow")
}

/// An upper bound for one normal-flush metadata command. It is neither the SST
/// data size nor an owner IO reservation; WAL copies and complete ShardMeta
/// rewrites still require separate accounting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NormalFlushDebt {
    /// Maximum encoded ChangeSet bytes, including a later Raft sequence.
    pub change_set_bytes: u64,
    /// Maximum created L0 files, including the combined non-WRITE L0.
    pub l0_files: u64,
    /// Upper bound for the filtered, canonically rebuilt Properties message.
    pub properties_bytes: u64,
}

/// Exact metadata footprint observed after one normal-flush worker finishes.
/// This is captured before RFStore appends its bounded recovery-size property.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct NormalFlushResult {
    change_set_bytes: u64,
    l0_files: u64,
    properties_bytes: u64,
}

impl NormalFlushResult {
    pub(crate) fn capture(change: &ChangeSet) -> Result<Self> {
        if !change.has_flush() {
            return Err(box_err!("normal flush result has no Flush command"));
        }
        let properties = change.get_flush().get_properties();
        if properties.keys.len() != properties.values.len() {
            return Err(box_err!(
                "normal flush result has mismatched property key/value counts"
            ));
        }
        let change_set_bytes = change
            .write_to_bytes()
            .map_err(|err| -> Error { box_err!("normal flush result encode: {}", err) })?
            .len() as u64;
        let l0_files = (change.get_flush().get_l0_creates().len() as u64)
            .checked_add(if change.get_flush().has_l0_create() {
                1
            } else {
                0
            })
            .ok_or_else(overflow)?;
        Ok(Self {
            change_set_bytes,
            l0_files,
            properties_bytes: properties_bound(properties)?,
        })
    }
}

impl NormalFlushDebt {
    /// Check the worker result against the immutable generation's captured
    /// upper bounds. The ChangeSet bound already reserves RFStore's later
    /// fixed-size metadata expansion.
    pub(crate) fn covers_result(&self, result: NormalFlushResult) -> bool {
        result.change_set_bytes <= self.change_set_bytes
            && result.l0_files <= self.l0_files
            && result.properties_bytes <= self.properties_bytes
    }

    /// Quote from independently proven upper bounds. `entries` includes every
    /// CF/version that could reach the flush iterator; `key_bytes` includes
    /// their complete inner keys. Ref-log bytes are not txn-file row bounds.
    pub fn from_row_bounds(entries: u64, key_bytes: u64, properties_bytes: u64) -> Result<Self> {
        let l0_files = entries.checked_add(1).ok_or_else(overflow)?;
        let change_set_bytes = l0_files
            .checked_mul(L0_CREATE_WRAPPER_BYTES)
            .and_then(|bytes| bytes.checked_add(key_bytes.checked_mul(2)?))
            .and_then(|bytes| bytes.checked_add(properties_bytes))
            .and_then(|bytes| bytes.checked_add(FLUSH_WRAPPER_BYTES))
            .ok_or_else(overflow)?;
        Ok(Self {
            change_set_bytes,
            l0_files,
            properties_bytes,
        })
    }

    /// Capture a sealed normal memtable while holding its Full apply/debt
    /// barrier. Submitted counters conservatively include overwritten/deleted
    /// rows and values; using submitted bytes for key bytes may overquote.
    ///
    /// Txn files must already have content-validated row/full-key summaries
    /// from Full background preparation. An unprepared file is Unknown even
    /// when its estimated size is zero. No key resolution, scanning or IO runs.
    pub fn capture_immutable(memtable: &CfTable) -> Result<Self> {
        if !memtable.get_snap_version().is_not_zero() {
            return Err(box_err!(
                "normal flush debt requires an immutable generation"
            ));
        }
        let properties = memtable.get_properties().unwrap_or_default();
        Self::capture_memtable(memtable, properties, memtable.get_snap_version())
    }

    /// Capture the current writable generation after one complete serialized
    /// Full apply mutation. Using version zero for property normalization keeps
    /// every txn-file reference that a later switch could still need, so the
    /// eventual immutable quote can only stay equal or shrink.
    pub(crate) fn capture_writable(memtable: &CfTable, properties: Properties) -> Result<Self> {
        if !memtable.get_snap_version().is_zero() {
            return Err(box_err!(
                "writable flush debt requires the current zero-version generation"
            ));
        }
        Self::capture_memtable(memtable, properties, SnapVersion::zero())
    }

    fn capture_memtable(
        memtable: &CfTable,
        properties: Properties,
        property_version: SnapVersion,
    ) -> Result<Self> {
        let mut entries = memtable.skip_list_entries() as u64;
        let mut key_bytes = memtable.skip_list_size() as u64;
        for cf in 0..NUM_CFS {
            for file in memtable.get_cf(cf).txn_files() {
                let summary = file.flush_summary()?.ok_or_else(|| -> Error {
                    box_err!("normal flush debt needs txn-file row/key summaries")
                })?;
                entries = entries.checked_add(summary.rows()).ok_or_else(overflow)?;
                key_bytes = key_bytes
                    .checked_add(summary.full_inner_key_bytes())
                    .ok_or_else(overflow)?;
            }
        }
        let properties = filter_normal_flush_properties(properties, property_version)?;
        Self::from_row_bounds(entries, key_bytes, properties_bound(&properties)?)
    }
}

// Rebuild exactly the properties used by normal flush. Both the real builder
// and the admission quote use this path; TXN_FILE_REF normalization is not
// assumed to preserve the incoming property's byte length.
pub(crate) fn filter_normal_flush_properties(
    properties: Properties,
    version: SnapVersion,
) -> Result<Properties> {
    if properties.keys.len() != properties.values.len() {
        return Err(box_err!(
            "normal flush properties have mismatched key/value counts"
        ));
    }
    let mut filtered = Properties::default();
    for (key, mut value) in properties
        .keys
        .into_iter()
        .zip(properties.values.into_iter())
    {
        if is_property_need_flush(&key) {
            if key == TXN_FILE_REF {
                let mut refs = TxnFileRefPropertyHelper::from_property(Some(Bytes::from(value)))?;
                refs.clear_finished_txn_file_lock(version);
                value = refs.marshall();
            }
            filtered.mut_keys().push(key);
            filtered.mut_values().push(value);
        }
    }
    Ok(filtered)
}

fn properties_bound(properties: &Properties) -> Result<u64> {
    properties
        .keys
        .iter()
        .zip(&properties.values)
        .try_fold(0u64, |bytes, (key, value)| {
            // Each key/value is a repeated bytes/string field: one-byte tag
            // plus at most five length-prefix bytes. Unknown fields were
            // discarded by the canonical filtering above.
            if key.len() > u32::MAX as usize || value.len() > u32::MAX as usize {
                return Err(overflow());
            }
            bytes
                .checked_add(key.len() as u64)
                .and_then(|bytes| bytes.checked_add(value.len() as u64))
                .and_then(|bytes| bytes.checked_add(12))
                .ok_or_else(overflow)
        })
}

fn overflow() -> Error {
    box_err!("normal flush metadata debt overflow")
}

#[cfg(test)]
#[path = "tests/test_flush_debt.rs"]
mod tests;
