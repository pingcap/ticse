// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    cmp,
    collections::{BTreeMap, HashMap},
    iter::Iterator,
};

use api_version::api_v2::KEYSPACE_PREFIX_LEN;
use bytes::{Buf, Bytes};
use cloud_encryption::encryption_state_from_meta_bytes;
use kvenginepb::{TxnFileRef, TxnFileRefs};
use protobuf::Message;
use slog_global::info;

use crate::{
    metrics::*,
    table::{self, InnerKey, SnapVersion, TxnFile, memtable},
    util::TxnFileRefPropertyHelper,
    *,
};

// IMPORTANT: All fields MUST be reset.
pub struct WriteBatch {
    shard_id: u64,
    cf_batches: [memtable::WriteBatch; NUM_CFS],
    properties: HashMap<String, Bytes>,
    prepared_txn_file: Option<TxnFile>,
    pending_txn_statuses: BTreeMap<Bytes, Vec<TxnStatusEvent>>,
    sequence: u64,
    switch_mem_table: bool,
}

impl Default for WriteBatch {
    fn default() -> Self {
        let cf_batches = std::array::from_fn(|_| memtable::WriteBatch::new());
        Self {
            shard_id: 0,
            cf_batches,
            properties: HashMap::new(),
            prepared_txn_file: None,
            pending_txn_statuses: BTreeMap::new(),
            sequence: 0,
            switch_mem_table: false,
        }
    }
}

impl WriteBatch {
    pub fn reset(&mut self, shard_id: u64) {
        for wb in &mut self.cf_batches {
            wb.reset();
        }
        self.shard_id = shard_id;
        self.properties.clear();
        self.prepared_txn_file = None;
        self.pending_txn_statuses.clear();
        self.sequence = 0;
        self.switch_mem_table = false;
    }

    #[cfg(any(test, feature = "testexport"))]
    #[allow(dead_code)]
    pub(crate) fn new(shard_id: u64) -> Self {
        let mut wb = Self::default();
        wb.shard_id = shard_id;
        wb
    }

    pub fn put(
        &mut self,
        cf: usize,
        key: &[u8],
        val: &[u8],
        meta: u8,
        user_meta: &[u8],
        version: u64,
    ) {
        self.validate_version(cf, version);
        let inner_key = InnerKey::from_outer_key(key);
        self.get_cf_mut(cf)
            .put(inner_key, meta, user_meta, version, val);
    }

    fn validate_version(&self, cf: usize, version: u64) {
        assert!(
            cf < ACTIVE_NUM_CFS,
            "column family {} is not write-activated; active count is {}",
            cf,
            ACTIVE_NUM_CFS,
        );
        if CF_MANAGED[cf] {
            if version == 0 {
                panic!("version is zero for managed CF")
            }
        } else if version != 0 {
            panic!("version is not zero for not managed CF")
        }
    }

    pub fn delete(&mut self, cf: usize, key: &[u8], version: u64) {
        let inner_key = InnerKey::from_outer_key(key);
        self.delete_with_inner_key(cf, inner_key, version);
    }

    #[inline]
    pub fn delete_with_inner_key(&mut self, cf: usize, inner_key: InnerKey<'_>, version: u64) {
        self.validate_version(cf, version);
        self.get_cf_mut(cf)
            .put(inner_key, table::BIT_DELETE, &[], version, &[]);
    }

    pub fn set_property(&mut self, key: &str, val: &[u8]) {
        self.properties
            .insert(key.to_string(), Bytes::copy_from_slice(val));
    }

    /// Attaches a prepared txn file to this write batch so `Engine::write()`
    /// can consume it without reloading chunks from `TxnChunkManager`.
    pub fn set_prepared_txn_file(&mut self, txn_file: TxnFile) {
        self.prepared_txn_file = Some(txn_file);
    }

    /// Takes the attached prepared txn file, if any.
    pub fn take_prepared_txn_file(&mut self) -> Option<TxnFile> {
        self.prepared_txn_file.take()
    }

    /// Records a transaction-status event for later materialization.
    ///
    /// `key` is the complete outer key, including its API v2 keyspace prefix.
    /// `key` stays in the complete outer-key domain until
    /// `Engine::write_checked` selects the format from replicated shard
    /// state and the current `SnapVersion`. Callers cannot choose a format,
    /// which keeps every transaction apply path consistent even when
    /// metadata is ahead of replay.
    pub fn write_txn_status(&mut self, key: &[u8], event: TxnStatusEvent) {
        self.pending_txn_statuses
            .entry(Bytes::copy_from_slice(key))
            .or_default()
            .push(event);
    }

    /// Groups all events for one key into one canonical value at
    /// `snap_version`.
    fn materialize_txn_statuses(
        &mut self,
        format: TxnStatusWriteFormat,
        snap_version: SnapVersion,
    ) -> std::result::Result<(), TxnStatusCodecError> {
        let mut statuses = Vec::with_capacity(self.pending_txn_statuses.len());
        for (key, events) in &self.pending_txn_statuses {
            statuses.push((key.clone(), TxnStatusValue::new(events.clone())?));
        }

        match format {
            TxnStatusWriteFormat::LegacyExtraCf => {
                for (key, status) in statuses {
                    for &event in status.events() {
                        let status_key = encode_extra_txn_status_key(&key, event.start_ts());
                        let user_meta =
                            UserMeta::new(event.start_ts(), event.commit_ts()).to_array();
                        let version = match event {
                            TxnStatusEvent::Rollback { start_ts } => start_ts,
                            TxnStatusEvent::Commit { commit_ts, .. } => commit_ts,
                        };
                        self.put(EXTRA_CF, &status_key, &[0], 0, &user_meta, version);
                    }
                }
            }
            TxnStatusWriteFormat::TxnStatusCf => {
                let batch = self.get_cf_mut(TXN_STATUS_CF);
                for (key, status) in statuses {
                    batch.put(
                        InnerKey::from_outer_key(&key),
                        0,
                        &[],
                        snap_version.into_inner(),
                        &status.encode(),
                    );
                }
            }
        }
        self.pending_txn_statuses.clear();
        Ok(())
    }

    pub fn get_property(&self, key: &str) -> Option<&Bytes> {
        self.properties.get(key)
    }

    pub fn set_sequence(&mut self, seq: u64) {
        self.sequence = seq;
    }

    pub fn set_switch_mem_table(&mut self) {
        self.switch_mem_table = true;
    }

    pub fn num_entries(&self) -> usize {
        let mut num = 0;
        for wb in &self.cf_batches {
            num += wb.len();
        }
        num
    }

    pub fn size(&self) -> usize {
        let mut size = 0;
        for wb in &self.cf_batches {
            size += wb.size();
        }
        size
    }

    pub fn get_cf_mut(&mut self, cf: usize) -> &mut memtable::WriteBatch {
        &mut self.cf_batches[cf]
    }

    pub fn get_cf(&self, cf: usize) -> &memtable::WriteBatch {
        &self.cf_batches[cf]
    }

    pub fn cf_len(&self, cf: usize) -> usize {
        self.cf_batches[cf].len()
    }

    fn validate_active_cfs(&self) -> table::Result<()> {
        // CF3 is writable only through `materialize_txn_statuses`, after this
        // guard validates that no caller supplied unvalidated physical bytes.
        for cf in ACTIVE_NUM_CFS..NUM_CFS {
            if self.cf_len(cf) != 0 {
                return Err(table::Error::InactiveCfWrite {
                    cf,
                    active_count: ACTIVE_NUM_CFS,
                });
            }
        }
        Ok(())
    }
}

impl Engine {
    // `force`: Should be set to `true` during split/merge, to help initial flush
    // get the properties need to be flush.
    // See https://github.com/tidbcloud/cloud-storage-engine/issues/1553.
    pub fn switch_mem_table(
        &self,
        shard: &Shard,
        snap_version: SnapVersion,
        force: bool,
        write_sequence: u64,
    ) {
        let data = shard.get_data();
        let mem_table = data.get_writable_mem_table();
        if !force && mem_table.size() == 0 && mem_table.unpersisted_props_size() == 0 {
            return;
        }
        mem_table.set_snap_version(snap_version);
        if force {
            mem_table.set_force_switch();
        }

        #[cfg(feature = "debug-trace-mem-table")]
        if !self.opts.for_restore {
            debug::trace_switch_mem_table(&shard, &mem_table, write_sequence);
        }

        let new_tbl = mem_table.new_empty_like();
        let mut new_mem_tbls = Vec::with_capacity(data.mem_tbls.len() + 1);
        new_mem_tbls.push(new_tbl);
        new_mem_tbls.extend_from_slice(data.mem_tbls.as_slice());
        let mut builder = ShardDataBuilder::new(data.clone());
        builder.set_mem_tbls(new_mem_tbls);
        let new_data = builder.build();
        new_data.refresh_for_limiter(&shard.tag());
        shard.set_data(new_data);
        info!(
            "shard {} switch mem-table snap_version {}, size {}, force {}, write_seq {}",
            shard.tag(),
            snap_version,
            mem_table.size(),
            force,
            write_sequence,
        );
        let props = shard.properties.to_pb(shard.id);
        mem_table.set_properties(props);
    }

    // Return `None` when mem table is switched.
    // `_custom_log` is for debug trace only.
    pub fn write(
        &self,
        wb: &mut WriteBatch,
        custom_log: &[u8],
    ) -> Option<(
        u64,   // mem_tbl_size
        usize, // unpersisted_props_size
    )> {
        self.write_checked(wb, custom_log)
            .unwrap_or_else(|err| panic!("kvengine write failed: {}", err))
    }

    // Return `None` when mem table is switched.
    // `_custom_log` is for debug trace only.
    pub fn write_checked(
        &self,
        wb: &mut WriteBatch,
        _custom_log: &[u8],
    ) -> Result<
        Option<(
            u64,   // mem_tbl_size
            usize, // unpersisted_props_size
        )>,
    > {
        let _t = ENGINE_WRITE_DURATION.start_timer();
        let shard = self.get_shard(wb.shard_id).unwrap_or_else(|| {
            let tag = ShardTag::new(self.get_engine_id(), IdVer::new(wb.shard_id, 0));
            panic!("{} unable to get shard", tag);
        });
        let sequence = wb.sequence;
        let snap_version = SnapVersion::new(shard.get_base_version(), sequence);
        // Resolve every fallible read prerequisite before materialization so a
        // retry cannot retain bytes encoded with a stale shard format.
        let snap = shard.try_new_snap_access()?;
        let format_property = shard.get_property(TXN_STATUS_FORMAT_KEY);
        let format_state = TxnStatusFormatState::from_property(format_property.as_deref())
            .map_err(|err| table::Error::Other(err.to_string()))?;
        let format = format_state.write_format_at(snap_version.into_inner());
        if let Some(next_property) = wb.get_property(TXN_STATUS_FORMAT_KEY) {
            TxnStatusFormatState::validate_activation_request(next_property)
                .map_err(|err| table::Error::Other(err.to_string()))?;
        }
        wb.validate_active_cfs()?;
        wb.materialize_txn_statuses(format, snap_version)
            .map_err(|err| table::Error::Other(err.to_string()))?;
        debug_assert!(wb.pending_txn_statuses.is_empty());
        ENGINE_WRITE_FLOW.keys.observe(wb.num_entries() as f64);
        ENGINE_WRITE_FLOW.bytes.observe(wb.size() as f64);

        self.update_write_batch_snap_version(wb, snap_version);
        let mut data = shard.get_data();
        let mut mem_tbl = data.get_writable_mem_table();
        for cf in 0..NUM_CFS {
            mem_tbl
                .get_cf(cf)
                .put_batch(wb.get_cf_mut(cf), Some(&snap), cf);
        }
        let mut need_refresh_shard_states = false;

        // Property may be duplicated when `Shard.properties` is restored from
        // `ShardMeta.properties`, in scene of recover shard or restore snapshot. But
        // we must still apply the side effect of setting property (i.e. switch
        // mem-table), which has not been persisted. Otherwise peers of a region would
        // be inconsistent.
        let is_property_duplicated = wb.sequence <= shard.get_meta_sequence();

        let properties = std::mem::take(&mut wb.properties);
        for (k, v) in &properties {
            match k.as_str() {
                DEL_PREFIXES_KEY => {
                    // Use property value, other than merged del_prefixes, to make switch mem-table
                    // determined. As shard.get_del_prefixes() among peers may not be the same.
                    let prefix = v.chunk();
                    let mut del_prefixes = DeletePrefixes::new_with_keyspace_id(shard.keyspace_id);
                    del_prefixes.merge_prefix_in_place(prefix);
                    if del_prefixes
                        .inner_delete_bounds()
                        .any(|bound| mem_tbl.has_data_in_bound(bound))
                    {
                        info!(
                            "{} kvengine::write set_switch_mem_table for del_prefixes, prefix {:?}",
                            shard.tag(),
                            prefix
                        );
                        wb.set_switch_mem_table();
                    }
                    need_refresh_shard_states = true;

                    if !is_property_duplicated {
                        shard.merge_del_prefix(prefix);
                        shard
                            .properties
                            .set(k.as_str(), &shard.get_del_prefixes().marshal());
                    } else {
                        info!(
                            "{} kvengine::write: del_prefixes is duplicated, skip merge prefix {:?}, current del_prefixes {:?}",
                            shard.tag(),
                            prefix,
                            shard.get_del_prefixes()
                        );
                    }
                }
                TRIM_OVER_BOUND => {
                    // TODO: handle duplicated property.
                    shard.set_trim_over_bound(v.chunk());
                    need_refresh_shard_states = true;
                    shard.properties.set(k.as_str(), v.chunk());
                }
                MANUAL_MAJOR_COMPACTION => {
                    shard.set_manual_major_compaction(v.chunk());
                    need_refresh_shard_states = true;
                    shard.properties.set(k.as_str(), v.chunk());
                }
                TXN_FILE_REF => {
                    self.write_txn_file_ref(&shard, wb, v.chunk());
                    need_refresh_shard_states = true;

                    data = shard.get_data();
                    mem_tbl = data.get_writable_mem_table();
                }
                TXN_STATUS_FORMAT_KEY => {
                    shard.activate_txn_status_at(snap_version.into_inner());
                    // Flush the boundary so data_sequence can advance past the
                    // activation entry and Raft GC can eventually truncate it.
                    wb.set_switch_mem_table();
                }
                ENCRYPTION_META_KEY => {
                    if v.is_empty() {
                        // NOTE: In the normal raft ChangeSet flow, empty encryption meta should
                        // be rejected at preprocess stage
                        warn!(
                            "{} kvengine::write: empty encryption meta bytes, clear current encryption key",
                            shard.tag()
                        );
                        self.encryption_key_manager
                            .deregister_current_key_for_shard(shard.id);
                        continue;
                    } else {
                        let key_state = encryption_state_from_meta_bytes(
                            self.encryption_key_manager.clone(),
                            v.chunk(),
                            Some(shard.range.keyspace_id),
                        );
                        shard.set_encryption_state(key_state.clone());
                        let _ = self
                            .encryption_key_manager
                            .register_current_encryption_state_for_shard(shard.id, &key_state);
                    }
                    shard.properties.set(k.as_str(), v.chunk());
                }
                _ => {
                    shard.properties.set(k.as_str(), v.chunk());
                }
            }

            if is_property_must_persist(k.as_str()) {
                mem_tbl.add_unpersisted_props_size(k.len() + v.len());
            }
        }
        wb.properties = properties; // restore properties for apply observer.
        if need_refresh_shard_states {
            self.refresh_shard_states(&shard);
        }
        store_u64(&shard.write_sequence, wb.sequence);
        let mut size = mem_tbl.size();
        let skip_list_entries = mem_tbl.skip_list_entries();
        if data.prepend_keyspace_id().is_some() {
            size += (skip_list_entries * KEYSPACE_PREFIX_LEN) as u64;
        }
        let unpersisted_props_size = mem_tbl.unpersisted_props_size();

        #[cfg(feature = "debug-trace-mem-table")]
        if !self.opts.for_restore {
            debug::trace_write_mem_table(&shard, &mem_tbl, size, wb.sequence, _custom_log);
        }

        let write_result = if wb.switch_mem_table || size > self.opts.max_mem_table_size {
            self.switch_mem_table(&shard, snap_version, false, wb.sequence);
            if let Err(err) = self.trigger_flush(&shard) {
                warn!("{} trigger_flush error: {:?}", shard.tag(), err);
            }
            Ok(None)
        } else {
            Ok(Some((size, unpersisted_props_size)))
        };
        // Untrack pending txn files only after the write has actually succeeded.
        // If key resolution fails before apply consumes a TxnFileRef entry, the
        // pending chunk IDs must stay protected from local-file GC for retry.
        self.cleanup_unapplied_pending_files(&shard, sequence, PendingFileType::TxnFile);
        write_result
    }

    fn write_txn_file_ref(&self, shard: &Shard, wb: &mut WriteBatch, v: &[u8]) {
        let mut txn_file_refs = TxnFileRefs::new();
        txn_file_refs.merge_from_bytes(v).unwrap();
        debug_assert_eq!(txn_file_refs.txn_file_refs.len(), 1);
        let txn_file_ref = txn_file_refs.take_txn_file_refs().pop().unwrap();
        let old_data = shard.get_data();
        let mut lock_txn_files = old_data.lock_txn_files.clone();
        let encryption_state = shard.get_encryption_state();

        let txn_file = wb.take_prepared_txn_file().unwrap_or_else(|| {
            self.txn_chunk_mgr
                .load_txn_file_from_ref(shard.id, shard.ver, &txn_file_ref, true, encryption_state)
                .unwrap()
        });

        let (is_commit, is_rollback) = Self::merge_txn_file_ref(shard, txn_file_ref);

        // lock txn files will be merged into ShardData.
        Self::merge_lock_txn_files(&mut lock_txn_files, &txn_file, is_commit || is_rollback);

        // commit txn files will be added to the writable mem-table.
        let mut mem_tbls = old_data.mem_tbls.clone();
        if is_commit {
            mem_tbls[0] = old_data
                .get_writable_mem_table()
                .add_write_cf_txn_files(&[txn_file]);
        }
        let mut builder = ShardDataBuilder::new(old_data);
        builder.set_mem_tbls(mem_tbls);
        builder.set_lock_txn_files(lock_txn_files);
        shard.set_data(builder.build());
    }

    fn merge_txn_file_ref(
        shard: &Shard,
        wb_ref: TxnFileRef,
    ) -> (bool /* is_commit */, bool /* is_rollback */) {
        let tag = shard.tag();
        let mut prop =
            TxnFileRefPropertyHelper::from_property(shard.get_property(TXN_FILE_REF)).unwrap();
        let (is_commit, is_rollback) = prop.merge_txn_file_ref(&tag, &wb_ref);
        shard.properties.set(TXN_FILE_REF, &prop.marshall());
        debug!("{} merge txn file ref", tag; "wb_ref" => ?wb_ref, "prop" => ?prop);
        (is_commit, is_rollback)
    }

    fn merge_lock_txn_files(
        shard_lock_txn_files: &mut Vec<TxnFile>,
        txn_file: &TxnFile,
        is_commit_or_rollback: bool,
    ) {
        if let Some(idx) = shard_lock_txn_files
            .iter()
            .position(|x| x.start_ts() == txn_file.start_ts())
        {
            if is_commit_or_rollback {
                shard_lock_txn_files.remove(idx);
            } else {
                shard_lock_txn_files[idx] = txn_file.clone()
            }
        } else {
            debug_assert!(!is_commit_or_rollback);
            shard_lock_txn_files.push(txn_file.clone());
        }
    }

    fn update_write_batch_snap_version(&self, wb: &mut WriteBatch, snap_version: SnapVersion) {
        for cf in 0..NUM_CFS {
            if !CF_MANAGED[cf] {
                wb.get_cf_mut(cf).iterate_mut(|e, _| {
                    e.version = snap_version.into_inner();
                });
            };
        }
        if let Some(txn_file_refs_bin) = wb.get_property(TXN_FILE_REF) {
            let mut txn_file_refs = TxnFileRefs::new();
            txn_file_refs.merge_from_bytes(txn_file_refs_bin).unwrap();
            for txn_file_ref in txn_file_refs.mut_txn_file_refs().iter_mut() {
                txn_file_ref.version = snap_version.into_inner();
            }
            if let Some(txn_file) = wb.take_prepared_txn_file() {
                let txn_file_ref = txn_file_refs.get_txn_file_refs().first().unwrap();
                let rebased_txn_file =
                    txn_file.clone_with_ref(txn_file_ref).unwrap_or_else(|err| {
                        panic!(
                            "shard {} failed to rebase prepared txn file: {:?}, txn_file_ref {:?}",
                            wb.shard_id, err, txn_file_ref
                        )
                    });
                wb.set_prepared_txn_file(rebased_txn_file);
            }
            wb.set_property(TXN_FILE_REF, &txn_file_refs.write_to_bytes().unwrap());
        }
    }

    pub fn flush_shard_for_restore(&self, shard: &Shard) -> Result<()> {
        let write_seq = shard.get_write_sequence();
        let meta_seq = shard.get_meta_sequence();
        let snap_ver =
            SnapVersion::new(shard.get_base_version(), cmp::max(write_seq, meta_seq) + 1);
        debug!(
            "{} flush_shard_for_restore, snap_ver: {}, base_ver: {}, write_seq: {}, meta_seq: {}",
            shard.tag(),
            snap_ver,
            shard.get_base_version(),
            write_seq,
            meta_seq,
        );

        if !shard.get_initial_flushed() {
            self.load_unloaded_tables(shard.id, shard.ver, false)?;
        }
        self.switch_mem_table(shard, snap_ver, false, write_seq);
        self.set_shard_active(shard.id, true);
        self.trigger_flush(shard)
    }
}

#[cfg(test)]
mod tests {
    use api_version::ApiV2;

    use super::*;
    use crate::test_engine::new_test_engine;

    #[test]
    #[should_panic(expected = "column family 3 is not write-activated; active count is 3")]
    fn test_write_batch_put_rejects_inactive_cf() {
        let mut wb = WriteBatch::default();
        wb.put(TXN_STATUS_CF, b"key", b"status", 0, &[], 0);
    }

    #[test]
    fn test_write_batch_validation_rejects_bypassed_inactive_cf() {
        let mut wb = WriteBatch::default();
        wb.get_cf_mut(TXN_STATUS_CF)
            .put(InnerKey::from_inner_buf(b"key"), 0, &[], 1, b"status");

        assert!(matches!(
            wb.validate_active_cfs(),
            Err(table::Error::InactiveCfWrite {
                cf: TXN_STATUS_CF,
                active_count: ACTIVE_NUM_CFS,
            })
        ));
    }

    #[test]
    fn test_write_batch_validation_allows_deferred_legacy_txn_status() {
        let mut wb = WriteBatch::default();
        wb.write_txn_status(b"key", TxnStatusEvent::rollback(10));

        wb.validate_active_cfs().unwrap();
    }

    #[test]
    fn test_engine_rejects_direct_txn_status_cf_before_materialization() {
        let (engine, _) = new_test_engine();
        for (sequence, activate) in [(1, false), (2, true)] {
            if activate {
                let mut activation = WriteBatch::new(1);
                activation.set_property(TXN_STATUS_FORMAT_KEY, TXN_STATUS_ACTIVATION_V1);
                activation.set_sequence(sequence - 1);
                engine.write_checked(&mut activation, b"").unwrap();
            }

            let mut wb = WriteBatch::new(1);
            wb.write_txn_status(b"key", TxnStatusEvent::rollback(10));
            wb.get_cf_mut(TXN_STATUS_CF).put(
                InnerKey::from_inner_buf(b"invalid"),
                0,
                &[],
                1,
                b"status",
            );
            wb.set_sequence(sequence);

            assert!(matches!(
                engine.write_checked(&mut wb, b""),
                Err(Error::TableError(table::Error::InactiveCfWrite {
                    cf: TXN_STATUS_CF,
                    active_count: ACTIVE_NUM_CFS,
                }))
            ));
            assert_eq!(wb.pending_txn_statuses.len(), 1);
            assert_eq!(wb.cf_len(EXTRA_CF), 0);
        }
    }

    #[test]
    fn test_engine_rejects_malformed_format_and_allows_duplicate_activation() {
        let (engine, _) = new_test_engine();
        let mut malformed = WriteBatch::new(1);
        malformed.set_property(TXN_STATUS_FORMAT_KEY, &[2]);
        malformed.set_sequence(1);
        let err = engine.write_checked(&mut malformed, b"").unwrap_err();
        assert!(
            err.to_string()
                .contains("invalid transaction-status activation request [2]")
        );
        assert_eq!(
            engine
                .get_shard(1)
                .unwrap()
                .txn_status_format_state()
                .unwrap(),
            TxnStatusFormatState::Legacy
        );

        for sequence in [1, 2] {
            let mut activation = WriteBatch::new(1);
            activation.set_property(TXN_STATUS_FORMAT_KEY, TXN_STATUS_ACTIVATION_V1);
            activation.set_sequence(sequence);
            engine.write_checked(&mut activation, b"").unwrap();
        }
        let shard = engine.get_shard(1).unwrap();
        let data = shard.get_data();
        assert!(data.mem_tbls.len() >= 2);
        let persisted_properties = data.mem_tbls.last().unwrap().get_properties().unwrap();
        let format_index = persisted_properties
            .get_keys()
            .iter()
            .position(|key| key == TXN_STATUS_FORMAT_KEY)
            .unwrap();
        let persisted_state = TxnStatusFormatState::from_property(Some(
            &persisted_properties.get_values()[format_index],
        ))
        .unwrap();
        assert_eq!(
            persisted_state,
            TxnStatusFormatState::Active {
                activation_version: shard.get_base_version() + 1,
            }
        );
        assert_eq!(shard.txn_status_format_state().unwrap(), persisted_state);
    }

    #[test]
    fn test_txn_status_legacy_writer_preserves_extra_cf_layout() {
        fn check(event: TxnStatusEvent, expected_version: u64) {
            let mut key = ApiV2::get_txn_keyspace_prefix(1);
            key.extend_from_slice(b"_sys_user_admin");
            let status_key = encode_extra_txn_status_key(&key, event.start_ts());
            let expected_inner_key = InnerKey::from_outer_key(&status_key);
            let expected_user_meta = UserMeta::new(event.start_ts(), event.commit_ts()).to_array();

            let mut wb = WriteBatch::default();
            wb.write_txn_status(&key, event);
            wb.materialize_txn_statuses(TxnStatusWriteFormat::LegacyExtraCf, SnapVersion::from(1))
                .unwrap();

            wb.validate_active_cfs().unwrap();
            assert_eq!(wb.cf_len(EXTRA_CF), 1);
            assert_eq!(wb.cf_len(TXN_STATUS_CF), 0);
            wb.get_cf(EXTRA_CF).iterate(|entry, buf, value| {
                assert_eq!(entry.key(buf), &*expected_inner_key);
                assert_eq!(entry.user_meta(buf), &expected_user_meta);
                assert_eq!(entry.version, expected_version);
                assert_eq!(value, &[0]);
            });
        }

        check(TxnStatusEvent::commit(10, 20), 20);
        check(TxnStatusEvent::rollback(30), 30);
    }

    #[test]
    fn test_txn_status_batch_preserves_prefix_related_physical_key_order() {
        let prefix_key = b"_sys_user_a";
        let longer_key = b"_sys_user_admin";
        assert!(prefix_key.as_slice() < longer_key.as_slice());

        let keyspace_prefix = ApiV2::get_txn_keyspace_prefix(1);
        let mut outer_prefix_key = keyspace_prefix.clone();
        outer_prefix_key.extend_from_slice(prefix_key);
        let mut outer_longer_key = keyspace_prefix;
        outer_longer_key.extend_from_slice(longer_key);
        assert!(
            encode_extra_txn_status_key(&outer_prefix_key, 1).as_ref()
                > encode_extra_txn_status_key(&outer_longer_key, 1).as_ref(),
            "appending a timestamp reverses prefix-related logical key order"
        );

        let mut wb = WriteBatch::default();
        wb.write_txn_status(&outer_longer_key, TxnStatusEvent::rollback(10));
        wb.write_txn_status(&outer_prefix_key, TxnStatusEvent::commit(20, 30));
        wb.materialize_txn_statuses(TxnStatusWriteFormat::TxnStatusCf, SnapVersion::from(7))
            .unwrap();

        let mut entries = Vec::new();
        wb.get_cf(TXN_STATUS_CF).iterate(|entry, buf, value| {
            entries.push((
                entry.key(buf).to_vec(),
                entry.version,
                TxnStatusValue::decode(value).unwrap(),
            ));
        });
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].0, prefix_key);
        assert_eq!(entries[1].0, longer_key);
        assert_eq!(entries[0].1, 7);
        assert_eq!(entries[1].1, 7);
        assert_eq!(entries[0].2.events(), &[TxnStatusEvent::commit(20, 30)]);
        assert_eq!(entries[1].2.events(), &[TxnStatusEvent::rollback(10)]);
    }

    #[test]
    fn test_txn_status_batch_groups_same_key_events_deterministically() {
        let mut wb = WriteBatch::default();
        wb.write_txn_status(b"key", TxnStatusEvent::rollback(10));
        wb.write_txn_status(b"key", TxnStatusEvent::commit(30, 40));
        wb.write_txn_status(b"key", TxnStatusEvent::rollback(10));
        wb.materialize_txn_statuses(TxnStatusWriteFormat::TxnStatusCf, SnapVersion::from(9))
            .unwrap();

        assert_eq!(wb.cf_len(TXN_STATUS_CF), 1);
        wb.get_cf(TXN_STATUS_CF).iterate(|entry, buf, value| {
            assert_eq!(entry.key(buf), b"key");
            assert_eq!(entry.version, 9);
            assert_eq!(
                TxnStatusValue::decode(value).unwrap().events(),
                &[TxnStatusEvent::commit(30, 40), TxnStatusEvent::rollback(10),]
            );
        });
    }

    #[test]
    fn test_txn_status_batch_rejects_conflict_before_writing_cf() {
        let mut wb = WriteBatch::default();
        wb.write_txn_status(b"key", TxnStatusEvent::rollback(10));
        wb.write_txn_status(b"key", TxnStatusEvent::commit(10, 20));

        assert_eq!(
            wb.materialize_txn_statuses(TxnStatusWriteFormat::TxnStatusCf, SnapVersion::from(9)),
            Err(TxnStatusCodecError::ConflictingEvents { start_ts: 10 })
        );
        assert_eq!(wb.cf_len(TXN_STATUS_CF), 0);
    }

    #[test]
    fn test_txn_status_batch_reset_discards_pending_events() {
        let mut wb = WriteBatch::default();
        wb.write_txn_status(b"key", TxnStatusEvent::rollback(10));
        wb.reset(1);
        wb.materialize_txn_statuses(TxnStatusWriteFormat::TxnStatusCf, SnapVersion::from(9))
            .unwrap();
        assert_eq!(wb.cf_len(TXN_STATUS_CF), 0);
    }
}
