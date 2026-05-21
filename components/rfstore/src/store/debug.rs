// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

pub(crate) struct ApplyLogger {
    pub(crate) store_id: u64,
}

use kvengine::{IdVer, ShardTag};
use log_wrappers::Value as LogValue;
use protobuf::Message as _;
use tikv_util::{Either, debug, info};

use crate::store::ApplyObserver;

impl ApplyObserver for ApplyLogger {
    fn on_apply(
        &mut self,
        region_id: u64,
        region_version: u64,
        log_index: u64,
        wb: &kvengine::WriteBatch,
    ) {
        let tag = ShardTag::new(self.store_id, IdVer::new(region_id, region_version));
        let write_cf = wb.get_cf(kvengine::WRITE_CF);
        write_cf.iterate(|entry, buf| {
            let entry_key = entry.key(buf);
            let user_meta = kvengine::UserMeta::from_slice(entry.user_meta(buf));
            info!("{} add_row", tag;
                "key" => LogValue::key(entry_key),
                "version" => entry.version,
                "start_ts" => user_meta.start_ts,
                "commit_ts" => user_meta.commit_ts,
                "log_index" => log_index,
            );
        });
        let lock_cf = wb.get_cf(kvengine::LOCK_CF);
        lock_cf.iterate(|entry, buf| {
            let entry_key = entry.key(buf);

            if entry.value(buf).is_empty() {
                debug!("{} add_lock (untrack)", tag;
                    "key" => LogValue::key(entry_key),
                    "version" => entry.version,
                    "log_index" => log_index,
                );
                return;
            }

            let lock = txn_types::parse_lock(entry.value(buf)).unwrap();
            match lock {
                Either::Left(lock) => {
                    debug!("{} add_lock", tag;
                        "key" => LogValue::key(entry_key),
                        "version" => entry.version,
                        "lock.ts" => lock.ts,
                        "lock.ty" => ?lock.lock_type,
                        "log_index" => log_index,
                    );
                }
                Either::Right(shared_locks) => {
                    let lock_info = shared_locks.into_lock_info(entry_key.to_vec());
                    debug!("{} add_lock", tag;
                        "key" => LogValue::key(entry_key),
                        "version" => entry.version,
                        "lock" => ?lock_info,
                        "log_index" => log_index,
                    );
                }
            }
        });

        if let Some(txn_file_refs_bin) = wb.get_property(kvengine::TXN_FILE_REF) {
            self.on_apply_txn_file(tag, txn_file_refs_bin);
        }
    }

    fn on_apply_admin(
        &mut self,
        region_id: u64,
        region_version: u64,
        log_index: u64,
        admin: &kvproto::raft_cmdpb::AdminRequest,
    ) {
        if admin.has_splits()
            || admin.has_prepare_merge()
            || admin.has_commit_merge()
            || admin.has_rollback_merge()
        {
            let tag = ShardTag::new(self.store_id, IdVer::new(region_id, region_version));
            info!("{} on apply admin {:?}", tag, admin; "log_index" => log_index);
        }
    }

    fn flush(&mut self) {}

    fn flush_region(&mut self, _region_id: u64) {}
}

impl ApplyLogger {
    fn on_apply_txn_file(&self, tag: ShardTag, txn_file_refs_bin: &[u8]) {
        let mut txn_file_refs = kvenginepb::TxnFileRefs::new();
        txn_file_refs
            .merge_from_bytes(txn_file_refs_bin)
            .unwrap_or_else(|err| panic!("{} failed to unmarshal TxnFileRefs: {:?}", tag, err));
        info!("{} on apply txn file: {:?}", tag, txn_file_refs);
    }
}
