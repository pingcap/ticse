// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use engine_traits::CfName;
use kvengine::{TXN_STATUS_CF, TxnStatusFormatState, WRITE_CF};
use txn_types::Key;

use crate::storage::{
    kv::{CfStatistics, Snapshot},
    mvcc::Result,
};

#[maybe_async::both]
pub async fn has_data_in_range<S: Snapshot>(
    snapshot: S,
    _cf: CfName,
    left: &Key,
    right: &Key,
    _statistic: &mut CfStatistics,
) -> Result<bool> {
    if let Some(snap) = snapshot.get_kvengine_snap() {
        // EXTRA_CF stores transaction status as `raw_key || timestamp`. That
        // physical encoding does not preserve logical key ranges when one raw
        // key is a prefix of another. Therefore an EXTRA_CF range miss cannot
        // prove that this logical range is empty. Be conservative and keep
        // constraint checks enabled until txn status uses an order-preserving
        // key domain.
        if !matches!(
            snap.txn_status_format_state(),
            TxnStatusFormatState::Drained { .. }
        ) {
            return Ok(true);
        }

        let raw_left = std::cmp::max(left.to_raw().unwrap(), snap.clone_start_key().to_vec());
        let raw_right = std::cmp::min(right.to_raw().unwrap(), snap.clone_end_key().to_vec());
        if raw_left >= raw_right {
            return Ok(false);
        }

        let mut write_iter = snap
            .new_iterator(WRITE_CF, false, false, Some(u64::MAX), true)
            .await;
        write_iter.seek(&raw_left).await;
        if write_iter.valid() && write_iter.key() < raw_right.as_slice() {
            return Ok(true);
        }
        if snap.txn_status_cf_is_empty() {
            return Ok(false);
        }
        let mut status_iter = snap
            .new_iterator(TXN_STATUS_CF, false, false, None, true)
            .await;
        status_iter.seek(&raw_left).await;
        return Ok(status_iter.valid() && status_iter.key() < raw_right.as_slice());
    }
    unimplemented!()
}

#[cfg(test)]
mod tests {
    use engine_traits::{CF_WRITE as WRITE_CF_NAME, IterOptions, ReadOptions};
    use kvengine::{TxnStatusEvent, WriteBatch, test_engine::new_test_engine_api_v2};

    use super::*;
    use crate::storage::kv::{DummySnapshotExt, Iterator, Result as KvResult};

    #[derive(Clone)]
    struct KvEngineSnapshot {
        snap: kvengine::SnapAccess,
    }

    struct NoopIterator;

    impl Iterator for NoopIterator {
        fn next(&mut self) -> KvResult<bool> {
            unimplemented!()
        }

        fn prev(&mut self) -> KvResult<bool> {
            unimplemented!()
        }

        fn seek(&mut self, _key: &Key) -> KvResult<bool> {
            unimplemented!()
        }

        fn seek_for_prev(&mut self, _key: &Key) -> KvResult<bool> {
            unimplemented!()
        }

        fn seek_to_first(&mut self) -> KvResult<bool> {
            unimplemented!()
        }

        fn seek_to_last(&mut self) -> KvResult<bool> {
            unimplemented!()
        }

        fn valid(&self) -> KvResult<bool> {
            unimplemented!()
        }

        fn key(&self) -> &[u8] {
            unimplemented!()
        }

        fn value(&self) -> &[u8] {
            unimplemented!()
        }
    }

    impl Snapshot for KvEngineSnapshot {
        type Iter = NoopIterator;
        type Ext<'a> = DummySnapshotExt;

        fn get(&self, _key: &Key) -> KvResult<Option<Vec<u8>>> {
            unimplemented!()
        }

        fn get_cf(&self, _cf: CfName, _key: &Key) -> KvResult<Option<Vec<u8>>> {
            unimplemented!()
        }

        fn get_cf_opt(
            &self,
            _opts: ReadOptions,
            _cf: CfName,
            _key: &Key,
        ) -> KvResult<Option<Vec<u8>>> {
            unimplemented!()
        }

        fn iter(&self, _cf: CfName, _iter_opt: IterOptions) -> KvResult<Self::Iter> {
            unimplemented!()
        }

        fn ext(&self) -> DummySnapshotExt {
            DummySnapshotExt
        }

        fn get_kvengine_snap(&self) -> Option<&kvengine::SnapAccess> {
            Some(&self.snap)
        }
    }

    #[maybe_async::test]
    async fn test_has_data_in_range_is_conservative_for_empty_cloud_range() {
        let (engine, _applier_tx) = new_test_engine_api_v2();
        let shard = engine.get_shard(1).unwrap();
        let snap = kvengine::SnapAccess::new(&shard);
        let snapshot = KvEngineSnapshot { snap };
        let left = Key::from_raw(&engine.key_builder.i_to_outer_key(1));
        let right = Key::from_raw(&engine.key_builder.i_to_outer_key(2));
        let mut stats = CfStatistics::default();
        let has_data = has_data_in_range(snapshot, WRITE_CF_NAME, &left, &right, &mut stats)
            .await
            .unwrap();
        assert!(has_data);
    }

    #[maybe_async::test]
    async fn test_has_data_in_range_is_exact_after_legacy_status_drain() {
        let (engine, _applier_tx) = new_test_engine_api_v2();
        let shard = engine.get_shard(1).unwrap();
        shard.activate_txn_status_at(1);
        shard.drain_txn_status_at(1, 2);
        let left_raw = engine.key_builder.i_to_outer_key(1);
        let right_raw = engine.key_builder.i_to_outer_key(2);
        let left = Key::from_raw(&left_raw);
        let right = Key::from_raw(&right_raw);

        let snapshot = KvEngineSnapshot {
            snap: kvengine::SnapAccess::new(&shard),
        };
        let mut stats = CfStatistics::default();
        let has_data = has_data_in_range(snapshot, WRITE_CF_NAME, &left, &right, &mut stats)
            .await
            .unwrap();
        assert!(!has_data);

        let mut wb = WriteBatch::default();
        wb.reset(1);
        wb.set_sequence(3);
        wb.write_txn_status(&left_raw, TxnStatusEvent::rollback(42));
        engine.write(&mut wb, &[]);

        let snapshot = KvEngineSnapshot {
            snap: kvengine::SnapAccess::new(&shard),
        };
        let has_data = has_data_in_range(snapshot, WRITE_CF_NAME, &left, &right, &mut stats)
            .await
            .unwrap();
        assert!(has_data);
    }
}
