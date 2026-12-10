// Copyright 2019 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use tidb_query_common::storage::{
    IntervalRange, OwnedKvPair, PointRange, Result as QeResult, Storage,
};
use tikv_util::yatp_pool::cop_fairness::CopRequest;
use txn_types::Key;

use crate::{
    coprocessor::Error,
    storage::{Scanner, Statistics, Store, mvcc::NewerTsCheckState, txn::nextgen_scanned_bytes},
};

/// A `Storage` implementation over TiKV's storage.
pub struct TikvStorage<S: Store> {
    store: S,
    scanner: Option<S::Scanner>,
    cf_stats_backlog: Statistics,
    scan_progress: Option<ScanProgress>,
    met_newer_ts_data_backlog: NewerTsCheckState,
}

struct ScanProgress {
    request: Arc<CopRequest>,
    entries: usize,
    bytes: u64,
    keys: u64,
}

impl ScanProgress {
    fn report(&mut self, stats: &Statistics) {
        let bytes = stats.total_size as u64;
        let keys = stats.write.total_op_count() as u64;
        self.request.observe_scan(
            bytes.saturating_sub(self.bytes),
            keys.saturating_sub(self.keys),
        );
        self.bytes = bytes;
        self.keys = keys;
    }
}

impl<S: Store> TikvStorage<S> {
    fn observe_scan_progress(&mut self) {
        if let Some(progress) = &mut self.scan_progress {
            progress.entries += 1;
            if progress.entries % 256 == 0 {
                let mut stats = self.cf_stats_backlog.clone();
                stats.add(&self.store.incremental_get_statistics());
                if let Some(scanner) = &self.scanner {
                    stats.add(&scanner.statistics());
                }
                progress.report(&stats);
            }
        }
    }

    pub fn new(store: S, check_can_be_cached: bool) -> Self {
        Self {
            store,
            scanner: None,
            cf_stats_backlog: Statistics::default(),
            scan_progress: CopRequest::current().map(|request| ScanProgress {
                request,
                entries: 0,
                bytes: 0,
                keys: 0,
            }),
            met_newer_ts_data_backlog: if check_can_be_cached {
                NewerTsCheckState::NotMetYet
            } else {
                NewerTsCheckState::Unknown
            },
        }
    }

    pub fn get_kvengine_snap(&self) -> Option<kvengine::SnapAccess> {
        self.store.get_kvengine_snap()
    }
}

#[maybe_async::async_trait]
impl<S: Store> Storage for TikvStorage<S> {
    type Statistics = Statistics;

    #[maybe_async]
    async fn begin_scan(
        &mut self,
        is_backward_scan: bool,
        is_key_only: bool,
        range: IntervalRange,
    ) -> QeResult<()> {
        let lower = Some(Key::from_raw(&range.lower_inclusive));
        let upper = Some(Key::from_raw(&range.upper_exclusive));
        if let Some(scanner) = &mut self.scanner {
            self.cf_stats_backlog.add(&scanner.take_statistics());
            if scanner.met_newer_ts_data() == NewerTsCheckState::Met {
                // always override if we met newer ts data
                self.met_newer_ts_data_backlog = NewerTsCheckState::Met;
            }
            if scanner
                .reset_range(is_backward_scan, lower.clone(), upper.clone())
                .map_err(Error::from)?
            {
                return Ok(());
            }
        }

        self.scanner = Some(
            self.store
                .scanner(
                    is_backward_scan,
                    is_key_only,
                    self.met_newer_ts_data_backlog == NewerTsCheckState::NotMetYet,
                    lower,
                    upper,
                )
                .await
                .map_err(Error::from)?,
            // There is no transform from storage error to QE's StorageError,
            // so an intermediate error is needed.
        );
        Ok(())
    }

    #[maybe_async]
    async fn scan_next(&mut self) -> QeResult<Option<OwnedKvPair>> {
        // Unwrap is fine because we must have called `reset_range` before calling
        // `scan_next`.
        let kv = self
            .scanner
            .as_mut()
            .unwrap()
            .next()
            .await
            .map_err(Error::from)?;
        self.observe_scan_progress();
        let kv = kv.map(|(k, v)| (k.into_raw().unwrap(), v));
        if let Some((ref key, ref value)) = kv.as_ref() {
            let read_ts = self.store.get_read_ts();
            let snap_info = self
                .get_kvengine_snap()
                .map(|snap| (snap.get_keyspace_id(), snap.get_id()));
            txn_debug!(trace_event::types::Category::ReadDetails,
                "TikvStorage::scan_next";
                "read_ts" => read_ts,
                "keyspace_id" => snap_info.map(|(keyspace, _)| keyspace),
                "region_id" => snap_info.map(|(_, region)| region),
                "key" => log_wrappers::Value::key(key.as_slice()),
                "value" => log_wrappers::Value::value(value.as_slice()),
            );
        }
        Ok(kv)
    }

    #[maybe_async]
    async fn get(
        &mut self,
        _is_key_only: bool,
        range: PointRange,
    ) -> QeResult<Option<OwnedKvPair>> {
        // TODO: Default CF does not need to be accessed if KeyOnly.
        // TODO: No need to check newer ts data if self.scanner has met newer ts data.
        let key = range.0;
        let value = self
            .store
            .incremental_get(&Key::from_raw(&key))
            .await
            .map_err(Error::from)?;
        self.observe_scan_progress();
        Ok(value.map(move |v| (key, v)))
    }

    #[inline]
    fn met_uncacheable_data(&self) -> Option<bool> {
        if let Some(scanner) = &self.scanner {
            if scanner.met_newer_ts_data() == NewerTsCheckState::Met {
                return Some(true);
            }
        }
        if self.store.incremental_get_met_newer_ts_data() == NewerTsCheckState::Met {
            return Some(true);
        }
        match self.met_newer_ts_data_backlog {
            NewerTsCheckState::Unknown => None,
            NewerTsCheckState::Met => Some(true),
            NewerTsCheckState::NotMetYet => Some(false),
        }
    }

    fn collect_statistics(&mut self, dest: &mut Statistics) {
        self.cf_stats_backlog
            .add(&self.store.incremental_get_take_statistics());
        if let Some(scanner) = &mut self.scanner {
            self.cf_stats_backlog.add(&scanner.take_statistics());
        }
        if let Some(progress) = &mut self.scan_progress {
            progress.report(&self.cf_stats_backlog);
            progress.bytes = 0;
            progress.keys = 0;
        }
        dest.add(&self.cf_stats_backlog);
        self.cf_stats_backlog = Statistics::default();
    }

    fn scanned_bytes(&self) -> usize {
        let mut stats = self.cf_stats_backlog.clone();
        stats.add(&self.store.incremental_get_statistics());
        if let Some(scanner) = &self.scanner {
            stats.add(&scanner.statistics());
        }
        // CSE follows NextGen RU accounting here: total versions traversed, not
        // only visible entries returned to the executor.
        nextgen_scanned_bytes(&stats)
    }

    fn get_read_ts(&self) -> u64 {
        self.store.get_read_ts()
    }

    fn is_snapshot_sync(&self) -> bool {
        self.store.is_snapshot_sync()
    }
}
