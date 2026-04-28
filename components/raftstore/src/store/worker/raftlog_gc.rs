// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    error::Error as StdError,
    fmt::{self, Display, Formatter},
};

use engine_traits::{Engines, KvEngine, RaftEngine};
use file_system::{IoType, WithIoType};
use thiserror::Error;
use tikv_util::{
    box_try, debug, error,
    time::{Duration, Instant},
    warn,
    worker::{Runnable, RunnableWithTimer},
};

use crate::store::worker::metrics::*;

const MAX_GC_REGION_BATCH: usize = 512;
const MAX_REGION_NORMAL_GC_LOG_NUMBER: u64 = 10240;
const MAX_GC_LOG_NUMBER_PER_BATCH: u64 = 100000;

pub struct Task {
    region_id: u64,
    start_idx: u64,
    end_idx: u64,
    flush: bool,
    cb: Option<Box<dyn FnOnce() + Send>>,
}

impl Task {
    pub fn gc(region_id: u64, start: u64, end: u64) -> Self {
        Task {
            region_id,
            start_idx: start,
            end_idx: end,
            flush: false,
            cb: None,
        }
    }

    pub fn flush(mut self) -> Self {
        self.flush = true;
        self
    }

    pub fn when_done(mut self, callback: impl FnOnce() + Send + 'static) -> Self {
        self.cb = Some(Box::new(callback));
        self
    }
}

impl Display for Task {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "GC Raft Logs [region: {}, from: {}, to: {}, has_cb: {}]",
            self.region_id,
            self.start_idx,
            self.end_idx,
            self.cb.is_some()
        )
    }
}

#[derive(Debug, Error)]
enum Error {
    #[error("raftlog gc failed {0:?}")]
    Other(#[from] Box<dyn StdError + Sync + Send>),
}

pub struct Runner<EK: KvEngine, ER: RaftEngine> {
    tasks: Vec<Task>,
    engines: Engines<EK, ER>,
    compact_sync_interval: Duration,
}

impl<EK: KvEngine, ER: RaftEngine> Runner<EK, ER> {
    pub fn new(engines: Engines<EK, ER>, compact_log_interval: Duration) -> Runner<EK, ER> {
        Runner {
            engines,
            tasks: vec![],
            compact_sync_interval: compact_log_interval,
        }
    }

    fn raft_log_gc(&mut self, mut batch: ER::LogBatch) -> Result<(), Error> {
        fail::fail_point!("worker_gc_raft_log", |_| Ok(()));
        box_try!(self.engines.raft.consume(&mut batch, false));
        fail::fail_point!("worker_gc_raft_log_finished");
        Ok(())
    }

    fn maybe_pre_raft_log_gc(
        &mut self,
        total_cached: &mut u64,
        count: usize,
        region_id: u64,
        batch: &mut ER::LogBatch,
    ) {
        // When using raft-log-engine, only one record will be put into write batch for
        // one region. However, when using ps-engine, we have to push
        // region_count * raft_log_count_per_region records. We hereby propose a
        // workaround to eagerly GC some records in write batch, if there are too many
        // of them, which can lead to an OOM.
        // TODO A better way is that we can support delete range
        if *total_cached >= count as u64 * MAX_GC_LOG_NUMBER_PER_BATCH || *total_cached >= 2000000 {
            tikv_util::info!("maybe_pre_raft_log_gc"; "region_id" => region_id, "total_cached" => *total_cached);
            if let Err(e) = self.engines.raft.consume(batch, false) {
                error!("failed to partitially write gc task"; "err" => %e);
                RAFT_LOG_GC_FAILED.inc();
            } else {
                *batch = self.engines.raft.log_batch(count);
                *total_cached = 0;
            }
        }
    }

    fn flush(&mut self) {
        if self.tasks.is_empty() {
            return;
        }
        fail::fail_point!("worker_gc_raft_log_flush");
        // Sync wal of kv_db to make sure the data before apply_index has been persisted
        // to disk.
        let start = Instant::now();
        self.engines.kv.sync().unwrap_or_else(|e| {
            panic!("failed to sync kv_engine in raft_log_gc: {:?}", e);
        });
        RAFT_LOG_GC_KV_SYNC_DURATION_HISTOGRAM.observe(start.saturating_elapsed_secs());

        let tasks = std::mem::take(&mut self.tasks);
        let mut cbs = Vec::new();
        let mut batch = self.engines.raft.log_batch(tasks.len());
        let region_count = tasks.len();
        let mut total_cached: u64 = 0;
        let start = Instant::now();
        for t in tasks {
            debug!("gc raft log"; "region_id" => t.region_id, "start_index" => t.start_idx, "end_index" => t.end_idx);
            if let Some(cb) = t.cb {
                cbs.push(cb);
            }
            if t.start_idx == t.end_idx {
                // It's only for flush.
                continue;
            }
            if t.start_idx == 0 {
                RAFT_LOG_GC_SEEK_OPERATIONS.inc();
            } else if t.end_idx > t.start_idx + MAX_REGION_NORMAL_GC_LOG_NUMBER {
                warn!(
                    "gc raft log with a large range";
                    "region_id" => t.region_id,
                    "start_index" => t.start_idx,
                    "end_index" => t.end_idx,
                );
            }
            let mut start_idx = t.start_idx;
            while start_idx < t.end_idx {
                let end_idx = std::cmp::min(start_idx + MAX_GC_LOG_NUMBER_PER_BATCH, t.end_idx);
                if let Err(e) = self
                    .engines
                    .raft
                    .gc(t.region_id, start_idx, end_idx, &mut batch)
                {
                    error!("failed to gc"; "err" => %e);
                    RAFT_LOG_GC_FAILED.inc();
                }
                total_cached += end_idx - start_idx;
                self.maybe_pre_raft_log_gc(
                    &mut total_cached,
                    region_count,
                    t.region_id,
                    &mut batch,
                );
                start_idx = end_idx;
            }
        }
        if let Err(e) = self.raft_log_gc(batch) {
            error!("failed to write gc task"; "err" => %e);
            RAFT_LOG_GC_FAILED.inc();
        }
        RAFT_LOG_GC_WRITE_DURATION_HISTOGRAM.observe(start.saturating_elapsed_secs());
        for cb in cbs {
            cb();
        }
    }
}

impl<EK, ER> Runnable for Runner<EK, ER>
where
    EK: KvEngine,
    ER: RaftEngine,
{
    type Task = Task;

    fn run(&mut self, task: Task) {
        let _io_type_guard = WithIoType::new(IoType::ForegroundWrite);
        let flush_now = task.flush;
        self.tasks.push(task);
        // TODO: maybe they should also be batched even `flush_now` is true.
        if flush_now || self.tasks.len() > MAX_GC_REGION_BATCH {
            self.flush();
        }
    }

    fn shutdown(&mut self) {
        self.flush();
    }
}

impl<EK, ER> RunnableWithTimer for Runner<EK, ER>
where
    EK: KvEngine,
    ER: RaftEngine,
{
    fn on_timeout(&mut self) {
        self.flush();
    }

    fn get_interval(&self) -> Duration {
        self.compact_sync_interval
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{Arc, Mutex},
        time::Duration,
    };

    use engine_traits::{
        CacheStats, Error as EngineError, PerfContextExt, PerfContextKind, PerfLevel, RaftEngine,
        RaftEngineReadOnly, RaftLogBatch, ALL_CFS,
    };
    use kvproto::{
        metapb::Region,
        raft_serverpb::{
            RaftApplyState, RaftLocalState, RegionLocalState, StoreIdent, StoreRecoverState,
        },
    };
    use raft::eraftpb::Entry;
    use tempfile::Builder;

    use super::*;

    #[test]
    fn test_gc_raft_log() {
        let dir = Builder::new().prefix("gc-raft-log-test").tempdir().unwrap();
        let path_raft = dir.path().join("raft");
        let path_kv = dir.path().join("kv");
        let raft_db = engine_test::raft::new_engine(path_kv.to_str().unwrap(), None).unwrap();
        let kv_db = engine_test::kv::new_engine(path_raft.to_str().unwrap(), ALL_CFS).unwrap();
        let engines = Engines::new(kv_db, raft_db.clone());

        let mut runner = Runner {
            engines,
            tasks: vec![],
            compact_sync_interval: Duration::from_secs(5),
        };

        // generate raft logs
        let region_id = 1;
        let mut raft_wb = raft_db.log_batch(0);
        for i in 0..100 {
            let mut e = Entry::new();
            e.set_index(i);
            raft_wb.append(region_id, None, vec![e]).unwrap();
        }
        raft_db.consume(&mut raft_wb, false /* sync */).unwrap();

        let tbls = vec![
            (Task::gc(region_id, 0, 10), (0, 10), (10, 100)),
            (Task::gc(region_id, 0, 50), (0, 50), (50, 100)),
            (Task::gc(region_id, 50, 50), (0, 50), (50, 100)),
            (Task::gc(region_id, 50, 60), (0, 60), (60, 100)),
        ];

        for (task, not_exist_range, exist_range) in tbls {
            runner.run(task);
            runner.flush();
            raft_log_must_not_exist(&raft_db, 1, not_exist_range.0, not_exist_range.1);
            raft_log_must_exist(&raft_db, 1, exist_range.0, exist_range.1);
        }
    }

    fn raft_log_must_not_exist(
        raft_engine: &impl RaftEngine,
        region_id: u64,
        start_idx: u64,
        end_idx: u64,
    ) {
        for i in start_idx..end_idx {
            assert!(raft_engine.get_entry(region_id, i).unwrap().is_none());
        }
    }

    fn raft_log_must_exist(
        raft_engine: &impl RaftEngine,
        region_id: u64,
        start_idx: u64,
        end_idx: u64,
    ) {
        for i in start_idx..end_idx {
            assert!(raft_engine.get_entry(region_id, i).unwrap().is_some());
        }
    }

    #[derive(Clone)]
    struct CountingRaftEngine<ER> {
        inner: ER,
        gc_ranges: Arc<Mutex<Vec<(u64, u64, u64)>>>,
        consume_count: Arc<Mutex<usize>>,
    }

    impl<ER> CountingRaftEngine<ER> {
        fn new(inner: ER) -> Self {
            Self {
                inner,
                gc_ranges: Arc::new(Mutex::new(Vec::new())),
                consume_count: Arc::new(Mutex::new(0)),
            }
        }

        fn gc_ranges(&self) -> Vec<(u64, u64, u64)> {
            self.gc_ranges.lock().unwrap().clone()
        }

        fn consume_count(&self) -> usize {
            *self.consume_count.lock().unwrap()
        }
    }

    impl<ER: RaftEngine> PerfContextExt for CountingRaftEngine<ER> {
        type PerfContext = ER::PerfContext;

        fn get_perf_context(level: PerfLevel, kind: PerfContextKind) -> Self::PerfContext {
            ER::get_perf_context(level, kind)
        }
    }

    impl<ER: RaftEngine> RaftEngineReadOnly for CountingRaftEngine<ER> {
        fn is_empty(&self) -> engine_traits::Result<bool> {
            self.inner.is_empty()
        }

        fn get_store_ident(&self) -> engine_traits::Result<Option<StoreIdent>> {
            self.inner.get_store_ident()
        }

        fn get_prepare_bootstrap_region(&self) -> engine_traits::Result<Option<Region>> {
            self.inner.get_prepare_bootstrap_region()
        }

        fn get_raft_state(
            &self,
            raft_group_id: u64,
        ) -> engine_traits::Result<Option<RaftLocalState>> {
            self.inner.get_raft_state(raft_group_id)
        }

        fn get_region_state(
            &self,
            raft_group_id: u64,
            apply_index: u64,
        ) -> engine_traits::Result<Option<RegionLocalState>> {
            self.inner.get_region_state(raft_group_id, apply_index)
        }

        fn get_apply_state(
            &self,
            raft_group_id: u64,
            apply_index: u64,
        ) -> engine_traits::Result<Option<RaftApplyState>> {
            self.inner.get_apply_state(raft_group_id, apply_index)
        }

        fn get_flushed_index(
            &self,
            raft_group_id: u64,
            cf: &str,
        ) -> engine_traits::Result<Option<u64>> {
            self.inner.get_flushed_index(raft_group_id, cf)
        }

        fn get_dirty_mark(
            &self,
            raft_group_id: u64,
            tablet_index: u64,
        ) -> engine_traits::Result<bool> {
            self.inner.get_dirty_mark(raft_group_id, tablet_index)
        }

        fn get_recover_state(&self) -> engine_traits::Result<Option<StoreRecoverState>> {
            self.inner.get_recover_state()
        }

        fn get_entry(
            &self,
            raft_group_id: u64,
            index: u64,
        ) -> engine_traits::Result<Option<Entry>> {
            self.inner.get_entry(raft_group_id, index)
        }

        fn fetch_entries_to(
            &self,
            raft_group_id: u64,
            begin: u64,
            end: u64,
            max_size: Option<usize>,
            to: &mut Vec<Entry>,
        ) -> engine_traits::Result<usize> {
            self.inner
                .fetch_entries_to(raft_group_id, begin, end, max_size, to)
        }

        fn get_all_entries_to(
            &self,
            region_id: u64,
            buf: &mut Vec<Entry>,
        ) -> engine_traits::Result<()> {
            self.inner.get_all_entries_to(region_id, buf)
        }
    }

    impl<ER: RaftEngine> RaftEngine for CountingRaftEngine<ER> {
        type LogBatch = ER::LogBatch;

        fn log_batch(&self, capacity: usize) -> Self::LogBatch {
            self.inner.log_batch(capacity)
        }

        fn sync(&self) -> engine_traits::Result<()> {
            self.inner.sync()
        }

        fn consume(&self, batch: &mut Self::LogBatch, sync: bool) -> engine_traits::Result<usize> {
            *self.consume_count.lock().unwrap() += 1;
            self.inner.consume(batch, sync)
        }

        fn consume_and_shrink(
            &self,
            batch: &mut Self::LogBatch,
            sync: bool,
            max_capacity: usize,
            shrink_to: usize,
        ) -> engine_traits::Result<usize> {
            self.inner
                .consume_and_shrink(batch, sync, max_capacity, shrink_to)
        }

        fn clean(
            &self,
            raft_group_id: u64,
            first_index: u64,
            state: &RaftLocalState,
            batch: &mut Self::LogBatch,
        ) -> engine_traits::Result<()> {
            self.inner.clean(raft_group_id, first_index, state, batch)
        }

        fn gc(
            &self,
            raft_group_id: u64,
            from: u64,
            to: u64,
            _batch: &mut Self::LogBatch,
        ) -> engine_traits::Result<()> {
            self.gc_ranges
                .lock()
                .unwrap()
                .push((raft_group_id, from, to));
            Ok(())
        }

        fn delete_all_but_one_states_before(
            &self,
            raft_group_id: u64,
            apply_index: u64,
            batch: &mut Self::LogBatch,
        ) -> engine_traits::Result<()> {
            self.inner
                .delete_all_but_one_states_before(raft_group_id, apply_index, batch)
        }

        fn need_manual_purge(&self) -> bool {
            self.inner.need_manual_purge()
        }

        fn manual_purge(&self) -> engine_traits::Result<Vec<u64>> {
            self.inner.manual_purge()
        }

        fn flush_metrics(&self, instance: &str) {
            self.inner.flush_metrics(instance)
        }

        fn flush_stats(&self) -> Option<CacheStats> {
            self.inner.flush_stats()
        }

        fn reset_statistics(&self) {
            self.inner.reset_statistics()
        }

        fn stop(&self) {
            self.inner.stop()
        }

        fn dump_stats(&self) -> engine_traits::Result<String> {
            self.inner.dump_stats()
        }

        fn get_engine_size(&self) -> engine_traits::Result<u64> {
            self.inner.get_engine_size()
        }

        fn get_engine_path(&self) -> &str {
            self.inner.get_engine_path()
        }

        fn for_each_raft_group<E, F>(&self, f: &mut F) -> std::result::Result<(), E>
        where
            F: FnMut(u64) -> std::result::Result<(), E>,
            E: From<EngineError>,
        {
            self.inner.for_each_raft_group(f)
        }
    }

    #[test]
    fn test_gc_raft_log_split_large_region_range() {
        let dir = Builder::new()
            .prefix("gc-raft-log-split-large-range-test")
            .tempdir()
            .unwrap();
        let path_raft = dir.path().join("raft");
        let path_kv = dir.path().join("kv");
        let raft_db = engine_test::raft::new_engine(path_kv.to_str().unwrap(), None).unwrap();
        let kv_db = engine_test::kv::new_engine(path_raft.to_str().unwrap(), ALL_CFS).unwrap();
        let raft_db = CountingRaftEngine::new(raft_db);
        let engines = Engines::new(kv_db, raft_db.clone());

        let mut runner = Runner {
            engines,
            tasks: vec![],
            compact_sync_interval: Duration::from_secs(5),
        };

        runner.run(Task::gc(1, 1, MAX_GC_LOG_NUMBER_PER_BATCH * 2 + 2));
        runner.flush();

        assert_eq!(
            raft_db.gc_ranges(),
            vec![
                (1, 1, MAX_GC_LOG_NUMBER_PER_BATCH + 1),
                (
                    1,
                    MAX_GC_LOG_NUMBER_PER_BATCH + 1,
                    MAX_GC_LOG_NUMBER_PER_BATCH * 2 + 1
                ),
                (
                    1,
                    MAX_GC_LOG_NUMBER_PER_BATCH * 2 + 1,
                    MAX_GC_LOG_NUMBER_PER_BATCH * 2 + 2
                ),
            ]
        );
        assert_eq!(raft_db.consume_count(), 3);
    }
}
