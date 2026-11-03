// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2024 PingCAP, Inc.

use collections::HashMap;
use tikv_util::sys::thread::{Pid, THREAD_NAME_HASHMAP, matches_thread_name_prefix};

use crate::{
    RawRecords, ThreadPoolType,
    metrics::STAT_TASK_COUNT,
    recorder::{SubRecorder, cpu_time::CpuTime, localstorage::LocalStorage},
};

/// An implementation of [SubRecorder] for collecting cpu statistics.
///
/// `CpuRecorder` periodically collects CPU measured at tag boundaries,
/// including the unreported CPU of active tags. Attribution among tags remains
/// sampled.
///
/// See [SubRecorder] for more relevant designs.
///
/// [SubRecorder]: crate::recorder::SubRecorder
#[derive(Default)]
pub struct CpuRecorder {
    thread_stats: HashMap<Pid, ThreadStat>,
    enabled: bool,
}

const UNIFIED_READ_POOL_THREAD: &str = "unified-read";
// Keep scheduler matching broad for CPU attribution. It matches both
// `sched-worker-*` and `sched-*` thread families.
const SCHEDULER_THREAD_PREFIX: &str = "sched";

#[inline]
fn matches_scheduler_thread_name(thread_name: &str) -> bool {
    matches_thread_name_prefix(thread_name, SCHEDULER_THREAD_PREFIX)
}

/// Detects the thread pool type from the thread name stored in
/// [`THREAD_NAME_HASHMAP`].
fn detect_thread_pool_type(tid: Pid) -> ThreadPoolType {
    let map = THREAD_NAME_HASHMAP.lock().unwrap();
    match map.get(&tid) {
        Some(name) => {
            if matches_thread_name_prefix(name, UNIFIED_READ_POOL_THREAD) {
                ThreadPoolType::UnifiedRead
            } else if matches_scheduler_thread_name(name) {
                ThreadPoolType::Scheduler
            } else {
                ThreadPoolType::Unknown
            }
        }
        None => ThreadPoolType::Unknown,
    }
}

impl SubRecorder for CpuRecorder {
    fn tick(&mut self, records: &mut RawRecords, _: &mut HashMap<Pid, LocalStorage>) {
        let records = &mut records.records;
        self.thread_stats.values_mut().for_each(|thread_stat| {
            let (tag, cpu_ms, sampled) = thread_stat.cpu_time.take();
            if sampled {
                STAT_TASK_COUNT.inc();
            }
            if let Some(tag) = tag {
                records
                    .entry(tag)
                    .or_default()
                    .add_cpu_time(cpu_ms, thread_stat.pool_type);
            }
        });
    }

    fn cleanup(
        &mut self,
        _records: &mut RawRecords,
        thread_stores: &mut HashMap<Pid, LocalStorage>,
    ) {
        const THREAD_STAT_LEN_THRESHOLD: usize = 500;

        self.thread_stats
            .retain(|tid, _| thread_stores.contains_key(tid));

        if self.thread_stats.capacity() > THREAD_STAT_LEN_THRESHOLD
            && self.thread_stats.len() < THREAD_STAT_LEN_THRESHOLD / 2
        {
            self.thread_stats.shrink_to(THREAD_STAT_LEN_THRESHOLD);
        }
    }

    fn resume(
        &mut self,
        _records: &mut RawRecords,
        _thread_stores: &mut HashMap<Pid, LocalStorage>,
    ) {
        self.enabled = true;
        for stat in self.thread_stats.values_mut() {
            stat.cpu_time.resume();
        }
    }

    fn pause(
        &mut self,
        _records: &mut RawRecords,
        _thread_stores: &mut HashMap<Pid, LocalStorage>,
    ) {
        self.enabled = false;
        for stat in self.thread_stats.values_mut() {
            stat.cpu_time.pause();
        }
    }

    fn thread_created(&mut self, id: Pid, store: &LocalStorage) {
        let pool_type = detect_thread_pool_type(id);
        if self.enabled {
            store.cpu_time.resume();
        } else {
            store.cpu_time.pause();
        }
        self.thread_stats.insert(
            id,
            ThreadStat {
                cpu_time: store.cpu_time.clone(),
                pool_type,
            },
        );
    }
}

struct ThreadStat {
    cpu_time: CpuTime,
    pool_type: ThreadPoolType,
}

impl Drop for CpuRecorder {
    fn drop(&mut self) {
        for stat in self.thread_stats.values() {
            stat.cpu_time.pause();
        }
    }
}

#[cfg(test)]
#[cfg(not(any(target_os = "linux", target_os = "macos")))]
mod tests {
    use super::*;

    #[test]
    fn test_record() {
        let mut recorder = CpuRecorder::default();
        let mut records = RawRecords::default();
        recorder.tick(&mut records, &mut HashMap::default());
        assert!(records.records.is_empty());
    }
}

#[cfg(test)]
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod tests {
    use std::sync::Arc;

    use tikv_util::sys::thread;

    use super::*;
    use crate::{RawRecords, TagInfos, recorder::localstorage::SharedTagInfos};

    fn heavy_job() -> u64 {
        let m: u64 = rand::random();
        let n: u64 = rand::random();
        let m = m ^ n;
        let n = m.wrapping_mul(n);
        let m = m.wrapping_add(n);
        let n = m & n;
        let m = m | n;
        m.wrapping_sub(n)
    }

    fn consume_cpu_time(ms: u32) {
        let begin = thread::current_thread_stat().unwrap().total_cpu_time();
        while thread::current_thread_stat().unwrap().total_cpu_time() - begin
            < f64::from(ms) / 1_000.
        {
            heavy_job();
        }
    }

    fn tagged_store(region_id: u64) -> LocalStorage {
        let tag = Arc::new(TagInfos::new(0, region_id, 0, vec![], Arc::new(vec![])));
        let store = LocalStorage {
            attached_tag: SharedTagInfos::new(tag.clone()),
            cpu_time: CpuTime::with_seed(42),
            ..Default::default()
        };
        store.cpu_time.attach(tag);
        store
    }

    fn running_recorder(store: &LocalStorage) -> CpuRecorder {
        let mut recorder = CpuRecorder::default();
        recorder.resume(&mut RawRecords::default(), &mut HashMap::default());
        recorder.thread_created(thread::thread_id(), store);
        recorder
    }

    fn assert_recorded_cpu(records: &RawRecords, tag: &Arc<TagInfos>, expected_ms: u32) {
        let actual_ms = records.records.get(tag).map_or(0, |record| record.cpu_time);
        // Allow for OS counter resolution and the CPU needed to sample the thread.
        const MAX_DRIFT_MS: u32 = 20;
        assert!(
            actual_ms.abs_diff(expected_ms) <= MAX_DRIFT_MS,
            "expected {} ms of tagged CPU, got {} ms",
            expected_ms,
            actual_ms
        );
    }

    #[test]
    fn test_excludes_cpu_before_thread_registration() {
        consume_cpu_time(200);
        let store = tagged_store(1);
        let tag = store.attached_tag.load_full().unwrap();
        let mut recorder = running_recorder(&store);

        consume_cpu_time(50);
        let mut records = RawRecords::default();
        recorder.tick(&mut records, &mut HashMap::default());
        assert_recorded_cpu(&records, &tag, 50);
    }

    #[test]
    fn test_excludes_untagged_cpu_before_next_tag() {
        check_cpu_after_untagged_interval(|| consume_cpu_time(200));
    }

    #[test]
    fn test_sleep_between_tags_records_current_cpu() {
        check_cpu_after_untagged_interval(|| {
            std::thread::sleep(std::time::Duration::from_millis(200));
        });
    }

    fn check_cpu_after_untagged_interval(untagged_work: impl FnOnce()) {
        let store = tagged_store(1);
        let mut recorder = running_recorder(&store);
        recorder.tick(&mut RawRecords::default(), &mut HashMap::default());

        store.cpu_time.detach();
        store.attached_tag.swap(None);
        untagged_work();
        let mut records = RawRecords::default();
        recorder.tick(&mut records, &mut HashMap::default());
        assert!(records.records.is_empty());

        let next_tag = tagged_store(2).attached_tag.load_full().unwrap();
        store.attached_tag.swap(Some(next_tag.clone()));
        store.cpu_time.attach(next_tag.clone());
        consume_cpu_time(50);
        recorder.tick(&mut records, &mut HashMap::default());
        assert_recorded_cpu(&records, &next_tag, 50);
    }

    #[test]
    fn test_records_tagged_bursts_separated_by_untagged_ticks() {
        let store = tagged_store(1);
        let tag = store.attached_tag.load_full().unwrap();
        let mut recorder = running_recorder(&store);
        let mut records = RawRecords::default();
        let begin = thread::current_thread_stat().unwrap().total_cpu_time();

        for _ in 0..20 {
            store.cpu_time.detach();
            store.attached_tag.swap(None);
            recorder.tick(&mut records, &mut HashMap::default());
            store.attached_tag.swap(Some(tag.clone()));
            store.cpu_time.attach(tag.clone());
            consume_cpu_time(5);
            recorder.tick(&mut records, &mut HashMap::default());
        }

        let elapsed_ms = (thread::current_thread_stat().unwrap().total_cpu_time() - begin) * 1_000.;
        assert_recorded_cpu(&records, &tag, elapsed_ms as u32);
    }

    #[test]
    fn test_records_completed_bursts_between_ticks() {
        let store = tagged_store(1);
        let tag = store.attached_tag.load_full().unwrap();
        let mut recorder = running_recorder(&store);
        let mut records = RawRecords::default();
        store.cpu_time.detach();
        let begin = thread::current_thread_stat().unwrap().total_cpu_time();

        for _ in 0..20 {
            store.cpu_time.attach(tag.clone());
            consume_cpu_time(5);
            store.cpu_time.detach();
            recorder.tick(&mut records, &mut HashMap::default());
        }

        let elapsed_ms = (thread::current_thread_stat().unwrap().total_cpu_time() - begin) * 1_000.;
        assert_recorded_cpu(&records, &tag, elapsed_ms as u32);
    }

    #[test]
    fn test_active_samples_and_detach_do_not_double_count_cpu() {
        let store = tagged_store(1);
        let tag = store.attached_tag.load_full().unwrap();
        let mut recorder = running_recorder(&store);
        let mut records = RawRecords::default();

        consume_cpu_time(50);
        recorder.tick(&mut records, &mut HashMap::default());
        consume_cpu_time(50);
        store.cpu_time.detach();
        recorder.tick(&mut records, &mut HashMap::default());
        assert_recorded_cpu(&records, &tag, 100);

        consume_cpu_time(200);
        recorder.tick(&mut records, &mut HashMap::default());
        assert_recorded_cpu(&records, &tag, 100);
    }

    #[test]
    fn test_drop_disables_thread_recording() {
        let store = tagged_store(1);
        let recorder = running_recorder(&store);
        drop(recorder);
        consume_cpu_time(5);
        let (tag, cpu_ns, sampled) = store.cpu_time.take();
        assert!(tag.is_none());
        assert_eq!(cpu_ns, 0);
        assert!(!sampled);
    }

    #[test]
    fn test_cleanup_stops_sampling_removed_threads() {
        let store = tagged_store(1);
        let mut recorder = running_recorder(&store);
        let tid = thread::thread_id();
        let mut stores = HashMap::default();
        stores.insert(tid, store);

        recorder.cleanup(&mut RawRecords::default(), &mut stores);
        assert!(recorder.thread_stats.contains_key(&tid));
        stores.clear();
        recorder.cleanup(&mut RawRecords::default(), &mut stores);
        assert!(recorder.thread_stats.is_empty());
    }

    #[test]
    fn test_resume_excludes_cpu_while_paused() {
        let store = tagged_store(1);
        let tag = store.attached_tag.load_full().unwrap();
        let mut recorder = running_recorder(&store);

        recorder.pause(&mut RawRecords::default(), &mut HashMap::default());
        consume_cpu_time(200);
        let mut records = RawRecords::default();
        recorder.resume(&mut records, &mut HashMap::default());
        consume_cpu_time(50);
        recorder.tick(&mut records, &mut HashMap::default());
        assert_recorded_cpu(&records, &tag, 50);
    }

    #[test]
    fn test_record() {
        let store = tagged_store(1);
        let mut recorder = running_recorder(&store);
        consume_cpu_time(5);
        let mut records = RawRecords::default();
        recorder.tick(&mut records, &mut HashMap::default());
        assert!(!records.records.is_empty());
    }
}
