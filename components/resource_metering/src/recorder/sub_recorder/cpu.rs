// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2024 PingCAP, Inc.

use collections::HashMap;
use tikv_util::sys::thread::{self, Pid, THREAD_NAME_HASHMAP, matches_thread_name_prefix};

use crate::{
    RawRecords, ThreadPoolType,
    metrics::STAT_TASK_COUNT,
    recorder::{
        SubRecorder,
        localstorage::{LocalStorage, SharedTagInfos},
    },
};

/// An implementation of [SubRecorder] for collecting cpu statistics.
///
/// `CpuRecorder` collects cpu usage at a fixed frequency.
///
/// See [SubRecorder] for more relevant designs.
///
/// [SubRecorder]: crate::recorder::SubRecorder
#[derive(Default)]
pub struct CpuRecorder {
    thread_stats: HashMap<Pid, ThreadStat>,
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
        let pid = thread::process_id();
        self.thread_stats.iter_mut().for_each(|(tid, thread_stat)| {
            let Some(cur_tag) = thread_stat.attached_tag.load_full() else {
                // Discard the baseline so untagged CPU cannot reach the next tag.
                // Keep skipping OS counter reads for inactive threads.
                thread_stat.stat = None;
                return;
            };
            let Ok(cur_stat) = thread::thread_stat(pid, *tid) else {
                thread_stat.stat = None;
                return;
            };
            STAT_TASK_COUNT.inc();
            if let Some(last_stat) = thread_stat.stat.replace(cur_stat) {
                if last_stat != cur_stat {
                    let delta_ms =
                        (cur_stat.total_cpu_time() - last_stat.total_cpu_time()) * 1_000.;
                    let record = records.entry(cur_tag).or_default();
                    record.add_cpu_time(delta_ms as u32, thread_stat.pool_type);
                }
            }
        });
    }

    fn cleanup(
        &mut self,
        _records: &mut RawRecords,
        _thread_stores: &mut HashMap<Pid, LocalStorage>,
    ) {
        const THREAD_STAT_LEN_THRESHOLD: usize = 500;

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
        let pid = thread::process_id();
        for (tid, stat) in &mut self.thread_stats {
            stat.stat = thread::thread_stat(pid, *tid).ok();
        }
    }

    fn thread_created(&mut self, id: Pid, store: &LocalStorage) {
        let pool_type = detect_thread_pool_type(id);
        self.thread_stats.insert(
            id,
            ThreadStat {
                attached_tag: store.attached_tag.clone(),
                stat: thread::thread_stat(thread::process_id(), id).ok(),
                pool_type,
            },
        );
    }
}

struct ThreadStat {
    attached_tag: SharedTagInfos,
    stat: Option<thread::ThreadStat>,
    pool_type: ThreadPoolType,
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

    use super::*;
    use crate::{RawRecords, TagInfos};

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
        LocalStorage {
            attached_tag: SharedTagInfos::new(Arc::new(TagInfos::new(
                0,
                region_id,
                0,
                vec![],
                Arc::new(vec![]),
            ))),
            ..Default::default()
        }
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
        let mut recorder = CpuRecorder::default();
        recorder.thread_created(thread::thread_id(), &store);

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
        let mut recorder = CpuRecorder::default();
        recorder.thread_created(thread::thread_id(), &store);
        recorder.tick(&mut RawRecords::default(), &mut HashMap::default());

        store.attached_tag.swap(None);
        untagged_work();
        let mut records = RawRecords::default();
        recorder.tick(&mut records, &mut HashMap::default());
        assert!(records.records.is_empty());

        let next_tag = tagged_store(2).attached_tag.load_full().unwrap();
        store.attached_tag.swap(Some(next_tag.clone()));
        recorder.tick(&mut records, &mut HashMap::default());
        assert_recorded_cpu(&records, &next_tag, 0);

        consume_cpu_time(50);
        recorder.tick(&mut records, &mut HashMap::default());
        assert_recorded_cpu(&records, &next_tag, 50);
    }

    #[test]
    fn test_resume_excludes_cpu_while_paused() {
        let store = tagged_store(1);
        let tag = store.attached_tag.load_full().unwrap();
        let mut recorder = CpuRecorder::default();
        recorder.thread_created(thread::thread_id(), &store);

        consume_cpu_time(200);
        let mut records = RawRecords::default();
        recorder.resume(&mut records, &mut HashMap::default());
        consume_cpu_time(50);
        recorder.tick(&mut records, &mut HashMap::default());
        assert_recorded_cpu(&records, &tag, 50);
    }

    #[test]
    fn test_record() {
        let info = Arc::new(TagInfos::new(0, 0, 0, vec![], Arc::new(b"abc".to_vec())));
        let store = LocalStorage {
            attached_tag: SharedTagInfos::new(info),
            ..Default::default()
        };
        let mut recorder = CpuRecorder::default();
        recorder.thread_created(thread::thread_id(), &store);
        let pid = thread::process_id();
        let tid = thread::thread_id();
        let prev_stat = recorder.thread_stats.get(&tid).unwrap().stat.unwrap();
        loop {
            let stat = thread::thread_stat(pid, tid).unwrap();
            let delta = stat.total_cpu_time() - prev_stat.total_cpu_time();
            if delta >= 0.001 {
                break;
            }
            heavy_job();
        }
        let mut records = RawRecords::default();
        recorder.tick(&mut records, &mut HashMap::default());
        assert!(!records.records.is_empty());
    }
}
