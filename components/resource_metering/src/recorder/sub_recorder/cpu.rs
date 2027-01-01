// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2024 PingCAP, Inc.

use std::sync::Arc;

use collections::HashMap;
use tikv_util::{
    poll_watch::{WORKS, Work},
    shared_cpu::CpuSplit,
    sys::thread::{self, Pid, THREAD_NAME_HASHMAP, matches_thread_name_prefix},
};

use crate::{
    RawRecord, RawRecords, TagInfos, ThreadPoolType,
    metrics::STAT_TASK_COUNT,
    recorder::{
        SubRecorder,
        localstorage::{LocalStorage, SharedTagInfos, SharedUse},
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

/// The pool that does this work when it doesn't share threads.
fn pool_type_of_work(work: Work) -> ThreadPoolType {
    match work {
        Work::Read => ThreadPoolType::UnifiedRead,
        Work::Command => ThreadPoolType::Scheduler,
        Work::Network | Work::Forward | Work::Apply | Work::RaftLoop => ThreadPoolType::Unknown,
    }
}

/// The CPU time of a thread that several kinds of work share.
struct SharedThread {
    usage: SharedUse,
    split: CpuSplit,
    /// Seconds of each kind of work that no tag has been charged with yet.
    owed: [f64; WORKS.len()],
}

impl SharedThread {
    fn new(usage: &SharedUse, stat: &thread::ThreadStat) -> Self {
        usage.steps.lock().unwrap().clear();
        Self {
            usage: usage.clone(),
            split: CpuSplit::new(stat.total_cpu_time(), usage.polls.load()),
            owed: Default::default(),
        }
    }

    /// A pool's own thread charges all of its CPU time to the tags it works
    /// for. The same work is charged with all of its CPU time here.
    fn record(&mut self, time: f64, records: &mut HashMap<Arc<TagInfos>, RawRecord>) {
        let used = self.split.advance(time, self.usage.polls.load());
        let steps = std::mem::take(&mut *self.usage.steps.lock().unwrap());
        let mut all = [0; WORKS.len()];
        for ((_, work), steps) in &steps {
            all[*work as usize] += steps;
        }
        for work in WORKS {
            let owed = &mut self.owed[work as usize];
            match pool_type_of_work(work) {
                // These have no tags on their own threads either.
                ThreadPoolType::Unknown => *owed = 0.0,
                _ => *owed += used[work as usize],
            }
        }
        let owed = self.owed;
        for ((tag, work), steps) in steps {
            let share = steps as f64 / all[work as usize] as f64;
            let millis = (owed[work as usize] * share * 1_000.0) as u32;
            if millis > 0 {
                self.owed[work as usize] -= millis as f64 / 1_000.0;
                let record = records.entry(tag).or_default();
                record.add_cpu_time(millis, pool_type_of_work(work));
            }
        }
    }
}

impl SubRecorder for CpuRecorder {
    fn tick(&mut self, records: &mut RawRecords, _: &mut HashMap<Pid, LocalStorage>) {
        let records = &mut records.records;
        let pid = thread::process_id();
        self.thread_stats.iter_mut().for_each(|(tid, thread_stat)| {
            if let Some(shared) = &mut thread_stat.shared {
                if let Ok(stat) = thread::thread_stat(pid, *tid) {
                    STAT_TASK_COUNT.inc();
                    shared.record(stat.total_cpu_time(), records);
                }
                return;
            }
            let cur_tag = thread_stat.attached_tag.load_full();
            if let Some(cur_tag) = cur_tag {
                if let Ok(cur_stat) = thread::thread_stat(pid, *tid) {
                    STAT_TASK_COUNT.inc();
                    let last_stat = &thread_stat.stat;
                    if *last_stat != cur_stat {
                        let delta_ms =
                            (cur_stat.total_cpu_time() - last_stat.total_cpu_time()) * 1_000.;
                        let record = records.entry(cur_tag).or_default();
                        record.add_cpu_time(delta_ms as u32, thread_stat.pool_type);
                    }
                    thread_stat.stat = cur_stat;
                }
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
        let pid = thread::process_id();
        for (tid, stat) in &mut self.thread_stats {
            stat.stat = thread::thread_stat(pid, *tid).unwrap_or_default();
            if let Some(shared) = &mut stat.shared {
                *shared = SharedThread::new(&shared.usage, &stat.stat);
            }
        }
    }

    fn thread_created(&mut self, id: Pid, store: &LocalStorage) {
        let pool_type = detect_thread_pool_type(id);
        let stat = thread::thread_stat(thread::process_id(), id).unwrap_or_default();
        self.thread_stats.insert(
            id,
            ThreadStat {
                attached_tag: store.attached_tag.clone(),
                shared: (store.shared.as_ref()).map(|usage| SharedThread::new(usage, &stat)),
                stat,
                pool_type,
            },
        );
    }
}

struct ThreadStat {
    attached_tag: SharedTagInfos,
    shared: Option<SharedThread>,
    stat: thread::ThreadStat,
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
    use crate::{RawRecords, ReadCpuTag, TagInfos};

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

    #[test]
    fn test_record() {
        let info = Arc::new(TagInfos::new(
            0,
            0,
            0,
            ReadCpuTag::Excluded,
            Arc::new(b"abc".to_vec()),
        ));
        let store = LocalStorage {
            attached_tag: SharedTagInfos::new(info),
            ..Default::default()
        };
        let mut recorder = CpuRecorder::default();
        recorder.thread_created(thread::thread_id(), &store);
        let pid = thread::process_id();
        let tid = thread::thread_id();
        let prev_stat = &recorder.thread_stats.get(&tid).unwrap().stat;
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

    #[test]
    fn test_shared_thread() {
        let tag = |name: &str| {
            let name = Arc::new(name.as_bytes().to_vec());
            Arc::new(TagInfos::new(0, 0, 0, ReadCpuTag::Excluded, name))
        };
        let (a, b) = (tag("a"), tag("b"));
        let polls = |read: u64, command, network| {
            let mut polls = [0; WORKS.len()];
            polls[Work::Read as usize] = read;
            polls[Work::Command as usize] = command;
            polls[Work::Network as usize] = network;
            polls
        };
        let mut usage = SharedUse::new(Arc::default());
        let mut thread = SharedThread::new(&usage, &Default::default());
        let mut records = HashMap::default();

        // A read without a tag is paid for by the next tag, as on the pool's
        // own thread. What the network used isn't.
        usage.polls.set(polls(10, 0, 30));
        thread.record(0.4, &mut records);
        assert!(records.is_empty());

        // Three of four steps go to the first tag, for reads.
        let step = SharedUse::STEP;
        for _ in 0..6 {
            usage.charge(&a, Work::Read, step / 2);
        }
        usage.charge(&b, Work::Read, step);
        usage.charge(&b, Work::Command, step * 2);
        usage.charge(&a, Work::Network, step);
        usage.polls.set(polls(40, 10, 40));
        thread.record(0.9, &mut records);
        assert_eq!(records[&a].unified_read_cpu_time, 300);
        assert_eq!(records[&a].cpu_time, 300);
        assert_eq!(records[&b].unified_read_cpu_time, 100);
        assert_eq!(records[&b].scheduler_cpu_time, 100);
        assert_eq!(records[&b].cpu_time, 200);

        // Nothing is charged twice, and parts of a millisecond aren't lost.
        for i in 1..=10 {
            usage.charge(&a, Work::Read, step);
            usage.polls.set(polls(40 + i, 10, 40));
            thread.record(0.9 + i as f64 * 0.0005, &mut records);
        }
        assert!((304..=305).contains(&records[&a].unified_read_cpu_time));
    }

    #[test]
    fn test_cleanup_evicts_exited_threads() {
        let live_tid = thread::thread_id();
        let exited_tid = live_tid.wrapping_add(1_000_000);
        let store = LocalStorage::default();
        let mut recorder = CpuRecorder::default();
        recorder.thread_created(live_tid, &store);
        recorder.thread_created(exited_tid, &store);
        let mut stores = std::iter::once((live_tid, store)).collect();
        recorder.cleanup(&mut RawRecords::default(), &mut stores);

        assert_eq!(recorder.thread_stats.len(), 1);
        assert!(recorder.thread_stats.contains_key(&live_tid));
    }
}
