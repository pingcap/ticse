// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Tells how much CPU each kind of work takes on threads that all kinds
//! share, where a thread's name can't tell it.

use std::{
    array::from_fn,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use collections::HashMap;
use lazy_static::lazy_static;

use crate::{
    poll_watch::{WORKS, Work},
    sys::thread::{Pid, process_id, thread_id, thread_stat},
};

/// How long polls of each kind of work kept one thread without blocking it.
#[derive(Default)]
pub struct PollTimes([AtomicU64; WORKS.len()]);

impl PollTimes {
    /// Nanoseconds by kind of work.
    pub fn load(&self) -> [u64; WORKS.len()] {
        self.0.each_ref().map(|time| time.load(Ordering::Relaxed))
    }

    #[doc(hidden)]
    pub fn set(&self, times: [u64; WORKS.len()]) {
        for (time, new) in self.0.iter().zip(times) {
            time.store(new, Ordering::Relaxed);
        }
    }
}

lazy_static! {
    static ref SHARED_THREADS: Mutex<HashMap<Pid, Arc<PollTimes>>> = Mutex::default();
}

struct SharedThread {
    id: Pid,
    polls: Arc<PollTimes>,
}

impl Drop for SharedThread {
    fn drop(&mut self) {
        SHARED_THREADS.lock().unwrap().remove(&self.id);
    }
}

thread_local! {
    static SHARED_THREAD: SharedThread = {
        let (id, polls) = (thread_id(), Arc::<PollTimes>::default());
        SHARED_THREADS.lock().unwrap().insert(id, polls.clone());
        SharedThread { id, polls }
    };
}

/// Counts a poll on this thread, which runs more than one kind of work.
pub(crate) fn note_poll(work: Work, time: Duration) {
    // Fails only while the thread ends.
    let _ = SHARED_THREAD.try_with(|thread| {
        thread.polls.0[work as usize].fetch_add(time.as_nanos() as u64, Ordering::Relaxed);
    });
}

/// The poll times of this thread, which runs more than one kind of work.
pub fn thread_polls() -> Option<Arc<PollTimes>> {
    SHARED_THREAD.try_with(|thread| thread.polls.clone()).ok()
}

/// Splits what one shared thread used among its kinds of work.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct CpuSplit {
    /// CPU seconds of the thread that are split already.
    time: f64,
    polls: [u64; WORKS.len()],
}

impl CpuSplit {
    pub fn new(time: f64, polls: [u64; WORKS.len()]) -> Self {
        Self { time, polls }
    }

    /// Splits the thread's new CPU time by the time that each kind of work was
    /// polled. A thread clock per poll would cost more than many polls do.
    pub fn advance(&mut self, time: f64, polls: [u64; WORKS.len()]) -> [f64; WORKS.len()] {
        let polled: [u64; WORKS.len()] = from_fn(|i| polls[i].saturating_sub(self.polls[i]));
        let all: u64 = polled.iter().sum();
        if all == 0 {
            // Nothing says whose it is yet. The next call counts it.
            return Default::default();
        }
        let used = (time - self.time).max(0.0);
        *self = Self { time, polls };
        polled.map(|polled| used * polled as f64 / all as f64)
    }
}

/// CPU time on the shared threads since this was created, by kind of work.
pub struct SharedCpu {
    threads: HashMap<Pid, CpuSplit>,
    cpu: [f64; WORKS.len()],
}

impl Default for SharedCpu {
    fn default() -> Self {
        Self {
            threads: thread_uses()
                .map(|(id, time, polls)| (id, CpuSplit::new(time, polls)))
                .collect(),
            cpu: Default::default(),
        }
    }
}

impl SharedCpu {
    pub fn update(&mut self) {
        let mut threads = HashMap::default();
        for (id, time, polls) in thread_uses() {
            // A new thread did all of its work since the last update.
            let mut split = self.threads.get(&id).copied().unwrap_or_default();
            let used = split.advance(time, polls);
            for (cpu, used) in self.cpu.iter_mut().zip(used) {
                *cpu += used;
            }
            threads.insert(id, split);
        }
        self.threads = threads;
    }

    /// CPU seconds up to the last update.
    pub fn seconds(&self, work: Work) -> f64 {
        self.cpu[work as usize]
    }

    /// Whether the thread's CPU time is counted here.
    pub fn includes(&self, thread: Pid) -> bool {
        self.threads.contains_key(&thread)
    }
}

/// The CPU seconds and poll times of each shared thread.
fn thread_uses() -> impl Iterator<Item = (Pid, f64, [u64; WORKS.len()])> {
    let process = process_id();
    let threads = SHARED_THREADS.lock().unwrap().clone();
    threads.into_iter().filter_map(move |(id, polls)| {
        let time = thread_stat(process, id).ok()?.total_cpu_time();
        Some((id, time, polls.load()))
    })
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use super::*;
    use crate::poll_watch::watch;

    #[test]
    fn test_cpu_follows_poll_time() {
        let mut polls = [1_000; WORKS.len()];
        let mut split = CpuSplit::new(5.0, polls);
        // No poll ended, so the second is not anyone's yet.
        assert_eq!(split.advance(6.0, polls), [0.0; WORKS.len()]);

        polls[Work::Read as usize] += 3_000;
        polls[Work::Network as usize] += 1_000;
        let mut expected = [0.0; WORKS.len()];
        expected[Work::Read as usize] = 1.5;
        expected[Work::Network as usize] = 0.5;
        assert_eq!(split.advance(7.0, polls), expected);

        polls[Work::Apply as usize] += 1;
        let used = split.advance(7.5, polls);
        assert_eq!(used[Work::Apply as usize], 0.5);
        assert_eq!(used.iter().sum::<f64>(), 0.5);
    }

    #[test]
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn test_shared_threads_are_measured() {
        let (sent, ended) = std::sync::mpsc::channel();
        let (end, wait) = std::sync::mpsc::channel::<()>();
        let mut cpu = SharedCpu::default();
        let thread = std::thread::spawn(move || {
            futures::executor::block_on(watch(Work::Read, async {
                let start = Instant::now();
                while start.elapsed() < Duration::from_millis(300) {
                    std::hint::spin_loop();
                }
            }));
            sent.send(thread_id()).unwrap();
            let _ = wait.recv();
        });
        let id = ended.recv().unwrap();
        cpu.update();
        assert!(cpu.includes(id));
        assert!(cpu.seconds(Work::Read) > 0.05, "{:?}", cpu.cpu);
        drop(end);
        thread.join().unwrap();
        cpu.update();
        assert!(!cpu.includes(id));
        assert!(!SHARED_THREADS.lock().unwrap().contains_key(&id));
    }
}
