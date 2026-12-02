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

use std::sync::{Arc, Mutex};

use rand::{Rng, SeedableRng, rngs::SmallRng};

use crate::TagInfos;

/// Shares one thread's tagged CPU time with its background recorder.
///
/// Create this value on the measured thread; clones share its CPU clock.
///
/// Tag boundaries and periodic samples settle the same baseline under one
/// mutex, so an in-flight sample cannot also be charged at tag removal.
/// A weighted reservoir retains one representative tag in proportion to CPU
/// consumed, alongside the active tag. This preserves sampled attribution
/// without favoring the last request or retaining a per-request queue or map.
#[derive(Clone)]
pub struct CpuTime {
    inner: Arc<Mutex<CpuTimeInner>>,
}

struct CpuTimeInner {
    clock: Option<CpuClock>,
    enabled: bool,
    active_tag: Option<Arc<TagInfos>>,
    sampled_tag: Option<Arc<TagInfos>>,
    baseline_ns: Option<u64>,
    pending_ns: u64,
    rng: Option<SmallRng>,
}

impl Default for CpuTime {
    fn default() -> Self {
        Self {
            inner: Arc::new(Mutex::new(CpuTimeInner {
                clock: CpuClock::current(),
                enabled: false,
                active_tag: None,
                sampled_tag: None,
                baseline_ns: None,
                pending_ns: 0,
                rng: None,
            })),
        }
    }
}

impl CpuTimeInner {
    fn now(&self) -> Option<u64> {
        self.clock.as_ref().and_then(CpuClock::now)
    }

    /// Replaces the retained tag with probability delta / accumulated CPU.
    fn record_cpu(&mut self, cpu_ns: u64) -> Option<Arc<TagInfos>> {
        if cpu_ns == 0 {
            return None;
        }
        let tag = self.active_tag.as_ref()?;
        let total_ns = self.pending_ns + cpu_ns;
        let same_tag = self
            .sampled_tag
            .as_ref()
            .is_some_and(|sampled| Arc::ptr_eq(sampled, tag));
        let replace = self.sampled_tag.is_none()
            || (!same_tag
                && self
                    .rng
                    .get_or_insert_with(SmallRng::from_entropy)
                    .gen_range(0..total_ns)
                    < cpu_ns);
        self.pending_ns = total_ns;
        if replace {
            self.sampled_tag.replace(tag.clone())
        } else {
            None
        }
    }

    fn settle(&mut self) -> (bool, Option<Arc<TagInfos>>) {
        let now = self.now();
        let retired = match (self.baseline_ns, now) {
            (Some(previous), Some(now)) => self.record_cpu(now.saturating_sub(previous)),
            _ => None,
        };
        self.baseline_ns = now;
        (now.is_some(), retired)
    }
}

impl CpuTime {
    /// Creates deterministic tag sampling for unit tests on the owning thread.
    #[cfg(test)]
    pub fn with_seed(seed: u64) -> Self {
        let cpu = Self::default();
        cpu.inner.lock().unwrap().rng = Some(SmallRng::seed_from_u64(seed));
        cpu
    }

    /// Starts a tagged execution segment on the owning thread.
    pub fn attach(&self, tag: Arc<TagInfos>) {
        let mut inner = self.inner.lock().unwrap();
        let previous_tag = inner.active_tag.replace(tag);
        inner.baseline_ns = if inner.enabled { inner.now() } else { None };
        drop(inner);
        drop(previous_tag);
    }

    /// Finishes the owning thread's current tagged execution segment.
    pub fn detach(&self) {
        let mut inner = self.inner.lock().unwrap();
        let retired = if inner.enabled {
            inner.settle().1
        } else {
            None
        };
        let active_tag = inner.active_tag.take();
        inner.baseline_ns = None;
        drop(inner);
        drop((active_tag, retired));
    }

    /// Enables recording at the current counter, excluding earlier CPU.
    pub fn resume(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.enabled = true;
        inner.pending_ns = 0;
        let retired = inner.sampled_tag.take();
        inner.baseline_ns = if inner.active_tag.is_some() {
            inner.now()
        } else {
            None
        };
        drop(inner);
        drop(retired);
    }

    /// Discards unreported CPU and stops reading the thread clock.
    pub fn pause(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.enabled = false;
        inner.pending_ns = 0;
        inner.baseline_ns = None;
        let retired = inner.sampled_tag.take();
        drop(inner);
        drop(retired);
    }

    /// Takes completed CPU plus the unreported part of an active segment.
    ///
    /// CPU is returned in whole milliseconds; fractional CPU and its weighted
    /// tag remain for the next collection. The boolean indicates a successful
    /// active-thread clock read. Inactive threads require no clock read.
    pub fn take(&self) -> (Option<Arc<TagInfos>>, u32, bool) {
        let mut inner = self.inner.lock().unwrap();
        if !inner.enabled {
            return (None, 0, false);
        }
        let (sampled, retired) = if inner.active_tag.is_some() {
            inner.settle()
        } else {
            (false, None)
        };
        let cpu_ms = inner.pending_ns / 1_000_000;
        inner.pending_ns %= 1_000_000;
        let tag = if cpu_ms == 0 {
            None
        } else if inner.pending_ns == 0 {
            inner.sampled_tag.take()
        } else {
            inner.sampled_tag.clone()
        };
        drop(inner);
        drop(retired);
        (tag, cpu_ms.min(u64::from(u32::MAX)) as u32, sampled)
    }
}

#[cfg(target_os = "linux")]
struct CpuClock(libc::clockid_t);

#[cfg(target_os = "linux")]
impl CpuClock {
    fn current() -> Option<Self> {
        let mut clock = 0;
        // Obtain the owning thread's clock once, so the recorder can read
        // that same clock instead of its own CLOCK_THREAD_CPUTIME_ID.
        let result = unsafe { libc::pthread_getcpuclockid(libc::pthread_self(), &mut clock) };
        (result == 0).then_some(Self(clock))
    }

    fn now(&self) -> Option<u64> {
        let mut time = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        if unsafe { libc::clock_gettime(self.0, &mut time) } != 0 {
            return None;
        }
        Some(time.tv_sec as u64 * 1_000_000_000 + time.tv_nsec as u64)
    }
}

#[cfg(target_os = "macos")]
struct CpuClock(tikv_util::sys::thread::Pid);

#[cfg(target_os = "macos")]
impl CpuClock {
    fn current() -> Option<Self> {
        Some(Self(tikv_util::sys::thread::thread_id()))
    }

    fn now(&self) -> Option<u64> {
        use tikv_util::sys::thread;
        let stat = thread::thread_stat(thread::process_id(), self.0).ok()?;
        Some((stat.s_time + stat.u_time) as u64 * 1_000)
    }
}

#[cfg(target_os = "macos")]
impl Drop for CpuClock {
    #[allow(deprecated)]
    fn drop(&mut self) {
        // thread_id() acquires a send right through mach_thread_self().
        unsafe {
            libc::mach_port_deallocate(tikv_util::sys::thread::process_id(), self.0);
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
struct CpuClock;

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
impl CpuClock {
    fn current() -> Option<Self> {
        None
    }

    fn now(&self) -> Option<u64> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tag(region_id: u64) -> Arc<TagInfos> {
        Arc::new(TagInfos::new(0, region_id, 0, vec![], Arc::new(vec![])))
    }

    fn record(cpu: &CpuTime, tag: &Arc<TagInfos>, cpu_ns: u64) {
        let mut inner = cpu.inner.lock().unwrap();
        inner.active_tag = Some(tag.clone());
        drop(inner.record_cpu(cpu_ns));
        inner.active_tag = None;
    }

    #[test]
    fn test_tag_sampling_follows_cpu_weight_in_either_order() {
        let heavy = tag(1);
        let light = tag(2);
        for heavy_first in [true, false] {
            let cpu = CpuTime::default();
            cpu.resume();
            cpu.inner.lock().unwrap().rng = Some(SmallRng::seed_from_u64(42));
            let mut heavy_samples = 0;
            for _ in 0..10_000 {
                if heavy_first {
                    record(&cpu, &heavy, 9_000_000);
                    record(&cpu, &light, 1_000_000);
                } else {
                    record(&cpu, &light, 1_000_000);
                    record(&cpu, &heavy, 9_000_000);
                }
                let (tag, cpu_ms, sampled) = cpu.take();
                assert_eq!(cpu_ms, 10);
                assert!(!sampled);
                heavy_samples += usize::from(Arc::ptr_eq(&tag.unwrap(), &heavy));
            }
            // A fixed seed makes this deterministic; allow a small margin
            // around the heavy tag's 90% share rather than pinning RNG output.
            assert!(
                (8_800..9_200).contains(&heavy_samples),
                "heavy samples: {}",
                heavy_samples
            );
        }
    }

    #[test]
    fn test_submillisecond_cpu_keeps_its_sampling_weight() {
        let first = tag(1);
        let second = tag(2);
        let cpu = CpuTime::default();
        cpu.resume();
        cpu.inner.lock().unwrap().rng = Some(SmallRng::seed_from_u64(42));
        let mut first_samples = 0;
        for _ in 0..10_000 {
            record(&cpu, &first, 300_000);
            let (tag, cpu_ms, _) = cpu.take();
            assert!(tag.is_none());
            assert_eq!(cpu_ms, 0);
            record(&cpu, &second, 700_000);
            let (tag, cpu_ms, _) = cpu.take();
            assert_eq!(cpu_ms, 1);
            first_samples += usize::from(Arc::ptr_eq(&tag.unwrap(), &first));
        }
        assert!(
            (2_800..3_200).contains(&first_samples),
            "first samples: {}",
            first_samples
        );
    }
}
