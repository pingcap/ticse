// Copyright 2026 PingCAP, Inc.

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

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

/// Memory buckets used for coprocessor memory accounting.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(usize)]
pub enum CopRequestMemoryCategory {
    /// Batch columns, row indexes, and projection output retained by executors.
    ScanBatch = 0,
    /// State retained by simple aggregation executors.
    SimpleAggrState = 1,
    /// Materialized coprocessor response data.
    Output = 2,
    /// TopN heap and evaluated ordering state.
    TopN = 3,
    /// Partitioned TopN heap and partition state.
    PartitionTopN = 4,
    /// Fast hash aggregation groups and states.
    FastHashAggregation = 5,
    /// Slow hash aggregation groups and states.
    SlowHashAggregation = 6,
    /// Stream aggregation keys and states.
    StreamAggregation = 7,
    /// Index lookup handles and ordering state.
    IndexLookup = 8,
    /// Selection predicate scratch rows and generated results.
    Selection = 9,
    /// Encoded coprocessor request payload retained while parsing.
    Input = 10,
}

impl CopRequestMemoryCategory {
    /// Stable metric label for this memory category.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ScanBatch => "scan_batch",
            Self::SimpleAggrState => "simple_aggr_state",
            Self::Output => "output",
            Self::TopN => "top_n",
            Self::PartitionTopN => "partition_top_n",
            Self::FastHashAggregation => "fast_hash_aggr",
            Self::SlowHashAggregation => "slow_hash_aggr",
            Self::StreamAggregation => "stream_aggr",
            Self::IndexLookup => "index_lookup",
            Self::Selection => "selection",
            Self::Input => "input",
        }
    }
}

const COP_REQUEST_MEMORY_CATEGORY_COUNT: usize = 11;
static COP_REQUEST_MEMORY_BYTES_BY_CATEGORY: [AtomicU64; COP_REQUEST_MEMORY_CATEGORY_COUNT] =
    [const { AtomicU64::new(0) }; COP_REQUEST_MEMORY_CATEGORY_COUNT];
static COP_REQUEST_MEMORY_PEAK_WINDOW_BYTES_BY_CATEGORY: [AtomicU64;
    COP_REQUEST_MEMORY_CATEGORY_COUNT] =
    [const { AtomicU64::new(0) }; COP_REQUEST_MEMORY_CATEGORY_COUNT];
static COP_REQUEST_MEMORY_COMPLETED_PEAK_BYTES_BY_CATEGORY: [AtomicU64;
    COP_REQUEST_MEMORY_CATEGORY_COUNT] =
    [const { AtomicU64::new(0) }; COP_REQUEST_MEMORY_CATEGORY_COUNT];
static COP_TRACKED_MEMORY_TOTAL_BYTES: AtomicU64 = AtomicU64::new(0);
static COP_TRACKED_MEMORY_TOTAL_PEAK_WINDOW_BYTES: AtomicU64 = AtomicU64::new(0);
static COP_TRACKED_MEMORY_TOTAL_COMPLETED_PEAK_BYTES: AtomicU64 = AtomicU64::new(0);
static COP_TRACKED_MEMORY_HAS_COMPLETED_PEAK_WINDOW: AtomicBool = AtomicBool::new(false);
static COP_TRACKED_MEMORY_PEAK_WINDOW_LAST_ROTATED: OnceLock<Mutex<Option<Instant>>> =
    OnceLock::new();
const COP_TRACKED_MEMORY_PEAK_WINDOW_DURATION: Duration = Duration::from_secs(60);

static COP_KEYSPACE_MEMORY_TRACKERS: OnceLock<Mutex<HashMap<u32, Arc<CopKeyspaceMemoryTracker>>>> =
    OnceLock::new();

#[derive(Debug, Default)]
struct CopKeyspaceMemoryTracker {
    current_bytes: AtomicU64,
    current_bytes_by_category: [AtomicU64; COP_REQUEST_MEMORY_CATEGORY_COUNT],
    peak_window_bytes: AtomicU64,
    peak_window_bytes_by_category: [AtomicU64; COP_REQUEST_MEMORY_CATEGORY_COUNT],
    completed_peak_bytes: AtomicU64,
    completed_peak_bytes_by_category: [AtomicU64; COP_REQUEST_MEMORY_CATEGORY_COUNT],
    has_completed_peak_window: AtomicBool,
}

impl CopKeyspaceMemoryTracker {
    fn add(&self, category: CopRequestMemoryCategory, bytes: u64) {
        let current = CopRequestMemoryTracker::add_to_counter(&self.current_bytes, bytes);
        self.peak_window_bytes.fetch_max(current, Ordering::Relaxed);
        let current = CopRequestMemoryTracker::add_to_counter(
            &self.current_bytes_by_category[category as usize],
            bytes,
        );
        self.peak_window_bytes_by_category[category as usize].fetch_max(current, Ordering::Relaxed);
    }

    fn subtract(&self, category: CopRequestMemoryCategory, bytes: u64) {
        CopRequestMemoryTracker::subtract_from_counter(&self.current_bytes, bytes);
        CopRequestMemoryTracker::subtract_from_counter(
            &self.current_bytes_by_category[category as usize],
            bytes,
        );
    }

    fn peak_bytes_by_category(&self, index: usize) -> u64 {
        if self.has_completed_peak_window.load(Ordering::Acquire) {
            self.completed_peak_bytes_by_category[index].load(Ordering::Relaxed)
        } else {
            self.peak_window_bytes_by_category[index].load(Ordering::Relaxed)
        }
    }

    fn total_peak_bytes(&self) -> u64 {
        if self.has_completed_peak_window.load(Ordering::Acquire) {
            self.completed_peak_bytes.load(Ordering::Relaxed)
        } else {
            self.peak_window_bytes.load(Ordering::Relaxed)
        }
    }

    fn rotate_peak_window(&self) {
        let peak = self.peak_window_bytes.swap(0, Ordering::Relaxed);
        self.completed_peak_bytes.store(peak, Ordering::Relaxed);
        self.peak_window_bytes.fetch_max(
            self.current_bytes.load(Ordering::Relaxed),
            Ordering::Relaxed,
        );
        for index in 0..COP_REQUEST_MEMORY_CATEGORY_COUNT {
            let peak = self.peak_window_bytes_by_category[index].swap(0, Ordering::Relaxed);
            self.completed_peak_bytes_by_category[index].store(peak, Ordering::Relaxed);
            self.peak_window_bytes_by_category[index].fetch_max(
                self.current_bytes_by_category[index].load(Ordering::Relaxed),
                Ordering::Relaxed,
            );
        }
        self.has_completed_peak_window
            .store(true, Ordering::Release);
    }
}

/// A point-in-time per-keyspace summary of tracked coprocessor memory.
#[derive(Clone, Debug)]
pub struct CopKeyspaceMemorySnapshot {
    /// The keyspace owning the tracked requests.
    pub keyspace_id: u32,
    /// Current and one-minute peak bytes for each operator category.
    pub categories: Vec<(CopRequestMemoryCategory, u64, u64)>,
    /// Current and one-minute peak bytes across all categories.
    pub total_bytes: u64,
    /// Peak bytes in the current or most recently completed one-minute window.
    pub total_peak_bytes: u64,
}

fn keyspace_memory_tracker(keyspace_id: u32) -> Arc<CopKeyspaceMemoryTracker> {
    let trackers = COP_KEYSPACE_MEMORY_TRACKERS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut trackers = trackers.lock().unwrap();
    if let Some(tracker) = trackers.get(&keyspace_id) {
        return Arc::clone(tracker);
    }
    let tracker = Arc::new(CopKeyspaceMemoryTracker::default());
    trackers.insert(keyspace_id, Arc::clone(&tracker));
    tracker
}

/// Returns current and peak tracked memory for keyspaces seen by coprocessor
/// requests.
pub fn cop_keyspace_memory_snapshots() -> Vec<CopKeyspaceMemorySnapshot> {
    let Some(trackers) = COP_KEYSPACE_MEMORY_TRACKERS.get() else {
        return Vec::new();
    };
    let trackers = trackers.lock().unwrap();
    trackers
        .iter()
        .map(|(keyspace_id, tracker)| {
            let categories = (0..COP_REQUEST_MEMORY_CATEGORY_COUNT)
                .map(|index| {
                    let category = cop_request_memory_category(index);
                    let current = tracker.current_bytes_by_category[index].load(Ordering::Relaxed);
                    let peak = tracker.peak_bytes_by_category(index);
                    (category, current, peak)
                })
                .collect();
            CopKeyspaceMemorySnapshot {
                keyspace_id: *keyspace_id,
                categories,
                total_bytes: tracker.current_bytes.load(Ordering::Relaxed),
                total_peak_bytes: tracker.total_peak_bytes(),
            }
        })
        .collect()
}

/// Removes idle keyspace trackers after their peak has been published.
pub fn prune_idle_cop_keyspace_memory_trackers() {
    let Some(trackers) = COP_KEYSPACE_MEMORY_TRACKERS.get() else {
        return;
    };
    trackers.lock().unwrap().retain(|_, tracker| {
        Arc::strong_count(tracker) > 1
            || tracker.current_bytes.load(Ordering::Relaxed) > 0
            || tracker.peak_window_bytes.load(Ordering::Relaxed) > 0
    });
}

fn cop_request_memory_category(index: usize) -> CopRequestMemoryCategory {
    use CopRequestMemoryCategory::*;
    [
        ScanBatch,
        SimpleAggrState,
        Output,
        TopN,
        PartitionTopN,
        FastHashAggregation,
        SlowHashAggregation,
        StreamAggregation,
        IndexLookup,
        Selection,
        Input,
    ][index]
}

/// Returns the estimated memory currently held by tracked coprocessor owners
/// in one category across all live requests in this process.
pub fn cop_request_memory_bytes_by_category(category: CopRequestMemoryCategory) -> u64 {
    COP_REQUEST_MEMORY_BYTES_BY_CATEGORY[category as usize].load(Ordering::Relaxed)
}

/// Returns the estimated memory currently held by all tracked coprocessor
/// owners in this process.
pub fn cop_tracked_memory_total_bytes() -> u64 {
    COP_TRACKED_MEMORY_TOTAL_BYTES.load(Ordering::Relaxed)
}

/// Returns the peak estimated memory in one category for the current
/// one-minute collection window (or the most recently completed window).
pub fn cop_request_memory_peak_window_bytes_by_category(category: CopRequestMemoryCategory) -> u64 {
    if !COP_TRACKED_MEMORY_HAS_COMPLETED_PEAK_WINDOW.load(Ordering::Relaxed) {
        COP_REQUEST_MEMORY_PEAK_WINDOW_BYTES_BY_CATEGORY[category as usize].load(Ordering::Relaxed)
    } else {
        COP_REQUEST_MEMORY_COMPLETED_PEAK_BYTES_BY_CATEGORY[category as usize]
            .load(Ordering::Relaxed)
    }
}

/// Returns the total memory peak for the current one-minute collection window
/// (or the most recently completed window).
pub fn cop_tracked_memory_total_peak_window_bytes() -> u64 {
    if !COP_TRACKED_MEMORY_HAS_COMPLETED_PEAK_WINDOW.load(Ordering::Relaxed) {
        COP_TRACKED_MEMORY_TOTAL_PEAK_WINDOW_BYTES.load(Ordering::Relaxed)
    } else {
        COP_TRACKED_MEMORY_TOTAL_COMPLETED_PEAK_BYTES.load(Ordering::Relaxed)
    }
}

/// Rotates peak counters after at least one minute. The first scrape
/// initializes the window; later rotations publish the completed window and
/// seed the next window with memory still live at the boundary.
pub fn rotate_cop_tracked_memory_peak_window() {
    let last_rotated = COP_TRACKED_MEMORY_PEAK_WINDOW_LAST_ROTATED.get_or_init(|| Mutex::new(None));
    let mut last_rotated = last_rotated.lock().unwrap();
    let now = Instant::now();
    let Some(previous) = *last_rotated else {
        *last_rotated = Some(now);
        return;
    };
    if now.duration_since(previous) < COP_TRACKED_MEMORY_PEAK_WINDOW_DURATION {
        return;
    }

    for index in 0..COP_REQUEST_MEMORY_CATEGORY_COUNT {
        let peak =
            COP_REQUEST_MEMORY_PEAK_WINDOW_BYTES_BY_CATEGORY[index].swap(0, Ordering::Relaxed);
        COP_REQUEST_MEMORY_COMPLETED_PEAK_BYTES_BY_CATEGORY[index].store(peak, Ordering::Relaxed);
        let current = COP_REQUEST_MEMORY_BYTES_BY_CATEGORY[index].load(Ordering::Relaxed);
        COP_REQUEST_MEMORY_PEAK_WINDOW_BYTES_BY_CATEGORY[index]
            .fetch_max(current, Ordering::Relaxed);
    }
    let peak = COP_TRACKED_MEMORY_TOTAL_PEAK_WINDOW_BYTES.swap(0, Ordering::Relaxed);
    COP_TRACKED_MEMORY_TOTAL_COMPLETED_PEAK_BYTES.store(peak, Ordering::Relaxed);
    let current = COP_TRACKED_MEMORY_TOTAL_BYTES.load(Ordering::Relaxed);
    COP_TRACKED_MEMORY_TOTAL_PEAK_WINDOW_BYTES.fetch_max(current, Ordering::Relaxed);
    if let Some(trackers) = COP_KEYSPACE_MEMORY_TRACKERS.get() {
        let trackers = trackers.lock().unwrap();
        for tracker in trackers.values() {
            tracker.rotate_peak_window();
        }
    }
    COP_TRACKED_MEMORY_HAS_COMPLETED_PEAK_WINDOW.store(true, Ordering::Relaxed);
    *last_rotated = Some(now);
}

fn add_cop_tracked_memory(category: CopRequestMemoryCategory, bytes: u64) {
    let current = CopRequestMemoryTracker::add_to_counter(
        &COP_REQUEST_MEMORY_BYTES_BY_CATEGORY[category as usize],
        bytes,
    );
    COP_REQUEST_MEMORY_PEAK_WINDOW_BYTES_BY_CATEGORY[category as usize]
        .fetch_max(current, Ordering::Relaxed);
    let total = CopRequestMemoryTracker::add_to_counter(&COP_TRACKED_MEMORY_TOTAL_BYTES, bytes);
    COP_TRACKED_MEMORY_TOTAL_PEAK_WINDOW_BYTES.fetch_max(total, Ordering::Relaxed);
}

fn subtract_cop_tracked_memory(category: CopRequestMemoryCategory, bytes: u64) {
    CopRequestMemoryTracker::subtract_from_counter(
        &COP_REQUEST_MEMORY_BYTES_BY_CATEGORY[category as usize],
        bytes,
    );
    CopRequestMemoryTracker::subtract_from_counter(&COP_TRACKED_MEMORY_TOTAL_BYTES, bytes);
}

/// Current and peak estimated memory held by one coprocessor request.
#[derive(Debug)]
pub struct CopRequestMemoryTracker {
    keyspace_id: u32,
    keyspace_tracker: Arc<CopKeyspaceMemoryTracker>,
    current_bytes: AtomicU64,
    peak_bytes: AtomicU64,
    current_bytes_by_category: [AtomicU64; COP_REQUEST_MEMORY_CATEGORY_COUNT],
    peak_bytes_by_category: [AtomicU64; COP_REQUEST_MEMORY_CATEGORY_COUNT],
}

impl Default for CopRequestMemoryTracker {
    fn default() -> Self {
        Self::new(0)
    }
}

impl CopRequestMemoryTracker {
    /// Creates a request tracker attributed to `keyspace_id`.
    pub fn new(keyspace_id: u32) -> Self {
        Self {
            keyspace_id,
            keyspace_tracker: keyspace_memory_tracker(keyspace_id),
            current_bytes: AtomicU64::new(0),
            peak_bytes: AtomicU64::new(0),
            current_bytes_by_category: [const { AtomicU64::new(0) };
                COP_REQUEST_MEMORY_CATEGORY_COUNT],
            peak_bytes_by_category: [const { AtomicU64::new(0) };
                COP_REQUEST_MEMORY_CATEGORY_COUNT],
        }
    }

    /// Returns the keyspace that owns this request.
    pub fn keyspace_id(&self) -> u32 {
        self.keyspace_id
    }

    /// Returns the estimated bytes currently held by this request.
    pub fn current_bytes(&self) -> u64 {
        self.current_bytes.load(Ordering::Relaxed)
    }

    /// Returns the peak estimated bytes held by this request.
    pub fn peak_bytes(&self) -> u64 {
        self.peak_bytes.load(Ordering::Relaxed)
    }

    /// Returns the current bytes charged to one memory category.
    pub fn current_bytes_by_category(&self, category: CopRequestMemoryCategory) -> u64 {
        self.current_bytes_by_category[category as usize].load(Ordering::Relaxed)
    }

    /// Returns the peak bytes charged to one memory category.
    pub fn peak_bytes_by_category(&self, category: CopRequestMemoryCategory) -> u64 {
        self.peak_bytes_by_category[category as usize].load(Ordering::Relaxed)
    }

    /// Charges operator-owned memory until the returned guard is resized or
    /// dropped.
    pub fn charge(
        self: &Arc<Self>,
        bytes: u64,
        category: CopRequestMemoryCategory,
    ) -> CopRequestMemoryCharge {
        self.add(bytes, category);
        CopRequestMemoryCharge {
            tracker: Arc::clone(self),
            category,
            bytes,
        }
    }

    /// Creates a charge for an owner tracked only by its coprocessor request.
    pub fn charge_for_owner(
        self: &Arc<Self>,
        bytes: u64,
        category: CopRequestMemoryCategory,
    ) -> MemoryCharge {
        self.add(bytes, category);
        MemoryCharge {
            tracker: None,
            request_tracker: Some((Arc::clone(self), category)),
            bytes,
        }
    }

    fn add(&self, bytes: u64, category: CopRequestMemoryCategory) {
        let current = Self::add_to_counter(&self.current_bytes, bytes);
        self.peak_bytes.fetch_max(current, Ordering::Relaxed);
        let current =
            Self::add_to_counter(&self.current_bytes_by_category[category as usize], bytes);
        self.peak_bytes_by_category[category as usize].fetch_max(current, Ordering::Relaxed);
        self.keyspace_tracker.add(category, bytes);
        add_cop_tracked_memory(category, bytes);
    }

    fn subtract(&self, bytes: u64, category: CopRequestMemoryCategory) {
        Self::subtract_from_counter(&self.current_bytes, bytes);
        Self::subtract_from_counter(&self.current_bytes_by_category[category as usize], bytes);
        self.keyspace_tracker.subtract(category, bytes);
        subtract_cop_tracked_memory(category, bytes);
    }

    fn add_to_counter(counter: &AtomicU64, bytes: u64) -> u64 {
        counter
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(bytes)
            })
            .expect("coprocessor request memory byte count overflow")
            + bytes
    }

    fn subtract_from_counter(counter: &AtomicU64, bytes: u64) {
        counter
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_sub(bytes)
            })
            .expect("coprocessor request memory byte count underflow");
    }
}

/// A request-only charge for memory that is not covered by a process-wide
/// tracker.
#[derive(Debug)]
pub struct CopRequestMemoryCharge {
    tracker: Arc<CopRequestMemoryTracker>,
    category: CopRequestMemoryCategory,
    bytes: u64,
}

impl CopRequestMemoryCharge {
    /// Resizes the charged operator-owned memory estimate.
    pub fn resize(&mut self, bytes: u64) {
        if bytes > self.bytes {
            self.tracker.add(bytes - self.bytes, self.category);
        } else if bytes < self.bytes {
            self.tracker.subtract(self.bytes - bytes, self.category);
        }
        self.bytes = bytes;
    }
}

impl Drop for CopRequestMemoryCharge {
    fn drop(&mut self) {
        self.tracker.subtract(self.bytes, self.category);
    }
}

/// A flat, thread-safe counter for estimated memory held by live owners.
#[derive(Debug, Default)]
pub struct MemoryTracker {
    current_bytes: AtomicU64,
    cop_category: Option<CopRequestMemoryCategory>,
}

impl MemoryTracker {
    /// Creates a tracker whose unscoped charges contribute to the process-wide
    /// coprocessor memory category. Charges attached to a request are counted
    /// through the request tracker instead.
    pub fn new_for_cop_category(category: CopRequestMemoryCategory) -> Self {
        Self {
            current_bytes: AtomicU64::new(0),
            cop_category: Some(category),
        }
    }

    /// Returns the number of bytes currently charged to this tracker.
    pub fn current_bytes(&self) -> u64 {
        self.current_bytes.load(Ordering::Relaxed)
    }

    /// Charges `bytes` to this tracker until the returned guard is dropped.
    pub fn charge(self: &Arc<Self>, bytes: u64) -> MemoryCharge {
        self.add(bytes);
        if let Some(category) = self.cop_category {
            add_cop_tracked_memory(category, bytes);
        }
        MemoryCharge {
            tracker: Some(Arc::clone(self)),
            request_tracker: None,
            bytes,
        }
    }

    /// Charges this tracker and the owning request until the returned guard is
    /// dropped.
    pub fn charge_for_request(
        self: &Arc<Self>,
        bytes: u64,
        request_tracker: &Arc<CopRequestMemoryTracker>,
        category: CopRequestMemoryCategory,
    ) -> MemoryCharge {
        self.add(bytes);
        request_tracker.add(bytes, category);
        MemoryCharge {
            tracker: Some(Arc::clone(self)),
            request_tracker: Some((Arc::clone(request_tracker), category)),
            bytes,
        }
    }

    fn add(&self, bytes: u64) {
        self.current_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_add(bytes)
            })
            .expect("memory tracker byte count overflow");
    }

    fn subtract(&self, bytes: u64) {
        self.current_bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                current.checked_sub(bytes)
            })
            .expect("memory tracker byte count underflow");
    }
}

/// An RAII charge that follows the owner of the tracked allocation.
#[derive(Debug)]
pub struct MemoryCharge {
    tracker: Option<Arc<MemoryTracker>>,
    request_tracker: Option<(Arc<CopRequestMemoryTracker>, CopRequestMemoryCategory)>,
    bytes: u64,
}

impl MemoryCharge {
    /// Changes this owner's charge to its new absolute estimated size.
    pub fn resize(&mut self, bytes: u64) {
        if bytes > self.bytes {
            if let Some(tracker) = &self.tracker {
                tracker.add(bytes - self.bytes);
                if self.request_tracker.is_none() {
                    if let Some(category) = tracker.cop_category {
                        add_cop_tracked_memory(category, bytes - self.bytes);
                    }
                }
            }
            if let Some((request_tracker, category)) = &self.request_tracker {
                request_tracker.add(bytes - self.bytes, *category);
            }
        } else if bytes < self.bytes {
            if let Some(tracker) = &self.tracker {
                tracker.subtract(self.bytes - bytes);
                if self.request_tracker.is_none() {
                    if let Some(category) = tracker.cop_category {
                        subtract_cop_tracked_memory(category, self.bytes - bytes);
                    }
                }
            }
            if let Some((request_tracker, category)) = &self.request_tracker {
                request_tracker.subtract(self.bytes - bytes, *category);
            }
        }
        self.bytes = bytes;
    }

    /// Returns the number of bytes currently held by this charge.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Resizes this charge and attaches it to a coprocessor request.
    pub fn track_for_request(
        &mut self,
        bytes: u64,
        request_tracker: &Arc<CopRequestMemoryTracker>,
        category: CopRequestMemoryCategory,
    ) {
        self.resize(bytes);
        match &self.request_tracker {
            Some((current_tracker, current_category))
                if Arc::ptr_eq(current_tracker, request_tracker)
                    && *current_category == category =>
            {
                return;
            }
            Some((current_tracker, current_category)) => {
                current_tracker.subtract(self.bytes, *current_category);
            }
            None => {
                if let Some(tracker) = &self.tracker {
                    if let Some(current_category) = tracker.cop_category {
                        subtract_cop_tracked_memory(current_category, self.bytes);
                    }
                }
            }
        }
        request_tracker.add(self.bytes, category);
        self.request_tracker = Some((Arc::clone(request_tracker), category));
    }
}

impl Drop for MemoryCharge {
    fn drop(&mut self) {
        if let Some(tracker) = &self.tracker {
            tracker.subtract(self.bytes);
            if self.request_tracker.is_none() {
                if let Some(category) = tracker.cop_category {
                    subtract_cop_tracked_memory(category, self.bytes);
                }
            }
        }
        if let Some((request_tracker, category)) = &self.request_tracker {
            request_tracker.subtract(self.bytes, *category);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex, atomic::Ordering};

    use super::{
        COP_TRACKED_MEMORY_HAS_COMPLETED_PEAK_WINDOW, CopRequestMemoryCategory,
        CopRequestMemoryTracker, MemoryTracker, cop_keyspace_memory_snapshots,
        cop_request_memory_bytes_by_category, cop_tracked_memory_total_bytes,
        cop_tracked_memory_total_peak_window_bytes,
    };

    static TEST_LOCK: Mutex<()> = Mutex::new(());

    #[test]
    fn request_memory_charge_tracks_current_and_peak_until_drop() {
        let _guard = TEST_LOCK.lock().unwrap();
        let global = Arc::new(MemoryTracker::default());
        let request = Arc::new(CopRequestMemoryTracker::default());
        let tracked_before =
            cop_request_memory_bytes_by_category(CopRequestMemoryCategory::ScanBatch);
        let total_before = cop_tracked_memory_total_bytes();
        let mut charge =
            global.charge_for_request(10, &request, CopRequestMemoryCategory::ScanBatch);
        assert_eq!(request.current_bytes(), 10);
        assert_eq!(request.peak_bytes(), 10);
        assert_eq!(
            request.current_bytes_by_category(CopRequestMemoryCategory::ScanBatch),
            10
        );
        assert_eq!(
            cop_request_memory_bytes_by_category(CopRequestMemoryCategory::ScanBatch),
            tracked_before + 10
        );
        assert_eq!(cop_tracked_memory_total_bytes(), total_before + 10);

        charge.resize(16);
        assert_eq!(request.current_bytes(), 16);
        assert_eq!(request.peak_bytes(), 16);
        assert_eq!(cop_tracked_memory_total_bytes(), total_before + 16);
        assert!(cop_tracked_memory_total_peak_window_bytes() >= total_before + 16);

        charge.resize(4);
        assert_eq!(request.current_bytes(), 4);
        assert_eq!(request.peak_bytes(), 16);
        assert_eq!(cop_tracked_memory_total_bytes(), total_before + 4);
        drop(charge);
        assert_eq!(request.current_bytes(), 0);
        assert_eq!(cop_tracked_memory_total_bytes(), total_before);
        assert_eq!(
            cop_request_memory_bytes_by_category(CopRequestMemoryCategory::ScanBatch),
            tracked_before
        );
        assert_eq!(
            request.current_bytes_by_category(CopRequestMemoryCategory::ScanBatch),
            0
        );
    }

    #[test]
    fn request_only_charge_does_not_update_global_memory_tracker() {
        let _guard = TEST_LOCK.lock().unwrap();
        let global = Arc::new(MemoryTracker::default());
        let request = Arc::new(CopRequestMemoryTracker::default());
        let tracked_before = cop_request_memory_bytes_by_category(CopRequestMemoryCategory::Output);
        let mut charge = request.charge_for_owner(12, CopRequestMemoryCategory::Output);

        assert_eq!(global.current_bytes(), 0);
        assert_eq!(request.current_bytes(), 12);
        assert_eq!(
            cop_request_memory_bytes_by_category(CopRequestMemoryCategory::Output),
            tracked_before + 12
        );
        charge.resize(20);
        assert_eq!(global.current_bytes(), 0);
        assert_eq!(request.current_bytes(), 20);
        drop(charge);
        assert_eq!(request.current_bytes(), 0);
        assert_eq!(
            cop_request_memory_bytes_by_category(CopRequestMemoryCategory::Output),
            tracked_before
        );
    }

    #[test]
    fn categorized_memory_charge_updates_process_total_until_drop() {
        let _guard = TEST_LOCK.lock().unwrap();
        let category = CopRequestMemoryCategory::Output;
        let tracker = Arc::new(MemoryTracker::new_for_cop_category(category));
        let category_before = cop_request_memory_bytes_by_category(category);
        let total_before = cop_tracked_memory_total_bytes();
        let mut charge = tracker.charge(8);

        assert_eq!(
            cop_request_memory_bytes_by_category(category),
            category_before + 8
        );
        assert_eq!(cop_tracked_memory_total_bytes(), total_before + 8);
        charge.resize(13);
        assert_eq!(
            cop_request_memory_bytes_by_category(category),
            category_before + 13
        );
        assert_eq!(cop_tracked_memory_total_bytes(), total_before + 13);
        drop(charge);
        assert_eq!(
            cop_request_memory_bytes_by_category(category),
            category_before
        );
        assert_eq!(cop_tracked_memory_total_bytes(), total_before);
    }

    #[test]
    fn request_memory_charge_updates_its_keyspace_aggregate() {
        let _guard = TEST_LOCK.lock().unwrap();
        let keyspace_id = u32::MAX - 17;
        let request = Arc::new(CopRequestMemoryTracker::new(keyspace_id));
        let charge = request.charge(32, CopRequestMemoryCategory::TopN);

        let snapshot = cop_keyspace_memory_snapshots()
            .into_iter()
            .find(|snapshot| snapshot.keyspace_id == keyspace_id)
            .expect("live request keyspace should have a memory snapshot");
        assert_eq!(snapshot.total_bytes, 32);
        assert_eq!(
            snapshot
                .categories
                .iter()
                .find(|(category, ..)| *category == CopRequestMemoryCategory::TopN)
                .map(|(_, current, _)| *current),
            Some(32)
        );

        drop(charge);
        let snapshot = cop_keyspace_memory_snapshots()
            .into_iter()
            .find(|snapshot| snapshot.keyspace_id == keyspace_id)
            .expect("request tracker is still live");
        assert_eq!(snapshot.total_bytes, 0);
    }

    #[test]
    fn new_keyspace_uses_current_peak_until_its_first_rotation() {
        let _guard = TEST_LOCK.lock().unwrap();
        let previously_completed =
            COP_TRACKED_MEMORY_HAS_COMPLETED_PEAK_WINDOW.swap(true, Ordering::Relaxed);
        let keyspace_id = u32::MAX - 18;
        let request = Arc::new(CopRequestMemoryTracker::new(keyspace_id));
        let mut charge = request.charge(32, CopRequestMemoryCategory::TopN);

        let current_window_snapshot = cop_keyspace_memory_snapshots()
            .into_iter()
            .find(|snapshot| snapshot.keyspace_id == keyspace_id)
            .expect("new keyspace should have a memory snapshot");
        request.keyspace_tracker.rotate_peak_window();
        charge.resize(48);
        let completed_window_snapshot = cop_keyspace_memory_snapshots()
            .into_iter()
            .find(|snapshot| snapshot.keyspace_id == keyspace_id)
            .expect("rotated keyspace should keep a memory snapshot");

        COP_TRACKED_MEMORY_HAS_COMPLETED_PEAK_WINDOW.store(previously_completed, Ordering::Relaxed);
        drop(charge);

        assert_eq!(current_window_snapshot.total_peak_bytes, 32);
        assert_eq!(
            current_window_snapshot
                .categories
                .iter()
                .find(|(category, ..)| *category == CopRequestMemoryCategory::TopN)
                .map(|(_, _, peak)| *peak),
            Some(32)
        );
        assert_eq!(completed_window_snapshot.total_peak_bytes, 32);
        assert_eq!(
            completed_window_snapshot
                .categories
                .iter()
                .find(|(category, ..)| *category == CopRequestMemoryCategory::TopN)
                .map(|(_, _, peak)| *peak),
            Some(32)
        );
    }
}
