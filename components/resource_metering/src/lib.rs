// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.
// TODO(mornyx): crate doc.

#![allow(internal_features)]
#![feature(core_intrinsics)]

use std::{
    hash::{Hash, Hasher},
    intrinsics::unlikely,
    pin::Pin,
    sync::{
        Arc,
        atomic::Ordering::{Relaxed, SeqCst},
    },
    task::{Context, Poll},
};

pub use collector::Collector;
pub use config::{Config, ConfigManager, IoCollectionConfigSnapshot, io_collection_config};
pub use model::*;
pub use recorder::{
    CollectorGuard, CollectorId, CollectorRegHandle,
    ConfigChangeNotifier as RecorderConfigChangeNotifier, CpuRecorder, Recorder, RecorderBuilder,
    SummaryRecorder, init_recorder, record_logical_read_bytes, record_logical_write_bytes,
    record_network_in_bytes, record_network_out_bytes, record_read_keys, record_write_keys,
};
use recorder::{LocalStorage, LocalStorageRef, STORAGE};
pub use reporter::{
    ConfigChangeNotifier as ReporterConfigChangeNotifier, Reporter, Task,
    data_sink::DataSink,
    data_sink_reg::DataSinkRegHandle,
    init_reporter,
    pubsub::PubSubService,
    single_target::{AddressChangeNotifier, SingleTargetDataSink, init_single_target},
};
use tikv_util::{
    memory::HeapSize,
    sys::thread,
    warn,
    worker::{Scheduler, Worker},
};
use xxhash_rust::xxh3::Xxh3;

mod collector;
mod config;
pub mod error;
mod model;
mod recorder;
mod reporter;

pub(crate) mod metrics;

pub const MAX_THREAD_REGISTER_RETRY: u32 = 10;

/// This structure is used as a label to distinguish different request contexts.
///
/// In order to associate `ResourceMeteringTag` with a certain piece of code
/// logic, we added a function to [Future] to bind `ResourceMeteringTag` to the
/// specified future context. It is used in the main business logic of TiKV.
///
/// [Future]: futures::Future
pub struct ResourceMeteringTag {
    infos: Arc<TagInfos>,
    resource_tag_factory: ResourceTagFactory,
}

impl ResourceMeteringTag {
    /// This method is used to provide [ResourceMeteringTag] with the ability
    /// to attach to the thread local context.
    ///
    /// When you call this method, the `ResourceMeteringTag` itself will be
    /// attached to [STORAGE], and a [Guard] used to control the life of the
    /// tag is returned. When the `Guard` is discarded, the tag (and other
    /// fields if necessary) in `STORAGE` will be cleaned up.
    ///
    /// [STORAGE]: crate::localstorage::STORAGE
    pub fn attach(&self) -> Guard {
        STORAGE.with(move |s| {
            let mut ls = s.borrow_mut();

            if unlikely(!ls.registered && ls.register_failed_times < MAX_THREAD_REGISTER_RETRY) {
                ls.registered = self.resource_tag_factory.register_local_storage(&ls);
                if !ls.registered {
                    ls.register_failed_times += 1;
                }
            }

            // unexpected nested attachment
            if ls.is_set {
                debug_assert!(false, "nested attachment is not allowed");
                return Guard {
                    collect_kv_engine_block_reads: false,
                };
            }

            let prev_tag = ls.attached_tag.swap(Some(self.infos.clone()));
            debug_assert!(prev_tag.is_none());
            ls.is_set = true;
            ls.summary_cur_record.reset();

            let collect_kv_engine_block_reads =
                io_collection_config().detailed_io_collection_enabled();
            if collect_kv_engine_block_reads {
                tracker::begin_kv_engine_block_read_collection();
            }

            Guard {
                collect_kv_engine_block_reads,
            }
        })
    }
}

impl HeapSize for ResourceMeteringTag {
    fn approximate_heap_size(&self) -> usize {
        self.infos.approximate_mem_size()
    }
}

/// An RAII implementation of a [ResourceMeteringTag]. When this structure is
/// dropped (falls out of scope), the tag will be removed. You can also clean
/// up other data here if necessary.
///
/// See [ResourceMeteringTag::attach] for more information.
///
/// [ResourceMeteringTag]: crate::ResourceMeteringTag
/// [ResourceMeteringTag::attach]: crate::ResourceMeteringTag::attach
pub struct Guard {
    collect_kv_engine_block_reads: bool,
}

// Unlike attached_tag in STORAGE, summary_records will continue to grow as the
// request arrives. If the recorder thread is not working properly, these maps
// will never be cleaned up, so here we need to make some restrictions.
const MAX_SUMMARY_RECORDS_LEN: usize = 1000;

#[cfg(test)]
pub(crate) static IO_COLLECTION_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(test)]
pub(crate) struct IoCollectionConfigGuard {
    config: IoCollectionConfigSnapshot,
}

#[cfg(test)]
impl IoCollectionConfigGuard {
    pub(crate) fn set(network: bool, detailed: bool) -> Self {
        let guard = Self {
            config: io_collection_config(),
        };
        config::set_io_collection_config(network, detailed);
        guard
    }
}

#[cfg(test)]
impl Drop for IoCollectionConfigGuard {
    fn drop(&mut self) {
        config::set_io_collection_config(
            self.config.network_io_collection_enabled(),
            self.config.detailed_io_collection_enabled(),
        );
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        let block_read_count = if self.collect_kv_engine_block_reads {
            tracker::finish_kv_engine_block_read_collection()
        } else {
            0
        };
        STORAGE.with(|s| {
            let mut ls = s.borrow_mut();

            if !ls.is_set {
                return;
            }
            ls.is_set = false;

            // If the shared tag is occupied by the recorder thread
            // with `SharedTagInfos::load_full`, spin wait for releasing.
            let tag = loop {
                let tag = ls.attached_tag.swap(None);
                if let Some(t) = tag {
                    break t;
                }
            };

            if !ls.summary_enable.load(SeqCst) {
                return;
            }
            if tag.extra_attachment.is_empty() {
                return;
            }
            if block_read_count != 0 && io_collection_config().detailed_io_collection_enabled() {
                ls.summary_cur_record
                    .kv_engine_block_read_count
                    .fetch_add(block_read_count, Relaxed);
            }
            let cur_record = ls.summary_cur_record.take_and_reset();
            if cur_record.is_empty() {
                return;
            }
            let mut records = ls.summary_records.lock().unwrap();
            if let Some(record) = records.get(&tag) {
                record.merge(&cur_record);
            } else {
                // See MAX_SUMMARY_RECORDS_LEN.
                if records.len() < MAX_SUMMARY_RECORDS_LEN {
                    records.insert(tag, cur_record);
                }
            }
        })
    }
}

#[derive(Clone)]
pub struct ResourceTagFactory {
    scheduler: Scheduler<recorder::Task>,
}

impl ResourceTagFactory {
    fn new(scheduler: Scheduler<recorder::Task>) -> Self {
        Self { scheduler }
    }

    pub fn new_for_test() -> Self {
        Self {
            scheduler: Worker::new("mock-resource-tag-factory")
                .lazy_build("mock-resource-tag-factory")
                .scheduler(),
        }
    }

    pub fn new_tag(&self, context: &kvproto::kvrpcpb::Context) -> ResourceMeteringTag {
        let tag_infos = TagInfos::from_rpc_context(context);
        ResourceMeteringTag {
            infos: Arc::new(tag_infos),
            resource_tag_factory: self.clone(),
        }
    }

    /// Creates a tag with raw outer key ranges for a read request.
    pub fn new_tag_with_key_ranges(
        &self,
        context: &kvproto::kvrpcpb::Context,
        raw_key_ranges: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> ResourceMeteringTag {
        let tag_infos = TagInfos::from_rpc_context_with_key_ranges(context, raw_key_ranges);
        ResourceMeteringTag {
            infos: Arc::new(tag_infos),
            resource_tag_factory: self.clone(),
        }
    }

    fn register_local_storage(&self, storage: &LocalStorage) -> bool {
        let lsr = LocalStorageRef {
            id: thread::thread_id(),
            storage: storage.clone(),
        };
        match self.scheduler.schedule(recorder::Task::ThreadReg(lsr)) {
            Ok(_) => true,
            Err(err) => {
                warn!("failed to register thread"; "err" => ?err);
                false
            }
        }
    }
}

/// This trait extends the standard [Future].
///
/// When the user imports [FutureExt], all futures in its module (such as async
/// block) will additionally support the [FutureExt::in_resource_metering_tag]
/// method. This method can bind a [ResourceMeteringTag] to the scope of this
/// future (actually, it is stored in the local storage of the thread where
/// `Future` is located). During the polling period of the future, we can
/// continue to observe the system resources used by the thread in which it is
/// located, which is associated with `ResourceMeteringTag` and is also stored
/// in thread local storage. There is a background thread that continuously
/// summarizes the storage of each thread and reports it regularly.
///
/// [Future]: futures::Future
pub trait FutureExt: Sized {
    /// Call this method on the async block where you want to observe metrics to
    /// bind the [ResourceMeteringTag] extracted from the request context.
    #[inline]
    fn in_resource_metering_tag(self, tag: ResourceMeteringTag) -> InTags<Self> {
        InTags { inner: self, tag }
    }
}

impl<T: std::future::Future> FutureExt for T {}

/// See [FutureExt].
pub trait StreamExt: Sized {
    #[inline]
    fn in_resource_metering_tag(self, tag: ResourceMeteringTag) -> InTags<Self> {
        InTags { inner: self, tag }
    }
}

impl<T: futures::Stream> StreamExt for T {}

/// This structure is the return value of the
/// [FutureExt::in_resource_metering_tag] method, which wraps the original
/// [Future] with a [ResourceMeteringTag].
///
/// see [FutureExt] for more information.
///
/// [Future]: futures::Future
#[pin_project::pin_project]
pub struct InTags<T> {
    #[pin]
    inner: T,
    tag: ResourceMeteringTag,
}

impl<T: std::future::Future> std::future::Future for InTags<T> {
    type Output = T::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        let _guard = this.tag.attach();
        this.inner.poll(cx)
    }
}

impl<T: futures::Stream> futures::Stream for InTags<T> {
    type Item = T::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.project();
        let _guard = this.tag.attach();
        this.inner.poll_next(cx)
    }
}

/// This structure is the actual internal data of [ResourceMeteringTag], and all
/// internal data comes from the request's [Context] and the request itself.
///
/// Range identity uses a cached 128-bit fingerprint instead of comparing all
/// keys on every aggregation. Fingerprint collisions can merge range
/// statistics. Fields are immutable outside this crate so the cached hashes
/// stay valid.
///
/// [Context]: kvproto::kvrpcpb::Context
#[derive(Debug, Clone)]
pub struct TagInfos {
    store_id: u64,
    region_id: u64,
    peer_id: u64,
    /// Raw outer-key spans for read requests. Non-empty `(k, k)` represents an
    /// exact point. Other pairs represent forward `[start, end)` ranges, with
    /// an empty end meaning unbounded. `(empty, empty)` retains the unbounded
    /// range meaning, so an API v1 empty-key point is indistinguishable here.
    raw_key_ranges: Vec<(Vec<u8>, Vec<u8>)>,
    extra_attachment: Arc<Vec<u8>>,
    ranges_hash: u128,
    tag_hash: u64,
}

impl TagInfos {
    /// Creates immutable tag information and hashes its payload once.
    pub fn new(
        store_id: u64,
        region_id: u64,
        peer_id: u64,
        raw_key_ranges: Vec<(Vec<u8>, Vec<u8>)>,
        extra_attachment: Arc<Vec<u8>>,
    ) -> Self {
        let mut hasher = Xxh3::new();
        raw_key_ranges.hash(&mut hasher);
        let ranges_hash = hasher.digest128();
        let mut hasher = Xxh3::new();
        (store_id, region_id, peer_id, ranges_hash, &extra_attachment).hash(&mut hasher);
        Self {
            store_id,
            region_id,
            peer_id,
            raw_key_ranges,
            extra_attachment,
            ranges_hash,
            tag_hash: hasher.finish(),
        }
    }

    /// Returns the store associated with this tag.
    pub fn store_id(&self) -> u64 {
        self.store_id
    }

    /// Returns the region associated with this tag.
    pub fn region_id(&self) -> u64 {
        self.region_id
    }

    /// Returns the peer associated with this tag.
    pub fn peer_id(&self) -> u64 {
        self.peer_id
    }

    /// Returns the original ranges retained for hot-range statistics.
    pub fn raw_key_ranges(&self) -> &[(Vec<u8>, Vec<u8>)] {
        &self.raw_key_ranges
    }

    /// Returns the resource group tag retained for reporting.
    pub fn extra_attachment(&self) -> &Arc<Vec<u8>> {
        &self.extra_attachment
    }

    pub fn from_rpc_context(context: &kvproto::kvrpcpb::Context) -> Self {
        Self::from_rpc_context_with_key_ranges(context, vec![])
    }

    /// Creates tag information with raw outer key ranges for a read request.
    pub fn from_rpc_context_with_key_ranges(
        context: &kvproto::kvrpcpb::Context,
        raw_key_ranges: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Self {
        let peer = context.get_peer();
        Self::new(
            peer.get_store_id(),
            context.get_region_id(),
            peer.get_id(),
            raw_key_ranges,
            Arc::new(Vec::from(context.get_resource_group_tag())),
        )
    }
}

impl Default for TagInfos {
    fn default() -> Self {
        Self::new(0, 0, 0, vec![], Arc::new(vec![]))
    }
}

impl PartialEq for TagInfos {
    fn eq(&self, other: &Self) -> bool {
        self.ranges_hash == other.ranges_hash
            && self.store_id == other.store_id
            && self.region_id == other.region_id
            && self.peer_id == other.peer_id
            && self.extra_attachment == other.extra_attachment
    }
}

impl Eq for TagInfos {}

impl Hash for TagInfos {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.tag_hash.hash(state);
    }
}

impl HeapSize for TagInfos {
    fn approximate_heap_size(&self) -> usize {
        self.raw_key_ranges.approximate_heap_size() + self.extra_attachment.approximate_heap_size()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tag_infos_range_identity() {
        let ranges = vec![(vec![b'a'; 10_000], vec![b'b'; 10_000]); 100];
        let tag = Arc::new(TagInfos::new(
            1,
            2,
            3,
            ranges.clone(),
            Arc::new(b"tag".to_vec()),
        ));
        let same = Arc::new(TagInfos::new(
            1,
            2,
            3,
            ranges.clone(),
            Arc::new(b"tag".to_vec()),
        ));
        assert!(!Arc::ptr_eq(&tag, &same));
        assert_eq!(tag, same);
        let mut records = collections::HashMap::default();
        records.insert(tag, 1);
        assert_eq!(records.insert(same.clone(), 2), Some(1));
        for different in [
            TagInfos::new(4, 2, 3, ranges.clone(), Arc::new(b"tag".to_vec())),
            TagInfos::new(1, 4, 3, ranges.clone(), Arc::new(b"tag".to_vec())),
            TagInfos::new(1, 2, 4, ranges.clone(), Arc::new(b"tag".to_vec())),
            TagInfos::new(1, 2, 3, ranges, Arc::new(b"other".to_vec())),
        ] {
            assert_ne!(*same, different);
            assert!(records.insert(Arc::new(different), 3).is_none());
        }
        assert_eq!(records.len(), 5);
        assert_eq!(
            TagInfos::default(),
            TagInfos::from_rpc_context(&Default::default())
        );
    }

    #[test]
    fn test_tag_infos_range_hash_preserves_boundaries() {
        let ranges = [
            vec![],
            vec![(vec![], vec![])],
            vec![(b"ab".to_vec(), b"c".to_vec())],
            vec![(b"a".to_vec(), b"bc".to_vec())],
            vec![
                (b"a".to_vec(), b"b".to_vec()),
                (b"c".to_vec(), b"d".to_vec()),
            ],
            vec![
                (b"c".to_vec(), b"d".to_vec()),
                (b"a".to_vec(), b"b".to_vec()),
            ],
        ];
        let mut records = collections::HashMap::default();
        for range in ranges {
            let tag = TagInfos::new(1, 2, 3, range, Arc::default());
            assert!(records.insert(tag, ()).is_none());
        }
        assert_eq!(records.len(), 6);
    }

    #[test]
    fn test_tag_infos_eq_uses_full_fingerprint() {
        let tag = TagInfos::default();
        let mut same_fingerprint = tag.clone();
        // Simulate a fingerprint collision: equality deliberately ignores the
        // original ranges and accepts the cached range identity.
        same_fingerprint.raw_key_ranges = vec![(b"a".to_vec(), b"b".to_vec())];
        assert_eq!(tag, same_fingerprint);

        let mut records = collections::HashMap::default();
        records.insert(tag.clone(), ());
        for bit in [0, 64] {
            let mut different = tag.clone();
            // Keep the map hash identical to force Eq to distinguish both
            // halves of the 128-bit fingerprint.
            different.ranges_hash ^= 1u128 << bit;
            assert_ne!(tag, different);
            assert!(records.insert(different, ()).is_none());
        }
        assert_eq!(records.len(), 3);
    }

    #[test]
    fn test_tag_infos_hash_only_reads_cache() {
        #[derive(Default)]
        struct BytesHashed(usize);

        impl Hasher for BytesHashed {
            fn finish(&self) -> u64 {
                0
            }

            fn write(&mut self, bytes: &[u8]) {
                self.0 += bytes.len();
            }
        }

        let tag = TagInfos::new(
            1,
            2,
            3,
            vec![(vec![b'a'; 10_000], vec![b'b'; 10_000]); 100],
            Arc::new(vec![b't'; 10_000]),
        );
        for tag in [TagInfos::default(), tag] {
            let mut hasher = BytesHashed::default();
            tag.hash(&mut hasher);
            assert_eq!(hasher.0, size_of::<u64>());
        }
    }

    #[test]
    fn test_attach() {
        // Use a thread created by ourself. If we use unit test thread directly,
        // the test results may be affected by parallel testing.
        std::thread::spawn(|| {
            let resource_tag_factory = ResourceTagFactory::new_for_test();
            let tag = ResourceMeteringTag {
                infos: Arc::new(TagInfos::new(1, 2, 3, vec![], Arc::new(b"12345".to_vec()))),
                resource_tag_factory,
            };
            {
                let _guard = tag.attach();
                STORAGE.with(|s| {
                    let ls = s.borrow_mut();
                    let local_tag = ls.attached_tag.swap(None);
                    assert!(local_tag.is_some());
                    let tag_infos = local_tag.unwrap();
                    assert_eq!(tag_infos, tag.infos);
                    assert!(ls.attached_tag.swap(Some(tag_infos)).is_none());
                });
                // drop here.
            }
            STORAGE.with(|s| {
                let ls = s.borrow_mut();
                let local_tag = ls.attached_tag.swap(None);
                assert!(local_tag.is_none());
            });
        })
        .join()
        .unwrap();
    }

    #[test]
    fn test_guard_records_block_reads_only_in_active_detailed_io_scope() {
        let _test_guard = IO_COLLECTION_TEST_LOCK.lock().unwrap();
        let _config_guard = IoCollectionConfigGuard::set(false, false);
        std::thread::spawn(|| {
            let resource_tag_factory = ResourceTagFactory::new_for_test();
            let tag = ResourceMeteringTag {
                infos: Arc::new(TagInfos::new(
                    1,
                    2,
                    3,
                    vec![],
                    Arc::new(b"block-read-only".to_vec()),
                )),
                resource_tag_factory,
            };

            for (network, detailed, expected) in [
                (false, false, 0),
                (false, true, 0),
                (true, false, 0),
                (true, true, 9),
            ] {
                config::set_io_collection_config(network, detailed);
                STORAGE.with(|s| {
                    let ls = s.borrow_mut();
                    ls.summary_enable.store(true, SeqCst);
                    ls.summary_records.lock().unwrap().clear();
                    ls.summary_cur_record.reset();
                });

                {
                    let _guard = tag.attach();
                    for _ in 0..9 {
                        tracker::record_kv_engine_block_read();
                    }
                }

                STORAGE.with(|s| {
                    let ls = s.borrow();
                    let records = ls.summary_records.lock().unwrap();
                    if expected == 0 {
                        assert!(records.is_empty());
                    } else {
                        assert_eq!(records.len(), 1);
                        assert_eq!(
                            records
                                .get(&tag.infos)
                                .unwrap()
                                .kv_engine_block_read_count
                                .load(Relaxed),
                            expected
                        );
                    }
                });
            }

            config::set_io_collection_config(true, true);
            STORAGE.with(|s| {
                let ls = s.borrow_mut();
                ls.summary_records.lock().unwrap().clear();
                ls.summary_cur_record.reset();
            });
            let guard = tag.attach();
            tracker::record_kv_engine_block_read();
            config::set_io_collection_config(true, false);
            drop(guard);
            STORAGE.with(|s| {
                assert!(s.borrow().summary_records.lock().unwrap().is_empty());
            });

            config::set_io_collection_config(true, false);
            let guard = tag.attach();
            tracker::record_kv_engine_block_read();
            config::set_io_collection_config(true, true);
            drop(guard);
            STORAGE.with(|s| {
                assert!(s.borrow().summary_records.lock().unwrap().is_empty());
            });
        })
        .join()
        .unwrap();
    }
}
