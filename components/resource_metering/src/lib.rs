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
        Arc, OnceLock,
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
use recorder::{LocalStorage, LocalStorageRef, STORAGE, SharedUse};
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
    poll_watch::Stopwatch,
    shared_cpu::thread_polls,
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
#[derive(Clone)]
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
                if Stopwatch::start().is_some() {
                    ls.shared = thread_polls().map(SharedUse::new);
                }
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
            if let Some(shared) = &mut ls.shared {
                shared.attached();
            }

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
            if let Some(shared) = &mut ls.shared {
                shared.detached(&tag);
            }
            if tag.extra_attachment().is_empty() {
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
            let key = &tag.summary_key;
            key.hash_value();
            let mut records = ls.summary_records.lock().unwrap();
            if let Some(record) = records.get(key) {
                record.merge(&cur_record);
            } else {
                // See MAX_SUMMARY_RECORDS_LEN.
                if records.len() < MAX_SUMMARY_RECORDS_LEN {
                    records.insert(key.clone(), cur_record);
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
        self.new_tag_from_infos(TagInfos::from_rpc_context(context))
    }

    /// Creates a metering tag from the request's prepared identity.
    pub fn new_tag_from_infos(&self, infos: TagInfos) -> ResourceMeteringTag {
        ResourceMeteringTag {
            infos: Arc::new(infos),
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

/// Read CPU attribution for load-based splitting.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub enum ReadCpuTag {
    #[default]
    Excluded,
    Point,
    /// Raw outer-key bounds of a forward scan. An empty end is unbounded.
    Span(Box<[u8]>, Box<[u8]>),
}

impl HeapSize for ReadCpuTag {
    fn approximate_heap_size(&self) -> usize {
        match self {
            Self::Excluded | Self::Point => 0,
            Self::Span(start, end) => start.len() + end.len(),
        }
    }
}

/// Returns whether the raw outer-key bounds identify exactly one key.
pub fn is_raw_point_range(start: &[u8], end: &[u8]) -> bool {
    (!start.is_empty() && start == end)
        || (end.len() == start.len() + 1 && end[start.len()] == 0 && end.starts_with(start))
}

/// Identity used to aggregate summaries across reads served by the same peer.
#[derive(Clone, Debug)]
pub(crate) struct SummaryTagKey {
    cached_hash: OnceLock<u64>,
    store_id: u64,
    region_id: u64,
    peer_id: u64,
    extra_attachment: Arc<Vec<u8>>,
}

impl SummaryTagKey {
    fn hash_value(&self) -> u64 {
        *self.cached_hash.get_or_init(|| {
            let mut hasher = Xxh3::new();
            (
                self.store_id,
                self.region_id,
                self.peer_id,
                &self.extra_attachment,
            )
                .hash(&mut hasher);
            hasher.finish()
        })
    }
}

impl PartialEq for SummaryTagKey {
    fn eq(&self, other: &Self) -> bool {
        self.store_id == other.store_id
            && self.region_id == other.region_id
            && self.peer_id == other.peer_id
            && self.hash_value() == other.hash_value()
            && self.extra_attachment == other.extra_attachment
    }
}

impl Eq for SummaryTagKey {}

impl Hash for SummaryTagKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash_value());
    }
}

/// Request identity and read CPU attribution carried by [ResourceMeteringTag].
#[derive(Debug, Clone)]
pub struct TagInfos {
    cached_hash: OnceLock<u64>,
    pub(crate) summary_key: SummaryTagKey,
    read_cpu_tag: ReadCpuTag,
}

impl TagInfos {
    /// Creates tag information without hashing the request identity.
    pub fn new(
        store_id: u64,
        region_id: u64,
        peer_id: u64,
        read_cpu_tag: ReadCpuTag,
        extra_attachment: Arc<Vec<u8>>,
    ) -> Self {
        Self {
            cached_hash: OnceLock::new(),
            summary_key: SummaryTagKey {
                cached_hash: OnceLock::new(),
                store_id,
                region_id,
                peer_id,
                extra_attachment,
            },
            read_cpu_tag,
        }
    }

    /// Creates a tag excluded from read CPU attribution.
    pub fn from_rpc_context(context: &kvproto::kvrpcpb::Context) -> Self {
        Self::from_rpc_context_with_read_cpu_tag(context, ReadCpuTag::Excluded)
    }

    /// Creates a tag with the request's read CPU attribution.
    pub fn from_rpc_context_with_read_cpu_tag(
        context: &kvproto::kvrpcpb::Context,
        read_cpu_tag: ReadCpuTag,
    ) -> Self {
        let peer = context.get_peer();
        Self::new(
            peer.get_store_id(),
            context.get_region_id(),
            peer.get_id(),
            read_cpu_tag,
            Arc::new(Vec::from(context.get_resource_group_tag())),
        )
    }

    fn from_summary_key(summary_key: SummaryTagKey) -> Arc<Self> {
        Arc::new(Self {
            cached_hash: OnceLock::from(summary_key.hash_value()),
            summary_key,
            read_cpu_tag: ReadCpuTag::Excluded,
        })
    }

    /// Returns the store that served the request.
    #[inline]
    pub fn store_id(&self) -> u64 {
        self.summary_key.store_id
    }

    /// Returns the request's Region ID.
    #[inline]
    pub fn region_id(&self) -> u64 {
        self.summary_key.region_id
    }

    /// Returns the request's peer ID.
    #[inline]
    pub fn peer_id(&self) -> u64 {
        self.summary_key.peer_id
    }

    /// Returns the read CPU attribution.
    #[inline]
    pub fn read_cpu_tag(&self) -> &ReadCpuTag {
        &self.read_cpu_tag
    }

    /// Returns the shared resource group tag from the request context.
    #[inline]
    pub fn extra_attachment(&self) -> &Arc<Vec<u8>> {
        &self.summary_key.extra_attachment
    }

    /// Returns the lazily cached XXH3 hash of all identity fields, reusing the
    /// summary identity hash.
    #[inline]
    fn hash_value(&self) -> u64 {
        *self.cached_hash.get_or_init(|| {
            let summary_hash = self.summary_key.hash_value();
            if matches!(self.read_cpu_tag, ReadCpuTag::Excluded) {
                return summary_hash;
            }
            let mut hasher = Xxh3::new();
            (summary_hash, &self.read_cpu_tag).hash(&mut hasher);
            hasher.finish()
        })
    }
}

impl Default for TagInfos {
    fn default() -> Self {
        Self::new(0, 0, 0, ReadCpuTag::Excluded, Arc::default())
    }
}

impl PartialEq for TagInfos {
    fn eq(&self, other: &Self) -> bool {
        // Check the inexpensive IDs before initializing either payload hash.
        // A different hash rejects unequal tags without comparing their payloads.
        // Matching hashes still need a full comparison to handle collisions.
        self.summary_key == other.summary_key
            && self.hash_value() == other.hash_value()
            && self.read_cpu_tag == other.read_cpu_tag
    }
}

impl Eq for TagInfos {}

impl Hash for TagInfos {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash_value());
    }
}

impl HeapSize for TagInfos {
    fn approximate_heap_size(&self) -> usize {
        self.read_cpu_tag.approximate_heap_size() + self.extra_attachment().approximate_heap_size()
    }
}

#[cfg(test)]
mod tests {
    use collections::HashMap;

    use super::*;

    fn hash_tag(tag: &TagInfos) -> u64 {
        let mut hasher = Xxh3::new();
        tag.hash(&mut hasher);
        hasher.finish()
    }

    #[test]
    fn test_tag_constructors_preserve_equality() {
        let mut context = kvproto::kvrpcpb::Context::default();
        let default_tag = TagInfos::default();
        assert_eq!(default_tag, TagInfos::from_rpc_context(&context));
        assert_eq!(hash_tag(&default_tag), hash_tag(&default_tag.clone()));

        context.mut_peer().set_store_id(1);
        context.mut_peer().set_id(3);
        context.set_region_id(2);
        context.set_resource_group_tag(b"resource-group".to_vec());
        let span = ReadCpuTag::Span(b"start".as_slice().into(), b"end".as_slice().into());
        let tag = TagInfos::from_rpc_context_with_read_cpu_tag(&context, span.clone());
        let same = TagInfos::new(1, 2, 3, span.clone(), Arc::new(b"resource-group".to_vec()));
        assert_eq!(tag.store_id(), 1);
        assert_eq!(tag.region_id(), 2);
        assert_eq!(tag.peer_id(), 3);
        assert_eq!(tag.read_cpu_tag(), &span);
        assert_eq!(tag.extra_attachment().as_slice(), b"resource-group");
        assert!(tag.summary_key.cached_hash.get().is_none());
        assert!(same.summary_key.cached_hash.get().is_none());
        assert!(tag.cached_hash.get().is_none());
        assert!(same.cached_hash.get().is_none());
        for (store_id, region_id, peer_id) in [(4, 2, 3), (1, 4, 3), (1, 2, 4)] {
            let different = TagInfos::new(
                store_id,
                region_id,
                peer_id,
                span.clone(),
                tag.extra_attachment().clone(),
            );
            assert_ne!(tag, different);
            assert_ne!(different, tag);
            assert!(tag.cached_hash.get().is_none());
            assert!(different.cached_hash.get().is_none());
        }
        let unhashed_clone = tag.clone();
        assert_eq!(tag, same);
        assert!(tag.summary_key.cached_hash.get().is_some());
        assert!(same.summary_key.cached_hash.get().is_some());
        assert!(tag.cached_hash.get().is_some());
        assert!(same.cached_hash.get().is_some());
        let hash = hash_tag(&tag);
        assert!(unhashed_clone.cached_hash.get().is_none());
        assert_eq!(tag, same);
        assert_eq!(same, tag);
        assert_eq!(tag, unhashed_clone);
        assert!(unhashed_clone.cached_hash.get().is_some());
        assert_eq!(tag, tag.clone());
        assert_eq!(hash, hash_tag(&same));
        assert_eq!(tag, same);
        assert_eq!(
            TagInfos::from_rpc_context(&context),
            TagInfos::new(
                1,
                2,
                3,
                ReadCpuTag::Excluded,
                Arc::new(b"resource-group".to_vec())
            )
        );
        let mut records = HashMap::default();
        records.insert(Arc::new(tag), 1);
        *records.entry(Arc::new(same)).or_insert(0) += 1;
        assert_eq!(records.len(), 1);
        assert_eq!(*records.values().next().unwrap(), 2);
    }

    #[test]
    fn test_read_cpu_tag_identity_keeps_summary_separate() {
        let context = kvproto::kvrpcpb::Context::default();
        let new_tag = |read_tag| {
            Arc::new(TagInfos::from_rpc_context_with_read_cpu_tag(
                &context, read_tag,
            ))
        };
        let excluded = new_tag(ReadCpuTag::Excluded);
        let point = new_tag(ReadCpuTag::Point);
        let span = new_tag(ReadCpuTag::Span(Box::new([1]), Box::new([3])));
        let second_span = new_tag(ReadCpuTag::Span(Box::new([2]), Box::new([4])));
        let mut records = RawRecords::default();
        for tag in [
            excluded.clone(),
            point.clone(),
            new_tag(ReadCpuTag::Point),
            span.clone(),
            second_span.clone(),
        ] {
            records.records.entry(tag).or_default().cpu_time += 1;
        }
        assert_eq!(records.records.len(), 4);
        assert_eq!(records.records[&point].cpu_time, 2);
        assert_ne!(hash_tag(&excluded), hash_tag(&point));
        assert_ne!(hash_tag(&point), hash_tag(&span));
        assert_eq!(span.summary_key, second_span.summary_key);
        assert_eq!(
            TagInfos::from_summary_key(span.summary_key.clone()),
            excluded
        );
    }

    #[test]
    fn test_hash_collisions_preserve_distinct_tags() {
        let tag = TagInfos::default();
        hash_tag(&tag);
        let mut records = HashMap::default();
        records.insert(Arc::new(tag.clone()), 0);
        let different_tags = [
            TagInfos::new(1, 0, 0, ReadCpuTag::Excluded, Arc::default()),
            TagInfos::new(0, 1, 0, ReadCpuTag::Excluded, Arc::default()),
            TagInfos::new(0, 0, 1, ReadCpuTag::Excluded, Arc::default()),
            TagInfos::new(
                0,
                0,
                0,
                ReadCpuTag::Span(Box::new([1]), Box::new([2])),
                Arc::default(),
            ),
            TagInfos::new(0, 0, 0, ReadCpuTag::Excluded, Arc::new(vec![1])),
        ];
        for (i, different) in IntoIterator::into_iter(different_tags).enumerate() {
            // Force a fingerprint collision; equality must still check each field.
            different
                .cached_hash
                .set(*tag.cached_hash.get().unwrap())
                .unwrap();
            assert_ne!(tag, different);
            assert_eq!(hash_tag(&tag), hash_tag(&different));
            let different = Arc::new(different);
            records.insert(different.clone(), i + 1);
            assert_eq!(records.get(&different), Some(&(i + 1)));
        }
        assert_eq!(records.len(), 6);
        assert_eq!(records.get(&Arc::new(tag)), Some(&0));
    }

    #[test]
    fn test_hashing_large_tags_only_writes_cached_hash() {
        #[derive(Default)]
        struct CachedHashOnly {
            value: u64,
            writes: usize,
        }

        impl Hasher for CachedHashOnly {
            fn finish(&self) -> u64 {
                assert_eq!(self.writes, 1);
                self.value
            }

            fn write(&mut self, _: &[u8]) {
                panic!("tag hashing must not traverse the payload");
            }

            fn write_u64(&mut self, value: u64) {
                self.value = value;
                self.writes += 1;
            }
        }

        for size in [0, 1024, 1024 * 1024] {
            let tag = Arc::new(TagInfos::new(
                1,
                2,
                3,
                ReadCpuTag::Span(vec![1; size].into(), vec![2; size].into()),
                Arc::new(vec![3; size]),
            ));
            assert!(tag.cached_hash.get().is_none());
            for _ in 0..10 {
                let mut hasher = CachedHashOnly::default();
                tag.hash(&mut hasher);
                assert_eq!(tag.cached_hash.get(), Some(&hasher.finish()));
            }
            let mut records =
                std::collections::HashMap::with_hasher(std::hash::BuildHasherDefault::<
                    CachedHashOnly,
                >::default());
            records.insert(tag.clone(), 1);
            // Growing the map rehashes the resident large tag using only its cache.
            records.reserve(128);
            assert_eq!(records.get(&tag), Some(&1));
        }
    }

    #[test]
    fn test_attach() {
        // Use a thread created by ourself. If we use unit test thread directly,
        // the test results may be affected by parallel testing.
        std::thread::spawn(|| {
            let resource_tag_factory = ResourceTagFactory::new_for_test();
            let tag = ResourceMeteringTag {
                infos: Arc::new(TagInfos::new(
                    1,
                    2,
                    3,
                    ReadCpuTag::Excluded,
                    Arc::new(b"12345".to_vec()),
                )),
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
                    ReadCpuTag::Excluded,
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
                        assert!(tag.infos.summary_key.cached_hash.get().is_none());
                    } else {
                        assert_eq!(records.len(), 1);
                        assert!(tag.infos.summary_key.cached_hash.get().is_some());
                        assert!(tag.infos.cached_hash.get().is_none());
                        assert_eq!(
                            records
                                .get(&tag.infos.summary_key)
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
