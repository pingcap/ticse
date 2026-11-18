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
    /// Returns the immutable tag information carried by this tag.
    #[inline]
    pub fn infos(&self) -> &TagInfos {
        &self.infos
    }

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
            let mut records = ls.summary_records.lock().unwrap();
            if let Some(record) = records.get(tag.summary_key()) {
                record.merge(&cur_record);
            } else {
                // See MAX_SUMMARY_RECORDS_LEN.
                if records.len() < MAX_SUMMARY_RECORDS_LEN {
                    records.insert(SummaryTagEntry::from_tag_infos(tag), cur_record);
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

/// Range-independent identity shared by all [`TagInfos`] belonging to the same
/// `(store_id, region_id, peer_id, extra_attachment)` tuple. Used by
/// [`SummaryRecorder`] so per-request `raw_key_ranges` never fragment
/// thread-local `summary_records` or `RawRecords` summary entries.
#[derive(Debug, Clone)]
pub(crate) struct SummaryTagKey {
    cached_hash: OnceLock<u64>,
    store_id: u64,
    region_id: u64,
    peer_id: u64,
    extra_attachment: Arc<Vec<u8>>,
}

impl SummaryTagKey {
    #[inline]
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

/// Stripped [`TagInfos`] key stored in thread-local `summary_records`. Borrows
/// as [`SummaryTagKey`] so `Guard::drop` can look up and merge into an existing
/// summary bucket with zero allocations even when the attached [`TagInfos`]
/// carries per-request `raw_key_ranges`.
#[derive(Debug, Clone)]
pub struct SummaryTagEntry(Arc<TagInfos>);

impl SummaryTagEntry {
    #[inline]
    pub(crate) fn from_tag_infos(tag: Arc<TagInfos>) -> Self {
        Self(TagInfos::without_key_ranges(tag))
    }

    #[inline]
    pub(crate) fn into_tag_infos(self) -> Arc<TagInfos> {
        self.0
    }
}

impl std::borrow::Borrow<SummaryTagKey> for SummaryTagEntry {
    #[inline]
    fn borrow(&self) -> &SummaryTagKey {
        &self.0.summary_key
    }
}

impl PartialEq for SummaryTagEntry {
    fn eq(&self, other: &Self) -> bool {
        self.0.summary_key == other.0.summary_key
    }
}

impl Eq for SummaryTagEntry {}

impl Hash for SummaryTagEntry {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.summary_key.hash(state);
    }
}

/// This structure is the actual internal data of [ResourceMeteringTag], and all
/// internal data comes from the request's [Context] and the request itself.
///
/// The contents are immutable, and their hash is computed once on first hashing
/// or equality comparison so unused tags do not hash their payloads and summary
/// map lookups and growth do not repeatedly hash potentially large raw key
/// ranges. Equality ignores cache initialization state and still compares all
/// contents, so hash collisions do not merge distinct tags.
///
/// [Context]: kvproto::kvrpcpb::Context
#[derive(Debug, Clone)]
pub struct TagInfos {
    // Initializing this cache never changes the tag's identity.
    cached_hash: OnceLock<u64>,
    summary_key: SummaryTagKey,
    /// Raw outer-key spans for read requests. Non-empty `(k, k)` represents an
    /// exact point. Other pairs represent forward `[start, end)` ranges, with
    /// an empty end meaning unbounded. `(empty, empty)` retains the unbounded
    /// range meaning, so an API v1 empty-key point is indistinguishable here.
    raw_key_ranges: Vec<(Vec<u8>, Vec<u8>)>,
}

impl TagInfos {
    /// Creates immutable tag information without hashing its contents yet.
    #[inline]
    pub fn new(
        store_id: u64,
        region_id: u64,
        peer_id: u64,
        raw_key_ranges: Vec<(Vec<u8>, Vec<u8>)>,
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
            raw_key_ranges,
        }
    }

    /// Creates tag information from the request context without key ranges.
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

    /// Returns an `Arc<TagInfos>` with the same `(store_id, region_id, peer_id,
    /// extra_attachment)` identity and empty `raw_key_ranges`, reusing `tag`
    /// without allocation when `raw_key_ranges` is already empty.
    #[inline]
    pub fn without_key_ranges(tag: Arc<Self>) -> Arc<Self> {
        if tag.raw_key_ranges.is_empty() {
            tag
        } else {
            Arc::new(Self {
                cached_hash: OnceLock::new(),
                summary_key: tag.summary_key.clone(),
                raw_key_ranges: Vec::new(),
            })
        }
    }

    #[inline]
    pub(crate) fn summary_key(&self) -> &SummaryTagKey {
        &self.summary_key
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

    /// Returns the raw outer-key spans retained for hot-range statistics.
    #[inline]
    pub fn raw_key_ranges(&self) -> &[(Vec<u8>, Vec<u8>)] {
        &self.raw_key_ranges
    }

    /// Returns the shared resource group tag from the request context.
    #[inline]
    pub fn extra_attachment(&self) -> &Arc<Vec<u8>> {
        &self.summary_key.extra_attachment
    }

    /// Returns the lazily cached XXH3 hash of all identity fields.
    #[inline]
    fn hash_value(&self) -> u64 {
        *self.cached_hash.get_or_init(|| {
            let mut hasher = Xxh3::new();
            (
                self.summary_key.store_id,
                self.summary_key.region_id,
                self.summary_key.peer_id,
                &self.raw_key_ranges,
                &self.summary_key.extra_attachment,
            )
                .hash(&mut hasher);
            hasher.finish()
        })
    }
}

impl Default for TagInfos {
    fn default() -> Self {
        Self::new(0, 0, 0, vec![], Arc::default())
    }
}

impl PartialEq for TagInfos {
    fn eq(&self, other: &Self) -> bool {
        // Check the inexpensive IDs before initializing either payload hash.
        // A different hash rejects unequal tags without comparing their payloads.
        // Matching hashes still need a full comparison to handle collisions.
        self.summary_key.store_id == other.summary_key.store_id
            && self.summary_key.region_id == other.summary_key.region_id
            && self.summary_key.peer_id == other.summary_key.peer_id
            && self.hash_value() == other.hash_value()
            && self.raw_key_ranges == other.raw_key_ranges
            && self.summary_key.extra_attachment == other.summary_key.extra_attachment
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
        self.raw_key_ranges.approximate_heap_size()
            + self.summary_key.extra_attachment.approximate_heap_size()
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
        let ranges = vec![(b"start".to_vec(), b"end".to_vec())];
        let tag = TagInfos::from_rpc_context_with_key_ranges(&context, ranges.clone());
        let same = TagInfos::new(
            1,
            2,
            3,
            ranges.clone(),
            Arc::new(b"resource-group".to_vec()),
        );
        assert_eq!(tag.store_id(), 1);
        assert_eq!(tag.region_id(), 2);
        assert_eq!(tag.peer_id(), 3);
        assert_eq!(tag.raw_key_ranges(), ranges.as_slice());
        assert_eq!(tag.extra_attachment().as_slice(), b"resource-group");
        assert!(tag.cached_hash.get().is_none());
        assert!(same.cached_hash.get().is_none());
        for (store_id, region_id, peer_id) in [(4, 2, 3), (1, 4, 3), (1, 2, 4)] {
            let different = TagInfos::new(
                store_id,
                region_id,
                peer_id,
                ranges.clone(),
                tag.extra_attachment().clone(),
            );
            assert_ne!(tag, different);
            assert_ne!(different, tag);
            assert!(tag.cached_hash.get().is_none());
            assert!(different.cached_hash.get().is_none());
        }
        let unhashed_clone = tag.clone();
        assert_eq!(tag, same);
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
            TagInfos::new(1, 2, 3, vec![], Arc::new(b"resource-group".to_vec()))
        );
        let factory = ResourceTagFactory::new_for_test();
        assert_eq!(
            factory.new_tag(&context).infos(),
            &TagInfos::from_rpc_context(&context)
        );
        assert_eq!(
            factory
                .new_tag_with_key_ranges(&context, ranges.clone())
                .infos(),
            &tag
        );

        let mut records = HashMap::default();
        records.insert(Arc::new(tag), 1);
        *records.entry(Arc::new(same)).or_insert(0) += 1;
        assert_eq!(records.len(), 1);
        assert_eq!(*records.values().next().unwrap(), 2);
    }

    #[test]
    fn test_hash_collisions_preserve_distinct_tags() {
        let tag = TagInfos::default();
        hash_tag(&tag);
        let mut records = HashMap::default();
        records.insert(Arc::new(tag.clone()), 0);
        let different_tags = [
            TagInfos::new(1, 0, 0, vec![], Arc::default()),
            TagInfos::new(0, 1, 0, vec![], Arc::default()),
            TagInfos::new(0, 0, 1, vec![], Arc::default()),
            TagInfos::new(0, 0, 0, vec![(vec![1], vec![2])], Arc::default()),
            TagInfos::new(0, 0, 0, vec![], Arc::new(vec![1])),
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
                vec![(vec![1; size], vec![2; size])],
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
                                .get(tag.infos.summary_key())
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

    #[test]
    fn test_summary_recorder_aggregates_distinct_key_ranges_beyond_cap() {
        let _test_guard = IO_COLLECTION_TEST_LOCK.lock().unwrap();
        let _config_guard = IoCollectionConfigGuard::set(true, false);
        std::thread::spawn(|| {
            use crate::recorder::SubRecorder;

            let factory = ResourceTagFactory::new_for_test();
            let mut context = kvproto::kvrpcpb::Context::default();
            context.mut_peer().set_store_id(1);
            context.mut_peer().set_id(2);
            context.set_region_id(10);
            context.set_resource_group_tag(b"hot-point-get-rg".to_vec());

            let local_storage = STORAGE.with(|s| {
                let ls = s.borrow();
                ls.summary_enable.store(true, SeqCst);
                ls.summary_records.lock().unwrap().clear();
                ls.summary_cur_record.reset();
                ls.clone()
            });

            const REQUEST_COUNT: u32 = 1_505;
            assert!(REQUEST_COUNT as usize > MAX_SUMMARY_RECORDS_LEN);
            for i in 0..REQUEST_COUNT {
                let key = format!("k-{i:05}").into_bytes();
                let tag = factory.new_tag_with_key_ranges(&context, vec![(key.clone(), key)]);
                let _guard = tag.attach();
                record_read_keys(1);
                record_logical_read_bytes(64);
            }

            // All >1,500 distinct-key requests share a single stripped entry in
            // `summary_records` instead of overflowing `MAX_SUMMARY_RECORDS_LEN`.
            assert_eq!(local_storage.summary_records.lock().unwrap().len(), 1);

            // Also keep one in-flight tag with `raw_key_ranges` attached while
            // `SummaryRecorder::collect` runs: summary metrics must be harvested
            // under the stripped tag while `attached_tag` retains `raw_key_ranges`
            // for `CpuRecorder`.
            let inflight_ranges = vec![(b"inflight-a".to_vec(), b"inflight-z".to_vec())];
            let inflight_tag = factory.new_tag_with_key_ranges(&context, inflight_ranges.clone());
            let inflight_guard = inflight_tag.attach();
            record_read_keys(3);
            record_logical_read_bytes(128);

            let mut summary_recorder = SummaryRecorder::default();
            let mut thread_stores = HashMap::default();
            let tid = thread::thread_id();
            thread_stores.insert(tid, local_storage.clone());
            let mut raw_records = RawRecords::default();
            summary_recorder.resume(&mut raw_records, &mut thread_stores);
            summary_recorder.collect(&mut raw_records, &mut thread_stores);

            assert_eq!(
                local_storage
                    .attached_tag
                    .load_full()
                    .unwrap()
                    .raw_key_ranges(),
                inflight_ranges.as_slice()
            );
            drop(inflight_guard);

            assert_eq!(raw_records.records.len(), 1);
            let (harvested_tag, harvested_record) = raw_records.records.iter().next().unwrap();
            assert!(harvested_tag.raw_key_ranges().is_empty());
            assert_eq!(harvested_tag.region_id(), 10);
            assert_eq!(
                harvested_tag.extra_attachment().as_slice(),
                b"hot-point-get-rg"
            );
            assert_eq!(harvested_record.read_keys, REQUEST_COUNT + 3);
            assert_eq!(
                harvested_record.logical_read_bytes,
                u64::from(REQUEST_COUNT) * 64 + 128
            );
        })
        .join()
        .unwrap();
    }
}
