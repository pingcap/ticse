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

use std::{
    hash::{DefaultHasher, Hash, Hasher},
    mem::size_of,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::{Result, ensure};
use bytes::Bytes;
use clara_fts::BruteScoredSearcher;
use quick_cache::{
    DefaultHashBuilder, Equivalent, OptionsBuilder, Weighter,
    sync::{Cache, DefaultLifecycle, GuardResult},
};
use tantivy::{
    query::{DocumentEvaluation, PreparedSingleDocument},
    schema::{Document, Field},
};
use tikv_util::{
    config::{AbsoluteOrPercentSize, ReadableSize},
    sys::SysQuota,
};

use crate::metrics::{FTS_PREPARED_DOC_CACHE_EVENTS, FTS_PREPARED_DOC_CACHE_LIVE_BYTES};

/// Configuration of the process-local prepared FTS document cache.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default, rename_all = "kebab-case")]
pub struct FtsPreparedDocCacheConfig {
    /// Accounted retained data budget. Zero disables the cache.
    pub cache_cap: AbsoluteOrPercentSize,
    /// Maximum accounted key and document size of one retained entry.
    pub max_entry_size: ReadableSize,
}

impl Default for FtsPreparedDocCacheConfig {
    fn default() -> Self {
        Self {
            cache_cap: AbsoluteOrPercentSize::Abs(ReadableSize(0)),
            max_entry_size: ReadableSize::mb(1),
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
struct Namespace {
    // Full semantic identity is retained: a hash collision never permits reuse.
    bytes: Box<[u8]>,
    hash: u64,
}

impl Hash for Namespace {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash);
    }
}

#[derive(Clone, Eq, PartialEq, Hash)]
struct Key {
    namespace: Arc<Namespace>,
    handle: Bytes,
    version: u64,
}

struct KeyRef<'a> {
    namespace: &'a Namespace,
    handle: &'a [u8],
    version: u64,
}

impl Hash for KeyRef<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.namespace.hash(state);
        self.handle.hash(state);
        self.version.hash(state);
    }
}

impl Equivalent<Key> for KeyRef<'_> {
    fn equivalent(&self, key: &Key) -> bool {
        self.version == key.version
            && self.handle == key.handle.as_ref()
            && self.namespace == key.namespace.as_ref()
    }
}

#[derive(Default)]
struct Counters {
    hits: AtomicU64,
    misses: AtomicU64,
    preparations: AtomicU64,
    admissions: AtomicU64,
    bypasses: AtomicU64,
}

struct Budget {
    capacity: u64,
    live: AtomicU64,
}

impl Budget {
    fn reserve(self: &Arc<Self>, bytes: u64) -> Option<Charge> {
        self.live
            .fetch_update(Ordering::AcqRel, Ordering::Relaxed, |live| {
                live.checked_add(bytes)
                    .filter(|&next| next <= self.capacity)
            })
            .ok()?;
        FTS_PREPARED_DOC_CACHE_LIVE_BYTES.add(bytes as i64);
        Some(Charge {
            budget: self.clone(),
            bytes,
        })
    }
}

struct Charge {
    budget: Arc<Budget>,
    bytes: u64,
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.budget.live.fetch_sub(self.bytes, Ordering::AcqRel);
        FTS_PREPARED_DOC_CACHE_LIVE_BYTES.sub(self.bytes as i64);
    }
}

struct Entry {
    document: PreparedSingleDocument,
    // Keep the identity alive while a reader pins an evicted document.
    _key: Key,
    // Last so owned document/key allocations are released before the charge.
    charge: Charge,
}

#[derive(Clone)]
struct EntryWeighter;

impl Weighter<Key, Arc<Entry>> for EntryWeighter {
    fn weight(&self, _: &Key, value: &Arc<Entry>) -> u64 {
        value.charge.bytes
    }
}

struct Inner {
    cache: Cache<Key, Arc<Entry>, EntryWeighter>,
    budget: Arc<Budget>,
    max_entry_size: usize,
    builds: AtomicUsize,
    max_builds: usize,
    counters: Counters,
}

/// Shared across snapshots; contains immutable document data, never queries or
/// scores.
///
/// Visibility is decided before lookup. A retained representation is valid only
/// within the complete physical-analysis and row-version namespace supplied by
/// the snapshot reader.
#[derive(Clone, Default)]
pub struct FtsPreparedDocCache {
    inner: Option<Arc<Inner>>,
}

/// Cache counters are published once per reader, avoiding hot global
/// increments.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct FtsPreparedDocCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub preparations: u64,
    pub admissions: u64,
    pub bypasses: u64,
    pub live_bytes: u64,
    pub resident_bytes: u64,
}

impl FtsPreparedDocCache {
    /// Constructs an opt-in cache. Disabled caches allocate no cache state.
    pub fn new(config: FtsPreparedDocCacheConfig) -> Result<Self> {
        let capacity = config.cache_cap.as_memory_size();
        if capacity == 0 {
            return Ok(Self::disabled());
        }
        ensure!(
            config.max_entry_size.0 > 0,
            "FTS prepared cache max-entry-size must be positive"
        );
        // Leave one-entry headroom for normal cache insertion/eviction. Live
        // charges, including evicted-but-pinned entries, still obey capacity.
        let max_entry_size = config.max_entry_size.0.min(capacity / 4) as usize;
        if max_entry_size == 0 {
            return Ok(Self::disabled());
        }
        let resident_capacity = capacity - max_entry_size as u64;
        // quick_cache rejects entries above a shard's hot target. Size shards
        // using the same explicit allocation so the largest entry can fit.
        const HOT_ALLOCATION: f64 = 0.97;
        let hot_capacity = (resident_capacity as f64 * HOT_ALLOCATION) as u64;
        let ideal_shards = (hot_capacity / max_entry_size as u64)
            .min((SysQuota::cpu_cores_quota() as u64).clamp(1, 16))
            .max(1);
        let shards = 1usize << ideal_shards.ilog2();
        let options = OptionsBuilder::new()
            .shards(shards)
            .hot_allocation(HOT_ALLOCATION)
            .estimated_items_capacity((capacity / 4096).clamp(1, 1024) as usize)
            .weight_capacity(resident_capacity)
            .build()?;
        Ok(Self {
            inner: Some(Arc::new(Inner {
                cache: Cache::with_options(
                    options,
                    EntryWeighter,
                    DefaultHashBuilder::default(),
                    DefaultLifecycle::default(),
                ),
                budget: Arc::new(Budget {
                    capacity,
                    live: AtomicU64::new(0),
                }),
                max_entry_size,
                builds: AtomicUsize::new(0),
                max_builds: (SysQuota::cpu_cores_quota() as usize).clamp(1, 8),
                counters: Counters::default(),
            })),
        })
    }

    /// A disabled cache preserves the original fallback path.
    pub fn disabled() -> Self {
        Self::default()
    }

    pub fn is_enabled(&self) -> bool {
        self.inner.is_some()
    }

    /// Returns accounted retention and completed-reader counters.
    pub fn stats(&self) -> FtsPreparedDocCacheStats {
        let Some(inner) = &self.inner else {
            return FtsPreparedDocCacheStats::default();
        };
        FtsPreparedDocCacheStats {
            hits: inner.counters.hits.load(Ordering::Relaxed),
            misses: inner.counters.misses.load(Ordering::Relaxed),
            preparations: inner.counters.preparations.load(Ordering::Relaxed),
            admissions: inner.counters.admissions.load(Ordering::Relaxed),
            bypasses: inner.counters.bypasses.load(Ordering::Relaxed),
            live_bytes: inner.budget.live.load(Ordering::Relaxed),
            resident_bytes: inner.cache.weight(),
        }
    }

    // Only snapshot construction can establish a complete semantic namespace.
    pub(crate) fn scope(
        &self,
        mut namespace: Vec<u8>,
        mut fields: Vec<Field>,
    ) -> Option<FtsPreparedDocScope> {
        let inner = self.inner.clone()?;
        fields.sort_unstable();
        fields.dedup();
        namespace.extend_from_slice(&(fields.len() as u64).to_le_bytes());
        for field in &fields {
            namespace.extend_from_slice(&field.field_id().to_le_bytes());
        }
        let mut hasher = DefaultHasher::new();
        namespace.hash(&mut hasher);
        Some(FtsPreparedDocScope {
            inner,
            namespace: Arc::new(Namespace {
                bytes: namespace.into_boxed_slice(),
                hash: hasher.finish(),
            }),
            counts: ScopeCounters::default(),
            bypass_counts: BypassCounters::default(),
        })
    }
}

struct BuildPermit<'a>(&'a AtomicUsize);

impl Drop for BuildPermit<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

#[derive(Default)]
struct ScopeCounters {
    hits: u64,
    misses: u64,
    preparations: u64,
    admissions: u64,
    bypasses: u64,
}

#[derive(Default)]
struct BypassCounters {
    oversized: u64,
    build_busy: u64,
    budget_full: u64,
    admission_rejected: u64,
}

/// Reader-local analysis identity and buffered counters.
pub(crate) struct FtsPreparedDocScope {
    inner: Arc<Inner>,
    namespace: Arc<Namespace>,
    counts: ScopeCounters,
    bypass_counts: BypassCounters,
}

impl Drop for FtsPreparedDocScope {
    fn drop(&mut self) {
        for (reason, value) in [
            ("oversized", self.bypass_counts.oversized),
            ("build_busy", self.bypass_counts.build_busy),
            ("budget_full", self.bypass_counts.budget_full),
            ("admission_rejected", self.bypass_counts.admission_rejected),
        ] {
            if value > 0 {
                FTS_PREPARED_DOC_CACHE_EVENTS
                    .with_label_values(&[reason])
                    .inc_by(value);
            }
        }

        let counters = &self.inner.counters;
        for (counter, event, value) in [
            (&counters.hits, "hit", self.counts.hits),
            (&counters.misses, "miss", self.counts.misses),
            (&counters.preparations, "prepare", self.counts.preparations),
            (&counters.admissions, "admit", self.counts.admissions),
            (&counters.bypasses, "bypass", self.counts.bypasses),
        ] {
            if value > 0 {
                counter.fetch_add(value, Ordering::Relaxed);
                FTS_PREPARED_DOC_CACHE_EVENTS
                    .with_label_values(&[event])
                    .inc_by(value);
            }
        }
    }
}

impl FtsPreparedDocScope {
    pub(crate) fn evaluate<D: Document>(
        &mut self,
        handle: &[u8],
        version: u64,
        searcher: &mut BruteScoredSearcher,
        build_document: impl FnOnce() -> Result<D>,
    ) -> Result<DocumentEvaluation> {
        let borrowed = KeyRef {
            namespace: &self.namespace,
            handle,
            version,
        };
        if let Some(entry) = self.inner.cache.get(&borrowed) {
            self.counts.hits += 1;
            return searcher.evaluate_prepared_document(&entry.document);
        }
        self.counts.misses += 1;
        let inner = &self.inner;
        // Bound cache construction work. Busy readers do useful
        // uncached work rather than waiting for another query's tokenizer.
        let permit = inner
            .builds
            .fetch_update(Ordering::AcqRel, Ordering::Relaxed, |n| {
                (n < inner.max_builds).then_some(n + 1)
            })
            .ok()
            .map(|_| BuildPermit(&inner.builds));
        if permit.is_none() {
            self.counts.preparations += 1;
            self.counts.bypasses += 1;
            self.bypass_counts.build_busy += 1;
            return searcher.evaluate_document(&build_document()?);
        }
        // Charge identity conservatively per entry even when namespace storage
        // is shared. Include Arc headers and an allowance for cache bookkeeping.
        let overhead = size_of::<Entry>()
            + size_of::<Key>()
            + size_of::<Namespace>()
            + self.namespace.bytes.len()
            + handle.len()
            + 4 * size_of::<usize>()
            + 64;
        if overhead >= inner.max_entry_size {
            self.counts.preparations += 1;
            self.counts.bypasses += 1;
            self.bypass_counts.oversized += 1;
            return searcher.evaluate_document(&build_document()?);
        }
        let key = Key {
            namespace: self.namespace.clone(),
            handle: Bytes::copy_from_slice(handle),
            version,
        };
        let guard = match inner.cache.get_value_or_guard(&key, Some(Duration::ZERO)) {
            GuardResult::Value(entry) => {
                self.counts.misses -= 1;
                self.counts.hits += 1;
                return searcher.evaluate_prepared_document(&entry.document);
            }
            GuardResult::Guard(guard) => guard,
            GuardResult::Timeout => {
                self.counts.preparations += 1;
                self.counts.bypasses += 1;
                self.bypass_counts.build_busy += 1;
                return searcher.evaluate_document(&build_document()?);
            }
        };
        self.counts.preparations += 1;
        let document = searcher.prepare_document(&build_document()?)?;
        let bytes = overhead + document.heap_memory_usage();
        if bytes > inner.max_entry_size {
            self.counts.bypasses += 1;
            self.bypass_counts.oversized += 1;
            return searcher.evaluate_prepared_document(&document);
        }
        let bytes = bytes as u64;
        let mut charge = inner.budget.reserve(bytes);
        if charge.is_none() {
            // Headroom normally permits weighted-cache eviction. Under pinned
            // pressure retire a bounded number of residents outside cache locks.
            for (_, entry) in inner.cache.drain().take(8) {
                drop(entry);
                charge = inner.budget.reserve(bytes);
                if charge.is_some() {
                    break;
                }
            }
        }
        let Some(charge) = charge else {
            self.counts.bypasses += 1;
            self.bypass_counts.budget_full += 1;
            return searcher.evaluate_prepared_document(&document);
        };
        let entry = Arc::new(Entry {
            document,
            _key: key,
            charge,
        });
        // Evaluate before publishing so semantic failures are never retained.
        let result = searcher.evaluate_prepared_document(&entry.document)?;
        if guard.insert(entry).is_ok() {
            self.counts.admissions += 1;
        } else {
            self.counts.bypasses += 1;
            self.bypass_counts.admission_rejected += 1;
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::atomic::AtomicUsize, thread};

    use anyhow::bail;
    use clara_fts::{
        Bm25Stats, IndexReader, Query, index_for_test,
        test_util::{PlainFtsQueryInfo, make_scored_query},
    };
    use tantivy::schema::TantivyDocument;

    use super::*;

    fn cache(capacity: u64, max_entry: u64) -> FtsPreparedDocCache {
        FtsPreparedDocCache::new(FtsPreparedDocCacheConfig {
            cache_cap: AbsoluteOrPercentSize::Abs(ReadableSize(capacity)),
            max_entry_size: ReadableSize(max_entry),
        })
        .unwrap()
    }

    fn query(word: &str) -> Query {
        make_scored_query(&PlainFtsQueryInfo {
            query: word.into(),
            ..Default::default()
        })
    }

    fn fields(query: &Query) -> Vec<Field> {
        query.document_fields().iter().map(|f| f.field()).collect()
    }

    fn document(query: &Query, text: &str) -> TantivyDocument {
        let mut document = TantivyDocument::new();
        document.add_text(query.document_fields()[0].field(), text);
        document
    }

    #[test]
    fn disabled_and_tiny_caches_preserve_uncached_behavior() {
        assert!(
            !FtsPreparedDocCache::new(FtsPreparedDocCacheConfig::default())
                .unwrap()
                .is_enabled()
        );
        assert!(!cache(1, 1).is_enabled());
        FtsPreparedDocCache::new(FtsPreparedDocCacheConfig {
            cache_cap: AbsoluteOrPercentSize::Abs(ReadableSize(1024)),
            max_entry_size: ReadableSize(0),
        })
        .map(|_| ())
        .unwrap_err();
        assert!(
            FtsPreparedDocCache::disabled()
                .scope(vec![], vec![])
                .is_none()
        );
    }

    #[test]
    fn unchanged_versions_reuse_preparation_across_readers_and_query_words() -> Result<()> {
        let cache = cache(64 << 10, 8 << 10);
        let first = query("alpha");
        let mut reader = cache.scope(b"layout".to_vec(), fields(&first)).unwrap();
        let mut searcher = BruteScoredSearcher::new(&first)?;
        let expected = searcher.evaluate_document(&document(&first, "alpha beta alpha"))?;
        assert_eq!(
            reader.evaluate(b"pk", 7, &mut searcher, || Ok(document(
                &first,
                "alpha beta alpha"
            )))?,
            expected
        );
        drop(reader);

        for word in ["beta", "missing", "alpha"] {
            let query = query(word);
            let mut searcher = BruteScoredSearcher::new(&query)?;
            let expected = searcher.evaluate_document(&document(&query, "alpha beta alpha"))?;
            let mut reader = cache.scope(b"layout".to_vec(), fields(&query)).unwrap();
            assert_eq!(
                reader.evaluate::<TantivyDocument>(b"pk", 7, &mut searcher, || panic!(
                    "cache hit must not rebuild or tokenize the document"
                ))?,
                expected
            );
        }
        assert_eq!(cache.stats().hits, 3);
        assert_eq!(cache.stats().preparations, 1);
        assert_eq!(cache.stats().admissions, 1);
        Ok(())
    }

    #[test]
    fn entries_near_size_limit_are_retained_and_reused() -> Result<()> {
        let cache = cache(5 << 20, 1 << 20);
        let query = query("alpha");
        // Positions occupy about 1000 KiB: below the entry limit, but above
        // quick_cache's default hot target for a 1 MiB shard.
        let text = "alpha ".repeat(255_850);
        let cold = {
            let mut reader = cache.scope(vec![], fields(&query)).unwrap();
            reader.evaluate(b"pk", 1, &mut BruteScoredSearcher::new(&query)?, || {
                Ok(document(&query, &text))
            })?
        };
        assert!(cache.stats().resident_bytes > 0);
        assert_eq!(cache.stats().admissions, 1);

        let warm = {
            let mut reader = cache.scope(vec![], fields(&query)).unwrap();
            reader.evaluate::<TantivyDocument>(
                b"pk",
                1,
                &mut BruteScoredSearcher::new(&query)?,
                || panic!("retained document must not be prepared again"),
            )?
        };
        assert_eq!(warm, cold);
        assert_eq!(cache.stats().hits, 1);
        assert_eq!(cache.stats().preparations, 1);
        Ok(())
    }

    #[test]
    fn cached_documents_use_current_corpus_statistics() -> Result<()> {
        let cache = cache(64 << 10, 8 << 10);
        let first = query("machine");
        let cold = {
            let mut reader = cache.scope(vec![], fields(&first)).unwrap();
            reader.evaluate(b"pk", 1, &mut BruteScoredSearcher::new(&first)?, || {
                Ok(document(&first, "machine learning machine"))
            })?
        };

        // Indexed search publishes statistics after the fallback reader is constructed.
        let query = query("machine");
        let mut searcher = BruteScoredSearcher::new(&query)?;
        let index = index_for_test(&["machine learning machine", "unrelated"])?.finalize()?;
        let index_reader = IndexReader::from_tantivy_index(index)?;
        let mut stats = Bm25Stats::empty(&query);
        index_reader.accumulate_bm25_stats(&query, &mut stats)?;
        assert!(query.prepare_bm25_once(stats)?);
        let mut results = Vec::new();
        index_reader.search(&query, &mut results)?;

        let warm = {
            let mut reader = cache.scope(vec![], fields(&query)).unwrap();
            reader.evaluate::<TantivyDocument>(b"pk", 1, &mut searcher, || {
                panic!("cached document must not be prepared again")
            })?
        };
        assert_eq!(warm, DocumentEvaluation::Match(results[0].score));
        assert_ne!(warm, cold);
        assert_eq!(cache.stats().hits, 1);
        assert_eq!(cache.stats().preparations, 1);
        Ok(())
    }

    #[test]
    fn versions_namespaces_and_field_coverage_are_isolated() -> Result<()> {
        let cache = cache(64 << 10, 8 << 10);
        let query = query("alpha");
        for (namespace, version, text) in [
            (b"layout".as_slice(), 1, "alpha"),
            (b"layout".as_slice(), 2, "beta"),
            (b"restored".as_slice(), 1, "beta"),
        ] {
            let mut searcher = BruteScoredSearcher::new(&query)?;
            let expected = searcher.evaluate_document(&document(&query, text))?;
            let mut reader = cache.scope(namespace.to_vec(), fields(&query)).unwrap();
            assert_eq!(
                reader.evaluate(b"pk", version, &mut searcher, || Ok(document(&query, text)))?,
                expected
            );
        }
        assert_eq!(cache.stats().preparations, 3);
        let first = cache
            .scope(b"fields".to_vec(), vec![Field::from_field_id(0)])
            .unwrap();
        let second = cache
            .scope(b"fields".to_vec(), vec![Field::from_field_id(1)])
            .unwrap();
        assert_ne!(first.namespace, second.namespace);
        Ok(())
    }

    #[test]
    fn oversized_entries_are_evaluated_once_without_retention() -> Result<()> {
        let cache = cache(8192, 64);
        let query = query("alpha");
        let builds = AtomicUsize::new(0);
        {
            let mut reader = cache.scope(vec![], fields(&query)).unwrap();
            let mut searcher = BruteScoredSearcher::new(&query)?;
            let result = reader.evaluate(b"pk", 1, &mut searcher, || {
                builds.fetch_add(1, Ordering::Relaxed);
                Ok(document(&query, "alpha alpha"))
            })?;
            assert!(matches!(result, DocumentEvaluation::Match(_)));
        }
        assert_eq!(builds.load(Ordering::Relaxed), 1);
        assert_eq!(cache.stats().preparations, 1);
        assert_eq!(cache.stats().admissions, 0);
        assert_eq!(cache.stats().live_bytes, 0);
        Ok(())
    }

    #[test]
    fn evicted_but_pinned_documents_keep_their_charge_until_release() -> Result<()> {
        let cache = cache(8192, 2048);
        let query = query("alpha");
        let mut reader = cache.scope(vec![], fields(&query)).unwrap();
        let inner = cache.inner.as_ref().unwrap();
        let mut pins = Vec::new();
        let mut searcher = BruteScoredSearcher::new(&query)?;
        for version in 1..40 {
            reader.evaluate(b"pk", version, &mut searcher, || {
                Ok(document(&query, "alpha beta gamma delta"))
            })?;
            let key = KeyRef {
                namespace: &reader.namespace,
                handle: b"pk",
                version,
            };
            if let Some(entry) = inner.cache.get(&key) {
                pins.push(entry);
            }
            assert!(cache.stats().live_bytes <= inner.budget.capacity);
        }
        assert!(!pins.is_empty());
        for item in inner.cache.drain() {
            drop(item);
        }
        assert_eq!(inner.cache.weight(), 0);
        assert!(cache.stats().live_bytes > 0);
        drop(pins);
        assert_eq!(cache.stats().live_bytes, 0);
        reader.evaluate(b"new", 100, &mut searcher, || Ok(document(&query, "alpha")))?;
        assert!(inner.cache.weight() > 0);
        Ok(())
    }

    #[test]
    fn failing_build_releases_reservation_and_allows_retry() -> Result<()> {
        let cache = cache(64 << 10, 8 << 10);
        let query = query("alpha");
        let mut reader = cache.scope(vec![], fields(&query)).unwrap();
        let mut searcher = BruteScoredSearcher::new(&query)?;
        reader
            .evaluate::<TantivyDocument>(b"pk", 1, &mut searcher, || {
                bail!("injected document failure")
            })
            .unwrap_err();
        assert_eq!(
            cache.inner.as_ref().unwrap().builds.load(Ordering::Relaxed),
            0
        );
        reader.evaluate(b"pk", 1, &mut searcher, || Ok(document(&query, "alpha")))?;
        Ok(())
    }

    #[test]
    fn shared_prepared_documents_are_safe_for_concurrent_readers() -> Result<()> {
        let cache = cache(64 << 10, 8 << 10);
        let first = query("alpha");
        {
            let mut reader = cache.scope(vec![], fields(&first)).unwrap();
            reader.evaluate(b"pk", 1, &mut BruteScoredSearcher::new(&first)?, || {
                Ok(document(&first, "alpha beta"))
            })?;
        }
        thread::scope(|threads| {
            for _ in 0..8 {
                let cache = cache.clone();
                threads.spawn(move || {
                    let query = query("beta");
                    let mut reader = cache.scope(vec![], fields(&query)).unwrap();
                    let mut searcher = BruteScoredSearcher::new(&query).unwrap();
                    for _ in 0..20 {
                        assert!(matches!(
                            reader
                                .evaluate::<TantivyDocument>(b"pk", 1, &mut searcher, || panic!(
                                    "expected shared hit"
                                ))
                                .unwrap(),
                            DocumentEvaluation::Match(_)
                        ));
                    }
                });
            }
        });
        assert_eq!(cache.stats().hits, 160);
        assert_eq!(cache.stats().preparations, 1);
        Ok(())
    }
    #[test]
    fn hash_collisions_and_binary_handles_do_not_alias() -> Result<()> {
        let first = Namespace {
            bytes: b"first".to_vec().into_boxed_slice(),
            hash: 7,
        };
        let second = Namespace {
            bytes: b"second".to_vec().into_boxed_slice(),
            hash: 7,
        };
        let key = Key {
            namespace: Arc::new(first),
            handle: Bytes::from_static(b"a\0b"),
            version: 1,
        };
        assert!(
            !KeyRef {
                namespace: &second,
                handle: b"a\0b",
                version: 1
            }
            .equivalent(&key)
        );
        assert!(
            !KeyRef {
                namespace: &key.namespace,
                handle: b"a",
                version: 1
            }
            .equivalent(&key)
        );
        let cache = cache(64 << 10, 8 << 10);
        let query = query("alpha");
        for (handle, text) in [(b"a\0b".as_slice(), "alpha"), (b"a".as_slice(), "beta")] {
            let mut reader = cache.scope(vec![], fields(&query)).unwrap();
            let mut searcher = BruteScoredSearcher::new(&query)?;
            let expected = searcher.evaluate_document(&document(&query, text))?;
            assert_eq!(
                reader.evaluate(handle, 1, &mut searcher, || Ok(document(&query, text)))?,
                expected
            );
        }
        assert_eq!(cache.stats().preparations, 2);
        Ok(())
    }

    #[test]
    fn oversized_tokenized_document_is_not_prepared_twice() -> Result<()> {
        let cache = cache(64 << 10, 4096);
        let query = query("alpha");
        let text = (0..1000)
            .map(|i| format!("alpha token{i} "))
            .collect::<String>();
        let builds = AtomicUsize::new(0);
        {
            let mut reader = cache.scope(vec![], fields(&query)).unwrap();
            let mut searcher = BruteScoredSearcher::new(&query)?;
            let expected = searcher.evaluate_document(&document(&query, &text))?;
            assert_eq!(
                reader.evaluate(b"pk", 1, &mut searcher, || {
                    builds.fetch_add(1, Ordering::Relaxed);
                    Ok(document(&query, &text))
                })?,
                expected
            );
        }
        assert_eq!(builds.load(Ordering::Relaxed), 1);
        assert_eq!(cache.stats().preparations, 1);
        assert_eq!(cache.stats().bypasses, 1);
        assert_eq!(cache.stats().live_bytes, 0);
        Ok(())
    }

    #[test]
    fn concurrent_construction_does_not_block_fallback() -> Result<()> {
        let cache = cache(64 << 10, 8 << 10);
        let query = query("alpha");
        let mut reader = cache.scope(vec![], fields(&query)).unwrap();
        let key = Key {
            namespace: reader.namespace.clone(),
            handle: Bytes::from_static(b"pk"),
            version: 1,
        };
        let inner = cache.inner.as_ref().unwrap();
        let GuardResult::Guard(guard) = inner.cache.get_value_or_guard(&key, Some(Duration::ZERO))
        else {
            panic!("expected construction placeholder");
        };
        let mut searcher = BruteScoredSearcher::new(&query)?;
        assert!(matches!(
            reader.evaluate(b"pk", 1, &mut searcher, || Ok(document(&query, "alpha")))?,
            DocumentEvaluation::Match(_)
        ));
        drop(guard);
        assert_eq!(inner.builds.load(Ordering::Relaxed), 0);
        reader.evaluate(b"pk", 1, &mut searcher, || Ok(document(&query, "alpha")))?;
        drop(reader);
        assert_eq!(cache.stats().bypasses, 1);
        assert_eq!(cache.stats().admissions, 1);
        Ok(())
    }
}
