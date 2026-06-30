// Copyright 2026 PingCAP, Inc.

//! Always-on file-GC obsolete-data gauges. A dedicated thread scans every
//! shard hourly, classifies WRITE_CF obsolete data by which tuning knob blocks
//! it, and publishes value-bucketed, impact-weighted gauges. It only reads
//! shard metadata and sets gauges. The thread holds only a `Weak<EngineCore>`
//! across its waits, so it never blocks engine teardown.

use std::{sync::Weak, time::Duration};

use crate::{
    engine::{Engine, EngineCore},
    metrics::{
        ENGINE_FILE_GC_OBSOLETE_RATIO_OLD_BYTES, ENGINE_FILE_GC_OBSOLETE_RATIO_TOMBS,
        ENGINE_FILE_GC_OVERLAP_GATED_OLD_BYTES, ENGINE_FILE_GC_OVERLAP_GATED_TOMBS,
    },
    options::MetaChangeListener,
};

/// Per-flush accumulator of WRITE_CF obsolete data, filled by
/// `Shard::classify_write_cf_obsolete` and published as gauges. The two
/// families are projections of overlapping populations -- read each against
/// its own knob's line, never summed.
#[derive(Default)]
pub(crate) struct FileGcObsoleteStats {
    pub(crate) obsolete_ratio_old_bytes: [u64; 10],
    pub(crate) obsolete_ratio_tombs: [u64; 10],
    pub(crate) overlap_gated_old_bytes: [u64; 4],
    pub(crate) overlap_gated_tombs: [u64; 4],
}

impl FileGcObsoleteStats {
    /// Bucket one mature obsolete file. It always lands in the full
    /// reclaim-ratio distribution; if it passes the ratio gate but the overlap
    /// gate blocks it, it also lands in the overlap distribution.
    pub(crate) fn add(
        &mut self,
        ratio: f64,
        ratio_threshold: f64,
        overlap: f64,
        overlap_cap: f64,
        old_bytes: u64,
        tombs: u64,
    ) {
        let ratio_bucket = ((ratio * 10.0) as usize).min(9);
        self.obsolete_ratio_old_bytes[ratio_bucket] += old_bytes;
        self.obsolete_ratio_tombs[ratio_bucket] += tombs;
        if ratio >= ratio_threshold && overlap > overlap_cap {
            let overlap_bucket = if overlap < 20.0 {
                0
            } else if overlap < 30.0 {
                1
            } else if overlap < 50.0 {
                2
            } else {
                3
            };
            self.overlap_gated_old_bytes[overlap_bucket] += old_bytes;
            self.overlap_gated_tombs[overlap_bucket] += tombs;
        }
    }
}

pub(crate) const FLUSH_INTERVAL: Duration = Duration::from_secs(3600);
pub(crate) const SPREAD: Duration = Duration::from_secs(30);
pub(crate) const CHUNK: usize = 2000;

const OBSOLETE_RATIO_BUCKETS: [&str; 10] = [
    "0-0.1", "0.1-0.2", "0.2-0.3", "0.3-0.4", "0.4-0.5", "0.5-0.6", "0.6-0.7", "0.7-0.8",
    "0.8-0.9", "0.9-1.0",
];
const OVERLAP_GATED_BUCKETS: [&str; 4] = ["15-20x", "20-30x", "30-50x", "50x+"];

/// Idle loop: one metric flush, then wait one interval in 1s slices so a
/// dropped engine frees this thread within ~1s. Holds only the `Weak` between
/// flushes.
pub(crate) fn run_obsolete_metrics_flusher(
    weak: Weak<EngineCore>,
    listener: Box<dyn MetaChangeListener>,
) {
    loop {
        if weak.upgrade().is_none() {
            return;
        }
        flush_obsolete_metrics_once(&weak, listener.as_ref(), CHUNK, SPREAD);
        for _ in 0..FLUSH_INTERVAL.as_secs() {
            if weak.upgrade().is_none() {
                return;
            }
            std::thread::sleep(Duration::from_secs(1));
        }
    }
}

/// Scan every shard once and republish the gauges. Upgrades the `Weak` per
/// chunk only, so the engine is pinned for at most one chunk's read, never
/// across a sleep. The `listener` is cloned to rebuild a read-only `Engine`
/// from the upgraded core; it carries only a channel sender, never the engine,
/// so holding it across sleeps is safe.
pub(crate) fn flush_obsolete_metrics_once(
    weak: &Weak<EngineCore>,
    listener: &dyn MetaChangeListener,
    chunk_size: usize,
    spread: Duration,
) {
    let id_vers = match weak.upgrade() {
        Some(core) => core.get_all_shard_id_vers(),
        None => return,
    };
    if id_vers.is_empty() {
        return;
    }
    let n_chunks = id_vers.len().div_ceil(chunk_size).max(1);
    let pace = spread / n_chunks as u32;
    let mut stats = FileGcObsoleteStats::default();
    for chunk in id_vers.chunks(chunk_size) {
        let Some(core) = weak.upgrade() else {
            return; // engine closing -> abort, publish nothing stale
        };
        let engine = Engine {
            core,
            meta_change_listener: dyn_clone::clone_box(listener),
        };
        for id_ver in chunk {
            let Some(shard) = engine.get_shard(id_ver.id) else {
                continue;
            };
            let safe_point = engine.get_gc_safe_point(shard.keyspace_id).into_inner();
            shard.classify_write_cf_obsolete(safe_point, &mut stats);
            // `shard` (Arc<Shard>) drops here, every iteration.
        }
        drop(engine); // release the strong ref BEFORE sleeping
        std::thread::sleep(pace);
    }
    // Gauge is absolute: set every bucket so one that dropped to zero this
    // flush clears instead of holding a stale value.
    for (i, &label) in OBSOLETE_RATIO_BUCKETS.iter().enumerate() {
        ENGINE_FILE_GC_OBSOLETE_RATIO_OLD_BYTES
            .with_label_values(&[label])
            .set(stats.obsolete_ratio_old_bytes[i] as i64);
        ENGINE_FILE_GC_OBSOLETE_RATIO_TOMBS
            .with_label_values(&[label])
            .set(stats.obsolete_ratio_tombs[i] as i64);
    }
    for (i, &label) in OVERLAP_GATED_BUCKETS.iter().enumerate() {
        ENGINE_FILE_GC_OVERLAP_GATED_OLD_BYTES
            .with_label_values(&[label])
            .set(stats.overlap_gated_old_bytes[i] as i64);
        ENGINE_FILE_GC_OVERLAP_GATED_TOMBS
            .with_label_values(&[label])
            .set(stats.overlap_gated_tombs[i] as i64);
    }
}
