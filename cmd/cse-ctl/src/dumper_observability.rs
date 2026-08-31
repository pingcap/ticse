// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::time::{Duration, Instant};

pub(super) const CSE_PACKED_PERF_PREFIX: &str = "CSE packed perf";

#[derive(Clone, Copy)]
pub(super) enum DumperPerfStep {
    Manifest,
    LegacyKey,
    Reader,
}

pub(super) struct DumperPerfContext {
    manifest_duration: Duration,
    legacy_key_duration: Duration,
    reader_duration: Duration,
    manifest_bytes: usize,
}

impl DumperPerfContext {
    pub(super) fn new() -> Self {
        Self {
            manifest_duration: Duration::ZERO,
            legacy_key_duration: Duration::ZERO,
            reader_duration: Duration::ZERO,
            manifest_bytes: 0,
        }
    }

    pub(super) fn measure<T>(&mut self, step: DumperPerfStep, run: impl FnOnce() -> T) -> T {
        let started = Instant::now();
        let result = run();
        let duration = started.elapsed();
        match step {
            DumperPerfStep::Manifest => self.manifest_duration = duration,
            DumperPerfStep::LegacyKey => self.legacy_key_duration = duration,
            DumperPerfStep::Reader => self.reader_duration = duration,
        }
        result
    }

    pub(super) fn record_manifest(&mut self, bytes: usize) {
        self.manifest_bytes = bytes;
    }

    pub(super) fn emit(&self) {
        eprintln!(
            "{CSE_PACKED_PERF_PREFIX} part=setup manifest={:?} manifest_bytes={} key={:?} reader={:?}",
            self.manifest_duration,
            self.manifest_bytes,
            self.legacy_key_duration,
            self.reader_duration,
        );
    }
}
