// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use async_trait::async_trait;
use bytes::Bytes;
use parking_lot::Mutex;
use schema::schema::{StorageClass, StorageClassSpec};
use txn_types::TimeStamp;

use crate::{
    ia::ia_file::IaFile,
    metrics::ENGINE_STORAGE_CLASS_TRANSITION_COUNTER,
    table::{
        Result,
        file::{File, FileMmapGuard, MmapData},
    },
};

pub struct IaAutoFile {
    pub(crate) ia_file: IaFile,
    pub(crate) local_file: Mutex<Option<Arc<dyn File>>>,
    max_ts: u64,
    spec: StorageClassSpec,
    has_local_file: AtomicBool,
}

impl IaAutoFile {
    pub fn new(
        ia_file: IaFile,
        local_file: Option<Arc<dyn File>>,
        max_ts: u64,
        spec: StorageClassSpec,
    ) -> Self {
        let has_local_file = local_file.is_some();
        Self {
            ia_file,
            local_file: Mutex::new(local_file),
            max_ts,
            spec,
            has_local_file: AtomicBool::new(has_local_file),
        }
    }

    fn local_file(&self) -> Option<Arc<dyn File>> {
        self.local_file.lock().clone()
    }

    pub(crate) fn has_local_file(&self) -> bool {
        self.has_local_file.load(Ordering::SeqCst)
    }

    pub(crate) fn transit_to_ia(&self) -> TransitResult {
        if self.local_file.lock().take().is_some() {
            self.has_local_file.store(false, Ordering::SeqCst);
            info!("{} transit to IA", self.id());
            TransitResult::TransitedToIa
        } else {
            TransitResult::NoChange
        }
    }

    fn target_storage_class(&self, current_ts: u64) -> StorageClass {
        let elapsed = TimeStamp::new(current_ts).duration_since(self.max_ts.into());
        self.spec.target_storage_class(elapsed)
    }

    fn should_transit(&self, current_ts: u64) -> Option<StorageClass> {
        let target = self.target_storage_class(current_ts);
        let curr = self.storage_class();
        (target != curr).then_some(target)
    }

    pub fn try_transit(&self, current_ts: u64) -> TransitResult {
        let Some(target) = self.should_transit(current_ts) else {
            return TransitResult::NoChange;
        };

        if target.is_ia() {
            self.transit_to_ia()
        } else {
            if !self.has_local_file() {
                warn!("{}: can not transit to local", self.id());
            }
            TransitResult::NoChange
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransitResult {
    TransitedToIa,
    NoChange,
}

#[async_trait]
impl File for IaAutoFile {
    fn id(&self) -> u64 {
        self.ia_file.id()
    }

    fn size(&self) -> u64 {
        self.ia_file.size()
    }

    fn is_sync(&self) -> bool {
        false
    }

    fn read(&self, off: u64, length: usize) -> Result<Bytes> {
        if let Some(local_file) = self.local_file() {
            local_file.read(off, length)
        } else {
            self.ia_file.read(off, length)
        }
    }

    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        if let Some(local_file) = self.local_file() {
            local_file.read_at(buf, offset)
        } else {
            self.ia_file.read_at(buf, offset)
        }
    }

    fn read_table_meta(&self, off: u64, length: usize) -> Result<Bytes> {
        self.ia_file.read_table_meta(off, length)
    }

    async fn read_async(&self, off: u64, length: usize) -> Result<Bytes> {
        if let Some(local_file) = self.local_file() {
            local_file.read(off, length)
        } else {
            self.ia_file.read_async(off, length).await
        }
    }

    async fn read_at_async(&self, buf: &mut [u8], offset: u64) -> Result<()> {
        if let Some(local_file) = self.local_file() {
            local_file.read_at(buf, offset)
        } else {
            self.ia_file.read_at_async(buf, offset).await
        }
    }

    fn mmap(&self) -> Result<MmapData> {
        unimplemented!()
    }

    fn mmap2(&self) -> Result<Bytes> {
        unimplemented!()
    }

    async fn mmap_async(&self) -> Result<MmapData> {
        self.ia_file.mmap_async().await
    }

    async fn mmap_range(&self, offset: u64, length: usize) -> Result<(Bytes, FileMmapGuard)> {
        if let Some(local_file) = self.local_file() {
            local_file.mmap_range(offset, length).await
        } else {
            <IaFile as File>::mmap_range(&self.ia_file, offset, length).await
        }
    }

    fn storage_class(&self) -> StorageClass {
        if self.has_local_file() {
            StorageClass::Unspecified
        } else {
            StorageClass::Ia
        }
    }

    fn as_any(self: Arc<Self>) -> Arc<dyn std::any::Any + Send + Sync> {
        self
    }
}

pub fn report_transitions(transited_to_ia: usize) {
    if transited_to_ia > 0 {
        ENGINE_STORAGE_CLASS_TRANSITION_COUNTER
            .with_label_values(&["to_ia"])
            .inc_by(transited_to_ia as u64);
    }
}

#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use bytes::Bytes;
    use schema::schema::{StorageClass, StorageClassSpec, StorageClassTransitRule};
    use tikv_util::worker_pool::WorkerPool;
    use txn_types::TimeStamp;

    use super::{IaAutoFile, TransitResult};
    use crate::{
        dfs::{FileType, InMemFs},
        ia::{
            ia_file::IaFile,
            manager::{IaManager, QueueOptions},
            util::{IaCapacity, IaManagerOptionsBuilder},
        },
        table::file::{File, InMemFile},
    };

    #[test]
    fn test_ia_auto_file_transitions() {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let worker_pool = WorkerPool::from(runtime.handle().clone());
        let opts = IaManagerOptionsBuilder::default()
            .capacity(IaCapacity::Manual {
                small_queue: QueueOptions {
                    paths: vec![],
                    cap: 0,
                },
                main_queue: QueueOptions {
                    paths: vec![],
                    cap: 0,
                },
            })
            .segment_size(32)
            .freq_update_interval(Duration::ZERO)
            .build()
            .unwrap();
        let ia_mgr = IaManager::new(opts, Arc::new(InMemFs::new()), None, worker_pool).unwrap();

        let ia_file = IaFile {
            id: 1,
            size: 0,
            ftype: FileType::Sst,
            table_meta_off: 0,
            segment_offsets: vec![0, 1],
            table_meta_file: Arc::new(InMemFile::new(1, Bytes::new())),
            mgr: ia_mgr,
        };
        let local_file = Arc::new(InMemFile::new(2, Bytes::from_static(b"local")));

        let spec = StorageClassSpec {
            default_tier: StorageClass::Unspecified,
            transit_rules: vec![
                StorageClassTransitRule {
                    tier: StorageClass::Ia,
                    transit_after: Duration::from_secs(3),
                },
                StorageClassTransitRule {
                    tier: StorageClass::Unspecified,
                    transit_after: Duration::from_secs(6),
                },
            ],
        };

        let max_ts = TimeStamp::compose(10 * 1000, 0).into_inner();
        let auto = IaAutoFile::new(ia_file, Some(local_file), max_ts, spec);
        assert!(auto.has_local_file());
        assert_eq!(auto.storage_class(), StorageClass::Unspecified);

        let ts12 = TimeStamp::compose(12 * 1000, 0).into_inner();
        assert_eq!(auto.try_transit(ts12), TransitResult::NoChange);
        assert!(auto.has_local_file());

        let ts13 = TimeStamp::compose(13 * 1000, 0).into_inner();
        assert_eq!(auto.try_transit(ts13), TransitResult::TransitedToIa);
        assert!(!auto.has_local_file());
        assert_eq!(auto.storage_class(), StorageClass::Ia);

        let ts16 = TimeStamp::compose(16 * 1000, 0).into_inner();
        assert_eq!(auto.try_transit(ts16), TransitResult::NoChange);
        assert_eq!(auto.storage_class(), StorageClass::Ia);
    }
}
