// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{cmp, ops, sync::Arc};
use crossbeam_queue::ArrayQueue;
use dashmap::DashMap;
use tokio::sync::Mutex;

/// Infrequent Access File.
///
/// Used for the scene where the data is infrequently accessed. The files are
/// not always kept in local disk, but used some limited capacity through the
/// S3-FIFO algorithm to improve the efficiency of the capacity.
///
/// If the file is not exist in the local disk, it will be downloaded from the
/// remote storage.
///
/// It's a tradeoff between the latency and the cost of local disk.
///
/// See https://github.com/tidbcloud/cloud-storage-engine/issues/1710 for more details.
pub struct IaFile {
    id: u64,
    size: u64,
    segments: Vec<FileSegmentId>,
}

#[derive(Clone, PartialEq, Hash)]
pub struct FileSegmentId {
    pub file_id: u64,
    pub start_off: u64,
    pub end_off: u64,
}

pub struct FileSegmentManager {
    core: Arc<FileSegmentManagerCore>,
}

impl ops::Deref for FileSegmentManager {
    type Target = FileSegmentManagerCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

pub struct FileSegmentInfo {
    total_size: u64,
    queue_info: Mutex<FileSegmentQueueInfo>,
}

struct FileSegmentQueueInfo {
    freq: u8,
    pos: S3FifoItemPos,
}

pub struct FileSegmentManagerCore {
    segments: DashMap<FileSegmentId, Arc<FileSegmentInfo>>,

}

#[repr(u8)]
pub enum S3FifoItemPos {
    Out,
    Master,
    Small,
}

struct S3FifoItem {
    id: FileSegmentId,
    info: Arc<FileSegmentInfo>,
}

pub struct S3Fifo {
    main_queue: ArrayQueue<S3FifoItem>,
    small_queue: ArrayQueue<S3FifoItem>,
    ghost_queue: Vec<Option<S3FifoItem>>,
}

impl S3Fifo {
    pub fn new(capacity: usize) -> Self {
        let small_cap = capacity / 10;
        Self {
            main_queue: ArrayQueue::new(capacity - small_cap),
            small_queue: ArrayQueue::new(small_cap),
            ghost_queue: vec![None; capacity - small_cap],
        }
    }

    pub async fn read(&self, item: S3FifoItem) -> Vec<S3FifoItem> {
        let queue_info = item.info.queue_info.lock().await;
        if matches!(queue_info.pos, S3FifoItemPos::Master | S3FifoItemPos::Small) {
            queue_info.freq = cmp::min(queue_info.freq + 1, 3);
            vec![]
        } else {
            self.insert(item).await
        }
    }

    async fn insert(&self, item: S3FifoItem) -> Vec<S3FifoItem> {
        todo!();
    }

    async fn evict(&self) -> S3FifoItem {
        todo!();
    }

    async fn evict_small(&self) -> S3FifoItem {
        todo!();
    }

    async fn evict_master(&self) -> S3FifoItem {
        todo!();
    }
}
