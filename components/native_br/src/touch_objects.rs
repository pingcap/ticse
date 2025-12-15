// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{sync::Arc, time::Instant};

use futures::future::try_join_all;
use kvengine::dfs::{self, Dfs, S3Fs};
use prometheus::IntCounterVec;
use rfengine::{
    parse_epoch_from_snapshot_key, snapshot_rlog_key, snapshot_rlog_key_prefix,
    snapshot_store_meta_key, utils, MAX_EPOCH_BACKWARD,
};
use slog_global::{info, warn};
use tokio::runtime::Runtime;

/// Stateless controller that knows how to "touch" tip (recent) WAL-related
/// objects so that object-storage lifecycle policies won't garbage-collect
/// them. It depends only on an `S3Fs`-like client and store/epoch metadata, so
/// it can be reused outside of rfengine workers.
#[derive(Clone)]
pub struct TouchObjectsController {
    s3fs: Arc<S3Fs>,
    touched_counter: Option<IntCounterVec>,
}

impl TouchObjectsController {
    pub fn new(s3fs: Arc<S3Fs>) -> Self {
        Self {
            s3fs,
            touched_counter: None,
        }
    }

    /// Expose the underlying runtime for spawning async tasks that reuse the
    /// same executor as DFS operations.
    pub fn runtime(&self) -> &Runtime {
        self.s3fs.get_runtime()
    }

    /// Attach a Prometheus counter vector to record touched object counts per
    /// store. The counter is expected to expose a single label `store_id`.
    pub fn with_touched_counter(mut self, counter: IntCounterVec) -> Self {
        self.touched_counter = Some(counter);
        self
    }

    /// Touch recent WAL objects from the latest snapshot epoch up to
    /// `current_epoch`, refreshing their last-modified time. Returns the number
    /// of objects touched.
    pub async fn touch_tip_objects(&self, store_id: u64, current_epoch: u32) -> dfs::Result<usize> {
        info!("touch_objects: start"; "store_id" => store_id, "epoch_id" => current_epoch);
        let begin = Instant::now();
        let mut touched = 0usize;

        // Restrict scan window to avoid listing too much when worker is bad.
        let start_epoch = current_epoch.saturating_sub(MAX_EPOCH_BACKWARD);

        // Find the latest snapshot epoch by scanning backward window only.
        let snapshot_prefix = snapshot_rlog_key_prefix(store_id);
        let start_after = format!("{:08x}", start_epoch);
        let (objects, ..) = self
            .s3fs
            .list(
                &start_after,
                Some(&snapshot_prefix),
                Some(MAX_EPOCH_BACKWARD),
            )
            .await?;

        let latest_snapshot_epoch = objects
            .into_iter()
            .filter_map(|obj| parse_epoch_from_snapshot_key(Some(&obj.key)))
            .max();

        let Some(latest_snapshot_epoch) = latest_snapshot_epoch else {
            warn!("touch_objects: no snapshot found in recent window"; "start_epoch" => start_epoch, "current_epoch" => current_epoch);
            return Ok(0);
        };

        let prefix = self.s3fs.get_prefix();

        // Touch snapshot files themselves so they also remain fresh.
        for key in [
            snapshot_rlog_key(store_id, latest_snapshot_epoch),
            snapshot_store_meta_key(store_id, latest_snapshot_epoch),
        ] {
            let full_key = format!("{}/{}", prefix, key);
            self.touch_object(&full_key).await?;
            touched += 1;
        }

        for epoch in latest_snapshot_epoch..=current_epoch {
            touched += self.touch_objects_in_epoch(store_id, epoch).await?;
        }

        if let Some(counter) = &self.touched_counter {
            let store = store_id.to_string();
            counter.with_label_values(&[&store]).inc_by(touched as u64);
        }

        info!("touch_objects: done"; "store_id" => store_id, "epoch_id" => current_epoch, "elapsed" => ?begin.elapsed(), "touched" => touched);
        Ok(touched)
    }

    async fn touch_object(&self, full_path: &str) -> dfs::Result<()> {
        self.s3fs
            .copy_object(full_path, full_path, None, None)
            .await
    }

    async fn touch_objects_in_epoch(&self, store_id: u64, epoch: u32) -> dfs::Result<usize> {
        // Skip WALs of the snapshot epoch by starting after the lexicographically
        // largest possible key of that epoch.
        const BATCH_SIZE: usize = 32;
        let mut start_after = utils::wal_chunk_file_prefix(store_id, epoch);
        let mut total_objs = 0;

        loop {
            let (objects, has_next, next_start_after) =
                self.s3fs.list("", Some(&start_after), None).await?;

            for obj in objects.chunks(BATCH_SIZE) {
                try_join_all(obj.iter().map(|obj| self.touch_object(&obj.key))).await?;
            }
            total_objs += objects.len();

            if !has_next {
                return Ok(total_objs);
            }
            if let Some(next) = next_start_after {
                start_after = next;
            }
        }
    }
}
