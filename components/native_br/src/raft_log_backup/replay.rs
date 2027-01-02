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

use std::{collections::HashMap, future::Future, sync::Arc};

use futures::{
    StreamExt, TryStreamExt,
    stream::{self, FuturesUnordered},
};
use kvengine::Engine;
use rfenginepb::RaftLogSegmentBlockRefEntryType::{Ordinary, Preprocess};
use rfstore::store::raft_log_backup::replay::{Preprocessed, Preprocessor};
use tokio::{runtime::Runtime, sync::Semaphore};

use super::{
    ResolvedBackupMeta,
    source::{BlockRef, CompressedBlock, RegionSource, read_preprocess_batch},
};
use crate::{
    error::{Error, RaftLogBackupError, Result},
    restore_keyspace::{BackupShard, load_kv_engine_shards},
};

/// Replays Raft logs into the shared restore engine.
pub(crate) struct Replay {
    engine: Engine,
    raft: rfengine::RfEngine,
    truncate_ts: u64,
    concurrency: usize,
    tail_reads: Semaphore,
}

impl Replay {
    /// Restores every Region before cross-Region lock resolution begins.
    pub(crate) fn run(
        backup: ResolvedBackupMeta,
        engine: Engine,
        truncate_ts: u64,
        concurrency: usize,
        runtime: &Runtime,
    ) -> Result<Vec<BackupShard>> {
        // PreprocessContext requires an RfEngine, but offline replay drops each
        // Raft write batch without committing it. Opening the engine still writes
        // the WAL header and EOF marker and sets the file's logical length.
        // Use a fresh directory on the restore volume for each attempt.
        let raft_dir = tempfile::Builder::new()
            .prefix("raft-group-replay")
            .tempdir_in(&engine.db_dirs()[0])
            .map_err(|err| Error::Other(Box::new(err)))?;
        let mut config = rfengine::RfEngineConfig::default();
        config.disable_compaction = true;
        let raft = rfengine::RfEngine::open(raft_dir.path(), &config, None, None)
            .map_err(|err| Error::Other(Box::new(err)))?;
        // Zero stalls buffered streams, and oversized values panic in Semaphore::new.
        let concurrency = concurrency.clamp(1, Semaphore::MAX_PERMITS);
        let replay = Arc::new(Self {
            engine,
            raft,
            truncate_ts,
            concurrency,
            tail_reads: Semaphore::new(concurrency),
        });
        runtime.block_on(async {
            let sources = backup.sources;
            let mut first_pass = replay.download_preprocess_blocks(&sources).await?;
            // Blocking loads must finish before the caller can close the engine.
            sources
                .into_iter()
                .map(|source| {
                    let blocks = first_pass.remove(&source.region_id).unwrap_or_default();
                    tikv_util::init_task_local(replay.clone().replay_region(source, blocks))
                })
                .try_collect_unordered_with_drain(concurrency)
                .await
        })
    }

    async fn replay_region(
        self: Arc<Self>,
        source: RegionSource,
        blocks: Vec<CompressedBlock>,
    ) -> Result<BackupShard> {
        tikv_util::set_current_region(source.region_id);
        let preprocessed = self.preprocess(source, blocks).await?;
        tokio::task::spawn_blocking(move || self.put_to_engine(preprocessed))
            .await
            .map_err(|err| Error::Other(Box::new(err)))?
    }

    /// Read each segment's preprocess prefix once across all Regions.
    async fn download_preprocess_blocks(
        &self,
        regions: &[RegionSource],
    ) -> Result<HashMap<u64, Vec<CompressedBlock>>> {
        let mut refs_by_segment = HashMap::<u64, Vec<BlockRef>>::new();
        for region in regions {
            let snapshot = region.snapshot_index();
            let target = region.target;
            if snapshot >= target {
                continue;
            }
            for block_ref in region
                .logs
                .blocks(snapshot + 1, target, [Preprocess].into())
            {
                if block_ref.has_payload(&(snapshot + 1..=target)) {
                    refs_by_segment
                        .entry(block_ref.segment_id)
                        .or_default()
                        .push(block_ref);
                }
            }
        }
        let mut batches = stream::iter(refs_by_segment)
            .map(|(id, block_refs)| read_preprocess_batch(self.engine.fs.as_ref(), id, block_refs))
            .buffer_unordered(self.concurrency);
        let mut by_region = HashMap::<u64, Vec<CompressedBlock>>::new();
        while let Some(batch) = batches.try_next().await? {
            for block in batch {
                by_region.entry(block.region_id()).or_default().push(block);
            }
        }
        for blocks in by_region.values_mut() {
            blocks.sort_unstable_by_key(|block| *block.block_ref.log_range.start());
        }
        Ok(by_region)
    }

    /// Selects the persisted SST layout before reading the remaining Raft tail.
    async fn preprocess(
        &self,
        source: RegionSource,
        first_pass: Vec<CompressedBlock>,
    ) -> Result<Preprocessed> {
        let (region, meta) = source.extract_snapshot(self.engine.get_engine_id())?;
        let target = source.target;
        let mut processed = meta.data_sequence;
        let mut pre = Preprocessor::new(self.raft.clone(), region, meta, target)?;
        // Different replicas can publish overlapping blocks.
        for block in first_pass {
            for mut entry in block.into_entries()? {
                if entry.index <= processed {
                    continue;
                }
                processed = entry.index;
                pre.preprocess_entry(&mut entry)?;
            }
        }

        let persisted = pre.data_sequence();
        if persisted >= target {
            return Ok(pre.finish(Vec::new()));
        }
        let start = persisted + 1;
        let tail_refs = source
            .logs
            .blocks(start, target, [Preprocess, Ordinary].into());
        // A single Region can use the full read budget when other Regions are idle.
        let mut entry_batches = stream::iter(tail_refs)
            .map(|block_ref| async move {
                let _permit = self.tail_reads.acquire().await.unwrap();
                block_ref
                    .read_entries(self.engine.fs.as_ref(), &(start..=target))
                    .await
            })
            .buffer_unordered(self.concurrency);
        let mut entries = Vec::new();
        while let Some(batch) = entry_batches.try_next().await? {
            entries.extend(batch);
        }
        entries.sort_unstable_by_key(|entry| entry.index);
        entries.dedup_by_key(|entry| entry.index);
        // Corrupt payload bounds can hide entries despite continuous block coverage.
        // read_entries confines both block classes to (persisted, target].
        // After deduplication each index occurs at most once, so the only way
        // to have target - persisted entries is to cover every index in the range.
        if entries.len() as u64 != target - persisted {
            return Err(RaftLogBackupError::IncompleteBackup(format!(
                "Region {} decoded {} Raft entries for range {start}..={target}",
                source.region_id,
                entries.len()
            ))
            .into());
        }
        Ok(pre.finish(entries))
    }

    fn put_to_engine(&self, preprocessed: Preprocessed) -> Result<BackupShard> {
        let Preprocessed { meta, recovery } = preprocessed;
        let needs_truncate = meta.max_ts >= self.truncate_ts;
        load_kv_engine_shards(
            &self.engine,
            [(meta.id, meta.clone())].into(),
            recovery,
            Some(Arc::new(move |_, table| {
                needs_truncate || table.has_locks()
            })),
        )?;

        let shard = self.engine.get_shard(meta.id).unwrap();
        let mut backup = BackupShard::from_snapshot(meta);
        backup.need_flush = !shard.get_initial_flushed() || !shard.data_all_persisted();
        Ok(backup)
    }
}

trait TryFutureIteratorExt: Iterator + Sized {
    /// Collects in completion order. On the first error, stop pulling inputs
    /// and finish all in-flight futures before returning that error.
    /// Dropping the collection future itself skips the drain.
    async fn try_collect_unordered_with_drain<T, E>(
        self,
        concurrency: usize,
    ) -> std::result::Result<Vec<T>, E>
    where
        Self::Item: Future<Output = std::result::Result<T, E>>,
    {
        assert!(concurrency > 0);
        let mut pending = self.fuse();
        let mut tasks: FuturesUnordered<_> = pending.by_ref().take(concurrency).collect();
        let mut results = Vec::new();
        while let Some(result) = tasks.next().await {
            match result {
                Ok(value) => results.push(value),
                Err(err) => {
                    while tasks.next().await.is_some() {}
                    return Err(err);
                }
            }
            if let Some(next) = pending.next() {
                tasks.push(next);
            }
        }
        Ok(results)
    }
}

impl<I: Iterator> TryFutureIteratorExt for I {}

#[cfg(test)]
mod tests {
    use kvengine::test_engine::new_test_engine_opt_with_custom_options;

    use super::*;
    use crate::{
        error::RaftLogBackupError,
        raft_log_backup::testing::{exporter, region},
    };

    #[test]
    fn test_replay_drains_in_flight_loads_and_stops_admission_on_error() {
        let (engine, _tasks) = new_test_engine_opt_with_custom_options(false, 4096, "", |opts| {
            opts.for_restore = true
        });
        let concurrency = 2;
        let last = 10 + 2 * concurrency as u64;
        let regions: Vec<_> = (10..=last).map(region).collect();
        let worker = exporter(engine.get_dfs(), regions.iter().map(|(r, _)| r));
        let peers = regions
            .iter()
            .map(|(r, meta)| worker.seed_with_meta(r, meta, meta.data_sequence, &[]))
            .collect();
        let mut meta = worker.capture(peers);

        // Validation of the second Region fails while the first can still be loading.
        meta.regions[1].epoch_version += 1;
        let rt = Runtime::new().unwrap();
        let truncate_ts = 30;
        meta.backup_ts = truncate_ts;
        let resolved = rt
            .block_on(ResolvedBackupMeta::resolve(
                engine.get_dfs().as_ref(),
                meta,
                concurrency,
            ))
            .unwrap();
        let err = Replay::run(
            resolved,
            engine.engine.clone(),
            truncate_ts,
            concurrency,
            &rt,
        )
        .unwrap_err();
        assert!(matches!(
            err,
            Error::RaftLogBackup(RaftLogBackupError::InvalidArchive(_))
        ));
        assert!(engine.get_shard(10).is_some());
        assert!(engine.get_shard(11).is_none());
        assert!(engine.get_shard(last).is_none());
    }
}
