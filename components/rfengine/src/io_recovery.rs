// Copyright 2026 PingCAP, Inc.

//! Prepayment of replay work before asynchronous workers are published.

use std::{collections::HashMap, path::Path, sync::Arc};

use crate::{
    Error, Result, WriteBatch,
    budgeted_io::{BatchIoStages, PreparedIo},
    config::Config,
    disk_budget::{BudgetError, DiskBudget},
    io_budget::{IoRuntime, LocalIoLayout, MAX_PREPAID_WAL_BATCH_SIZE, OwnerIoLimits},
    io_metadata::MetadataProjection,
    iterator::{WalIterator, iterate_peer_batch},
    load::wal_exists,
    manifest::Manifest,
};

/// Explicit local-IO admission policy. Mandatory free space is the absolute OS
/// floor; normal producer admission additionally preserves Store drain
/// headroom.
#[derive(Clone, Copy, Debug)]
pub struct IoAdmissionConfig {
    /// Irreducible free-space floor on every device.
    pub minimum_free: u64,
    /// Additional normal-admission headroom for one Store drain plan.
    pub admission_headroom: u64,
}

pub(crate) struct RecoveryContext {
    pub(crate) layout: Arc<LocalIoLayout>,
    pub(crate) budget: Arc<DiskBudget>,
    pub(crate) policy: IoAdmissionConfig,
}

pub(crate) struct RecoveryIoPlan {
    pub(crate) runtime: Arc<IoRuntime>,
    pub(crate) epochs: HashMap<u32, BatchIoStages>,
}

impl RecoveryIoPlan {
    pub(crate) fn prepare(
        dir: &Path,
        wal_dir: &Path,
        cfg: &Config,
        manifest: &Manifest,
        context: RecoveryContext,
    ) -> Result<Self> {
        let RecoveryContext {
            layout,
            budget,
            policy,
        } = context;
        let mut projection =
            MetadataProjection::from_snapshot(manifest.peers.iter().map(|(&id, peer)| {
                (
                    id,
                    peer.states
                        .iter()
                        .map(|(key, value)| (key.clone(), value.len() as u64)),
                    peer.files.len() as u64,
                )
            }))?;
        let mut peak = projection.image_bound();
        let first = manifest.epoch_id + 1;
        let mut last = first;
        while wal_exists(wal_dir, last + 1, cfg.epoch_rotate_len) {
            last += 1;
        }
        let mut plans = Vec::new();
        for epoch in first..=last {
            let mut limits = OwnerIoLimits {
                uncompressed_bytes: 0,
                log_entries: 0,
                peer_images: 1,
                ready_batches: 0,
                manifest_growth_bytes: 0,
            };
            let mut status = Ok(());
            let mut iterator = WalIterator::new(wal_dir, epoch, cfg.epoch_rotate_len)?;
            let result = iterator.iterate_batch(|data, _| {
                if status.is_err() {
                    return;
                }
                let mut wb = WriteBatch::new();
                iterate_peer_batch(data, |peer| {
                    wb.peers.insert(peer.peer_id, peer);
                });
                status = (|| -> Result<()> {
                    let (batch, files) = layout.footprint(&wb)?;
                    limits.uncompressed_bytes =
                        add(limits.uncompressed_bytes, batch.uncompressed_bytes)?;
                    limits.log_entries = add(limits.log_entries, batch.log_entries)?;
                    limits.peer_images = limits.peer_images.max(batch.peer_images);
                    limits.ready_batches = add(limits.ready_batches, 1)?;
                    projection.project_and_fund(&wb, files, |_, next, _| {
                        peak = peak.max(next);
                        Ok(())
                    })?;
                    Ok(())
                })();
            });
            status?;
            match result {
                Ok(()) => {}
                // Discovery is read-only. The already prepaid load repair will
                // apply precisely the existing last-WAL corruption policy.
                Err(Error::Corruption { .. }) if epoch == last => {}
                Err(error) => return Err(error),
            }
            // An empty epoch still appends its ChangeSet and rotates headers.
            limits.ready_batches = limits.ready_batches.max(1);
            plans.push((epoch, layout.recovery_charges(limits)?));
        }
        let maximum = cfg.max_batch_size.0.min(MAX_PREPAID_WAL_BATCH_SIZE);
        let runtime = IoRuntime::new(
            layout.clone(),
            budget.clone(),
            projection,
            policy.admission_headroom,
            maximum,
            peak,
        )?;
        let all = plans
            .iter()
            .flat_map(|(_, charges)| charges.iter().copied())
            .collect::<Vec<_>>();
        let mut complete = budget.try_reserve(&all, 0)?;
        let mut epochs = HashMap::new();
        for (epoch, charges) in plans {
            let ticket = complete.split(&charges)?;
            let funding = PreparedIo {
                runtime: runtime.identity(),
                encoded_bytes: 0,
                log_entries: 0,
                peer_images: 0,
                state_shapes: Default::default(),
                ticket,
                clear: None,
                owner_marker_len: None,
            };
            epochs.insert(epoch, BatchIoStages::recovery(funding, dir != wal_dir));
        }
        Ok(Self { runtime, epochs })
    }
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| BudgetError::Invalid("recovery IO plan overflow").into())
}
