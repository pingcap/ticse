// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::{Error, Result, UnsafeRecoverClearTarget, wal::SkippedStores};

impl ReplicationWorker {
    pub(super) fn handle_unsafe_recover_clear(
        &mut self,
        target: UnsafeRecoverClearTarget,
        dry_run: bool,
    ) -> Result<Vec<u64>> {
        info!(
            "handle_unsafe_recover_clear: start";
            "target" => ?target,
            "dry_run" => dry_run,
        );

        let requested_regions = self.resolve_unsafe_recover_clear_regions(target)?;
        info!(
            "handle_unsafe_recover_clear: resolved regions";
            "target" => ?target,
            "dry_run" => dry_run,
            "requested_regions" => ?requested_regions,
        );

        self.precheck_unsafe_recover_clear_upstream_stores(&requested_regions)?;
        info!(
            "handle_unsafe_recover_clear: upstream precheck success";
            "target" => ?target,
            "dry_run" => dry_run,
            "requested_regions" => ?requested_regions,
        );

        self.merged_engine
            .unsafe_recover_check_clear_regions(&requested_regions)
            .map_err(|err| Error::UnsafeRecoverClearRejected(err.to_string()))?;
        info!(
            "handle_unsafe_recover_clear: merged-engine dependency check success";
            "target" => ?target,
            "dry_run" => dry_run,
            "requested_regions" => ?requested_regions,
        );

        if dry_run {
            info!(
                "handle_unsafe_recover_clear: dry-run success";
                "target" => ?target,
                "dry_run" => dry_run,
                "requested_regions" => ?requested_regions,
            );
            return Ok(requested_regions);
        }

        for &region_id in &requested_regions {
            self.apply_ctx.flush_observer_region(region_id);
        }
        info!(
            "handle_unsafe_recover_clear: observer flush success";
            "target" => ?target,
            "dry_run" => dry_run,
            "requested_regions" => ?requested_regions,
        );

        let destroyed_regions = self
            .merged_engine
            .unsafe_recover_execute_clear_regions(&requested_regions)?;
        info!(
            "handle_unsafe_recover_clear: execute clear success";
            "target" => ?target,
            "dry_run" => dry_run,
            "requested_regions" => ?requested_regions,
            "destroyed_regions" => ?destroyed_regions,
        );

        let requested_set: HashSet<u64> = requested_regions.iter().copied().collect();
        let extra_destroyed_regions = destroyed_regions
            .iter()
            .copied()
            .filter(|region_id| !requested_set.contains(region_id))
            .collect::<Vec<_>>();
        if !extra_destroyed_regions.is_empty() {
            for region_id in &extra_destroyed_regions {
                self.apply_ctx.flush_observer_region(*region_id);
            }
        }

        for region_id in &destroyed_regions {
            self.cleanup_unsafe_recover_cdc_region(*region_id);
        }
        info!(
            "handle_unsafe_recover_clear: completed";
            "target" => ?target,
            "dry_run" => dry_run,
            "requested_regions" => ?requested_regions,
            "destroyed_regions" => ?destroyed_regions,
        );
        Ok(requested_regions)
    }

    fn resolve_unsafe_recover_clear_regions(
        &mut self,
        target: UnsafeRecoverClearTarget,
    ) -> Result<Vec<u64>> {
        let raft = self.merged_engine.get_raft();
        let mut requested_regions = match target {
            UnsafeRecoverClearTarget::Region(region_id) => {
                let region_is_live = self.merged_engine.get_region_progress(region_id).is_some()
                    && Self::get_region_for_rep(&raft, region_id).is_some();
                if !region_is_live {
                    return Err(Error::UnsafeRecoverClearNotFound(format!(
                        "region {region_id} not found"
                    )));
                }
                vec![region_id]
            }
            UnsafeRecoverClearTarget::Keyspace(keyspace_id) => {
                let mut regions = self.merged_engine.get_keyspace_regions(keyspace_id);
                regions.retain(|region_id| Self::get_region_for_rep(&raft, *region_id).is_some());
                if regions.is_empty() {
                    return Err(Error::UnsafeRecoverClearNotFound(format!(
                        "no live regions in keyspace {keyspace_id}"
                    )));
                }
                regions
            }
        };
        requested_regions.sort_unstable();
        requested_regions.dedup();
        Ok(requested_regions)
    }

    fn precheck_unsafe_recover_clear_upstream_stores(
        &self,
        requested_regions: &[u64],
    ) -> Result<()> {
        let pd = self.ctx.pd.clone();
        let skip_store_addr_keywords = self.config.skip_store_addr_keywords.clone();
        let include_only_store_addr_keywords = self.config.include_only_store_addr_keywords.clone();
        let refresh_interval = self.config.wal.min_target_time_span.0;
        self.runtime.block_on(async move {
            let mut skipped_stores = SkippedStores::new(
                pd.clone(),
                skip_store_addr_keywords,
                include_only_store_addr_keywords,
                refresh_interval,
            );
            skipped_stores.refresh().await?;

            for &region_id in requested_regions {
                let Some(region) = pd.get_region_by_id(region_id).await? else {
                    continue;
                };
                let mut offending_store_ids = region
                    .get_peers()
                    .iter()
                    .map(|peer| peer.get_store_id())
                    .filter(|store_id| !skipped_stores.contains(*store_id))
                    .collect::<Vec<_>>();
                offending_store_ids.sort_unstable();
                offending_store_ids.dedup();
                if !offending_store_ids.is_empty() {
                    return Err(Error::UnsafeRecoverClearRejected(format!(
                        "region {region_id} still has an upstream peer on non-skipped stores {:?}",
                        offending_store_ids,
                    )));
                }
            }
            Ok(())
        })
    }

    fn cleanup_unsafe_recover_cdc_region(&mut self, region_id: u64) {
        let tag = self.get_region_tag(region_id, 0);
        let mut error = cdcpb::Error::default();
        error.mut_region_not_found().set_region_id(region_id);
        if self.region_delegates.contains_key(&region_id) {
            self.remove_stale_delegate(tag, region_id, error);
        } else {
            self.remove_region(region_id);
        }
    }
}
