// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Raft-backed export control, stored as an ordinary shard property.

use kvengine::ShardMeta;
use kvproto::errorpb;
use serde::{Deserialize, Serialize};

use super::{Callback, CommittedLogBackupRegion, StoreMsg, backup::matching_peer};
use crate::{RaftRouter, RaftStoreRouter};

/// Proposes control changes in parallel and waits for each local Raft apply.
/// Success acknowledges the command, independent of later state changes.
pub async fn set_export_enabled(
    raft: &rfengine::RfEngine,
    router: RaftRouter,
    regions: &[CommittedLogBackupRegion],
    enabled: bool,
) -> Vec<(u64, Result<(), errorpb::Error>)> {
    let region_peers = raft.get_region_peer_map();
    futures::future::join_all(regions.iter().map(|requested| {
        let region_peers = &region_peers;
        let router = router.clone();
        async move {
            let result = async move {
                let (peer_id, state) = matching_peer(raft, region_peers, requested)?;
                let raft_state = super::peer_storage::load_peer_raft_state(
                    raft,
                    peer_id,
                    requested.epoch_version,
                )
                .ok_or_else(|| {
                    errorpb::Error::from(crate::Error::RegionNotInitialized(requested.region_id))
                })?;
                let mut cs = kvengine::new_change_set(requested.region_id, requested.epoch_version);
                cs.set_property_key(EXPORT_CONTROL_KEY.to_owned());
                cs.set_property_value(
                    ExportControl {
                        modified_index: raft_state.last_index,
                        current: if enabled {
                            ExportMode::Running
                        } else {
                            ExportMode::default()
                        },
                    }
                    .encode(),
                );
                let (callback, future) = tikv_util::future::paired_future_callback();
                router.send_store_msg(StoreMsg::ProposeEngineChangeSet {
                    region_id: requested.region_id,
                    cs,
                    expected_region_epoch: Some(state.get_region().get_region_epoch().clone()),
                    callback: Callback::write(Box::new(move |response| {
                        callback(response.response)
                    })),
                });
                let mut response = future.await.map_err(|err| {
                    errorpb::Error::from(crate::Error::Other(tikv_util::box_err!(err)))
                })?;
                if response.get_header().has_error() {
                    return Err(response.mut_header().take_error());
                }
                Ok(())
            }
            .await;
            (requested.region_id, result)
        }
    }))
    .await
}

/// Shard property carried by Raft metadata, snapshots, and topology changes.
pub const EXPORT_CONTROL_KEY: &str = "raft-log-export-control";

/// Identity and mode of one Region's export lifecycle.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct ExportControl {
    /// Lifecycle identity captured from Raft last_index before sending the
    /// proposal.
    pub modified_index: u64,
    pub current: ExportMode,
}

/// Only Running permits export progress to affect backups or Raft-log GC.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum ExportMode {
    Running,
    Stopped { error: Option<String> },
}

impl Default for ExportMode {
    fn default() -> Self {
        Self::Stopped { error: None }
    }
}

impl ExportControl {
    /// Missing properties belong to Regions whose export has never been
    /// enabled.
    pub fn decode(value: Option<&[u8]>) -> Self {
        value.map_or_else(Self::default, |value| {
            serde_json::from_slice(value).expect("invalid Raft export control property")
        })
    }

    /// Loads the control state from authoritative preprocessed Raft metadata.
    pub fn from_meta(meta: &ShardMeta) -> Self {
        Self::decode(meta.get_property(EXPORT_CONTROL_KEY).as_deref())
    }

    /// Whether this Region currently permits export.
    pub fn is_running(&self) -> bool {
        matches!(self.current, ExportMode::Running)
    }

    /// Encodes the control as a shard property.
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).unwrap()
    }

    /// Loads control from Raft metadata, including preprocessed metadata diffs.
    pub fn load(raft: &rfengine::RfEngine, peer_id: u64) -> Self {
        super::peer_storage::load_engine_meta(raft, raft.get_engine_id(), peer_id)
            .as_ref()
            .map(Self::from_meta)
            .unwrap_or_default()
    }

    /// Progress is meaningful only within its original Running lifecycle.
    pub fn accepts(&self, state: &rfenginepb::RegionExportState) -> bool {
        self.is_running() && self.modified_index == state.modified_index
    }

    /// Repeated control requests preserve the lifecycle identity.
    pub fn transition(&self, enabled: bool, index: u64) -> Self {
        if self.is_running() == enabled {
            return self.clone();
        }
        Self {
            modified_index: index,
            current: if enabled {
                ExportMode::Running
            } else {
                ExportMode::default()
            },
        }
    }

    /// Resolves a committed request against state at apply, preserving Nops.
    /// Recovery may start from metadata already ahead of the replayed entry.
    pub fn apply_request(&self, requested: &Self, log_index: u64) -> Self {
        if self.modified_index >= log_index {
            return self.clone();
        }
        self.transition(requested.is_running(), requested.modified_index)
    }

    /// Computes a replica-independent merge result from the two Raft inputs.
    pub fn merge(
        &self,
        target: (u64, u64),
        source: &Self,
        source_region: (u64, u64),
        index: u64,
    ) -> Self {
        if self.is_running() == source.is_running() {
            return self.clone();
        }
        Self {
            modified_index: index,
            current: ExportMode::Stopped {
                error: Some(format!(
                    "export mode mismatch at merge index {index}: target {target:?} {self:?}, source {source_region:?} {source:?}, result ({}, {}) stopped",
                    target.0,
                    target.1.max(source_region.1) + 1,
                )),
            },
        }
    }
}

/// Resolves a committed property request without changing its lifecycle index.
/// Both online preprocessing and recovery use the same transition rule.
/// Returns whether the control changed and old progress must be discarded.
pub fn prepare_export_control(
    cs: &mut kvenginepb::ChangeSet,
    meta: &ShardMeta,
    index: u64,
) -> bool {
    if cs.property_key != EXPORT_CONTROL_KEY || cs.shard_ver != meta.ver {
        return false;
    }
    let requested = ExportControl::decode(Some(cs.get_property_value()));
    let current = ExportControl::from_meta(meta);
    let updated = current.apply_request(&requested, index);
    cs.property_value = updated.encode();
    updated != current
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_export_control_preserves_request_index_and_preprocessed_recovery() {
        // Delayed flushes must not overwrite a more recent Raft control property.
        assert!(!kvengine::is_property_need_flush(EXPORT_CONTROL_KEY));
        assert!(!kvengine::is_property_need_initial_flush(
            EXPORT_CONTROL_KEY
        ));
        let mut meta = ShardMeta::default();
        meta.id = 1;
        meta.ver = 2;
        let mut cs = kvengine::new_change_set(meta.id, meta.ver);
        cs.property_key = EXPORT_CONTROL_KEY.to_owned();
        cs.property_value = ExportControl::default().transition(true, 9).encode();
        assert!(prepare_export_control(&mut cs, &meta, 10));
        meta.set_property(EXPORT_CONTROL_KEY, &cs.property_value);
        assert_eq!(ExportControl::from_meta(&meta).modified_index, 9);
        cs.property_value = ExportControl::default().transition(true, 10).encode();
        assert!(!prepare_export_control(&mut cs, &meta, 11));
        assert_eq!(
            ExportControl::decode(Some(&cs.property_value)).modified_index,
            9
        );
        cs.property_value = ExportControl {
            modified_index: 11,
            current: ExportMode::default(),
        }
        .encode();
        assert!(prepare_export_control(&mut cs, &meta, 12));
        meta.set_property(EXPORT_CONTROL_KEY, &cs.property_value);
        assert_eq!(ExportControl::from_meta(&meta).modified_index, 11);
        cs.property_value = ExportControl::default().transition(true, 9).encode();
        assert!(!prepare_export_control(&mut cs, &meta, 10));
        assert_eq!(
            ExportControl::decode(Some(&cs.property_value)),
            ExportControl::from_meta(&meta)
        );
    }

    #[test]
    fn test_export_control_transitions_are_idempotent() {
        let stopped = ExportControl::default();
        assert_eq!(stopped.transition(false, 9), stopped);
        let running = stopped.transition(true, 10);
        assert!(running.is_running());
        assert_eq!(running.modified_index, 10);
        assert_eq!(running.transition(true, 11), running);
        let stopped = running.transition(false, 12);
        assert_eq!(stopped.modified_index, 12);
        assert!(!stopped.is_running());
        assert_eq!(ExportControl::decode(Some(&stopped.encode())), stopped);
        assert_eq!(stopped.transition(true, 13).modified_index, 13);
    }

    #[test]
    fn test_export_control_merge_stops_mismatched_modes() {
        let stopped = ExportControl::default();
        let running = stopped.transition(true, 10);
        assert_eq!(running.merge((1, 2), &running, (3, 4), 20), running);
        assert_eq!(stopped.merge((1, 2), &stopped, (3, 4), 20), stopped);
        for (target, source) in [(&running, &stopped), (&stopped, &running)] {
            let merged = target.merge((1, 2), source, (3, 4), 20);
            assert_eq!(merged.modified_index, 20);
            let ExportMode::Stopped { error: Some(error) } = merged.current else {
                panic!("missing merge error")
            };
            assert!(error.contains("target (1, 2)"));
            assert!(error.contains("source (3, 4)"));
            assert!(error.contains("result (1, 5)"));
        }
    }
}
