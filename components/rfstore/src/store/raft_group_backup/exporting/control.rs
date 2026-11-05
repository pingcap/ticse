// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Raft-backed export control, stored as an ordinary shard property.

use kvengine::ShardMeta;
use serde::{Deserialize, Serialize};

/// Shard property carried by Raft metadata, snapshots, and topology changes.
pub const EXPORT_CONTROL_KEY: &str = "raft-log-export-control";

/// Raft-backed mode of one Region's export.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub struct Control {
    pub current: Mode,
}

/// Only Running permits export progress to affect backups or Raft-log GC.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum Mode {
    Running,
    Stopped { error: Option<String> },
}

impl Default for Mode {
    fn default() -> Self {
        Self::Stopped { error: None }
    }
}

impl Control {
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
        matches!(self.current, Mode::Running)
    }

    /// Encodes the control as a shard property.
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).unwrap()
    }

    /// Loads control from Raft metadata, including preprocessed metadata diffs.
    pub fn load(raft: &rfengine::RfEngine, peer_id: u64) -> Self {
        crate::store::peer_storage::load_engine_meta(raft, raft.get_engine_id(), peer_id)
            .as_ref()
            .map(Self::from_meta)
            .unwrap_or_default()
    }

    /// Repeated control requests preserve the mode and any stop reason.
    pub fn transition(&self, enabled: bool) -> Self {
        if self.is_running() == enabled {
            return self.clone();
        }
        Self {
            current: if enabled {
                Mode::Running
            } else {
                Mode::default()
            },
        }
    }

    /// Resolves a committed request against state at apply, preserving Nops.
    pub fn apply_request(&self, requested: &Self) -> Self {
        self.transition(requested.is_running())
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
            current: Mode::Stopped {
                error: Some(format!(
                    "export mode mismatch at merge index {index}: target {target:?} {self:?}, source {source_region:?} {source:?}, result ({}, {}) stopped",
                    target.0,
                    target.1.max(source_region.1) + 1,
                )),
            },
        }
    }
}

/// Resolves a committed property request. Metadata sequence detects entries
/// already reflected in recovered state. Returns whether the control changed
/// and old progress must be discarded.
pub fn prepare_export_control(
    cs: &mut kvenginepb::ChangeSet,
    meta: &ShardMeta,
    index: u64,
) -> bool {
    if cs.property_key != EXPORT_CONTROL_KEY || cs.shard_ver != meta.ver {
        return false;
    }
    let requested = Control::decode(Some(cs.get_property_value()));
    let current = Control::from_meta(meta);
    let updated = if meta.seq >= index {
        current.clone()
    } else {
        current.apply_request(&requested)
    };
    cs.property_value = updated.encode();
    updated != current
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;

    fn request(meta: &ShardMeta, index: u64, enabled: bool) -> (kvenginepb::ChangeSet, bool) {
        let mut cs = control_request(meta, enabled);
        let changed = prepare_export_control(&mut cs, meta, index);
        cs.sequence = index;
        (cs, changed)
    }

    #[test]
    fn test_merge_mismatch_retains_diagnostic_until_explicit_enable() {
        let running = Control {
            current: Mode::Running,
        };
        let stopped = Control {
            current: Mode::Stopped { error: None },
        };
        for (target, source) in [(&running, &stopped), (&stopped, &running)] {
            let merged = target.merge((103, 17), source, (209, 29), 61);
            let Mode::Stopped { error: Some(error) } = &merged.current else {
                panic!("merging incompatible export histories must stop export")
            };
            assert!(error.contains("merge index 61"));
            assert!(error.contains("target (103, 17)"));
            assert!(error.contains("source (209, 29)"));
            assert!(error.contains("result (103, 30)"));

            let mut meta = ShardMeta::default();
            meta.id = 103;
            meta.ver = 30;
            meta.seq = 61;
            meta.set_property(EXPORT_CONTROL_KEY, &merged.encode());
            for (index, enabled) in [(62, false), (60, true)] {
                let (cs, changed) = request(&meta, index, enabled);
                assert!(!changed);
                assert_eq!(Control::decode(Some(&cs.property_value)), merged);
            }
            assert_eq!(merged.merge((103, 30), &stopped, (307, 11), 63), merged);
            let (cs, changed) = request(&meta, 64, true);
            assert!(changed);
            meta.apply_change_set(&cs);
            assert_eq!(Control::from_meta(&meta), running);
        }
        assert_eq!(running.merge((103, 17), &running, (209, 29), 61), running);
    }
    /// Builds an unresolved control command for preprocessing and apply tests.
    pub fn control_request(meta: &kvengine::ShardMeta, enabled: bool) -> kvenginepb::ChangeSet {
        let mut cs = kvengine::new_change_set(meta.id, meta.ver);
        cs.property_key = EXPORT_CONTROL_KEY.to_owned();
        cs.property_value = Control {
            current: if enabled {
                Mode::Running
            } else {
                Mode::Stopped { error: None }
            },
        }
        .encode();
        cs
    }
}
