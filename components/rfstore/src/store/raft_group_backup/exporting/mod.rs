// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Export runtime for Raft-group backups.

mod control;
mod requests;
mod state;
pub(crate) mod worker;

pub use control::{Control, EXPORT_CONTROL_KEY, Mode, prepare_export_control};
pub use requests::{
    CommittedLogBackupRegion, CommittedLogBackupRequest, CommittedLogBackupResults,
    CommittedLogControlRequest, collect_committed_log_export_states, set_export_enabled,
};
pub use state::{Batch, Published, load_ready_export_state, new_initial_snapshot};
pub(crate) use state::{
    PeerContext, PublicationRequests, RAFT_LOG_EXPORT_STATE_PREFIX, current_export_state,
    load_export_state, restore_export_state, write_export_state,
};

#[cfg(test)]
fn open_test_raft(path: &std::path::Path) -> rfengine::RfEngine {
    let mut config = rfengine::RfEngineConfig::default();
    config.disable_compaction = true;
    rfengine::RfEngine::open(path, &config, None, None).unwrap()
}

/// Builds an unresolved control command for preprocessing and apply tests.
#[cfg(test)]
pub(crate) fn new_test_control_request(
    meta: &kvengine::ShardMeta,
    enabled: bool,
) -> kvenginepb::ChangeSet {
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
