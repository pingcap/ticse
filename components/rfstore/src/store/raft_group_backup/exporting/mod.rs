// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Export runtime for Raft-group backups.

mod requests;
mod state;
pub(crate) mod worker;

pub use requests::{
    BackupRegion, BackupResults, BackupTarget, FlushResults, RangeRequest, collect_export_states,
};
#[cfg(test)]
pub(crate) use state::tests::open_raft;
pub use state::{Batch, is_export_enabled, load_ready_export_state, new_initial_snapshot};
pub(crate) use state::{
    PeerContext, PublicationRequests, RAFT_LOG_EXPORT_STATE_PREFIX, current_export_state,
    load_export_state, write_export_state,
};
