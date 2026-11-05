// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Export runtime for Raft-group backups.

mod control;
mod requests;
mod state;
pub(crate) mod worker;

#[cfg(test)]
pub(crate) use control::tests::control_request;
pub use control::{Control, EXPORT_CONTROL_KEY, Mode, prepare_export_control};
pub use requests::{
    BackupRegion, BackupResults, BackupTarget, FlushResults, RangeRequest, collect_export_states,
    set_export_enabled,
};
#[cfg(test)]
pub(crate) use state::tests::open_raft;
pub use state::{Batch, load_ready_export_state, new_initial_snapshot};
pub(crate) use state::{
    PeerContext, PublicationRequests, RAFT_LOG_EXPORT_STATE_PREFIX, current_export_state,
    load_export_state, write_export_state,
};
