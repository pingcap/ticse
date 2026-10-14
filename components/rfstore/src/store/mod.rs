// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2023 PingCAP, Inc.

pub mod apply;
pub mod bootstrap;
pub mod cmd_resp;
pub mod committed_log;
pub mod config;
pub mod config_manager;
mod disk_probe;
pub mod engine;
mod fail_fast;
pub mod ingest;
pub mod io_limiter;
pub mod memory;
pub mod metrics;
pub mod msg;
pub mod pd_handler;
pub mod peer;
pub mod peer_fsm;
pub mod peer_storage;
pub mod peer_worker;
pub mod preprocess;
pub mod read;
pub mod read_queue;
pub mod recover;
mod recovery_log;
pub mod rlog;
pub mod snapshot;
pub mod state;
pub mod store_fsm;
pub mod ticker;
pub mod transport;
pub mod util;
pub mod worker;

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) static LOAD_SPLIT_METRIC_TEST_MUTEX: std::sync::Mutex<()> = std::sync::Mutex::new(());

pub use apply::*;
pub use bootstrap::*;
pub use committed_log::{
    replay as committed_log_recover, replay::*, requests as backup, requests::*,
    state as export_state,
};
pub use config::*;
pub use engine::*;
pub use fail_fast::*;
pub use msg::*;
pub use peer::*;
pub use peer_fsm::*;
pub use peer_storage::*;
pub(crate) use peer_worker::*;
pub use read::*;
pub use read_queue::*;
pub use recover::*;
pub use rlog::*;
pub use snapshot::*;
pub(crate) use state::*;
pub use store_fsm::*;
pub use ticker::*;
pub use transport::*;
pub use util::*;
pub use worker::*;

/// Existing export-control API forwarded to the committed-log module.
pub mod export_control {
    pub use super::committed_log::{control::*, requests::set_export_enabled};
}
