// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2023 PingCAP, Inc.

pub mod apply;
pub mod bootstrap;
pub mod capability;
pub mod cmd_resp;
pub mod config;
pub mod config_manager;
mod disk_probe;
pub mod engine;
mod fail_fast;
pub mod file_refs;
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
mod recovery_status;
pub mod rlog;
pub mod snapshot;
pub mod state;
pub mod store_fsm;
pub mod ticker;
pub mod transport;
pub mod util;
pub mod witness_admission;
pub mod witness_drain;
// The wire identity is deliberately dark until the W selector also derives
// and reserves its complete physical IO quote from the plan.
#[allow(dead_code)]
mod witness_drain_plan;
mod witness_log_budget;
mod witness_pressure;
// A deliberately dark primitive for the future finite Store owner selector.
// Its capture/consume methods have no production caller until that selector
// can also prove the complete pending state overlay and reserve physical IO.
#[allow(dead_code)]
pub(crate) mod witness_suffix;
pub mod worker;

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) static LOAD_SPLIT_METRIC_TEST_MUTEX: std::sync::Mutex<()> = std::sync::Mutex::new(());

pub use apply::*;
pub use bootstrap::*;
pub use capability::*;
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
