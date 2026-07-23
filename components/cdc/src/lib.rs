// Copyright 2020 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2025 PingCAP, Inc.

#![feature(box_patterns)]
#![feature(assert_matches)]
#![feature(impl_trait_in_assoc_type)]

mod channel;
mod config;
mod delegate;
mod endpoint;
mod errors;
mod initializer;
pub mod metrics;
mod observer;
mod old_value;
mod scan_scheduler;
mod service;
mod txn_source;

pub use channel::{CdcEvent, Sink, channel, recv_timeout};
pub use config::CdcConfigManager;
pub use delegate::Delegate;
pub use endpoint::{CdcTxnExtraScheduler, Endpoint, Task, Validate};
pub use errors::{Error, Result};
pub use observer::CdcObserver;
pub use old_value::OldValueCache;
pub use service::{Conn, ConnId, Service};
