// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use once_cell::sync::Lazy;
use tokio::runtime::{Builder, Runtime};

pub static GLOBAL_TOKIO_RUNTIME: Lazy<Runtime> = Lazy::new(|| {
    Builder::new_multi_thread()
        .worker_threads(4)
        .thread_name("tiflash-proxy-tokio-worker")
        .enable_all()
        .build()
        .expect("Failed to build global Tokio runtime for tiflash-proxy")
});
