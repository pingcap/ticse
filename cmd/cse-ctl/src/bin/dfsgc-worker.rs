// Copyright 2026 PingCAP, Inc.

#[path = "../dfs_gc_worker/mod.rs"]
mod dfs_gc_worker;

use clap::Parser;
use slog::Drain;

fn main() {
    let decorator = slog_term::PlainDecorator::new(std::io::stderr());
    let drain = std::sync::Mutex::new(slog_term::CompactFormat::new(decorator).build()).fuse();
    slog_global::set_global(slog::Logger::root(drain, slog::o!()));
    if let Err(err) = dfs_gc_worker::run(dfs_gc_worker::Args::parse()) {
        eprintln!("dfsgc-worker: {err:#}");
        std::process::exit(1);
    }
}
