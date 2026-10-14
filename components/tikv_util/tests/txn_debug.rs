// Copyright 2026 PingCAP, Inc.

//! Tests of `txn_debug!` that change the global log level, so they run in their
//! own test binary instead of next to other tests of `tikv_util`.

use std::cell::Cell;

use tikv_util::{
    logger::{Level, set_log_level},
    txn_debug,
};
use trace_event::types::{Category, ControlFlags, TraceContext};

#[test]
fn test_txn_debug_evaluates_fields_only_when_logged() {
    let evaluations = Cell::new(0);
    let expensive_field = || {
        evaluations.set(evaluations.get() + 1);
        "value"
    };
    let immediate_log_ctx = || {
        let flags = ControlFlags::IMMEDIATE_LOG | ControlFlags::ENABLE_CATEGORY_REQ_RESP;
        TraceContext::from_proto(b"trace-id", flags.bits())
    };

    // At INFO without a flight recorder, fields are skipped unless env-logger
    // is enabled, in which case RUST_LOG owns filtering.
    let debug_evaluations_at_info = usize::from(cfg!(feature = "env-logger"));
    set_log_level(Level::Info);
    txn_debug!(trace_ctx: TraceContext::default(), Category::ReqResp, "event";
        "field" => ?expensive_field());
    assert_eq!(evaluations.get(), debug_evaluations_at_info);

    // DEBUG records pass the level filter.
    set_log_level(Level::Debug);
    txn_debug!(trace_ctx: TraceContext::default(), Category::ReqResp, "event";
        "field" => ?expensive_field());
    assert_eq!(evaluations.get(), debug_evaluations_at_info + 1);

    // An immediate log is emitted at INFO even when DEBUG is filtered out.
    set_log_level(Level::Info);
    txn_debug!(trace_ctx: immediate_log_ctx(), Category::ReqResp, "event";
        "field" => ?expensive_field());
    assert_eq!(evaluations.get(), debug_evaluations_at_info + 2);

    // A disabled category skips everything.
    set_log_level(Level::Debug);
    txn_debug!(trace_ctx: TraceContext::from_proto(b"trace-id", 0), Category::ReqResp, "event";
        "field" => ?expensive_field());
    assert_eq!(evaluations.get(), debug_evaluations_at_info + 2);
}
