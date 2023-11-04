// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use tracing_subscriber::{fmt, fmt::format::FmtSpan, prelude::*};

use crate::test_native_br;

pub(crate) fn tracing_init() -> tracing_appender::non_blocking::WorkerGuard {
    // let trace_log = std::fs::File::create("trace.log").unwrap();

    let (non_blocking, appender_guard) =
        tracing_appender::non_blocking::NonBlockingBuilder::default()
            .lossy(false)
            .finish(std::io::stdout());
    let fmt_layer = fmt::layer()
        .with_writer(non_blocking)
        .with_file(false)
        .with_line_number(true)
        .with_span_events(FmtSpan::ACTIVE | FmtSpan::NEW | FmtSpan::CLOSE);
    // let filter = EnvFilter::from_default_env();
    // let (filter, reload_handle) = tracing_subscriber::reload::Layer::new(filter);
    let restore_filter = tracing_subscriber::filter::dynamic_filter_fn(|metadata, cx| {
        if metadata.is_span() && metadata.name() == test_native_br::RESTORE_KEYSPACE_SPAN_NAME {
            return true;
        }

        cx.lookup_current()
            .and_then(|current_span| cx.span_scope(&current_span.id()))
            .and_then(|scope| scope.from_root().next())
            .and_then(|span| {
                (span.name() == test_native_br::RESTORE_KEYSPACE_SPAN_NAME).then_some(())
            })
            .is_some()
    });

    tracing_subscriber::registry()
        .with(fmt_layer)
        // .with(filter)
        .with(restore_filter)
        .init();

    appender_guard
}
