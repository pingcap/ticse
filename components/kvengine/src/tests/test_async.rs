// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use crate::tests::{load_data, new_test_engine};

#[test]
fn test_sstable_async() {
    ::test_util::init_log_for_test();
    let (engine, applier_tx) = new_test_engine();
    let (begin, end) = (0, 10000);
    load_data(
        begin,
        end,
        1,
        applier_tx,
        engine.opts.blob_table_build_options.min_blob_size,
    );

    let rt = tokio::runtime::Runtime::new().unwrap();
    let _enter = rt.enter();

    rt.block_on(async move {
        crate::tests::check_get_async(
            begin,
            end,
            2,
            &[0, 1, 2],
            &engine,
            true,
            None,
            engine.opts.blob_table_build_options.min_blob_size,
        )
        .await;
        // crate::tests::check_iterator_async(begin, end, &engine).await;
    });
}
