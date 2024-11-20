// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::rc::Rc;

use bytes::Buf;

use crate::{
    shard::{ShardCf, ShardCfBuilder, ShardDataBuilder},
    tests::{check_get_async, check_iterator_async, load_data, new_table, new_test_engine},
    SnapAccess,
};

#[test]
fn test_async_engine() {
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
        check_get_async(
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
        check_iterator_async(begin, end, &engine).await;
    });
}

#[test]
fn test_async_read_iterator_all_versions() {
    ::test_util::init_log_for_test();
    let (engine, _) = new_test_engine();
    let shard = engine.get_shard(1).unwrap();
    let cf = 0;

    let mut cf_builder = ShardCfBuilder::new(cf);
    let mut saved_vals: Vec<Rc<Vec<u8>>> = Vec::new();

    // 0..50 has only version 101
    // 50..70 has version 101 and 102
    // 70..90 has version 103 marked deleted, and older version 101 and 102
    // 90..100 has version 101 and 102
    // 100..150 has version 102
    cf_builder.add_table(
        new_table(&engine, 11, 0, 100, 101, false, &mut saved_vals),
        3,
    );
    cf_builder.add_table(
        new_table(&engine, 12, 50, 150, 102, false, &mut saved_vals),
        2,
    );
    cf_builder.add_table(
        new_table(&engine, 13, 70, 90, 103, true, &mut saved_vals),
        1,
    );

    let mut builder = ShardDataBuilder::new(shard.get_data());
    builder.set_cfs([cf_builder.build(), ShardCf::new(1), ShardCf::new(2)]);
    shard.set_data(builder.build());

    let snap = SnapAccess::new(&shard);

    let rt = tokio::runtime::Runtime::new().unwrap();
    let _enter = rt.enter();
    rt.block_on(async move {
        let mut iter = snap.new_iterator_async(cf, false, true, None, false).await;
        iter.seek_async(shard.outer_start.chunk()).await;

        let mut expected_keys = Vec::with_capacity(160);
        for i in 0..50 {
            expected_keys.push(i);
        }
        for i in 50..70 {
            expected_keys.push(i);
            expected_keys.push(i);
        }

        // 70..90 should not returned

        for i in 90..100 {
            expected_keys.push(i);
            expected_keys.push(i);
        }
        for i in 100..150 {
            expected_keys.push(i);
        }
        let mut expected_keys_iter = expected_keys.iter();

        while iter.valid() {
            let key = engine
                .key_builder
                .i_to_outer_key(expected_keys_iter.next().unwrap().to_owned());
            assert_eq!(iter.key(), key.as_slice());
            assert_eq!(iter.val(), key.repeat(2).as_slice());
            iter.next_async().await;
        }
    });
}
