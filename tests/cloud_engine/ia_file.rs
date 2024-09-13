// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use bytes::{Buf, Bytes};
use kvengine::{
    dfs::{FileType, S3Fs},
    table::{file::File, ia_file::FileSegmentManager},
};
use proptest::prelude::*;
use rstest::rstest;
use test_cloud_server::oss::prepare_dfs;
use test_util::init_log_for_test;

prop_compose! {
    fn arb_range_args(min: u64, max: u64)
        (start in min..max)
        (
            start in Just(start),
            end in start+1..=max,
        )
        -> (u64, u64)
    {
        (start, end)
    }
}

#[rstest]
#[case(true)]
#[case::in_memory(false)]
fn test_ia_file(#[case] in_memory: bool) {
    init_log_for_test();
    let (temp_dir, mut oss, dfs_conf) = prepare_dfs("test");
    let temp_dir = temp_dir.path();

    let s3fs = S3Fs::new(
        dfs_conf.prefix,
        dfs_conf.s3_endpoint,
        dfs_conf.s3_key_id,
        dfs_conf.s3_secret_key,
        dfs_conf.s3_region,
        dfs_conf.s3_bucket,
    );
    let _s3fs = s3fs.clone();

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (file_data, ia_file) = runtime.block_on(async move {
        let file_id = 42;
        let file_type = FileType::Sst;
        let file_data = Bytes::from((0u8..=255).collect::<Vec<_>>());
        s3fs.put_object(
            s3fs.file_key(file_id, file_type),
            file_data.clone(),
            format!("{}.{}", file_id, file_type.suffix()),
        )
        .await
        .unwrap();

        let local_path = (!in_memory).then(|| temp_dir.join("ia"));
        let mgr = FileSegmentManager::new(local_path, s3fs.clone(), 1000, 10)
            .await
            .unwrap();
        let ia_file = mgr.open_file(file_id, file_type).await.unwrap();

        let seg = ia_file.read_async(0, 256).await.unwrap();
        assert_eq!(seg, file_data);

        let mut buf = vec![0; 256];
        ia_file.read_at_async(&mut buf, 0).await.unwrap();
        assert_eq!(buf, file_data.chunk());

        (file_data, ia_file)
    });

    proptest!(|(
        (start_off, end_off) in arb_range_args(0, 256)
    )| {
        let expected = file_data.slice(start_off as usize..end_off as usize);

        let seg = runtime.block_on(ia_file.read_async(start_off, (end_off-start_off) as usize)).unwrap();
        prop_assert_eq!(&seg, &expected);

        let mut buf = vec![0; (end_off-start_off) as usize];
        runtime.block_on(ia_file.read_at_async(&mut buf, start_off)).unwrap();
        prop_assert_eq!(buf, expected.chunk());
    });

    oss.shutdown();
}
