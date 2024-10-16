// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use bytes::{Buf, Bytes};
use kvengine::{
    dfs::{FileType, S3Fs},
    ia::{
        manager::IaManager,
        types::{CachePos, FileSegmentIdent, FileSegmentStatus, FooterInfo},
        util::{LocalFileStore, LocalStore},
    },
    table::file::File,
};
use proptest::prelude::*;
use rand::prelude::*;
use rstest::rstest;
use test_cloud_server::oss::prepare_dfs;
use test_util::init_log_for_test;
use tikv_util::{debug, info};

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
#[case(false, 800)]
#[case::in_memory(true, 800)]
#[case::big_capacity(false, 2000)]
#[case::small_capacity(false, 200)]
fn test_read(#[case] in_memory: bool, #[case] cache_capacity: i64) {
    init_log_for_test();

    const FILE_SIZE: u64 = 1024;
    let (temp_dir, mut oss, dfs_conf) = prepare_dfs("test");
    let temp_dir = temp_dir.path();

    let s3fs = S3Fs::new_from_config(dfs_conf);
    let _s3fs = s3fs.clone();

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let rt = runtime.handle().clone();
    let (mgr, file_data, ia_file) = runtime.block_on(async move {
        let file_id = 42;
        let file_type = FileType::Sst;
        let file_data = {
            let mut rng = thread_rng();
            Bytes::from(
                (0..FILE_SIZE / 8)
                    .flat_map(|_| rng.gen::<u64>().to_le_bytes())
                    .collect::<Vec<_>>(),
            )
        };
        assert_eq!(file_data.len(), FILE_SIZE as usize);

        s3fs.put_object(
            s3fs.file_key(file_id, file_type),
            file_data.clone(),
            format!("{}.{}", file_id, file_type.suffix()),
        )
        .await
        .unwrap();

        let local_path = (!in_memory).then(|| temp_dir.join("ia"));
        let mgr = IaManager::new(local_path, s3fs.clone(), rt, cache_capacity, 10)
            .await
            .unwrap();
        let ia_file = mgr.open_file(file_id, file_type).await.unwrap();

        let seg = ia_file.read_async(0, file_data.len()).await.unwrap();
        assert_eq!(seg, file_data);

        let mut buf = vec![0; file_data.len()];
        ia_file.read_at_async(&mut buf, 0).await.unwrap();
        assert_eq!(buf, file_data.chunk());

        (mgr, file_data, ia_file)
    });

    proptest!(|(
        (start_off, end_off) in arb_range_args(0, file_data.len() as u64)
    )| {
        debug!("test_read: start_off: {}, end_off: {}", start_off, end_off);
        let expected = file_data.slice(start_off as usize..end_off as usize);

        let seg = runtime.block_on(ia_file.read_async(start_off, (end_off-start_off) as usize)).unwrap();
        prop_assert_eq!(&seg, &expected);

        let mut buf = vec![0; (end_off-start_off) as usize];
        runtime.block_on(ia_file.read_at_async(&mut buf, start_off)).unwrap();
        prop_assert_eq!(buf, expected.chunk());
    });

    runtime.block_on(async {
        mgr.flush_evict_tasks().await;

        let mut segments = mgr.get_local_segments().await;
        segments.sort_unstable_by(|m, n| m.0.cmp(&n.0));
        let total_size = segments.iter().map(|seg| seg.0.size()).sum::<u64>();
        assert_eq!(total_size, FILE_SIZE);
        let cached_total_size = segments
            .iter()
            .filter_map(|seg| seg.1.cached.map(|| seg.0.size()))
            .sum::<u64>();
        assert!(
            cached_total_size <= cache_capacity as u64,
            "total_size: {}, cached_total_size: {} cache_capacity: {}, segments: {:?}",
            total_size,
            cached_total_size,
            cache_capacity,
            segments
        );
    });

    info!("cache hit rate: {}", mgr.cache_hit_rate());
    oss.shutdown();
}

#[test]
fn test_init() {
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

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let rt = runtime.handle().clone();
    runtime.block_on(async move {
        let local_path = temp_dir.join("ia");
        {
            let mgr = IaManager::new(Some(local_path.clone()), s3fs.clone(), rt.clone(), 1000, 10)
                .await
                .unwrap();

            for i in 1..10 {
                let file_id = i as u64;
                let file_type = FileType::Sst;
                let file_data = Bytes::from((0u8..100).collect::<Vec<_>>());
                s3fs.put_object(
                    s3fs.file_key(file_id, file_type),
                    file_data.clone(),
                    format!("{}.{}", file_id, file_type.suffix()),
                )
                .await
                .unwrap();

                let _ = mgr.open_file(file_id, file_type).await.unwrap();
            }

            let ia1 = mgr.open_file(1, FileType::Sst).await.unwrap();
            let _ = ia1.read_async(5, 10).await.unwrap();

            let ia2 = mgr.open_file(2, FileType::Sst).await.unwrap();
            let _ = ia2.read_async(20, 20).await.unwrap();
        }

        {
            let mgr = IaManager::new(Some(local_path), s3fs.clone(), rt, 1000, 10)
                .await
                .unwrap();

            let mut segments_ident = mgr.get_local_segments().await;
            segments_ident.sort_by(|m, n| m.0.cmp(&n.0));
            let expected_segments = [
                // file_id, start_off, end_off
                (1u64, 0u64, 10u64),
                (1, 10, 20),
                (2, 20, 30),
                (2, 30, 40),
            ]
            .iter()
            .map(|&(file_id, start_off, end_off)| {
                (
                    FileSegmentIdent {
                        file_id,
                        start_off,
                        end_off,
                    },
                    FileSegmentStatus {
                        cached: Some(CachePos::Small),
                        data: None,
                    },
                )
            })
            .collect::<Vec<_>>();
            assert_eq!(segments_ident, expected_segments);

            let mut footers = mgr.get_footers_file_id();
            footers.sort();
            assert_eq!(footers, (1..10).collect::<Vec<u64>>());
        }
    });

    oss.shutdown();
}

#[test]
fn test_abnormal_local_file() {
    init_log_for_test();

    let (temp_dir, mut oss, dfs_conf) = prepare_dfs("test");
    let temp_dir = temp_dir.path();
    let local_path = temp_dir.join("ia");

    let s3fs = S3Fs::new_from_config(dfs_conf);
    let _s3fs = s3fs.clone();

    let runtime = tokio::runtime::Runtime::new().unwrap();
    let rt = runtime.handle().clone();
    runtime.block_on(async move {
        let file_id = 42;
        let file_type = FileType::Sst;
        let file_data = {
            let mut rng = thread_rng();
            let mut buf = vec![0u8; 64];
            rng.fill_bytes(buf.as_mut_slice());
            Bytes::from(buf)
        };
        s3fs.put_object(
            s3fs.file_key(file_id, file_type),
            file_data.clone(),
            format!("{}.{}", file_id, file_type.suffix()),
        )
        .await
        .unwrap();

        let mgr = IaManager::new(Some(local_path.clone()), s3fs.clone(), rt, 100000, 10)
            .await
            .unwrap();

        {
            let ia_file = mgr.open_file(file_id, file_type).await.unwrap();
            let seg = ia_file.read_async(0, file_data.len()).await.unwrap();
            assert_eq!(seg, file_data);
        }

        // Remove the local footer & segment.
        {
            let local_store = LocalFileStore::new(local_path);
            local_store
                .remove(file_id, &FooterInfo::local_filename(file_id))
                .await
                .unwrap();
            local_store
                .remove(
                    file_id,
                    &FileSegmentIdent {
                        file_id,
                        start_off: 10,
                        end_off: 20,
                    }
                    .local_filename(),
                )
                .await
                .unwrap();
        }

        {
            // First open file failed due to local footer not found.
            mgr.open_file(file_id, file_type).await.unwrap_err();
            let ia_file = mgr.open_file(file_id, file_type).await.unwrap();

            // First read failed due to local segment not found.
            ia_file.read_async(0, file_data.len()).await.unwrap_err();
            let seg = ia_file.read_async(0, file_data.len()).await.unwrap();
            assert_eq!(seg, file_data);
        }
    });

    oss.shutdown();
}
