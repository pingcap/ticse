// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashSet, thread, time::Duration};

use bytes::Bytes;
use chrono::DateTime;
use kvengine::dfs::{Dfs, FileType, S3Fs};
use test_cloud_server::oss::prepare_dfs;
use test_util::init_log_for_test;

// Simplified GC worker for testing.
struct TestGcWorker {
    s3fs: S3Fs,
    valid_files: HashSet<u64>,
    gc_lifetime: chrono::Duration,
}

impl TestGcWorker {
    fn new(s3fs: S3Fs, gc_lifetime: Duration) -> Self {
        Self {
            s3fs,
            valid_files: HashSet::new(),
            gc_lifetime: chrono::Duration::from_std(gc_lifetime).unwrap(),
        }
    }

    async fn gc_file(&self, file_id: u64, file_type: FileType) -> Result<bool, String> {
        let opts = kvengine::dfs::Options::default()
            .with_type(file_type)
            .with_shard(1, 1);

        // Skip GC for files still referenced by shards.
        if self.valid_files.contains(&file_id) {
            return Ok(false);
        }

        // Get file info from S3.
        let (files, ..) = self
            .s3fs
            .list("", None, None)
            .await
            .map_err(|e| format!("{:?}", e))?;
        let file_key = self.s3fs.file_key(file_id, file_type);
        let file_obj = files.iter().find(|f| f.key == file_key);

        if let Some(obj) = file_obj {
            let last_modified: chrono::DateTime<chrono::Utc> =
                DateTime::parse_from_rfc3339(&obj.last_modified)
                    .expect("parse last_modified")
                    .into();
            let start_time = chrono::Utc::now();
            let duration = start_time - last_modified;

            // Check if file is already marked for removal.
            let is_removed = obj.storage_class == "STANDARD_IA"
                || self.s3fs.is_removed(&file_key).await.unwrap_or(false);

            if !is_removed {
                // Mark for removal (transition to STANDARD_IA or add tag).
                self.s3fs.remove(file_id, Some(obj.size), opts).await;
                return Ok(false);
            }

            // Permanently remove if file has been removed for longer than gc_lifetime.
            if duration > self.gc_lifetime {
                self.s3fs
                    .permanently_remove(file_id, opts)
                    .await
                    .map_err(|e| format!("{:?}", e))?;
                return Ok(true);
            }
        }

        Ok(false)
    }
}

// Test verifies that S3 DFS GC correctly removes old .dict files using the
// two-phase deletion process:
// 1. First GC marks file for removal (STANDARD_IA or tag)
// 2. Second GC permanently deletes file if it exceeds gc_lifetime
#[test]
fn test_dfs_gc_removes_old_dict_files() {
    init_log_for_test();

    let (_temp_dir, mut oss, dfs_conf) = prepare_dfs("test_dfs_gc");
    let s3fs = S3Fs::new_from_config(dfs_conf);

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    runtime.block_on(async {
        let dict_file_id = 12345u64;
        let dict_data = Bytes::from_static(b"test_encryption_dict_data");
        let dict_opts = kvengine::dfs::Options::default()
            .with_type(FileType::EncryptionDict)
            .with_shard(1, 1);

        s3fs.create(dict_file_id, dict_data.clone(), dict_opts)
            .await
            .unwrap();
        assert!(s3fs.exists(dict_file_id, dict_opts).await.unwrap());

        thread::sleep(Duration::from_secs(2));

        let gc_worker = TestGcWorker::new(s3fs.clone(), Duration::from_secs(1));

        let removed = gc_worker
            .gc_file(dict_file_id, FileType::EncryptionDict)
            .await
            .unwrap();
        assert!(!removed, "first GC should only mark file");
        assert!(s3fs.exists(dict_file_id, dict_opts).await.unwrap());

        thread::sleep(Duration::from_secs(2));

        let removed = gc_worker
            .gc_file(dict_file_id, FileType::EncryptionDict)
            .await
            .unwrap();
        assert!(removed, "second GC should permanently remove file");
        assert!(!s3fs.exists(dict_file_id, dict_opts).await.unwrap());
    });

    oss.shutdown();
}

// Test verifies that .dict files uploaded to S3 can be correctly listed
// and parsed to extract file_id and FileType::EncryptionDict.
#[test]
fn test_dfs_parse_dict_file_type() {
    init_log_for_test();

    let (_temp_dir, mut oss, dfs_conf) = prepare_dfs("test_parse_dict");
    let s3fs = S3Fs::new_from_config(dfs_conf);

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    runtime.block_on(async {
        let dict_file_id = 67890u64;
        let dict_data = Bytes::from_static(b"dict_content");
        let dict_opts = kvengine::dfs::Options::default()
            .with_type(FileType::EncryptionDict)
            .with_shard(1, 1);

        s3fs.create(dict_file_id, dict_data, dict_opts)
            .await
            .unwrap();

        let (files, ..) = s3fs.list("", None, None).await.unwrap();
        let dict_file_key = s3fs.file_key(dict_file_id, FileType::EncryptionDict);

        assert!(
            files.iter().any(|f| f.key == dict_file_key),
            "dict file should be listed"
        );

        let parsed = s3fs.try_parse_all_file_id(&dict_file_key);
        assert!(parsed.is_some(), "should parse dict file key");
        let (parsed_id, parsed_type) = parsed.unwrap();
        assert_eq!(parsed_id, dict_file_id);
        assert_eq!(parsed_type, FileType::EncryptionDict);
    });

    oss.shutdown();
}
