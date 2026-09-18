// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use std::{
    sync::{
        Arc,
        mpsc::{self, Receiver, RecvTimeoutError, Sender},
    },
    thread,
    time::{Duration, Instant},
};

use kvengine::{
    EncryptionState,
    table::{
        ChecksumType, InnerKey, NO_COMPRESSION, Value,
        file::InMemFile,
        sstable::{BlockCache, BlockCacheType, Builder, SsTable},
    },
};
use kvproto::{
    kvrpcpb::Context,
    resource_usage_agent::{GroupTagRecordItem, ResourceUsageRecord},
};
use resource_metering::{
    Config, DataSink, ResourceTagFactory, error::Result, init_recorder, init_reporter,
    io_collection_config, record_logical_read_bytes,
};
use tikv_util::config::ReadableDuration;

const PRECISION_MS: u64 = 100;
const REPORT_INTERVAL_MS: u64 = 500;
const REPORT_TIMEOUT: Duration = Duration::from_secs(5);
const READY_TAG: &[u8] = b"kv-block-read-ready";
const BLOCK_READ_TAG: &[u8] = b"kv-block-read";

struct ChannelDataSink {
    sender: Sender<Arc<Vec<ResourceUsageRecord>>>,
}

impl DataSink for ChannelDataSink {
    fn try_send(&mut self, records: Arc<Vec<ResourceUsageRecord>>) -> Result<()> {
        self.sender.send(records).unwrap();
        Ok(())
    }
}

fn build_test_sstable() -> SsTable {
    const SST_ID: u64 = 10_001;
    const BLOCK_SIZE: usize = 128;
    const CACHE_CAPACITY: u64 = 1024 * 1024;

    let mut builder = Builder::new(
        SST_ID,
        BLOCK_SIZE,
        NO_COMPRESSION,
        0,
        ChecksumType::Crc32c,
        None,
    );
    for i in 0..32 {
        let key = format!("key-{i:04}");
        let encoded_value = Value::encode_buf(0, &[], 1, &[b'v'; 32]);
        let value = Value::decode(&encoded_value);
        builder
            .add(InnerKey::from_inner_buf(key.as_bytes()), &value, None)
            .unwrap();
    }

    let mut table_data = Vec::with_capacity(builder.estimated_size());
    builder.finish(0, &mut table_data).unwrap();
    SsTable::new(
        Arc::new(InMemFile::new(SST_ID, table_data.into())),
        BlockCache::new(BlockCacheType::Quick, CACHE_CAPACITY, BLOCK_SIZE),
        EncryptionState::Disabled,
    )
    .unwrap()
}

fn wait_for_group_tag_metric(
    receiver: &Receiver<Arc<Vec<ResourceUsageRecord>>>,
    tag: &[u8],
    metric: impl Fn(&GroupTagRecordItem) -> u64,
) -> u64 {
    let deadline = Instant::now() + REPORT_TIMEOUT;
    let mut total = 0;
    loop {
        let timeout = deadline.saturating_duration_since(Instant::now());
        let records = match receiver.recv_timeout(timeout) {
            Ok(records) => records,
            Err(RecvTimeoutError::Timeout) => {
                panic!(
                    "timed out waiting for resource metering record for tag {:?}",
                    String::from_utf8_lossy(tag)
                )
            }
            Err(RecvTimeoutError::Disconnected) => {
                panic!("resource metering data sink disconnected")
            }
        };
        for record in records.iter() {
            if !record.has_record() || record.get_record().get_resource_group_tag() != tag {
                continue;
            }
            total += record
                .get_record()
                .get_items()
                .iter()
                .map(&metric)
                .sum::<u64>();
        }
        if total != 0 {
            return total;
        }
    }
}

fn new_resource_tag(
    resource_tag_factory: &ResourceTagFactory,
    tag: &[u8],
) -> resource_metering::ResourceMeteringTag {
    let mut context = Context::default();
    context.set_resource_group_tag(tag.to_vec());
    resource_tag_factory.new_tag(&context)
}

#[test]
fn test_kv_engine_block_cache_miss_is_reported_by_resource_tag() {
    // Start the recorder and reporter with detailed I/O attribution enabled.
    let config = Config {
        report_receiver_interval: ReadableDuration::millis(REPORT_INTERVAL_MS),
        max_resource_groups: 10,
        precision: ReadableDuration::millis(PRECISION_MS),
        enable_network_io_collection: true,
        enable_detailed_io_collection: true,
        ..Default::default()
    };
    let (_, collector_reg_handle, resource_tag_factory, mut recorder_worker) = init_recorder(
        config.precision.as_millis(),
        config.enable_network_io_collection,
        config.enable_detailed_io_collection,
    );
    let io_config = io_collection_config();
    assert!(io_config.network_io_collection_enabled());
    assert!(io_config.detailed_io_collection_enabled());
    let (_, data_sink_reg_handle, mut reporter_worker) =
        init_reporter(config, collector_reg_handle);
    let (record_sender, record_receiver) = mpsc::channel();
    let data_sink_guard = data_sink_reg_handle.register(Box::new(ChannelDataSink {
        sender: record_sender,
    }));

    let table = build_test_sstable();
    // Keep index I/O outside the measured resource tag so the expected count is
    // exactly the first data-block cache miss.
    let index = table.load_index(true);
    assert!(index.num_blocks() > 0);

    // Prime resource metering on the same thread that will load the data block.
    // Repeating the readiness record avoids relying on a fixed startup sleep.
    let (start_block_read_sender, start_block_read_receiver) = mpsc::channel();
    let workload = thread::spawn(move || {
        let ready_tag = new_resource_tag(&resource_tag_factory, READY_TAG);
        loop {
            {
                let _guard = ready_tag.attach();
                record_logical_read_bytes(1);
            }
            match start_block_read_receiver.recv_timeout(Duration::from_millis(PRECISION_MS)) {
                Ok(()) => break,
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => {
                    panic!("block-read start channel disconnected")
                }
            }
        }

        let block_read_tag = new_resource_tag(&resource_tag_factory, BLOCK_READ_TAG);
        let mut block_buf = Vec::new();
        let mut decryption_buf = Vec::new();
        {
            let _guard = block_read_tag.attach();
            let first = table
                .load_block(&index, 0, &mut block_buf, &mut decryption_buf, true)
                .unwrap();
            assert!(!first.is_empty());
            let second = table
                .load_block(&index, 0, &mut block_buf, &mut decryption_buf, true)
                .unwrap();
            assert_eq!(first, second);
        }
    });

    // Receiving the readiness protobuf proves that this thread's local storage
    // and the reporter's collector are active before the measured cache load.
    let ready_logical_reads = wait_for_group_tag_metric(&record_receiver, READY_TAG, |item| {
        item.get_logical_read_bytes()
    });
    assert!(ready_logical_reads > 0);
    start_block_read_sender.send(()).unwrap();
    workload.join().unwrap();

    let block_read_count = wait_for_group_tag_metric(&record_receiver, BLOCK_READ_TAG, |item| {
        item.get_rocksdb_block_read_count()
    });
    assert_eq!(block_read_count, 1);

    drop(data_sink_guard);
    reporter_worker.stop();
    recorder_worker.stop();
}
