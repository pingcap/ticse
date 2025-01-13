// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    collections::{HashMap, VecDeque},
    io::Write,
    sync::mpsc,
};

use byteorder::{LittleEndian, WriteBytesExt};
use crc32c;
use lz4;
use protobuf::Message;
use raft_proto::eraftpb::Entry;
use tikv_util::{debug, error};

use crate::{RaftRouter, RaftStoreRouter};

pub enum RfLogMsg {
    // Stop the listener.
    Stop,

    // Committd raft entries from the rfstore.
    // (region_id, committed raft entries)
    Committed(u64, Vec<Entry>),

    // Detach a specifed region from the listener. It means the region is removed from the
    // store or its leader is changed to another store. Only the leader need to listen to the
    // raft log and upload them to remote storage.
    // (region_id)
    Detach(u64),
}

pub struct RfLogUploader {
    // messages receiver, receive committed raft log from the rfstore.
    rx: mpsc::Receiver<RfLogMsg>,

    // region_id -> raft log buffer which is not uploaded to remote storage like s3 yet.
    raftlog_buffer: HashMap<u64, VecDeque<Entry>>,

    // Progress of the raft log to be uploaded to remote storage like s3.
    // region_id -> uploaded_index
    raftlog_progress: HashMap<u64, u64>,

    // Upload interval.
    upload_interval: std::time::Duration,

    // Upload file size.
    upload_file_size: u64,

    // Raft router used to send the latest upload progress to rfstore.
    router: RaftRouter,

    // Compression type. supports "none", "lz4".
    // Default is "lz4".
    compression_type: String,
    // Compression level. Only used when compression_type is "lz4". Default is 4.
    compression_level: u32,
}

impl RfLogUploader {
    pub fn new(
        rx: mpsc::Receiver<RfLogMsg>,
        upload_interval: std::time::Duration,
        upload_file_size: u64,
        router: RaftRouter,
    ) -> RfLogUploader {
        RfLogUploader {
            rx,
            raftlog_buffer: HashMap::default(),
            raftlog_progress: HashMap::default(),
            upload_interval,
            upload_file_size,
            router,
            compression_type: "lz4".to_string(), /* default compression type is lz4 for better
                                                  * performance. */
            compression_level: 4, // default compression level is 4 for better performance.
        }
    }

    pub fn run(&mut self) {
        let mut last_upload_time = std::time::Instant::now();
        let mut raftlog_size: u64 = 0;
        loop {
            match self.rx.recv_timeout(std::time::Duration::from_millis(100)) {
                Ok(RfLogMsg::Stop) => {
                    break;
                }
                Ok(RfLogMsg::Committed(region_id, entries)) => {
                    let buffer = self
                        .raftlog_buffer
                        .entry(region_id)
                        .or_insert_with(VecDeque::new);
                    for entry in entries {
                        buffer.push_back(entry);
                        raftlog_size += entry.compute_size() as u64;
                    }

                    if raftlog_size > self.upload_file_size
                        || last_upload_time.elapsed() > self.upload_interval
                    {
                        self.upload_raftlog();
                        last_upload_time = std::time::Instant::now();
                        raftlog_size = 0;
                    }
                }
                Ok(RfLogMsg::Detach(region_id)) => {
                    self.raftlog_buffer.remove(&region_id);
                    self.raftlog_progress.remove(&region_id);
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    if last_upload_time.elapsed() > self.upload_interval {
                        self.upload_raftlog();
                        last_upload_time = std::time::Instant::now();
                    }
                }
                Err(e) => {
                    debug!("receive raft log from rfstore timeout"; "err" => ?e);
                }
            }
        }
    }

    // Todo: use an async thread to upload raft log to remote storage.
    fn upload_raftlog(&mut self) {
        // Skip if there is no raft log to upload.
        if self.raftlog_buffer.is_empty() {
            return;
        }

        // 1) Encode raft log to file.
        // 1.1) Encode header.
        let mut encoder = RaftLogFileEncoder::new(
            CompressionType::from_str(&self.compression_type),
            self.compression_level,
        );
        encoder.encode_header(self.raftlog_buffer.len() as u32);

        // 1.2) Encode entries.
        for (region_id, buffer) in &mut self.raftlog_buffer.drain() {
            let latest_log_index = buffer.back().unwrap().index;
            encoder.append_entries(region_id, buffer);

            self.raftlog_progress.insert(region_id, latest_log_index);
        }
        encoder.finish();
        let content = encoder.into_vec();

        // 2) upload raft log to remote storage like s3.
        // Todo: implement upload raft log to remote storage.

        // 3) Send the progress to rfstore, and let rfstore broadcast the
        // progress to all followers, if there is leader change or
        // current leader is down, the new leader can continue to upload
        // the raft log to remote storage from the correct index.
        // Todo: implement send progress to rfstore.
        for (region_id, progress) in &self.raftlog_progress {
            self.router.send_casual_msg(region_id, msg).send_store_msg(
                StoreMsg::UploadRaftLogProgress {
                    region_id: *region_id,
                    progress: *progress,
                },
            );
        }
    }
}

const RAFT_LOG_FILE_MAGIC: u32 = 0x5f5f5f5f;
const RAFT_LOG_FILE_VERSION: u32 = 1;
// Raft log file header size: magic(4) + version(4) + compression_type(1) +
// total_regions(4).
const RAFT_LOG_FILE_HEADER_SIZE: usize = 13;

#[derive(Clone, Copy)]
enum CompressionType {
    None,
    Lz4,
}

impl CompressionType {
    fn from_str(s: &str) -> CompressionType {
        match s {
            "none" => CompressionType::None,
            "lz4" => CompressionType::Lz4,
            _ => CompressionType::Lz4,
        }
    }

    fn into_u8(self) -> u8 {
        match self {
            CompressionType::None => 0,
            CompressionType::Lz4 => 2,
        }
    }
}

/// Raft Log File encoder.
/// The file format is:
/// 1) Header: magic(4) + version(4) + compression_type(1) + total_regions(4).
/// 2) Region entries:
///    region_id(8) + entries_count(8) + entries...
/// 3) Checksum: crc32c(4).
/// The body is compressed by lz4 by default.
/// # Examples
///
/// ```rust
/// let mut encoder = RaftLogFileEncoder::new(CompressionType::Lz4, 4);
/// encoder.encode_header(3);
/// encoder.append_entries(1, vec![...]);
/// encoder.append_entries(2, vec![...]);
/// encoder.append_entries(3, vec![...]);
/// encoder.finish();
/// let content = encoder.into_vec();
/// ```
struct RaftLogFileEncoder {
    buf: Vec<u8>,
    compression_type: CompressionType,
    compression_level: u32,
}

impl RaftLogFileEncoder {
    pub fn new(compression_type: CompressionType, compression_level: u32) -> RaftLogFileEncoder {
        RaftLogFileEncoder {
            buf: Vec::new(),
            compression_type,
            compression_level,
        }
    }

    pub fn encode_header(&mut self, total_regions: u32) {
        self.encode_header_v1(total_regions);
    }

    pub fn append_entries(&mut self, region_id: u64, entries: VecDeque<Entry>) {
        self.append_entries_v1(region_id, entries);
    }

    pub fn finish(&mut self) {
        // Compress body.
        self.compress_body();

        // Append checksum to the tail of the file.
        self.append_checksum();
    }

    pub fn into_vec(self) -> Vec<u8> {
        self.buf
    }

    fn encode_header_v1(&mut self, total_regions: u32) {
        // Write magic number and version.
        self.buf
            .write_u32::<LittleEndian>(RAFT_LOG_FILE_MAGIC)
            .unwrap();
        self.buf
            .write_u32::<LittleEndian>(RAFT_LOG_FILE_VERSION)
            .unwrap();

        // Write compression type.
        self.buf.write_u8(self.compression_type.into_u8()).unwrap();

        // Write total regions.
        self.buf.write_u32::<LittleEndian>(total_regions);
    }

    fn append_entries_v1(&mut self, region_id: u64, entries: VecDeque<Entry>) {
        self.encode_region_entries(region_id, entries);
    }

    fn encode_region_entries(&mut self, region_id: u64, entries: VecDeque<Entry>) {
        // Write region id.
        self.buf.write_u64::<LittleEndian>(region_id).unwrap();

        // Write entries count.
        self.buf
            .write_u64::<LittleEndian>(entries.len() as u64)
            .unwrap();

        // Write entries.
        for entry in entries {
            let msg = entry.write_to_bytes().unwrap();
            self.buf
                .write_u64::<LittleEndian>(msg.len() as u64)
                .unwrap();
            self.buf.extend_from_slice(&msg);
        }
    }

    // Compress body.
    fn compress_body(&mut self) {
        let body = &self.buf[RAFT_LOG_FILE_HEADER_SIZE..];
        match self.compression_type {
            CompressionType::None => {}
            CompressionType::Lz4 => {
                let mut lz4_encoder = lz4::EncoderBuilder::new()
                    .level(self.compression_level)
                    .build(Vec::new())
                    .unwrap();
                let s = lz4_encoder.write(body).unwrap();
                assert_eq!(s, body.len());
                let mut res = lz4_encoder.finish();
                if res.1.is_err() {
                    // Compression should not fail.
                    panic!("failed to compress raft log, err {:?}", res.1);
                }
                self.buf.truncate(RAFT_LOG_FILE_HEADER_SIZE);
                self.buf.append(&mut res.0);
            }
        }
    }

    // Append checksum to the tail of the file.
    fn append_checksum(&mut self) {
        let checksum = crc32c::crc32c(&self.buf);
        self.buf.write_u32::<LittleEndian>(checksum).unwrap();
    }
}
