// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    fs,
    io::{Read, Seek, SeekFrom},
    path::PathBuf,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};

use bytes::{Buf, BufMut, Bytes};
use engine_traits::ObjectStorage;
use kvengine::dfs::{DFSConfig, S3Fs};
use slog_global::*;
use tikv_util::mpsc::Receiver;

use crate::{compress_lz4, wal_chunk_file_key, wal_file_name, Error, Result};

pub(crate) struct ObjectStorageConfig {
    pub(crate) dir: PathBuf,
    pub(crate) wal_chunk_target_file_size: usize,
    pub(crate) compresstion_type: CompressionType,
    pub(crate) dfs_config: DFSConfig,
}

impl ObjectStorageConfig {
    pub(crate) fn new(
        dir: PathBuf,
        wal_chunk_target_file_size: usize,
        compresstion_type: CompressionType,
        dfs_config: DFSConfig,
    ) -> Self {
        Self {
            dir,
            wal_chunk_target_file_size,
            compresstion_type,
            dfs_config,
        }
    }
}

pub(crate) struct ObjectStorageWorker {
    config: ObjectStorageConfig,
    engine_id: Arc<AtomicU64>,
    task_rx: Receiver<ObjectStorageTask>,
    buf: Vec<u8>,
    async_wal_file: Option<fs::File>,
    epoch_id: u32,
    chunk_id: u32,
    file_off: u64,
    s3fs: Arc<S3Fs>,
}

impl ObjectStorageWorker {
    pub(crate) fn new(
        config: ObjectStorageConfig,
        epoch_id: u32,
        engine_id: Arc<AtomicU64>,
        task_rx: Receiver<ObjectStorageTask>,
    ) -> Self {
        let dfs_config = config.dfs_config.clone();
        let wal_chunk_target_file_size = config.wal_chunk_target_file_size;
        let s3fs = Arc::new(kvengine::dfs::S3Fs::new(
            dfs_config.prefix.clone(),
            dfs_config.s3_endpoint.clone(),
            dfs_config.s3_key_id.clone(),
            dfs_config.s3_secret_key.clone(),
            dfs_config.s3_region.clone(),
            dfs_config.s3_bucket,
        ));
        Self {
            config,
            epoch_id,
            engine_id,
            task_rx,
            buf: Vec::with_capacity(wal_chunk_target_file_size),
            async_wal_file: None,
            chunk_id: 1,
            file_off: 0,
            s3fs,
        }
    }

    pub(crate) fn run(&mut self) {
        while let Ok(task) = self.task_rx.recv() {
            match task {
                ObjectStorageTask::Sync { epoch_id, file_off } => {
                    self.handle_sync(epoch_id, file_off).unwrap();
                }
                ObjectStorageTask::Rotate { epoch_id } => {
                    self.handle_rotate(epoch_id);
                }
                ObjectStorageTask::Snapshot { snapshot_objects } => {
                    self.handle_snapshot(snapshot_objects);
                }
                ObjectStorageTask::Close => {
                    info!("ObjectStorageWorker close");
                    return;
                }
            }
        }
    }

    fn handle_sync(&mut self, epoch_id: u32, file_off: u64) -> std::io::Result<()> {
        let sync_len = file_off - self.file_off;
        let store_id = self.get_engine_id();

        if self.should_chunk(sync_len as usize) {
            info!(
                "{}: handle_sync put WAL epoch {} chunk {}",
                store_id, epoch_id, self.chunk_id
            );
            self.next_chunk();
        }

        // Sync WAL of `epoch_id` from `self.file_off` to file_off
        let async_wal_file = match self.async_wal_file {
            Some(ref mut fd) => fd,
            None => {
                let filename = wal_file_name(self.config.dir.as_path(), epoch_id);
                let fd = fs::File::open(filename)?;
                self.async_wal_file = Some(fd);
                self.async_wal_file.as_mut().unwrap()
            }
        };

        async_wal_file.seek(SeekFrom::Start(self.file_off))?;

        let buf_start = self.buf.len();
        let buf_end = buf_start + sync_len as usize;
        debug!(
            "{}: handle_sync epoch {} from {} to {} buf_start {} buf_end {}",
            store_id, epoch_id, self.file_off, file_off, buf_start, buf_end
        );
        self.buf.resize(buf_end, 0);
        let bytes_read = async_wal_file.read(&mut self.buf[buf_start..buf_end])?;
        assert_eq!(bytes_read, sync_len as usize);

        // Update the sync offset.
        self.file_off = file_off;
        Ok(())
    }

    fn handle_rotate(&mut self, epoch_id: u32) {
        debug!("{}: handle_rotate epoch {}", self.get_engine_id(), epoch_id);
        if !self.buf.is_empty() {
            self.next_chunk();
        }
        self.async_wal_file = None;
        self.epoch_id = epoch_id + 1;
        self.file_off = 0;
        self.chunk_id = 1;
    }

    // This function should be called after compact done.
    fn handle_snapshot(&mut self, snapshot_objects: Vec<(String, Bytes)>) {
        debug!(
            "{}: handle_snapshot epoch {} objects {}",
            self.get_engine_id(),
            self.epoch_id,
            snapshot_objects.len()
        );
        if snapshot_objects.is_empty() {
            return;
        }
        if let Err(err) = self.s3fs.put_objects(snapshot_objects) {
            error!("put snapshot objects failed"; "err" => ?err);
        }
    }

    fn should_chunk(&mut self, to_read: usize) -> bool {
        if self.buf.len() + ChunkHeader::len() + to_read > self.config.wal_chunk_target_file_size {
            return true;
        }
        false
    }

    fn next_chunk(&mut self) {
        let store_id = self.get_engine_id();
        let file_key = wal_chunk_file_key(store_id, self.epoch_id, self.chunk_id);
        let chunk_header = ChunkHeader::new(self.compression_type());
        let buf_len = self.buf.len();
        let mut chunk = Vec::with_capacity(ChunkHeader::len() + buf_len);
        chunk_header.encode_to(&mut chunk);
        let data = if self.need_compression() {
            let mut compressed_buf = vec![];
            let _ = compress_lz4(&self.buf, &mut compressed_buf);
            compressed_buf
        } else {
            std::mem::take(&mut self.buf)
        };
        chunk.extend(data);
        info!(
            "{}: put wal chunk {} len {} compress len {}",
            store_id,
            file_key,
            ChunkHeader::len() + buf_len,
            chunk.len()
        );
        if let Err(err) = self.s3fs.put_objects(vec![(file_key, Bytes::from(chunk))]) {
            error!("put wal chunk failed"; "err" => ?err);
        }
        self.chunk_id += 1;
        self.buf.clear();
    }

    fn need_compression(&self) -> bool {
        self.config.compresstion_type == CompressionType::Lz4Compression
    }

    fn compression_type(&self) -> CompressionType {
        self.config.compresstion_type
    }

    fn get_engine_id(&self) -> u64 {
        self.engine_id.load(Ordering::SeqCst)
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
#[repr(u32)]
pub enum CompressionType {
    NoCompression,
    Lz4Compression,
    // Add more compression types here.
}

impl CompressionType {
    pub fn from(v: u32) -> CompressionType {
        match v {
            0 => CompressionType::NoCompression,
            1 => CompressionType::Lz4Compression,
            _ => panic!("unknown compression type"),
        }
    }

    pub fn to(&self) -> u32 {
        match self {
            CompressionType::NoCompression => 0,
            CompressionType::Lz4Compression => 1,
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
#[repr(u32)]
enum ChunkVersion {
    V1 = 1,
}

impl From<u32> for ChunkVersion {
    fn from(v: u32) -> ChunkVersion {
        match v {
            1 => ChunkVersion::V1,
            _ => panic!("unknown chunk version"),
        }
    }
}

pub struct ChunkHeader {
    version: ChunkVersion,
    pub compression_type: CompressionType,
}

impl ChunkHeader {
    pub fn new(compression_type: CompressionType) -> Self {
        Self {
            version: ChunkVersion::V1,
            compression_type,
        }
    }

    pub const fn len() -> usize {
        8
    }

    pub(crate) fn encode_to(&self, buf: &mut Vec<u8>) {
        buf.put_u32_le(self.version as u32);
        buf.put_u32_le(self.compression_type as u32);
    }

    pub fn decode(mut buf: &[u8]) -> Result<Self> {
        if buf.len() < Self::len() {
            return Err(Error::Corruption("chunk header mismatch".to_owned()));
        }

        let version = ChunkVersion::from(buf.get_u32_le());
        if version != ChunkVersion::V1 {
            return Err(Error::Corruption("chunker version mismatch".to_owned()));
        }
        let compression_type = CompressionType::from(buf.get_u32_le());
        Ok(Self {
            version,
            compression_type,
        })
    }
}
pub(crate) enum ObjectStorageTask {
    Sync {
        epoch_id: u32,
        file_off: u64,
    },
    Rotate {
        epoch_id: u32,
    },
    Snapshot {
        snapshot_objects: Vec<(String, Bytes)>,
    },
    Close,
}
