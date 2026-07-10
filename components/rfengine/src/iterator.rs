// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2022 PingCAP, Inc.

use std::{
    fs::{self, File},
    io::{BufReader, Read},
    os::unix::fs::FileExt,
    path::Path,
};

use bytes::{Buf, Bytes, BytesMut};
use tikv_util::{error, warn};

use crate::{
    Error, Result, WriteBatch,
    bg_service_worker::wal_file_name,
    load::is_last_wal,
    wal_encryption::{SEGMENTED_BATCH_ENCODING, WalEncryption},
    write_batch::PeerBatch,
    writer::{BATCH_HEADER_SIZE, DmaBuffer, Version, WalHeader},
};

pub struct WalIterator<R: Read> {
    epoch_id: u32,
    buf: BytesMut,
    pub(crate) offset: u64,
    reader: R,
    version: Option<Version>,
    wal_encryption: Option<std::sync::Arc<WalEncryption>>,
}

pub(crate) const MAX_BATCH_SIZE: usize = 256 * 1024 * 1024;

impl WalIterator<BufReader<fs::File>> {
    #[allow(dead_code)]
    pub(crate) fn new(dir: &Path, epoch_id: u32, epoch_rotate_len: usize) -> std::io::Result<Self> {
        Self::new_with_encryption(dir, epoch_id, epoch_rotate_len, None)
    }

    pub(crate) fn new_with_encryption(
        dir: &Path,
        epoch_id: u32,
        epoch_rotate_len: usize,
        wal_encryption: Option<std::sync::Arc<WalEncryption>>,
    ) -> std::io::Result<Self> {
        let filename = wal_file_name(dir, epoch_id, epoch_rotate_len);
        let fd = fs::File::open(filename)?;
        Ok(Self::new_from_reader_with_encryption(
            BufReader::new(fd),
            epoch_id,
            0,
            wal_encryption,
        ))
    }
}

impl<B: bytes::Buf> WalIterator<bytes::buf::Reader<B>> {
    pub fn new_from_chunks(file_data: B, epoch_id: u32, offset: u64) -> Self {
        Self::new_from_reader(file_data.reader(), epoch_id, offset)
    }
}

impl<R: Read> WalIterator<R> {
    pub fn new_from_reader(reader: R, epoch_id: u32, offset: u64) -> Self {
        Self::new_from_reader_with_encryption(reader, epoch_id, offset, None)
    }

    pub(crate) fn new_from_reader_with_encryption(
        reader: R,
        epoch_id: u32,
        offset: u64,
        wal_encryption: Option<std::sync::Arc<WalEncryption>>,
    ) -> Self {
        Self {
            epoch_id,
            buf: BytesMut::new(),
            offset,
            reader,
            version: None,
            wal_encryption,
        }
    }

    pub(crate) fn iterate_batch<F>(&mut self, mut f: F) -> Result<()>
    where
        F: FnMut(Bytes, u64),
    {
        if self.offset == 0 {
            match self.check_wal_header() {
                Ok(()) => {}
                Err(Error::Eof) => {
                    return Ok(());
                }
                Err(e) => return Err(e),
            };
        }
        loop {
            match self.read_batch() {
                Err(err) => {
                    if let Error::Eof = err {
                        return Ok(());
                    }
                    return Err(err);
                }
                Ok(data) => {
                    if data.is_empty() {
                        return Ok(());
                    }
                    f(data, self.offset);
                }
            }
        }
    }

    pub fn iterate_write_batch<F>(&mut self, mut f: F) -> Result<()>
    where
        F: FnMut(WriteBatch),
    {
        self.iterate_batch(|data, _| {
            let mut wb = WriteBatch::new();
            iterate_peer_batch(data, |peer_batch| {
                wb.peers.insert(peer_batch.peer_id, peer_batch);
            });
            f(wb);
        })
    }

    /// Iterates batches and handles tail corruption by truncating the file.
    /// Only truncates if corruption occurs in the last WAL file.
    /// Returns Err if corruption is in a non-last WAL file (unrecoverable).
    pub(crate) fn iterate_batch_with_corruption_truncation<F>(
        &mut self,
        wal_dir: &Path,
        epoch_rotate_len: usize,
        f: F,
    ) -> Result<()>
    where
        F: FnMut(Bytes, u64),
    {
        let result = self.iterate_batch(f);

        match result {
            Ok(_) => Ok(()),
            Err(Error::Corruption {
                msg,
                offset,
                data,
                epoch_id,
            }) => {
                if !is_last_wal(wal_dir, self.epoch_id, epoch_rotate_len) {
                    return Err(Error::Corruption {
                        msg,
                        offset,
                        epoch_id,
                        data,
                    });
                }

                warn!(
                    "wal corrupted at epoch: {}, offset: {}, msg: {}, truncating to offset {}",
                    self.epoch_id, offset, msg, offset
                );

                Self::truncate_wal_at(wal_dir, self.epoch_id, epoch_rotate_len, offset)?;
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    fn truncate_wal_at(
        wal_dir: &Path,
        epoch_id: u32,
        epoch_rotate_len: usize,
        offset: u64,
    ) -> Result<()> {
        let file =
            File::options()
                .write(true)
                .open(wal_file_name(wal_dir, epoch_id, epoch_rotate_len))?;
        file.write_all_at(&[0u8; BATCH_HEADER_SIZE], offset)?;
        file.sync_all()?;
        Ok(())
    }

    pub(crate) fn check_wal_header(&mut self) -> Result<()> {
        let mut buf = [0u8; WalHeader::len()];
        self.reader.read_exact(&mut buf)?;
        self.offset += WalHeader::len() as u64;
        match WalHeader::decode(&buf) {
            Ok(header) => {
                if header.epoch_id != self.epoch_id {
                    return Err(Error::Corruption {
                        msg: format!(
                            "check wal header: epoch mismatch: header.epoch_id {} != self.epoch_id {}",
                            header.epoch_id, self.epoch_id
                        ),
                        epoch_id: header.epoch_id,
                        offset: 0,
                        data: buf.to_vec(),
                    });
                }
                self.version = Some(header.version);
                Ok(())
            }
            Err(err) => {
                // Haven't written the header.
                if buf.iter().all(|v| *v == 0) {
                    return Err(Error::Eof);
                }
                // Header is corrupt, but the first batch header is empty which means there
                // is no data in this WAL. Treat it like EOF and WAL writer will rewrite the
                // header.
                self.reader.read_exact(&mut buf[..BATCH_HEADER_SIZE])?;
                if buf.iter().take(BATCH_HEADER_SIZE).all(|v| *v == 0) {
                    return Err(Error::Eof);
                }
                // Header corruption.
                Err(err)
            }
        }
    }

    pub(crate) fn read_batch(&mut self) -> Result<Bytes> {
        let mut header_array = [0u8; BATCH_HEADER_SIZE];
        self.reader.read_exact(header_array.as_mut_slice())?;
        let mut header_buf = header_array.as_slice();
        let epoch_id = header_buf.get_u32_le();
        let checksum = header_buf.get_u32_le();
        let length = header_buf.get_u32_le() as usize;
        if epoch_id == 0 && checksum == 0 && length == 0 {
            return Err(Error::Eof);
        }
        if epoch_id != self.epoch_id {
            return Err(Error::Corruption {
                msg: format!(
                    "read batch: epoch mismatch: header.epoch_id {} != self.epoch_id {}",
                    epoch_id, self.epoch_id
                ),
                epoch_id,
                offset: self.offset,
                data: header_array.to_vec(),
            });
        }
        if length > MAX_BATCH_SIZE {
            return Err(Error::Corruption {
                msg: format!("length mismatch: length {}", length),
                epoch_id,
                offset: self.offset,
                data: header_array.to_vec(),
            });
        }
        let aligned_length = DmaBuffer::aligned_len(BATCH_HEADER_SIZE + length);
        let remained_length = aligned_length - BATCH_HEADER_SIZE;
        self.buf.resize(remained_length, 0);
        self.reader.read_exact(&mut self.buf[..])?;
        let batch = &self.buf[..length];
        let actual_checksum = crc32c::crc32c(batch);
        if checksum != actual_checksum {
            error!("read_batch:checksum mismatch";
                "epoch_id" => epoch_id,
                "checksum" => checksum,
                "actual_checksum" => actual_checksum,
                "length" => length,
                "aligned_length" => aligned_length,
                "remained_length" => remained_length,
                "self.offset" => self.offset,
                "header" => log_wrappers::hex_encode_upper(header_array),
                "batch" => log_wrappers::hex_encode_upper(batch),
            );
            return Err(Error::Corruption {
                msg: format!(
                    "checksum mismatch: header.checksum {:x}, batch.checksum {:x}",
                    checksum, actual_checksum
                ),
                epoch_id,
                offset: self.offset,
                data: batch.to_vec(),
            });
        }
        self.offset += aligned_length as u64;
        if batch.len() < 4 {
            return Err(Error::Corruption {
                msg: "WAL batch is missing its encoding marker".into(),
                epoch_id,
                offset: self.offset,
                data: batch.to_vec(),
            });
        }
        let marker = (&batch[..4]).get_u32_le();
        if marker == SEGMENTED_BATCH_ENCODING {
            if self.version == Some(Version::V2) {
                return Err(Error::Corruption {
                    msg: format!("unknown WAL batch encoding {marker}"),
                    epoch_id,
                    offset: self.offset,
                    data: batch.to_vec(),
                });
            }
            return self
                .wal_encryption
                .as_ref()
                .ok_or_else(|| Error::Other("WAL encryption context is missing".into()))?
                .decode_batch(batch);
        }
        if marker > 1 {
            return Err(Error::Corruption {
                msg: format!("unknown WAL batch encoding {marker}"),
                epoch_id,
                offset: self.offset,
                data: batch.to_vec(),
            });
        }
        let (mut compression_type, batch_data) = batch.split_at(4);
        let compression = compression_type.get_u32_le() > 0;
        if compression {
            let dst = lz4::block::decompress(batch_data, None)?;
            Ok(Bytes::from(dst))
        } else {
            Ok(Bytes::from(batch_data.to_vec()))
        }
    }
}

pub(crate) fn iterate_peer_batch(data: Bytes, mut f: impl FnMut(PeerBatch)) {
    let mut batch = data.chunk();
    while !batch.is_empty() {
        let peer_data = PeerBatch::decode(batch);
        batch = &batch[peer_data.encoded_len()..];
        f(peer_data);
    }
}
