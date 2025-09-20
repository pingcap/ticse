// Copyright 2025 TiKV Project Authors. Licensed under Apache-2.0.

use std::{io, io::{BufReader, Read, Seek}};

use bytes::{Buf, Bytes, BytesMut};
use rfengine::WalChunkMeta;
use tikv_util::box_try;

use crate::{common::TempLocalObject, Result};

pub enum WalChunkData {
    Bytes(Bytes),
    TempFile {
        meta: WalChunkMeta,
        obj: TempLocalObject,
    },
}

impl WalChunkData {
    pub fn in_memory(&self) -> bool {
        matches!(self, Self::Bytes(_))
    }

    pub fn must_get_bytes(&self) -> Bytes {
        match self {
            Self::Bytes(bytes) => bytes.clone(),
            Self::TempFile { .. } => unreachable!(),
        }
    }

    pub fn must_into_temp_file(self) -> (WalChunkMeta, TempLocalObject) {
        match self {
            Self::Bytes(_) => unreachable!(),
            Self::TempFile { meta, obj } => (meta.clone(), obj),
        }
    }

    pub fn rewind(&mut self) -> Result<()> {
        if let Self::TempFile { obj, .. } = self {
            box_try!(obj.file.rewind());
        }
        Ok(())
    }

    pub fn reader(&self) -> Box<dyn Read> {
        match self {
            Self::Bytes(bytes) => Box::new(bytes.clone().reader()),
            Self::TempFile { obj, .. } => Box::new(BufReader::new(obj.file.clone())),
        }
    }
}

pub struct WalChunks {
    chunks: Vec<(WalChunkMeta, TempLocalObject)>,
    online_chunk: Option<(Bytes, u64 /* start_off */)>, /* start_off: Handle the case when
                                                         * chunks is empty. */
}

impl WalChunks {
    pub fn new(chunks: Vec<(WalChunkMeta, TempLocalObject)>) -> Self {
        Self {
            chunks,
            online_chunk: None,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.chunks.is_empty() && self.online_chunk.is_none()
    }

    pub fn len(&self) -> u64 {
        if self.is_empty() {
            return 0;
        }
        self.end_off().unwrap() - self.start_off().unwrap()
    }

    pub fn start_off(&self) -> Option<u64> {
        self.chunks
            .first()
            .map(|(meta, _)| meta.start_off)
            .or_else(|| self.online_chunk.as_ref().map(|(_, start_off)| *start_off))
    }

    pub fn end_off(&self) -> Option<u64> {
        self.online_chunk
            .as_ref()
            .map(|(data, start_off)| start_off + data.len() as u64)
            .or_else(|| self.chunks.last().map(|(meta, _)| meta.end_off))
    }

    pub fn rewind(&mut self) -> Result<()> {
        for (_, data) in &mut self.chunks {
            box_try!(data.rewind());
        }
        Ok(())
    }

    pub fn reader(&self) -> WalChunksReader<'_> {
        unimplemented!()
    }

    pub fn range_reader(&self, start: u64, end: u64) -> WalChunksReader<'_> {
        unimplemented!()
    }
}

pub struct WalChunksReader<'a> {
    chunks: &'a WalChunks,
    offset: u64,
    limit: u64,
}

impl io::Read for WalChunksReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        unimplemented!()
    }
}

pub enum AssembledWalData {
    BytesMut(BytesMut),
    Bytes(Bytes),
    Chunks(WalChunks),
}

impl AssembledWalData {
    pub fn len(&self) -> u64 {
        match self {
            Self::BytesMut(bytes_mut) => bytes_mut.len() as u64,
            Self::Bytes(bytes) => bytes.len() as u64,
            Self::Chunks(chunks) => chunks.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        match self {
            Self::BytesMut(bytes_mut) => bytes_mut.is_empty(),
            Self::Bytes(bytes) => bytes.is_empty(),
            Self::Chunks(chunks) => chunks.is_empty(),
        }
    }

    pub fn freeze(&mut self) -> crate::Result<()> {
        match self {
            Self::BytesMut(bytes_mut) => {
                *self = Self::Bytes(std::mem::take(bytes_mut).freeze());
            }
            Self::Bytes(_) => {}
            Self::Chunks(chunks) => {
                box_try!(chunks.rewind());
            }
        }
        Ok(())
    }

    pub fn push_online_chunk(&mut self, online_chunk: Bytes, start_off: u64) -> crate::Result<()> {
        match self {
            Self::BytesMut(bytes) => bytes.extend(online_chunk),
            Self::Bytes(_) => unreachable!(),
            Self::Chunks(chunks) => {
                let old = chunks.online_chunk.replace((online_chunk, start_off));
                debug_assert!(old.is_none());
            }
        }
        Ok(())
    }

    pub fn reader(&self) -> Box<dyn Read> {
        match self {
            Self::BytesMut(_) => unreachable!(),
            Self::Bytes(bytes) => Box::new(bytes.clone().reader()),
            Self::Chunks(chunks) => Box::new(BufReader::new(chunks.reader())),
        }
    }

    pub fn range_reader(&mut self, start: u64, end: u64) -> Result<Box<dyn Read>> {
        debug_assert!(start <= end);
        Ok(match self {
            Self::BytesMut(_) => unreachable!(),
            Self::Bytes(bytes) => {
                debug_assert!(end <= bytes.len() as u64);
                Box::new(bytes.slice(start as usize..end as usize).reader())
            }
            Self::Chunks(chunks) => Box::new(chunks.range_reader(start, end)),
        })
    }
}
