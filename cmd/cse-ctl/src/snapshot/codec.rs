// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::io::{self, Write};

use serde_json::Value;

pub const MAGIC: &[u8; 8] = b"SNAPKV01";
pub const END: &[u8; 8] = b"SNAPEND1";
pub const MAX_RECORD: usize = 16 * 1024 * 1024;
pub const MAX_HEADER: usize = 64 * 1024;
pub const BLOCK_TARGET: usize = 1024 * 1024;

/// Uncompressed bounded blocks. Every completed chunk has a mandatory footer;
/// process EOF alone is never a source-completion signal.
pub struct Encoder<W: Write> {
    out: W,
    block: Vec<u8>,
    block_count: u32,
    blocks: u64,
    count: u64,
    logical_bytes: u64,
    first: Vec<u8>,
    last: Vec<u8>,
}

pub fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

/// Visit a packed-reader batch without allocating or copying row payloads.
/// Batches contain complete length-prefixed records; reject truncated frames.
pub fn for_each_record(
    mut data: &[u8],
    mut emit: impl FnMut(&[u8], &[u8]) -> io::Result<()>,
) -> io::Result<()> {
    while !data.is_empty() {
        if data.len() < 8 {
            return Err(invalid("truncated packed batch header"));
        }
        let key_len = u32::from_le_bytes(data[..4].try_into().unwrap()) as usize;
        let value_len = u32::from_le_bytes(data[4..8].try_into().unwrap()) as usize;
        data = &data[8..];
        if key_len == 0 || key_len > MAX_RECORD || value_len > MAX_RECORD - key_len {
            return Err(invalid("packed record empty or exceeds 16 MiB"));
        }
        let len = key_len + value_len;
        if data.len() < len {
            return Err(invalid("truncated packed batch record"));
        }
        emit(&data[..key_len], &data[key_len..len])?;
        data = &data[len..];
    }
    Ok(())
}

impl<W: Write> Encoder<W> {
    pub fn new(mut out: W, header: &Value) -> io::Result<Self> {
        let bytes = serde_json::to_vec(header)?;
        if bytes.len() > MAX_HEADER {
            return Err(invalid("header too large"));
        }
        out.write_all(MAGIC)?;
        out.write_all(&(bytes.len() as u32).to_le_bytes())?;
        out.write_all(&bytes)?;
        Ok(Self {
            out,
            block: Vec::new(),
            block_count: 0,
            blocks: 0,
            count: 0,
            logical_bytes: 0,
            first: Vec::new(),
            last: Vec::new(),
        })
    }

    pub fn push(&mut self, key: &[u8], value: &[u8]) -> io::Result<()> {
        if key.is_empty() || key.len() + value.len() > MAX_RECORD {
            return Err(invalid("record empty or exceeds 16 MiB"));
        }
        if self.count > 0 && key <= self.last.as_slice() {
            return Err(invalid("keys must be strictly increasing"));
        }
        if !self.block.is_empty() && self.block.len() + key.len() + value.len() + 8 > BLOCK_TARGET {
            self.flush_block()?;
        }
        self.block
            .extend_from_slice(&(key.len() as u32).to_le_bytes());
        self.block
            .extend_from_slice(&(value.len() as u32).to_le_bytes());
        self.block.extend_from_slice(key);
        self.block.extend_from_slice(value);
        if self.count == 0 {
            self.first = key.to_vec();
        }
        self.last = key.to_vec();
        self.count += 1;
        self.block_count += 1;
        self.logical_bytes += (key.len() + value.len()) as u64;
        Ok(())
    }

    fn flush_block(&mut self) -> io::Result<()> {
        if self.block_count == 0 {
            return Ok(());
        }
        self.out
            .write_all(&(self.block.len() as u32).to_le_bytes())?;
        self.out.write_all(&self.block_count.to_le_bytes())?;
        self.out.write_all(&self.block)?;
        self.blocks += 1;
        self.block.clear();
        self.block_count = 0;
        Ok(())
    }

    pub fn finish(mut self) -> io::Result<(W, Value)> {
        self.flush_block()?;
        let footer = serde_json::json!({"block_count":self.blocks,"kv_count":self.count,
            "logical_bytes":self.logical_bytes,"first_key":base64::encode(&self.first),
            "last_key":base64::encode(&self.last)});
        let bytes = serde_json::to_vec(&footer)?;
        // The TiCDC decoder bounds both metadata frames to 64 KiB.
        if bytes.len() > MAX_HEADER {
            return Err(invalid("footer too large"));
        }
        self.out.write_all(&0u32.to_le_bytes())?;
        self.out.write_all(&(bytes.len() as u32).to_le_bytes())?;
        self.out.write_all(&bytes)?;
        self.out.write_all(END)?;
        self.out.flush()?;
        Ok((self.out, footer))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn packed_batches_preserve_rows_and_reject_bad_frames() {
        let mut data = Vec::new();
        for (key, value) in [(b"a".as_slice(), b"one".as_slice()), (b"b", b"two")] {
            data.extend_from_slice(&(key.len() as u32).to_le_bytes());
            data.extend_from_slice(&(value.len() as u32).to_le_bytes());
            data.extend_from_slice(key);
            data.extend_from_slice(value);
        }
        let mut rows = Vec::new();
        for_each_record(&data, |k, v| {
            rows.push((k.to_vec(), v.to_vec()));
            Ok(())
        })
        .unwrap();
        assert_eq!(
            rows,
            vec![
                (b"a".to_vec(), b"one".to_vec()),
                (b"b".to_vec(), b"two".to_vec())
            ]
        );
        for len in [1, 7, 8, 11, data.len() - 1] {
            assert!(for_each_record(&data[..len], |_, _| Ok(())).is_err());
        }
        assert!(for_each_record(&[0; 8], |_, _| Ok(())).is_err());
        let mut oversized = vec![0xff; 8];
        oversized[..4].copy_from_slice(&1u32.to_le_bytes());
        assert!(for_each_record(&oversized, |_, _| Ok(())).is_err());
        let mut calls = 0;
        assert!(
            for_each_record(&data, |_, _| {
                calls += 1;
                Err(invalid("output failed"))
            })
            .is_err()
        );
        assert_eq!(calls, 1);
    }

    #[test]
    fn complete_and_invalid_records() {
        let mut e =
            Encoder::new(Vec::new(), &serde_json::json!({"chunk_format_version":1})).unwrap();
        e.push(b"a", b"1").unwrap();
        assert!(e.push(b"a", b"2").is_err());
        let (bytes, footer) = e.finish().unwrap();
        assert!(bytes.starts_with(MAGIC));
        assert!(bytes.ends_with(END));
        assert_eq!(footer["kv_count"], 1);
        let (empty, footer) = Encoder::new(Vec::new(), &serde_json::json!({}))
            .unwrap()
            .finish()
            .unwrap();
        assert!(empty.ends_with(END));
        assert_eq!(footer["kv_count"], 0);
    }
}
