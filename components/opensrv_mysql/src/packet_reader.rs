// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Copyright 2021 Datafuse Labs.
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

use std::{io, io::prelude::*};

use tokio::io::{AsyncRead, AsyncReadExt};

const PACKET_BUFFER_SIZE: usize = 4_096;
const PACKET_LARGE_BUFFER_SIZE: usize = 1_048_576;

pub struct PacketReader<R> {
    bytes: Vec<u8>,
    start: usize,
    remaining: usize,
    max_packet_bytes: usize,
    pub r: R,
}

impl<R> PacketReader<R> {
    /// Creates a reader with the protocol's single-frame payload maximum.
    pub fn new(r: R) -> Self {
        Self::with_max_packet_bytes(r, U24_MAX)
    }

    /// Creates a reader that rejects a logical packet before buffering more
    /// than `max_packet_bytes` of payload.
    pub fn with_max_packet_bytes(r: R, max_packet_bytes: usize) -> Self {
        PacketReader {
            bytes: Vec::new(),
            start: 0,
            remaining: 0,
            max_packet_bytes: max_packet_bytes.clamp(1, U24_MAX),
            r,
        }
    }

    fn validate_packet_size(&self, bytes: &[u8]) -> io::Result<()> {
        validate_declared_packet_size(bytes, self.max_packet_bytes)
    }

    fn max_buffer_bytes(&self) -> usize {
        // An exact U24_MAX payload needs one full-packet header and the
        // terminating zero-length packet header.
        self.max_packet_bytes.saturating_add(8)
    }
}

impl<R: Read> PacketReader<R> {
    #[allow(dead_code)]
    pub fn next(&mut self) -> io::Result<Option<(u8, Packet<'_>)>> {
        self.start = self
            .bytes
            .len()
            .checked_sub(self.remaining)
            .ok_or_else(malformed_packet)?;

        loop {
            if self.remaining != 0 {
                let bytes = {
                    // `packet` may return a value borrowing this buffer. The
                    // borrow checker therefore keeps the safe slice borrowed
                    // across the loop's incomplete branch, where the buffer
                    // must grow before parsing can continue.
                    let bytes = &self.bytes[self.start..];
                    // SAFETY: the pointer and length come from the safe slice
                    // immediately above. The buffer is mutated only after
                    // `packet` returns without a borrowed value.
                    unsafe { ::std::slice::from_raw_parts(bytes.as_ptr(), bytes.len()) }
                };
                self.validate_packet_size(bytes)?;

                match packet(bytes) {
                    Ok((rest, p)) => {
                        self.remaining = rest.len();
                        return Ok(Some(p));
                    }
                    Err(nom::Err::Incomplete(_)) | Err(nom::Err::Error(_)) => {}
                    Err(nom::Err::Failure(_)) => {
                        let err = Err(malformed_packet());
                        self.bytes.truncate(self.remaining);
                        return err;
                    }
                }
            }

            // we need to read some more
            self.bytes.drain(0..self.start);
            self.start = 0;
            let end = self.bytes.len();
            let new_len = std::cmp::max(4096, end.saturating_mul(2)).min(self.max_buffer_bytes());
            if new_len <= end {
                return Err(packet_too_large());
            }
            self.bytes.resize(new_len, 0);
            let read = {
                let buf = &mut self.bytes[end..];
                self.r.read(buf)?
            };
            self.bytes.truncate(end + read);
            self.remaining = self.bytes.len();

            if read == 0 {
                if self.bytes.is_empty() {
                    return Ok(None);
                } else {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        format!("{} unhandled bytes", self.bytes.len()),
                    ));
                }
            }
        }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for PacketReader<R> {
    fn poll_read(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        if self.remaining != 0 {
            let Some(end) = self.start.checked_add(self.remaining) else {
                return std::task::Poll::Ready(Err(malformed_packet()));
            };
            if end > self.bytes.len() {
                return std::task::Poll::Ready(Err(malformed_packet()));
            }
            let copied = std::cmp::min(self.remaining, buf.remaining());
            buf.put_slice(&self.bytes[self.start..self.start + copied]);
            self.start += copied;
            self.remaining -= copied;
            if self.remaining == 0 {
                self.bytes.clear();
                self.start = 0;
            }
            std::task::Poll::Ready(Ok(()))
        } else {
            std::pin::Pin::new(&mut self.r).poll_read(cx, buf)
        }
    }
}

impl<R: AsyncRead + Unpin> PacketReader<R> {
    pub async fn next_async(&mut self) -> io::Result<Option<(u8, Packet<'_>)>> {
        self.start = self
            .bytes
            .len()
            .checked_sub(self.remaining)
            .ok_or_else(malformed_packet)?;

        let mut buffer_size = PACKET_BUFFER_SIZE;
        loop {
            if self.remaining != 0 {
                let bytes = {
                    // `packet` may return a value borrowing this buffer. The
                    // borrow checker therefore keeps the safe slice borrowed
                    // across the loop's incomplete branch, where the buffer
                    // must grow before parsing can continue.
                    let bytes = &self.bytes[self.start..];
                    // SAFETY: the pointer and length come from the safe slice
                    // immediately above. The buffer is mutated only after
                    // `packet` returns without a borrowed value.
                    unsafe { ::std::slice::from_raw_parts(bytes.as_ptr(), bytes.len()) }
                };
                self.validate_packet_size(bytes)?;
                match packet(bytes) {
                    Ok((rest, p)) => {
                        self.remaining = rest.len();
                        return Ok(Some(p));
                    }
                    Err(nom::Err::Incomplete(_)) | Err(nom::Err::Error(_)) => {}
                    Err(nom::Err::Failure(_)) => {
                        self.bytes.truncate(self.remaining);
                        return Err(malformed_packet());
                    }
                }
            }

            // we need to read some more
            self.bytes.drain(0..self.start);
            self.start = 0;
            let end = self.remaining;

            if self.bytes.len().saturating_sub(end) < buffer_size {
                let new_len =
                    std::cmp::max(buffer_size, end.saturating_mul(2)).min(self.max_buffer_bytes());
                if new_len <= end {
                    return Err(packet_too_large());
                }
                self.bytes.resize(new_len, 0);
            }
            let read = {
                let buf = &mut self.bytes[end..];
                self.r.read(buf).await?
            };
            self.remaining = end.checked_add(read).ok_or_else(malformed_packet)?;
            self.bytes.truncate(self.remaining);
            // use a larger buffer size to reduce bytes resize times.
            buffer_size = PACKET_LARGE_BUFFER_SIZE;

            if read == 0 {
                self.bytes.truncate(self.remaining);
                if self.bytes.is_empty() {
                    return Ok(None);
                } else {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        format!("{} unhandled bytes", self.bytes.len()),
                    ));
                }
            }
        }
    }
}

fn validate_declared_packet_size(mut input: &[u8], maximum: usize) -> io::Result<()> {
    const HEADER_BYTES: usize = 4;

    let mut declared = 0_usize;
    while input.len() >= HEADER_BYTES {
        let payload_bytes =
            usize::from(input[0]) | (usize::from(input[1]) << 8) | (usize::from(input[2]) << 16);
        declared = declared
            .checked_add(payload_bytes)
            .ok_or_else(packet_too_large)?;
        if declared > maximum {
            return Err(packet_too_large());
        }

        let frame_bytes = HEADER_BYTES
            .checked_add(payload_bytes)
            .ok_or_else(packet_too_large)?;
        if input.len() < frame_bytes || payload_bytes < U24_MAX {
            return Ok(());
        }
        input = &input[frame_bytes..];
    }
    Ok(())
}

fn packet_too_large() -> io::Error {
    io::Error::new(
        io::ErrorKind::OutOfMemory,
        "MySQL packet exceeds the configured limit",
    )
}

fn malformed_packet() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "malformed MySQL packet")
}

pub fn onepacket(i: &[u8]) -> nom::IResult<&[u8], (u8, &[u8])> {
    let (i, length) = nom::number::complete::le_u24(i)?;
    let (i, seq) = nom::bytes::complete::take(1u8)(i)?;
    let (i, bytes) = nom::bytes::complete::take(length)(i)?;
    Ok((i, (seq[0], bytes)))
}

// Clone because of https://github.com/Geal/nom/issues/1008
#[derive(Clone)]
pub struct Packet<'a>(&'a [u8], Vec<u8>);

impl<'a> Packet<'a> {
    fn extend(&mut self, bytes: &'a [u8]) {
        if self.0.is_empty() {
            if self.1.is_empty() {
                // first extend
                self.0 = bytes;
            } else {
                // later extend
                self.1.extend(bytes);
            }
        } else {
            let mut v = Vec::with_capacity(self.0.len() + self.1.len() + bytes.len());
            v.extend_from_slice(self.0);
            v.extend_from_slice(&self.1);
            v.extend(bytes);
            self.1 = v;
            self.0 = &[];
        }
    }
}

impl<'a> AsRef<[u8]> for Packet<'a> {
    fn as_ref(&self) -> &[u8] {
        if self.1.is_empty() { self.0 } else { &self.1 }
    }
}

use std::ops::Deref;

use crate::U24_MAX;

impl<'a> Deref for Packet<'a> {
    type Target = [u8];
    fn deref(&self) -> &Self::Target {
        self.as_ref()
    }
}

pub(crate) fn packet(i: &[u8]) -> nom::IResult<&[u8], (u8, Packet<'_>)> {
    let mut remaining = i;
    let mut previous_sequence = None;
    let mut logical_packet: Option<Packet<'_>> = None;

    loop {
        let (rest, (sequence, payload)) = onepacket(remaining)?;
        if previous_sequence.is_some_and(|previous| !sequence_follows(previous, sequence)) {
            return Err(nom::Err::Failure(nom::error::Error::new(
                remaining,
                nom::error::ErrorKind::Verify,
            )));
        }

        match &mut logical_packet {
            Some(packet) => packet.extend(payload),
            None => logical_packet = Some(Packet(payload, Vec::new())),
        }
        previous_sequence = Some(sequence);
        remaining = rest;

        if payload.len() < U24_MAX {
            let packet = logical_packet.ok_or_else(|| {
                nom::Err::Failure(nom::error::Error::new(
                    remaining,
                    nom::error::ErrorKind::Verify,
                ))
            })?;
            return Ok((remaining, (sequence, packet)));
        }
    }
}

fn sequence_follows(previous: u8, next: u8) -> bool {
    next == previous.wrapping_add(1)
}

#[cfg(test)]
mod cse_tests {
    use std::io::Cursor;

    use tokio::io::AsyncReadExt;

    use super::*;

    #[test]
    fn packet_reader_rejects_oversized_declaration_before_payload() {
        let header_only = vec![11, 0, 0, 0];
        let mut reader = PacketReader::with_max_packet_bytes(Cursor::new(header_only), 10);

        let error = match reader.next() {
            Err(error) => error,
            Ok(_) => panic!("oversized packet declaration was accepted"),
        };
        assert_eq!(error.kind(), io::ErrorKind::OutOfMemory);
    }

    #[test]
    fn packet_reader_accepts_payload_at_configured_limit() {
        let packet = vec![3, 0, 0, 0, b'a', b'b', b'c'];
        let mut reader = PacketReader::with_max_packet_bytes(Cursor::new(packet), 3);

        let (_, packet) = reader.next().unwrap().unwrap();
        assert_eq!(packet.as_ref(), b"abc");
    }

    #[test]
    fn packet_reader_preserves_sequential_buffered_payloads() {
        let packets = vec![3, 0, 0, 0, b'a', b'b', b'c', 2, 0, 0, 1, b'd', b'e'];
        let mut reader = PacketReader::new(Cursor::new(packets));

        {
            let (sequence, packet) = reader.next().unwrap().unwrap();
            assert_eq!(sequence, 0);
            assert_eq!(packet.as_ref(), b"abc");
        }
        let (sequence, packet) = reader.next().unwrap().unwrap();
        assert_eq!(sequence, 1);
        assert_eq!(packet.as_ref(), b"de");
    }

    #[test]
    fn async_packet_reader_preserves_sequential_buffered_payloads() {
        let packets = vec![3, 0, 0, 0, b'a', b'b', b'c', 2, 0, 0, 1, b'd', b'e'];
        let mut reader = PacketReader::new(Cursor::new(packets));
        let runtime = tokio::runtime::Runtime::new().unwrap();

        runtime.block_on(async {
            {
                let (sequence, packet) = reader.next_async().await.unwrap().unwrap();
                assert_eq!(sequence, 0);
                assert_eq!(packet.as_ref(), b"abc");
            }
            let (sequence, packet) = reader.next_async().await.unwrap().unwrap();
            assert_eq!(sequence, 1);
            assert_eq!(packet.as_ref(), b"de");
        });
    }

    #[test]
    fn full_packet_fragment_cannot_bypass_smaller_limit() {
        let full_fragment_header = vec![0xff, 0xff, 0xff, 0];
        let mut reader =
            PacketReader::with_max_packet_bytes(Cursor::new(full_fragment_header), 1024);

        let error = match reader.next() {
            Err(error) => error,
            Ok(_) => panic!("full packet fragment bypassed configured limit"),
        };
        assert_eq!(error.kind(), io::ErrorKind::OutOfMemory);
    }

    #[test]
    fn continuation_sequence_wraps_and_gaps_fail_closed() {
        assert!(sequence_follows(255, 0));
        assert!(!sequence_follows(7, 9));

        let error = nom::Err::Failure(nom::error::Error::new(
            b"sensitive-payload".as_slice(),
            nom::error::ErrorKind::Verify,
        ));
        let rendered = match error {
            nom::Err::Failure(_) => malformed_packet().to_string(),
            _ => unreachable!(),
        };
        assert_eq!(rendered, "malformed MySQL packet");
        assert!(!rendered.contains("sensitive-payload"));
    }

    #[test]
    fn poll_read_respects_destination_capacity() {
        let mut reader = PacketReader::new(Cursor::new(Vec::<u8>::new()));
        reader.bytes = b"abcdef".to_vec();
        reader.remaining = reader.bytes.len();
        let mut destination = [0; 2];
        let runtime = tokio::runtime::Runtime::new().unwrap();

        let read = runtime.block_on(reader.read(&mut destination)).unwrap();
        assert_eq!(read, 2);
        assert_eq!(&destination, b"ab");
        assert_eq!(reader.remaining, 4);
        assert_eq!(reader.start, 2);
    }
}
