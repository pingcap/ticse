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

//! Lets a grpcio client cancel a call that it never sent.
//!
//! grpcio numbers a call before it writes the call's headers. If the call is
//! cancelled in between, only the RST_STREAM frame goes out. HTTP/2 calls that
//! a connection error, and `h2` closes the connection with every other request
//! on it. grpcio's server ignores the frame, so the shared workers do too.
//!
//! The filter leaves out whole reset frames and changes nothing else. It cannot
//! hide a reset that `h2` would act on: `h2` knows a call only by its headers,
//! and the filter sees those first. If the two ever disagree, `h2` closes the
//! connection as it does without the filter.

use std::{
    io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering::Relaxed},
    },
    task::{Context, Poll, ready},
};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

/// What a client sends before its first frame.
const PREFACE_SIZE: usize = 24;
const FRAME_HEAD_SIZE: usize = 9;
const HEADERS: u8 = 1;
const RST_STREAM: u8 = 3;
const RST_STREAM_SIZE: usize = 4;

lazy_static::lazy_static! {
    static ref EARLY_RESETS: prometheus::IntCounter = prometheus::register_int_counter!(
        "tikv_shared_worker_early_resets_total",
        "Resets of calls that the client never sent, which the shared workers ignored"
    )
    .unwrap();
}

/// Leaves out what a client says about calls that it never sent.
pub(super) struct SkipEarlyResets<IO> {
    io: IO,
    frames: Frames,
    /// Bytes for the next reads, if a reader had too little space.
    ready: Vec<u8>,
}

struct Frames {
    /// How much of the current frame is still to come.
    left: usize,
    /// The newest call whose headers came.
    newest: u32,
    /// The start of a frame, until the rest of its head comes.
    held: Vec<u8>,
    /// Whether the client's preface and the head of a frame came.
    greeted: Arc<AtomicBool>,
}

impl Frames {
    /// Moves the bytes to pass on to the front, and returns how many they are.
    fn filter(&mut self, data: &mut [u8]) -> usize {
        let (mut from, mut to) = (0, 0);
        while from < data.len() {
            if self.left > 0 {
                let size = self.left.min(data.len() - from);
                if from != to {
                    data.copy_within(from..from + size, to);
                }
                self.left -= size;
                from += size;
                to += size;
                continue;
            }
            let rest = &data[from..];
            let Some(head) = rest.first_chunk::<FRAME_HEAD_SIZE>() else {
                self.held.extend_from_slice(rest);
                break;
            };
            let size = u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize;
            let call = u32::from_be_bytes([head[5], head[6], head[7], head[8]]) & !(1 << 31);
            let whole = FRAME_HEAD_SIZE + size;
            if !self.greeted.load(Relaxed) {
                self.greeted.store(true, Relaxed);
            }
            match head[3] {
                HEADERS => self.newest = self.newest.max(call),
                // Clients' calls have odd numbers.
                RST_STREAM if call > self.newest && call % 2 == 1 && size == RST_STREAM_SIZE => {
                    if rest.len() < whole {
                        self.held.extend_from_slice(rest);
                        break;
                    }
                    EARLY_RESETS.inc();
                    from += whole;
                    continue;
                }
                _ => {}
            }
            self.left = whole;
        }
        to
    }
}

impl<IO> SkipEarlyResets<IO> {
    pub(super) fn new(io: IO) -> Self {
        let frames = Frames {
            left: PREFACE_SIZE,
            newest: 0,
            held: vec![],
            greeted: Arc::default(),
        };
        Self {
            io,
            frames,
            ready: vec![],
        }
    }

    /// Tells whether the client has begun to speak HTTP/2.
    pub(super) fn greeted(&self) -> Arc<AtomicBool> {
        self.frames.greeted.clone()
    }
}

impl<IO: AsyncRead + Unpin> AsyncRead for SkipEarlyResets<IO> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = &mut *self;
        loop {
            if !this.ready.is_empty() {
                let size = this.ready.len().min(buf.remaining());
                buf.put_slice(&this.ready[..size]);
                this.ready.drain(..size);
                return Poll::Ready(Ok(()));
            }
            if buf.remaining() <= this.frames.held.len() {
                if buf.remaining() == 0 {
                    return Poll::Ready(Ok(()));
                }
                let mut space = [0; 64];
                let mut space = ReadBuf::new(&mut space);
                ready!(Pin::new(&mut *this).poll_read(cx, &mut space))?;
                if space.filled().is_empty() {
                    return Poll::Ready(Ok(()));
                }
                this.ready.extend_from_slice(space.filled());
                continue;
            }
            let start = buf.filled().len();
            buf.put_slice(&this.frames.held);
            let held = buf.filled().len();
            let read = Pin::new(&mut this.io).poll_read(cx, buf);
            if !matches!(read, Poll::Ready(Ok(()))) {
                buf.set_filled(start);
                return read;
            }
            this.frames.held.clear();
            if buf.filled().len() == held {
                // The end. Whoever reads sees a frame that is cut short.
                return Poll::Ready(Ok(()));
            }
            let size = this.frames.filter(&mut buf.filled_mut()[start..]);
            buf.set_filled(start + size);
            if size > 0 {
                return Poll::Ready(Ok(()));
            }
        }
    }
}

impl<IO: AsyncWrite + Unpin> AsyncWrite for SkipEarlyResets<IO> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use futures::executor::block_on;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    fn frame(kind: u8, call: u32, body: &[u8]) -> Vec<u8> {
        let mut frame = (body.len() as u32).to_be_bytes()[1..].to_vec();
        frame.extend_from_slice(&[kind, 0]);
        frame.extend_from_slice(&call.to_be_bytes());
        frame.extend_from_slice(body);
        frame
    }

    #[test]
    fn test_skip_early_resets() {
        let reset = |call| frame(RST_STREAM, call, &[0, 0, 0, 8]);
        // Each part, and whether it is to arrive.
        let parts = [
            (b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec(), true),
            (reset(1), false),
            (frame(4, 0, &[]), true),
            (frame(HEADERS, 3, &[7; 40]), true),
            (reset(5), false),
            (reset(7), false),
            (frame(0, 3, &[RST_STREAM; 300]), true),
            (reset(3), true),
            (reset(1), true),
            (frame(HEADERS, 9, &[7; 5]), true),
            (reset(11), false),
            (reset(9), true),
            // Errors that the reader is to find.
            (reset(0), true),
            (frame(RST_STREAM, 13, &[0; 5]), true),
            (reset(2), true),
            (reset(13), false),
        ];
        let sent: Vec<u8> = parts.iter().flat_map(|(part, _)| part.clone()).collect();
        let expected: Vec<u8> = parts
            .iter()
            .filter(|(_, arrives)| *arrives)
            .flat_map(|(part, _)| part.clone())
            .collect();
        for write in (1..40).chain([sent.len()]) {
            for read in [1, 2, 5, 9, 12, 13, 14, 100, 1000] {
                let (mut client, server) = tokio::io::duplex(write);
                let mut server = SkipEarlyResets::new(server);
                let got = async {
                    let mut got = vec![];
                    let mut buf = vec![0; read];
                    loop {
                        match server.read(&mut buf).await.unwrap() {
                            0 => return got,
                            size => got.extend_from_slice(&buf[..size]),
                        }
                    }
                };
                let send = async {
                    client.write_all(&sent).await.unwrap();
                    drop(client);
                };
                let (got, ()) = block_on(futures::future::join(got, send));
                assert_eq!(got, expected, "writes of {write}, reads of {read}");
            }
        }
    }

    #[test]
    fn test_every_split() {
        let mut sent = vec![b'p'; PREFACE_SIZE];
        let mut expected = sent.clone();
        for (kind, call, arrives) in [
            (RST_STREAM, 1, false),
            (HEADERS, 3, true),
            (RST_STREAM, 5, false),
            (RST_STREAM, 7, false),
            (RST_STREAM, 3, true),
            (HEADERS, 9, true),
        ] {
            let frame = frame(kind, call, &[0, 0, 0, 8]);
            sent.extend_from_slice(&frame);
            if arrives {
                expected.extend_from_slice(&frame);
            }
        }
        let ignored = EARLY_RESETS.get();
        let mut runs = 0;
        for first in 0..=sent.len() {
            for second in first..=sent.len() {
                let parts = (&sent[..first])
                    .chain(&sent[first..second])
                    .chain(&sent[second..]);
                let mut got = vec![];
                block_on(SkipEarlyResets::new(parts).read_to_end(&mut got)).unwrap();
                assert_eq!(got, expected, "split at {first} and {second}");
                runs += 1;
            }
        }
        assert!(EARLY_RESETS.get() - ignored >= 3 * runs);
    }

    #[test]
    fn test_cut_short() {
        for size in 1..FRAME_HEAD_SIZE + RST_STREAM_SIZE {
            let mut sent = vec![b'p'; PREFACE_SIZE];
            sent.extend_from_slice(&frame(RST_STREAM, 1, &[0; 4])[..size]);
            let mut got = vec![];
            block_on(SkipEarlyResets::new(&sent[..]).read_to_end(&mut got)).unwrap();
            assert_eq!(got, sent);
        }
    }
}
