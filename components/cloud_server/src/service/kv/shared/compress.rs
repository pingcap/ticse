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

//! Compresses and decompresses the messages of a gRPC body.
//!
//! Tonic can do this itself, but it has no deflate, no level and no smallest
//! size, all of which the store's settings promise.

use std::{
    convert::TryFrom,
    io::{self, Read},
    pin::Pin,
    task::{Context, Poll, ready},
};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use flate2::{Compression, bufread};
use futures::future::BoxFuture;
use http_body::{Body, Frame, SizeHint};
use http_body_util::BodyExt;
use http1::{HeaderMap, Request, Response, header::HeaderValue};
use hyper1::{body::Incoming, client::conn::http2::SendRequest};
use tikv::server::{Config, config::GrpcCompressionType};
use tonic::{
    Status,
    body::BoxBody,
    codegen::{Service, StdError},
};

const ENCODING: &str = "grpc-encoding";
const ACCEPT_ENCODING: &str = "grpc-accept-encoding";
/// One byte tells whether the message is compressed, and four its length.
const PREFIX: usize = 5;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Encoding {
    Gzip,
    Deflate,
}

impl Encoding {
    fn name(self) -> &'static str {
        match self {
            Encoding::Gzip => "gzip",
            Encoding::Deflate => "deflate",
        }
    }

    fn pack(self, data: &[u8], level: Compression) -> io::Result<Vec<u8>> {
        let mut out = vec![];
        match self {
            Encoding::Gzip => bufread::GzEncoder::new(data, level).read_to_end(&mut out),
            Encoding::Deflate => bufread::ZlibEncoder::new(data, level).read_to_end(&mut out),
        }?;
        Ok(out)
    }

    fn unpack(self, data: &[u8]) -> io::Result<Vec<u8>> {
        let mut out = vec![];
        match self {
            Encoding::Gzip => bufread::GzDecoder::new(data).read_to_end(&mut out),
            Encoding::Deflate => bufread::ZlibDecoder::new(data).read_to_end(&mut out),
        }?;
        Ok(out)
    }
}

/// How this store compresses what it sends.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Packing {
    encoding: Encoding,
    level: Compression,
    min_size: usize,
}

impl Packing {
    fn new(kind: GrpcCompressionType, cfg: &Config, min_size: usize) -> Option<Self> {
        let encoding = match kind {
            GrpcCompressionType::None => return None,
            GrpcCompressionType::Gzip => Encoding::Gzip,
            GrpcCompressionType::Deflate => Encoding::Deflate,
        };
        Some(Self {
            encoding,
            level: Compression::new(cfg.grpc_gzip_compression_level.min(9) as u32),
            min_size,
        })
    }

    /// For responses, which have no smallest size in grpcio's listener either.
    pub(super) fn of_responses(cfg: &Config) -> Option<Self> {
        Self::new(cfg.grpc_compression_type, cfg, 0)
    }

    pub(crate) fn of_raft_messages(cfg: &Config) -> Option<Self> {
        let min_size = cfg.grpc_min_message_size_to_compress;
        Self::new(cfg.raft_client_grpc_compression_type, cfg, min_size)
    }

    /// Whether the peer that sent these headers understands this encoding.
    fn accepted_by(&self, headers: &HeaderMap) -> bool {
        headers
            .get_all(ACCEPT_ENCODING)
            .iter()
            .filter_map(|names| names.to_str().ok())
            .flat_map(|names| names.split(','))
            .any(|name| name.trim() == self.encoding.name())
    }
}

/// Tells the client what it may compress with, as grpcio does in every answer
/// that has a message.
pub(super) fn name_encodings<B>(mut reply: Response<B>) -> Response<B> {
    if !reply.headers().contains_key("grpc-status") {
        let names = HeaderValue::from_static("identity, deflate, gzip");
        reply.headers_mut().insert(ACCEPT_ENCODING, names);
    }
    reply
}

/// What a client sends.
pub(crate) enum RequestBody {
    /// As received.
    Plain(Incoming),
    Unpacked(Messages),
}

impl Body for RequestBody {
    type Data = Bytes;
    type Error = StdError;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, StdError>>> {
        match self.get_mut() {
            Self::Plain(body) => Pin::new(body).poll_frame(cx).map_err(Into::into),
            Self::Unpacked(body) => Pin::new(body).poll_frame(cx).map_err(Into::into),
        }
    }

    fn is_end_stream(&self) -> bool {
        match self {
            Self::Plain(body) => body.is_end_stream(),
            Self::Unpacked(body) => body.is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match self {
            Self::Plain(body) => body.size_hint(),
            Self::Unpacked(body) => body.size_hint(),
        }
    }
}

/// The encoding of a request's messages, if they are not plain. Refuses an
/// unknown one.
fn encoding_of(headers: &HeaderMap) -> Result<Option<Encoding>, Status> {
    match headers.get(ENCODING).map(HeaderValue::as_bytes) {
        None | Some(b"identity") => Ok(None),
        Some(b"gzip") => Ok(Some(Encoding::Gzip)),
        Some(b"deflate") => Ok(Some(Encoding::Deflate)),
        Some(other) => {
            let other = String::from_utf8_lossy(other);
            Err(Status::unimplemented(format!("unknown encoding {other}")))
        }
    }
}

/// Makes the messages of a request plain. Refuses an unknown encoding.
pub(super) fn unpack_request(req: Request<RequestBody>) -> Result<Request<RequestBody>, Status> {
    let Some(encoding) = encoding_of(req.headers())? else {
        return Ok(req);
    };
    let (mut head, body) = req.into_parts();
    head.headers.remove(ENCODING);
    let body = body.map_err(Status::from_error).boxed_unsync();
    let body = Messages::new(body, Step::Unpack(encoding));
    Ok(Request::from_parts(head, RequestBody::Unpacked(body)))
}

/// What a response must be compressed with, for a request with these headers.
pub(super) fn packing_for(packing: Option<Packing>, headers: &HeaderMap) -> Option<Packing> {
    packing.filter(|packing| packing.accepted_by(headers))
}

pub(super) fn pack_response(response: Response<BoxBody>, packing: Packing) -> Response<BoxBody> {
    // An error can have no messages at all, and its only frame must stay the
    // last one.
    if response.headers().contains_key("grpc-status") {
        return response;
    }
    let done = response.headers().get(ENCODING);
    if done.is_some_and(|encoding| encoding != "identity") {
        // It comes from the grpcio listener.
        return response;
    }
    let (mut head, body) = response.into_parts();
    set_encoding(&mut head.headers, packing);
    Response::from_parts(
        head,
        Messages::new(body, Step::Pack(packing)).boxed_unsync(),
    )
}

fn set_encoding(headers: &mut HeaderMap, packing: Packing) {
    let name = HeaderValue::from_static(packing.encoding.name());
    headers.insert(ENCODING, name);
}

/// Sends requests to a store, compressed if there is a packing.
pub(crate) struct PackedRequests {
    pub requests: SendRequest<BoxBody>,
    pub packing: Option<Packing>,
}

impl Service<Request<BoxBody>> for PackedRequests {
    type Response = Response<Incoming>;
    type Error = hyper1::Error;
    type Future = BoxFuture<'static, hyper1::Result<Response<Incoming>>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<hyper1::Result<()>> {
        self.requests.poll_ready(cx)
    }

    fn call(&mut self, req: Request<BoxBody>) -> Self::Future {
        let Some(packing) = self.packing else {
            return Box::pin(self.requests.send_request(req));
        };
        let (mut head, body) = req.into_parts();
        set_encoding(&mut head.headers, packing);
        let body = Messages::new(body, Step::Pack(packing)).boxed_unsync();
        let req = Request::from_parts(head, body);
        Box::pin(self.requests.send_request(req))
    }
}

enum Step {
    Pack(Packing),
    Unpack(Encoding),
}

impl Step {
    /// Returns the message to send instead of this one, if it changes, and
    /// whether that one is compressed.
    fn apply(&self, packed: bool, data: &[u8]) -> Result<(bool, Option<Vec<u8>>), Status> {
        match self {
            Step::Unpack(encoding) if packed => encoding
                .unpack(data)
                .map(|data| (false, Some(data)))
                .map_err(|e| Status::internal(format!("bad compressed message: {e}"))),
            Step::Pack(packing)
                if !packed && !data.is_empty() && data.len() >= packing.min_size =>
            {
                let smaller = packing
                    .encoding
                    .pack(data, packing.level)
                    .map_err(|e| Status::internal(format!("can't compress: {e}")))?;
                if smaller.len() < data.len() {
                    Ok((true, Some(smaller)))
                } else {
                    Ok((false, None))
                }
            }
            _ => Ok((packed, None)),
        }
    }
}

/// A gRPC body with a step applied to each message.
pub(crate) struct Messages {
    body: BoxBody,
    step: Step,
    /// Received, but not a whole message yet.
    pending: BytesMut,
}

impl Messages {
    fn new(body: BoxBody, step: Step) -> Self {
        Self {
            body,
            step,
            pending: BytesMut::new(),
        }
    }

    /// Takes every whole message.
    fn take_ready(&mut self) -> Result<Bytes, Status> {
        let mut out = BytesMut::new();
        while let Some(mut prefix) = self.pending.get(..PREFIX) {
            let packed = prefix.get_u8() != 0;
            let len = prefix.get_u32() as usize;
            if self.pending.len() - PREFIX < len {
                break;
            }
            self.pending.advance(PREFIX);
            let data = self.pending.split_to(len);
            let (packed, changed) = self.step.apply(packed, &data)?;
            let data = changed.as_deref().unwrap_or(&data);
            let len = u32::try_from(data.len())
                .map_err(|_| Status::resource_exhausted("message of 4 GiB or more"))?;
            out.reserve(PREFIX + data.len());
            out.put_u8(packed as u8);
            out.put_u32(len);
            out.put_slice(data);
        }
        Ok(out.freeze())
    }
}

impl Body for Messages {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Status>>> {
        let this = self.get_mut();
        loop {
            let frame = ready!(Pin::new(&mut this.body).poll_frame(cx)).transpose()?;
            // Trailers follow the last message, or else the body just ends.
            let end = match frame.map(Frame::into_data) {
                Some(Ok(data)) => {
                    this.pending.extend_from_slice(&data);
                    match this.take_ready() {
                        Ok(data) if data.is_empty() => continue,
                        data => return Poll::Ready(Some(data.map(Frame::data))),
                    }
                }
                Some(Err(trailers)) => Some(Ok(trailers)),
                None => None,
            };
            if this.pending.is_empty() {
                return Poll::Ready(end);
            }
            this.pending.clear();
            let err = Status::internal("the body ends inside a message");
            return Poll::Ready(Some(Err(err)));
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::executor::block_on;
    use http_body_util::StreamBody;

    use super::*;

    fn message(packed: bool, data: &[u8]) -> Vec<u8> {
        let mut out = vec![packed as u8];
        out.extend((data.len() as u32).to_be_bytes());
        out.extend(data);
        out
    }

    /// Sends the bytes in chunks of this size through the step.
    fn run(step: Step, data: &[u8], chunk: usize) -> Result<Vec<u8>, Status> {
        let chunks: Vec<_> = data
            .chunks(chunk)
            .map(|c| Ok(Frame::data(Bytes::copy_from_slice(c))))
            .collect();
        let body = StreamBody::new(futures::stream::iter(chunks)).boxed_unsync();
        let mut body = Messages::new(body, step);
        let mut out = vec![];
        while let Some(frame) = block_on(body.frame()) {
            out.extend(frame?.into_data().unwrap());
        }
        Ok(out)
    }

    fn packing(encoding: Encoding, min_size: usize) -> Packing {
        Packing {
            encoding,
            level: Compression::new(2),
            min_size,
        }
    }

    #[test]
    fn test_messages_survive_both_steps() {
        let (long, short) = (vec![7; 10_000], vec![7; 99]);
        // Compression makes this one longer.
        let random: Vec<u8> = (0..200u32).map(|i| (i * i * 31 % 251) as u8).collect();
        let plain: Vec<u8> = [&long, &short, &vec![], &random, &long]
            .iter()
            .flat_map(|data| message(false, data))
            .collect();
        for encoding in [Encoding::Gzip, Encoding::Deflate] {
            for chunk in [1, 7, 4096, usize::MAX] {
                let packed = run(Step::Pack(packing(encoding, 100)), &plain, chunk).unwrap();
                assert!(packed.len() < 1000, "{}", packed.len());
                // The short, empty and random messages are as they were.
                for data in [&short, &vec![], &random] {
                    let same = message(false, data);
                    assert!(packed.windows(same.len()).any(|w| w == same));
                }
                assert_eq!(packed[0], 1);
                assert_eq!(run(Step::Unpack(encoding), &packed, chunk).unwrap(), plain);
            }
        }
    }

    #[test]
    fn test_bad_messages_are_errors() {
        let bad = message(true, b"not compressed");
        run(Step::Unpack(Encoding::Gzip), &bad, 100).unwrap_err();
        let cut = &message(false, b"12345")[..8];
        run(Step::Unpack(Encoding::Gzip), cut, 100).unwrap_err();
    }

    #[test]
    fn test_only_encodings_that_the_client_knows() {
        let mut headers = HeaderMap::new();
        let gzip = Some(packing(Encoding::Gzip, 0));
        assert!(packing_for(gzip, &headers).is_none());
        headers.insert(ACCEPT_ENCODING, HeaderValue::from_static("deflate, gzip"));
        assert!(packing_for(gzip, &headers).is_some());
        assert!(packing_for(None, &headers).is_none());
        headers.insert(
            ACCEPT_ENCODING,
            HeaderValue::from_static("identity,deflate"),
        );
        assert!(packing_for(gzip, &headers).is_none());

        headers.insert(ENCODING, HeaderValue::from_static("zstd"));
        let err = encoding_of(&headers).unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unimplemented);
    }
}
