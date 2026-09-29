// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Admission for the owned raw body of an HTTP remote coprocessor request.
//!
//! Hyper's receive chunks and protobuf's decoded allocations are outside this
//! account. The body backing is reserved before allocation, including both
//! allocations during growth, and remains charged across `Bytes` clones.

use std::{collections::TryReserveError, mem, time::Duration};

use bytes::{Buf, Bytes};
use http::StatusCode;
use hyper::{Body, body::HttpBody};
use kvproto::coprocessor::Request;
use lazy_static::lazy_static;
use protobuf::Message;
use tikv::coprocessor::remote_dispatcher::REMOTE_COP_FORMAT_V1;
use tikv_alloc::{MemoryTrace, TraceEvent};
use tikv_util::memory_budget::{MemoryBudget, MemoryBudgetExceeded, MemoryReservation};

lazy_static! {
    /// Live raw body capacity, including source and destination during growth.
    pub(crate) static ref MEMTRACE_COP_INPUT: MemoryTrace = MemoryTrace::new("cop_input");
}

/// The admitted body and its already decoded request header.
#[derive(Debug)]
pub(crate) struct CoprocessorInput {
    pub body: Bytes,
    pub request: Request,
}

/// Failure to admit or read a complete remote coprocessor input.
#[derive(Debug, thiserror::Error)]
pub(crate) enum InputReadError {
    #[error("invalid remote coprocessor input: {0}")]
    Invalid(&'static str),
    #[error("invalid remote coprocessor request: {0}")]
    InvalidRequest(#[from] protobuf::ProtobufError),
    #[error("remote coprocessor input of {size} bytes exceeds the {limit}-byte limit")]
    TooLarge { size: usize, limit: usize },
    #[error("{0}")]
    Budget(#[from] MemoryBudgetExceeded),
    #[error("remote coprocessor input read timed out")]
    Timeout,
    #[error("failed to read remote coprocessor input: {0}")]
    Body(#[from] hyper::Error),
    #[error("failed to allocate remote coprocessor input: {0}")]
    Allocation(#[from] TryReserveError),
}

impl InputReadError {
    /// Permanent size failures must not be retried as transient budget
    /// pressure.
    pub(crate) fn status_code(&self) -> StatusCode {
        match self {
            Self::TooLarge { .. } => StatusCode::PAYLOAD_TOO_LARGE,
            Self::Budget(err) if err.is_too_large() => StatusCode::PAYLOAD_TOO_LARGE,
            Self::Budget(_) | Self::Allocation(_) => StatusCode::SERVICE_UNAVAILABLE,
            Self::Timeout => StatusCode::REQUEST_TIMEOUT,
            Self::Invalid(_) | Self::InvalidRequest(_) | Self::Body(_) => StatusCode::BAD_REQUEST,
        }
    }

    /// A bounded label set for admission and receive failures.
    pub(crate) fn metric_label(&self) -> &'static str {
        match self {
            Self::TooLarge { .. } => "too_large",
            Self::Budget(err) if err.is_too_large() => "too_large",
            Self::Budget(_) => "budget_exhausted",
            Self::Allocation(_) => "allocation_failed",
            Self::Timeout => "timeout",
            Self::Body(_) => "body_error",
            Self::Invalid(_) | Self::InvalidRequest(_) => "invalid",
        }
    }
}

/// Reads the existing V1 framing without first collecting the entire body.
///
/// Only the format and request protobuf are staged without a keyspace. After
/// decoding that protobuf once, its context supplies the keyspace for the
/// remaining reads. The timeout includes the header, payload, and final EOF.
pub(crate) async fn read_coprocessor_input(
    body: Body,
    budget: &MemoryBudget,
    max_body_size: usize,
    timeout: Duration,
) -> Result<CoprocessorInput, InputReadError> {
    tokio::time::timeout(timeout, async {
        let mut reader = InputReader {
            body,
            pending: Bytes::new(),
            buffer: InputBuffer {
                allocation: InputAllocation::default(),
                reservation: budget.try_reserve(None, 0)?,
            },
            max_body_size,
        };

        reader.read_until(8).await?;
        if reader.u32_at(0) != REMOTE_COP_FORMAT_V1 {
            return Err(InputReadError::Invalid("unsupported format version"));
        }
        let request_end = reader.checked_end(8, reader.u32_at(4) as usize)?;
        reader.read_until(request_end).await?;
        let mut request = Request::default();
        request.merge_from_bytes(&reader.buffer.allocation.data[8..request_end])?;
        reader
            .buffer
            .reservation
            .try_reassign_keyspace(request.get_context().get_keyspace_id())?;

        let mem_start = reader.checked_end(request_end, 4)?;
        reader.read_until(mem_start).await?;
        let mem_end = reader.checked_end(mem_start, reader.u32_at(request_end) as usize)?;
        // Include the next length field in this allocation to avoid copying a
        // large memtable section merely to append its following four bytes.
        let snapshot_start = reader.checked_end(mem_end, 4)?;
        reader.read_until(snapshot_start).await?;
        let snapshot_end = reader.checked_end(snapshot_start, reader.u32_at(mem_end) as usize)?;
        reader.read_until(snapshot_end).await?;
        reader.ensure_eof().await?;

        Ok(CoprocessorInput {
            body: Bytes::from_owner(reader.buffer),
            request,
        })
    })
    .await
    .map_err(|_| InputReadError::Timeout)?
}

#[derive(Default)]
struct InputAllocation {
    data: Vec<u8>,
}

impl InputAllocation {
    fn try_with_capacity(capacity: usize) -> Result<Self, TryReserveError> {
        let mut data = Vec::new();
        // Request the exact logical capacity. Allocator metadata and physical
        // size-class rounding are not part of the raw Vec capacity account.
        data.try_reserve_exact(capacity)?;
        debug_assert_eq!(data.capacity(), capacity);
        MEMTRACE_COP_INPUT.trace(TraceEvent::Add(data.capacity()));
        Ok(Self { data })
    }
}

impl Drop for InputAllocation {
    fn drop(&mut self) {
        let capacity = self.data.capacity();
        drop(mem::take(&mut self.data));
        MEMTRACE_COP_INPUT.trace(TraceEvent::Sub(capacity));
    }
}

struct InputBuffer {
    // Field order frees the actual allocation before returning its reservation.
    allocation: InputAllocation,
    reservation: MemoryReservation,
}

impl InputBuffer {
    fn grow(&mut self, capacity: usize) -> Result<(), InputReadError> {
        let old_capacity = self.allocation.data.capacity();
        self.reservation.try_grow(capacity)?;
        let mut allocation = match InputAllocation::try_with_capacity(capacity) {
            Ok(allocation) => allocation,
            Err(err) => {
                self.reservation.shrink(capacity);
                return Err(err.into());
            }
        };
        allocation.data.extend_from_slice(&self.allocation.data);
        drop(mem::replace(&mut self.allocation, allocation));
        self.reservation.shrink(old_capacity);
        Ok(())
    }
}

impl AsRef<[u8]> for InputBuffer {
    fn as_ref(&self) -> &[u8] {
        &self.allocation.data
    }
}

struct InputReader {
    body: Body,
    pending: Bytes,
    buffer: InputBuffer,
    max_body_size: usize,
}

impl InputReader {
    fn checked_end(&self, start: usize, len: usize) -> Result<usize, InputReadError> {
        start
            .checked_add(len)
            .filter(|&end| end <= self.max_body_size)
            .ok_or(InputReadError::TooLarge {
                size: start.saturating_add(len),
                limit: self.max_body_size,
            })
    }

    fn u32_at(&self, offset: usize) -> u32 {
        let mut bytes = &self.buffer.allocation.data[offset..offset + 4];
        bytes.get_u32_le()
    }

    async fn read_until(&mut self, end: usize) -> Result<(), InputReadError> {
        self.checked_end(0, end)?;
        let capacity = self.buffer.allocation.data.capacity();
        if end > capacity {
            let capacity = end.max(capacity.saturating_mul(2)).min(self.max_body_size);
            self.buffer.grow(capacity)?;
        }
        while self.buffer.allocation.data.len() < end {
            if self.pending.is_empty() {
                self.pending = self
                    .body
                    .data()
                    .await
                    .ok_or(InputReadError::Invalid("truncated body"))??;
            }
            let len = self
                .pending
                .len()
                .min(end - self.buffer.allocation.data.len());
            self.buffer
                .allocation
                .data
                .extend_from_slice(&self.pending[..len]);
            self.pending.advance(len);
        }
        Ok(())
    }

    async fn ensure_eof(&mut self) -> Result<(), InputReadError> {
        loop {
            if !self.pending.is_empty() {
                self.checked_end(self.buffer.allocation.data.len(), self.pending.len())?;
                return Err(InputReadError::Invalid("trailing body bytes"));
            }
            match self.body.data().await {
                Some(data) => self.pending = data?,
                None => return Ok(()),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request_body(keyspace_id: u32, memtable_size: usize) -> Vec<u8> {
        let mut request = Request::default();
        request.mut_context().set_keyspace_id(keyspace_id);
        tikv::coprocessor::remote_dispatcher::encode_remote_cop_request(
            &request.write_to_bytes().unwrap(),
            &vec![7; memtable_size],
            &[],
        )
    }

    #[tokio::test]
    async fn test_input_charge_follows_last_bytes_slice() {
        let budget = MemoryBudget::new(4096, 2048, 128);
        let mut request = Request::default();
        request.mut_context().set_keyspace_id(0);
        let raw = tikv::coprocessor::remote_dispatcher::encode_remote_cop_request(
            &request.write_to_bytes().unwrap(),
            &[7; 256],
            &[9; 37],
        );
        // Unknown-length chunks split the format and section length fields.
        let chunks = raw
            .chunks(3)
            .map(|chunk| Ok::<_, std::convert::Infallible>(Bytes::copy_from_slice(chunk)))
            .collect::<Vec<_>>();
        let input = read_coprocessor_input(
            Body::wrap_stream(futures::stream::iter(chunks)),
            &budget,
            1024,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        assert_eq!(input.body.as_ref(), raw.as_slice());
        assert_eq!(input.request.get_context().get_keyspace_id(), 0);
        assert_eq!(budget.unclassified_in_use(), 0);
        let charged = budget.in_use();
        assert!(charged >= raw.len());
        assert_eq!(budget.keyspace_in_use(0), charged);

        let last_slice = input.body.slice(0..1);
        drop(input);
        assert_eq!(budget.in_use(), charged);
        drop(last_slice);
        assert_eq!(budget.in_use(), 0);
    }

    #[tokio::test]
    async fn test_invalid_input_releases_its_reservation() {
        let budget = MemoryBudget::new(4096, 2048, 128);
        let raw = request_body(1, 32);
        let half_body = raw[..raw.len() / 2].to_vec();
        let mut invalid_version = raw.clone();
        invalid_version[..4].copy_from_slice(&(REMOTE_COP_FORMAT_V1 + 1).to_le_bytes());
        let mut trailing_bytes = raw;
        trailing_bytes.push(1);

        for raw in [half_body, invalid_version, trailing_bytes] {
            let err =
                read_coprocessor_input(Body::from(raw), &budget, 1024, Duration::from_secs(1))
                    .await
                    .unwrap_err();
            assert_eq!(err.status_code(), StatusCode::BAD_REQUEST);
            assert_eq!(budget.in_use(), 0);
        }
    }

    #[tokio::test]
    async fn test_input_pressure_is_charged_to_its_keyspace() {
        let budget = MemoryBudget::new(2048, 640, 128);
        let read = |keyspace_id| {
            read_coprocessor_input(
                Body::from(request_body(keyspace_id, 400)),
                &budget,
                1024,
                Duration::from_secs(1),
            )
        };
        let first = read(1).await.unwrap();
        let first_charge = budget.in_use();
        let err = read(1).await.unwrap_err();
        assert_eq!(err.status_code(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(budget.in_use(), first_charge);
        assert_eq!(budget.unclassified_in_use(), 0);

        let other = read(2).await.unwrap();
        assert!(budget.keyspace_in_use(2) > 0);
        drop((first, other));
        assert_eq!(budget.in_use(), 0);
    }

    #[tokio::test]
    async fn test_chunked_input_rejects_size_and_releases_on_cancellation() {
        let budget = MemoryBudget::new(4096, 2048, 128);
        let (mut sender, body) = Body::channel();
        let task_budget = budget.clone();
        let task = tokio::spawn(async move {
            read_coprocessor_input(body, &task_budget, 1024, Duration::from_secs(60)).await
        });
        sender
            .send_data(Bytes::copy_from_slice(&REMOTE_COP_FORMAT_V1.to_le_bytes()))
            .await
            .unwrap();
        // The channel has one sender slot; readiness after the first send
        // confirms that the reader consumed that chunk and owns its buffer.
        futures::future::poll_fn(|cx| sender.poll_ready(cx))
            .await
            .unwrap();
        assert!(budget.unclassified_in_use() > 0);
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(budget.in_use(), 0);

        let (mut sender, body) = Body::channel();
        let raw = request_body(1, 256);
        let send = tokio::spawn(async move { sender.send_data(Bytes::from(raw)).await });
        let err = read_coprocessor_input(body, &budget, 128, Duration::from_secs(1))
            .await
            .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::PAYLOAD_TOO_LARGE);
        let _ = send.await.unwrap();
        assert_eq!(budget.in_use(), 0);

        let (_sender, body) = Body::channel();
        let err = read_coprocessor_input(body, &budget, 1024, Duration::from_millis(1))
            .await
            .unwrap_err();
        assert_eq!(err.status_code(), StatusCode::REQUEST_TIMEOUT);
        assert_eq!(budget.in_use(), 0);
    }
}
