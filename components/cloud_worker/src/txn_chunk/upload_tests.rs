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

use std::{convert::TryFrom, ops::Deref, sync::Arc};

use bytes::BufMut;
use cloud_encryption::EncryptionState;
use futures::{StreamExt, executor::block_on};
use kvengine::{
    dfs,
    dfs::{Dfs, FileType, InMemFs},
    table::{InnerKey, TxnChunk, file::InMemFile, sstable::BlockCache},
};

use super::{KeyspaceInfo, TARGET_BLOCK_SIZE_DEF, tests::txn_chunk_format_version};

/// Keep existing fixtures unchanged while supplying upload memory accounting.
pub(super) async fn create_txn_chunk(
    chunk_id: u64,
    dfs: Arc<dyn Dfs>,
    parts: http::request::Parts,
    body: bytes::Bytes,
    keyspace_info: &KeyspaceInfo,
    target_block_size: usize,
    api_version: u32,
) -> hyper::Result<http::Response<hyper::Body>> {
    let limiter = tikv_util::memory::MemoryLimiter::new(u64::MAX, None);
    let mut memory = crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
    let response = super::create_txn_chunk(
        chunk_id,
        dfs,
        parts,
        body.to_vec(),
        keyspace_info,
        target_block_size,
        api_version,
        4.0,
        &mut memory,
    )
    .await;
    drop(memory);
    assert_eq!(limiter.used(), 0);
    response
}

fn new_handler(target_block_size: usize) -> super::TxnChunkHandler {
    super::TxnChunkHandler::new(target_block_size, 4.0)
}

/// Exercise reception and buffered construction together, as the HTTP handler
/// does, without needing PD or a running worker.
async fn upload_txn_chunk(
    chunk_id: u64,
    dfs: Arc<dyn Dfs>,
    body: hyper::Body,
    keyspace_info: &KeyspaceInfo,
    handler: &super::TxnChunkHandler,
    api_version: u32,
    memory: &mut crate::common::UploadMemoryReservation,
) -> hyper::Result<http::Response<hyper::Body>> {
    let body = match super::receive_body(body, memory).await {
        Ok(body) => body,
        Err(response) => return Ok(response),
    };
    create_buffered_txn_chunk(
        chunk_id,
        dfs,
        body,
        keyspace_info,
        handler,
        api_version,
        memory,
    )
    .await
}

async fn create_buffered_txn_chunk(
    chunk_id: u64,
    dfs: Arc<dyn Dfs>,
    body: Vec<u8>,
    keyspace_info: &KeyspaceInfo,
    handler: &super::TxnChunkHandler,
    api_version: u32,
    memory: &mut crate::common::UploadMemoryReservation,
) -> hyper::Result<http::Response<hyper::Body>> {
    let (parts, _) = http::Request::builder()
        .method(http::Method::POST)
        .body(())
        .unwrap()
        .into_parts();
    super::create_txn_chunk(
        chunk_id,
        dfs,
        parts,
        body,
        keyspace_info,
        handler.target_block_size,
        api_version,
        handler.builder_memory_estimate_factor,
        memory,
    )
    .await
}

#[test]
fn test_txn_memory_rejection_stops_polling_and_never_publishes() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
    dfs.get_runtime().block_on(async {
        for (budget, expected_polls) in [(100, 1), (300, 3)] {
            let polls = Arc::new(AtomicUsize::new(0));
            let count = polls.clone();
            let data = bytes::Bytes::from(request_data(1));
            let body = hyper::Body::wrap_stream(futures::stream::repeat_with(move || {
                count.fetch_add(1, Ordering::SeqCst);
                Ok::<_, std::io::Error>(data.clone())
            }));
            let limiter = tikv_util::memory::MemoryLimiter::new(budget, None);
            let mut memory =
                crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
            let response = upload_txn_chunk(
                155,
                dfs.clone(),
                body,
                &KeyspaceInfo {
                    encryption_key: None,
                },
                &new_handler(TARGET_BLOCK_SIZE_DEF),
                1,
                &mut memory,
            )
            .await
            .unwrap();
            assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(
                hyper::body::to_bytes(response.into_body()).await.unwrap(),
                "memory_receive"
            );
            assert_eq!(polls.load(Ordering::SeqCst), expected_polls);
            assert!(
                !dfs.exists(155, dfs::Options::default().with_type(FileType::TxnChunk))
                    .await
                    .unwrap()
            );
            drop(memory);
            assert_eq!(limiter.used(), 0);
            drop(limiter.acquire(budget).unwrap());
        }
    });
}

#[tokio::test]
async fn test_txn_body_framing_error_releases_partial_receive() {
    let data = bytes::Bytes::from(request_data(1));
    let body = hyper::Body::wrap_stream(futures::stream::iter([
        Ok(data),
        Err(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "truncated body",
        )),
    ]));
    let limiter = tikv_util::memory::MemoryLimiter::new(1024, None);
    let mut memory = crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
    let response = super::receive_body(body, &mut memory).await.unwrap_err();
    assert_eq!(response.status(), http::StatusCode::BAD_REQUEST);
    assert!(limiter.used() > 0);
    drop(memory);
    assert_eq!(limiter.used(), 0);
}

#[test]
fn test_txn_body_error_after_complete_payload_never_publishes() {
    let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
    dfs.get_runtime().block_on(async {
        let body = hyper::Body::wrap_stream(futures::stream::iter([
            Ok(bytes::Bytes::from(request_data(1))),
            Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "body failed",
            )),
        ]));
        let limiter = tikv_util::memory::MemoryLimiter::new(1024, None);
        let mut memory =
            crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
        let response = upload_txn_chunk(
            155,
            dfs.clone(),
            body,
            &KeyspaceInfo {
                encryption_key: None,
            },
            &new_handler(TARGET_BLOCK_SIZE_DEF),
            1,
            &mut memory,
        )
        .await
        .unwrap();
        assert_eq!(response.status(), http::StatusCode::BAD_REQUEST);
        assert!(
            !dfs.exists(155, dfs::Options::default().with_type(FileType::TxnChunk))
                .await
                .unwrap()
        );
        drop(memory);
        assert_eq!(limiter.used(), 0);
    });
}

fn request_data(api_version: u32) -> Vec<u8> {
    let mut data = vec![];
    data.put_u16_le(8);
    data.extend_from_slice(b"key00001");
    data.push(kvengine::table::OP_PUT);
    if api_version == super::TXN_CHUNK_API_V2 {
        data.push(0);
    }
    data.put_u32_le(100);
    data.extend_from_slice(&[42; 100]);
    data.put_u32_le(crc32fast::hash(&data));
    data
}

fn encode_entry(data: &mut Vec<u8>, key: &[u8], op: u8, action: u8, value: &[u8], version: u32) {
    data.put_u16_le(key.len() as u16);
    data.extend_from_slice(key);
    data.push(op);
    if version == super::TXN_CHUNK_API_V2 {
        data.push(action);
    }
    data.put_u32_le(value.len() as u32);
    data.extend_from_slice(value);
}

#[test]
fn test_txn_fields_and_checksum_split_at_every_boundary_preserve_file_format() {
    use kvengine::table::{PessimisticAction, txn_file::TxnChunkBuilder};

    let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
    dfs.get_runtime().block_on(async {
        for version in [1, 2] {
            for encrypted in [false, true] {
                let encryption_key = encrypted
                    .then(|| cloud_encryption::MasterKey::new(&[42; 32]).generate_encryption_key());
                let mut data = Vec::new();
                let mut expected_builder = TxnChunkBuilder::new(
                    155,
                    32,
                    encryption_key.clone(),
                    super::api_version_to_txn_file_format_version(version),
                );
                // Cover every operation and action with unique keys,
                // stripping outer keyspace prefixes before ordering.
                let ops = [
                    super::OP_PUT,
                    super::OP_DELETE,
                    super::OP_LOCK,
                    super::OP_INSERT,
                    super::OP_CHECK_NOT_EXIST,
                ];
                for (i, op) in ops.iter().copied().enumerate() {
                    let key = [b'x', 0, 0, 1, b'a' + i as u8];
                    let action = if version == 2 { (i % 3) as u8 } else { 0 };
                    encode_entry(&mut data, &key, op, action, b"val", version);
                    expected_builder
                        .add_entry(
                            InnerKey::from_outer_key(&key),
                            op,
                            PessimisticAction::try_from(action).unwrap(),
                            b"val",
                        )
                        .unwrap();
                }
                data.put_u32_le(crc32fast::hash(&data));
                let mut expected = Vec::new();
                expected_builder.finish(&mut expected).unwrap();
                for cut in 0..=data.len() {
                    let body = hyper::Body::wrap_stream(futures::stream::iter([
                        Ok::<_, std::io::Error>(bytes::Bytes::copy_from_slice(&data[..cut])),
                        Ok(bytes::Bytes::new()),
                        Ok(bytes::Bytes::copy_from_slice(&data[cut..])),
                    ]));
                    let limiter = tikv_util::memory::MemoryLimiter::new(65536, None);
                    let mut memory =
                        crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
                    let response = upload_txn_chunk(
                        155,
                        dfs.clone(),
                        body,
                        &KeyspaceInfo {
                            encryption_key: encryption_key.clone(),
                        },
                        &new_handler(32),
                        version,
                        &mut memory,
                    )
                    .await
                    .unwrap();
                    assert_eq!(response.status(), http::StatusCode::OK, "cut={cut}");
                    drop(memory);
                    assert_eq!(limiter.used(), 0);
                    let output = dfs
                        .read_file(155, dfs::Options::default().with_type(FileType::TxnChunk))
                        .await
                        .unwrap();
                    assert_eq!(output.as_ref(), expected.as_slice());
                    assert_eq!(txn_chunk_format_version(&output), version as u16);
                    let chunk = TxnChunk::new(
                        Arc::new(InMemFile::new(155, output)),
                        BlockCache::None,
                        encryption_key
                            .clone()
                            .map_or(EncryptionState::Disabled, EncryptionState::Ready),
                    )
                    .unwrap();
                    let mut iter = kvengine::table::txn_file::TxnChunkIterator::new(chunk, false);
                    iter.rewind();
                    for i in 0usize..5 {
                        assert!(iter.valid());
                        assert_eq!(&iter.key()[..], &[b'a' + i as u8]);
                        assert_eq!(iter.get_value(), b"val");
                        iter.next();
                    }
                    assert!(!iter.valid());
                }
            }
        }
    });
}

#[tokio::test]
async fn test_txn_receive_buffers_the_whole_body_without_builder_reservation() {
    let data = request_data(1);
    let body = hyper::Body::wrap_stream(futures::stream::iter(
        data.iter()
            .map(|byte| Ok::<_, std::io::Error>(bytes::Bytes::from(vec![*byte])))
            .collect::<Vec<_>>(),
    ));
    let limiter = tikv_util::memory::MemoryLimiter::new(data.len() as u64, None);
    let mut memory = crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
    let buffer = super::receive_body(body, &mut memory).await.unwrap();
    assert_eq!(buffer, data);
    assert_eq!(limiter.used(), data.len() as u64);
    drop(buffer);
    drop(memory);
    assert_eq!(limiter.used(), 0);
}

#[test]
fn test_txn_receive_admits_only_exact_capacity_before_growth() {
    for grow_buffer in [false, true] {
        let mut buffer = vec![0; 32];
        buffer.truncate(31);
        let fragment_len = if grow_buffer { 2 } else { 1 };
        let expected_capacity = if grow_buffer { 33 } else { 32 };
        let expected_charge = expected_capacity;
        // A rejected reservation must not grow the receive allocation.
        let limiter = tikv_util::memory::MemoryLimiter::new((expected_charge - 1) as u64, None);
        let mut memory =
            crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
        let response =
            super::reserve_receive_storage(&mut buffer, fragment_len, &mut memory).unwrap_err();
        assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(buffer.capacity(), 32);
        assert_eq!(limiter.used(), 0);
        drop(memory);

        let limiter = tikv_util::memory::MemoryLimiter::new(expected_charge as u64, None);
        let mut memory =
            crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
        super::reserve_receive_storage(&mut buffer, fragment_len, &mut memory).unwrap();
        assert_eq!(limiter.used() as usize, expected_charge);
        assert!(buffer.capacity() >= expected_capacity);
        assert_eq!(buffer.len(), 31);
        drop(buffer);
        drop(memory);
        assert_eq!(limiter.used(), 0);
    }
}

#[test]
fn test_txn_build_fractional_memory_estimate_rounds_up_before_admission() {
    for (factor, expected_charge) in [(1.0, 13), (2.5, 21), (4.0, 28)] {
        for budget in [expected_charge - 1, expected_charge] {
            let limiter = tikv_util::memory::MemoryLimiter::new(budget, None);
            let mut memory =
                crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
            // ceil(5 body bytes * factor), plus 8 bytes of capacity.
            let result = super::reserve_build_memory(5, 8, factor, &mut memory);
            if budget < expected_charge {
                let response = result.unwrap_err();
                assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
                assert_eq!(
                    block_on(hyper::body::to_bytes(response.into_body())).unwrap(),
                    "memory_build"
                );
                assert_eq!(limiter.used(), 0);
            } else {
                result.unwrap();
                assert_eq!(limiter.used(), expected_charge);
            }
            drop(memory);
            assert_eq!(limiter.used(), 0);
        }
    }
}

#[test]
fn test_txn_build_estimate_overflow_rejects_without_charging() {
    for (body_len, capacity, factor) in [
        (1, 8, f64::MAX),
        (1, 8, usize::MAX as f64),
        (1, usize::MAX, 1.0),
    ] {
        let limiter = tikv_util::memory::MemoryLimiter::new(u64::MAX, None);
        let mut memory =
            crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
        let response =
            super::reserve_build_memory(body_len, capacity, factor, &mut memory).unwrap_err();
        assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            block_on(hyper::body::to_bytes(response.into_body())).unwrap(),
            "memory_build"
        );
        assert_eq!(limiter.used(), 0);
    }
}

#[test]
fn test_txn_chunk_builder_memory_factor_controls_upload_admission() {
    let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
    dfs.get_runtime().block_on(async {
        for version in [1, 2] {
            for (factor, status, chunk_id) in [
                (2.5, http::StatusCode::OK, 155),
                (4.0, http::StatusCode::SERVICE_UNAVAILABLE, 156),
            ] {
                let data = request_data(version);
                let limiter = tikv_util::memory::MemoryLimiter::new((data.len() * 4) as u64, None);
                let mut memory =
                    crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
                let handler = super::TxnChunkHandler::new(TARGET_BLOCK_SIZE_DEF, factor);
                let response = upload_txn_chunk(
                    chunk_id,
                    dfs.clone(),
                    data.into(),
                    &KeyspaceInfo {
                        encryption_key: None,
                    },
                    &handler,
                    version,
                    &mut memory,
                )
                .await
                .unwrap();
                assert_eq!(response.status(), status);
                if status != http::StatusCode::OK {
                    assert_eq!(
                        hyper::body::to_bytes(response.into_body()).await.unwrap(),
                        "memory_build"
                    );
                }
                assert_eq!(
                    dfs.exists(
                        chunk_id,
                        dfs::Options::default().with_type(FileType::TxnChunk)
                    )
                    .await
                    .unwrap(),
                    status == http::StatusCode::OK
                );
                drop(memory);
                assert_eq!(limiter.used(), 0);
            }
        }
    });
}

#[test]
fn test_txn_receive_reservation_includes_capacity_and_retains_high_water() {
    let mut buffer = Vec::with_capacity(256);
    buffer.extend_from_slice(&[0; 8]);
    let limiter = tikv_util::memory::MemoryLimiter::new(1024, None);
    let mut memory = crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
    // Existing capacity includes any excess returned by an earlier allocation.
    let expected_charge = buffer.capacity();
    super::reserve_receive_storage(&mut buffer, 32, &mut memory).unwrap();
    assert_eq!(limiter.used() as usize, expected_charge);
    assert_eq!(buffer.len(), 8);

    buffer.clear();
    super::reserve_receive_storage(&mut buffer, 1, &mut memory).unwrap();
    assert_eq!(limiter.used() as usize, expected_charge);
    drop(buffer);
    drop(memory);
    assert_eq!(limiter.used(), 0);
}

#[test]
fn test_txn_receive_size_overflow_rejects_before_allocation() {
    for fragment_len in [usize::MAX, usize::MAX - 8, usize::MAX / 2] {
        let mut buffer = vec![0; 8];
        let capacity = buffer.capacity();
        let limiter = tikv_util::memory::MemoryLimiter::new(u64::MAX, None);
        let mut memory =
            crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
        let response =
            super::reserve_receive_storage(&mut buffer, fragment_len, &mut memory).unwrap_err();
        assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            block_on(hyper::body::to_bytes(response.into_body())).unwrap(),
            "memory_receive"
        );
        assert_eq!(buffer.len(), 8);
        assert_eq!(buffer.capacity(), capacity);
        assert_eq!(limiter.used(), 0);
    }
}

#[test]
fn test_txn_finish_releases_receive_and_builder_charges() {
    let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
    dfs.get_runtime().block_on(async {
        for version in [1, 2] {
            for encrypted in [false, true] {
                for empty in [false, true] {
                    let encryption_key = encrypted.then(|| {
                        cloud_encryption::MasterKey::new(&[42; 32]).generate_encryption_key()
                    });
                    let limiter = tikv_util::memory::MemoryLimiter::new(65536, None);
                    let mut memory =
                        crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
                    let data = if empty {
                        vec![0; 4]
                    } else {
                        request_data(version)
                    };
                    let body = super::receive_body(hyper::Body::from(data), &mut memory)
                        .await
                        .unwrap();
                    // Any high-water allowance beyond the dropped body's capacity
                    // remains through finalization, but not into the DFS upload.
                    memory.try_grow_to(32768, "memory_receive").unwrap();
                    // Finalization cannot require extra quota when concurrent work
                    // has claimed all remaining headroom.
                    let other_charge = limiter.capacity() - limiter.used();
                    let other = limiter.acquire(other_charge).unwrap();
                    let response = create_buffered_txn_chunk(
                        155,
                        dfs.clone(),
                        body,
                        &KeyspaceInfo { encryption_key },
                        &new_handler(TARGET_BLOCK_SIZE_DEF),
                        version,
                        &mut memory,
                    )
                    .await
                    .unwrap();
                    assert_eq!(response.status(), http::StatusCode::OK);
                    let output = dfs
                        .read_file(155, dfs::Options::default().with_type(FileType::TxnChunk))
                        .await
                        .unwrap();
                    assert!(limiter.used() >= other_charge + output.len() as u64);
                    assert!(limiter.used() < other_charge + 32768);
                    let available = limiter.capacity() - limiter.used();
                    drop(limiter.acquire(available).unwrap());
                    drop(output);
                    memory.try_resize_to(0, "memory_finish").unwrap();
                    assert_eq!(limiter.used(), other_charge);
                    drop(other);
                    assert_eq!(limiter.used(), 0);
                }
            }
        }
    });
}

#[test]
fn test_txn_finish_memory_rejection_never_publishes_and_budget_recovers() {
    let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
    dfs.get_runtime().block_on(async {
        for (version, capacity) in [(1, 4), (1, 8), (2, 4), (2, 8)] {
            // An empty request fits build admission exactly, but its output exceeds
            // the retained reservation. Reconciliation must not publish a file.
            let mut data = Vec::with_capacity(capacity);
            data.resize(4, 0);
            let body_capacity = data.capacity() as u64;
            let builder_allowance = (data.len() * 4) as u64;
            let budget = body_capacity + builder_allowance;
            let limiter = tikv_util::memory::MemoryLimiter::new(budget, None);
            let mut memory =
                crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
            memory
                .try_grow_to(data.capacity(), "memory_receive")
                .unwrap();
            let response = create_buffered_txn_chunk(
                155,
                dfs.clone(),
                data,
                &KeyspaceInfo {
                    encryption_key: None,
                },
                &new_handler(TARGET_BLOCK_SIZE_DEF),
                version,
                &mut memory,
            )
            .await
            .unwrap();
            assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(
                hyper::body::to_bytes(response.into_body()).await.unwrap(),
                "memory_finish"
            );
            // Failed output growth preserves the builder/output allowance;
            // the dropped body's capacity was released before finalization.
            assert_eq!(limiter.used(), builder_allowance);
            assert!(
                !dfs.exists(155, dfs::Options::default().with_type(FileType::TxnChunk))
                    .await
                    .unwrap()
            );
            drop(memory);
            assert_eq!(limiter.used(), 0);
            drop(limiter.acquire(budget).unwrap());
        }
    });
}

#[test]
fn test_txn_advertised_value_length_does_not_authorize_allocation() {
    let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
    dfs.get_runtime().block_on(async {
        for version in [1, 2] {
            let mut data = Vec::new();
            encode_entry(&mut data, b"key", super::OP_PUT, 0, b"", version);
            let end = data.len();
            data[end - 4..].copy_from_slice(&u32::MAX.to_le_bytes());
            data.put_u32_le(crc32fast::hash(&data));
            let limiter = tikv_util::memory::MemoryLimiter::new(128, None);
            let mut memory =
                crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
            let body = super::receive_body(hyper::Body::from(data), &mut memory)
                .await
                .unwrap();
            assert!(body.capacity() < 32);
            let response = create_buffered_txn_chunk(
                155,
                dfs.clone(),
                body,
                &KeyspaceInfo {
                    encryption_key: None,
                },
                &new_handler(TARGET_BLOCK_SIZE_DEF),
                version,
                &mut memory,
            )
            .await
            .unwrap();
            assert_eq!(response.status(), http::StatusCode::BAD_REQUEST);
            assert!(
                !dfs.exists(155, dfs::Options::default().with_type(FileType::TxnChunk))
                    .await
                    .unwrap()
            );
            drop(memory);
            assert_eq!(limiter.used(), 0);
        }
    });
}

#[test]
fn test_txn_large_values_span_fragments_with_and_without_encryption() {
    let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
    dfs.get_runtime().block_on(async {
        for version in [1, 2] {
            for encrypted in [false, true] {
                let encryption_key = encrypted
                    .then(|| cloud_encryption::MasterKey::new(&[42; 32]).generate_encryption_key());
                let value = vec![42; 256 * 1024 + 7];
                let mut data = Vec::new();
                encode_entry(&mut data, b"key", super::OP_PUT, 0, &value, version);
                data.put_u32_le(crc32fast::hash(&data));
                for fragment_size in [0, 1, 4096, 65536] {
                    let body = if fragment_size == 0 {
                        hyper::Body::from(data.clone())
                    } else {
                        let data = bytes::Bytes::copy_from_slice(&data);
                        let fragments = (0..data.len()).step_by(fragment_size).map(move |start| {
                            Ok::<_, std::io::Error>(
                                data.slice(start..(start + fragment_size).min(data.len())),
                            )
                        });
                        hyper::Body::wrap_stream(futures::stream::iter(fragments))
                    };
                    let limiter = tikv_util::memory::MemoryLimiter::new(4 * 1024 * 1024, None);
                    let mut memory =
                        crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
                    let response = upload_txn_chunk(
                        155,
                        dfs.clone(),
                        body,
                        &KeyspaceInfo {
                            encryption_key: encryption_key.clone(),
                        },
                        &new_handler(TARGET_BLOCK_SIZE_DEF),
                        version,
                        &mut memory,
                    )
                    .await
                    .unwrap();
                    assert_eq!(response.status(), http::StatusCode::OK);
                    drop(memory);
                    assert_eq!(limiter.used(), 0);
                    let output = dfs
                        .read_file(155, dfs::Options::default().with_type(FileType::TxnChunk))
                        .await
                        .unwrap();
                    let chunk = TxnChunk::new(
                        Arc::new(InMemFile::new(155, output)),
                        BlockCache::None,
                        encryption_key
                            .clone()
                            .map_or(EncryptionState::Disabled, EncryptionState::Ready),
                    )
                    .unwrap();
                    let mut iter = kvengine::table::txn_file::TxnChunkIterator::new(chunk, false);
                    iter.rewind();
                    assert_eq!(&iter.key()[..], b"key");
                    assert_eq!(iter.get_value(), value);
                    iter.next();
                    assert!(!iter.valid());
                }
            }
        }
    });
}

#[tokio::test]
async fn test_txn_declared_length_mismatch_releases_quota() {
    use std::{
        pin::Pin,
        task::{Context, Poll},
    };

    struct DeclaredBody {
        data: Option<bytes::Bytes>,
        len: u64,
    }

    impl hyper::body::HttpBody for DeclaredBody {
        type Data = bytes::Bytes;
        type Error = std::io::Error;

        fn poll_data(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<Option<std::io::Result<Self::Data>>> {
            Poll::Ready(self.data.take().map(Ok))
        }

        fn poll_trailers(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<std::io::Result<Option<http::HeaderMap>>> {
            Poll::Ready(Ok(None))
        }

        fn size_hint(&self) -> hyper::body::SizeHint {
            hyper::body::SizeHint::with_exact(self.len)
        }
    }

    let data = bytes::Bytes::from(request_data(1));
    for len in [data.len() as u64 - 1, data.len() as u64 + 1, u64::MAX] {
        let body = DeclaredBody {
            data: Some(data.clone()),
            len,
        };
        let limiter = tikv_util::memory::MemoryLimiter::new(1024, None);
        let mut memory =
            crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
        let response = super::receive_body(body, &mut memory).await.unwrap_err();
        assert_eq!(response.status(), http::StatusCode::BAD_REQUEST);
        assert_eq!(
            hyper::body::to_bytes(response.into_body()).await.unwrap(),
            "body length mismatch"
        );
        drop(memory);
        assert_eq!(limiter.used(), 0);
    }
}

#[test]
fn test_txn_invalid_fields_and_non_increasing_keys_are_rejected_only_after_eof() {
    let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
    dfs.get_runtime().block_on(async {
        for version in [1, 2] {
            let mut descending = Vec::new();
            encode_entry(&mut descending, b"b", super::OP_PUT, 0, b"", version);
            encode_entry(&mut descending, b"a", super::OP_PUT, 0, b"", version);
            let mut duplicate = Vec::new();
            encode_entry(&mut duplicate, b"a", super::OP_PUT, 0, b"", version);
            encode_entry(&mut duplicate, b"a", super::OP_DELETE, 0, b"", version);
            let mut invalid_op = Vec::new();
            encode_entry(&mut invalid_op, b"k", 255, 0, b"", version);
            let mut cases = vec![descending, duplicate, invalid_op];
            if version == 2 {
                let mut invalid_action = Vec::new();
                encode_entry(&mut invalid_action, b"k", super::OP_PUT, 255, b"", version);
                cases.push(invalid_action);
            }
            for mut data in cases {
                data.put_u32_le(crc32fast::hash(&data));
                let data = bytes::Bytes::from(data);
                let body = hyper::Body::wrap_stream(
                    futures::stream::iter([Ok::<_, std::io::Error>(data.clone())])
                        .chain(futures::stream::pending()),
                );
                let limiter = tikv_util::memory::MemoryLimiter::new(1024, None);
                let mut memory =
                    crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
                let keyspace_info = KeyspaceInfo {
                    encryption_key: None,
                };
                let handler = new_handler(TARGET_BLOCK_SIZE_DEF);
                {
                    let create = upload_txn_chunk(
                        155,
                        dfs.clone(),
                        body,
                        &keyspace_info,
                        &handler,
                        version,
                        &mut memory,
                    );
                    tokio::pin!(create);
                    assert!(futures::poll!(&mut create).is_pending());
                    // Reception charges only the body, not the transport fragment
                    // or builder estimate.
                    assert_eq!(limiter.used(), data.len() as u64);
                }
                let response = upload_txn_chunk(
                    155,
                    dfs.clone(),
                    data.into(),
                    &keyspace_info,
                    &handler,
                    version,
                    &mut memory,
                )
                .await
                .unwrap();
                assert_eq!(response.status(), http::StatusCode::BAD_REQUEST);
                assert!(
                    !dfs.exists(155, dfs::Options::default().with_type(FileType::TxnChunk))
                        .await
                        .unwrap()
                );
                drop(memory);
                assert_eq!(limiter.used(), 0);
            }
        }
    });
}

#[test]
fn test_txn_empty_key_is_valid_but_duplicate_empty_keys_are_rejected() {
    let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
    dfs.get_runtime().block_on(async {
        for version in [1, 2] {
            for duplicate in [false, true] {
                let mut data = Vec::new();
                encode_entry(&mut data, b"", super::OP_PUT, 0, b"", version);
                if duplicate {
                    encode_entry(&mut data, b"", super::OP_DELETE, 0, b"", version);
                }
                data.put_u32_le(crc32fast::hash(&data));
                let limiter = tikv_util::memory::MemoryLimiter::new(1024, None);
                let mut memory =
                    crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
                let chunk_id = u64::from(duplicate);
                let response = create_buffered_txn_chunk(
                    chunk_id,
                    dfs.clone(),
                    data,
                    &KeyspaceInfo {
                        encryption_key: None,
                    },
                    &new_handler(TARGET_BLOCK_SIZE_DEF),
                    version,
                    &mut memory,
                )
                .await
                .unwrap();
                if duplicate {
                    assert_eq!(response.status(), http::StatusCode::BAD_REQUEST);
                    assert_eq!(
                        hyper::body::to_bytes(response.into_body()).await.unwrap(),
                        "out-of-order transaction keys"
                    );
                } else {
                    assert_eq!(response.status(), http::StatusCode::OK);
                    let output = dfs
                        .read_file(
                            chunk_id,
                            dfs::Options::default().with_type(FileType::TxnChunk),
                        )
                        .await
                        .unwrap();
                    assert!(!output.is_empty());
                    assert!(limiter.used() >= output.len() as u64);
                    drop(output);
                }
                assert_eq!(
                    dfs.exists(
                        chunk_id,
                        dfs::Options::default().with_type(FileType::TxnChunk)
                    )
                    .await
                    .unwrap(),
                    !duplicate
                );
                drop(memory);
                assert_eq!(limiter.used(), 0);
            }
        }
    });
}

#[test]
fn test_txn_duplicate_keys_across_fragments_never_publish_and_release_memory() {
    let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
    dfs.get_runtime().block_on(async {
        for version in [1, 2] {
            let key = [b'x', 0, 0, 1, b'a'];
            let mut data = Vec::new();
            encode_entry(&mut data, &key, super::OP_PUT, 0, b"val", version);
            encode_entry(&mut data, &key, super::OP_DELETE, 0, b"", version);
            data.put_u32_le(crc32fast::hash(&data));
            // Key ordering validation must be independent of HTTP fragmentation.
            for cut in 0..=data.len() {
                let body = hyper::Body::wrap_stream(futures::stream::iter([
                    Ok::<_, std::io::Error>(bytes::Bytes::copy_from_slice(&data[..cut])),
                    Ok(bytes::Bytes::copy_from_slice(&data[cut..])),
                ]));
                let limiter = tikv_util::memory::MemoryLimiter::new(65536, None);
                let mut memory =
                    crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
                let response = upload_txn_chunk(
                    155,
                    dfs.clone(),
                    body,
                    &KeyspaceInfo {
                        encryption_key: None,
                    },
                    &new_handler(TARGET_BLOCK_SIZE_DEF),
                    version,
                    &mut memory,
                )
                .await
                .unwrap();
                assert_eq!(
                    response.status(),
                    http::StatusCode::BAD_REQUEST,
                    "cut={cut}"
                );
                assert_eq!(
                    hyper::body::to_bytes(response.into_body()).await.unwrap(),
                    "out-of-order transaction keys"
                );
                assert!(
                    !dfs.exists(155, dfs::Options::default().with_type(FileType::TxnChunk))
                        .await
                        .unwrap()
                );
                drop(memory);
                assert_eq!(limiter.used(), 0);
                drop(limiter.acquire(65536).unwrap());
            }
        }
    });
}

#[test]
fn test_txn_checksum_errors_and_empty_requests_never_publish_partial_files() {
    let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
    dfs.get_runtime().block_on(async {
        for version in [1, 2] {
            let mut mismatch = request_data(version);
            *mismatch.last_mut().unwrap() ^= 1;
            let mut cases = vec![(mismatch, false), (vec![0; 4], true)];
            for len in 0..4 {
                cases.push((vec![0; len], false));
            }
            for missing in 1..=4 {
                let mut data = request_data(version);
                data.truncate(data.len() - missing);
                cases.push((data, false));
            }
            for (i, (data, valid)) in cases.into_iter().enumerate() {
                let id = i as u64;
                let limiter = tikv_util::memory::MemoryLimiter::new(65536, None);
                let mut memory =
                    crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
                let response = upload_txn_chunk(
                    id,
                    dfs.clone(),
                    data.into(),
                    &KeyspaceInfo {
                        encryption_key: None,
                    },
                    &new_handler(TARGET_BLOCK_SIZE_DEF),
                    version,
                    &mut memory,
                )
                .await
                .unwrap();
                assert_eq!(
                    response.status(),
                    if valid {
                        http::StatusCode::OK
                    } else {
                        http::StatusCode::BAD_REQUEST
                    }
                );
                assert_eq!(
                    dfs.exists(id, dfs::Options::default().with_type(FileType::TxnChunk))
                        .await
                        .unwrap(),
                    valid
                );
                drop(memory);
                assert_eq!(limiter.used(), 0);
            }
        }
    });
}

#[test]
fn test_txn_checksum_validation_precedes_build_admission() {
    let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
    dfs.get_runtime().block_on(async {
        for version in [1, 2] {
            let mut data = request_data(version);
            *data.last_mut().unwrap() ^= 1;
            // Reception fits, but builder admission would fail. A corrupt
            // payload must be rejected before creating the builder.
            let limiter = tikv_util::memory::MemoryLimiter::new((data.len() * 2) as u64, None);
            let mut memory =
                crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
            let response = upload_txn_chunk(
                155,
                dfs.clone(),
                data.into(),
                &KeyspaceInfo {
                    encryption_key: None,
                },
                &new_handler(TARGET_BLOCK_SIZE_DEF),
                version,
                &mut memory,
            )
            .await
            .unwrap();
            assert_eq!(response.status(), http::StatusCode::BAD_REQUEST);
            assert_eq!(
                hyper::body::to_bytes(response.into_body()).await.unwrap(),
                "checksum mismatch"
            );
            assert!(
                !dfs.exists(155, dfs::Options::default().with_type(FileType::TxnChunk))
                    .await
                    .unwrap()
            );
            drop(memory);
            assert_eq!(limiter.used(), 0);
        }
    });
}

#[test]
fn test_txn_upload_build_memory_rejection_never_publishes_and_budget_recovers() {
    let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
    dfs.get_runtime().block_on(async {
        for api_version in [super::TXN_CHUNK_API_V1, super::TXN_CHUNK_API_V2] {
            let body = request_data(api_version);
            let budget = 300;
            let reason = "memory_build";
            let counter = crate::metrics::UPLOAD_REJECTIONS_COUNTER_VEC
                .with_label_values(&["txn_chunk", reason]);
            let before = counter.get();
            let limiter = tikv_util::memory::MemoryLimiter::new(budget, None);
            let mut memory =
                crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
            // The receive allocation alone would fit,
            // but the whole body's builder/finalization estimate does not.
            let response = upload_txn_chunk(
                155,
                dfs.clone(),
                body.into(),
                &KeyspaceInfo {
                    encryption_key: None,
                },
                &new_handler(TARGET_BLOCK_SIZE_DEF),
                api_version,
                &mut memory,
            )
            .await
            .unwrap();
            assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
            assert!(counter.get() > before);
            assert_eq!(
                hyper::body::to_bytes(response.into_body()).await.unwrap(),
                reason
            );
            assert!(
                !dfs.exists(155, dfs::Options::default().with_type(FileType::TxnChunk))
                    .await
                    .unwrap()
            );
            drop(memory);
            assert_eq!(limiter.used(), 0);
            let entire_budget = limiter.acquire(budget).unwrap();
            drop(entire_budget);
        }
    });
}

#[test]
fn test_txn_upload_retains_output_instead_of_receive_high_water() {
    let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
    dfs.get_runtime().block_on(async {
        for api_version in [super::TXN_CHUNK_API_V1, super::TXN_CHUNK_API_V2] {
            for encrypted in [false, true] {
                for receive_charge in [1024, 4096] {
                    let encryption_key = encrypted.then(|| {
                        cloud_encryption::MasterKey::new(&[42; 32]).generate_encryption_key()
                    });
                    let mut body = Vec::with_capacity(1024);
                    body.extend_from_slice(&request_data(api_version));
                    assert!(body.capacity() > body.len());
                    let limiter = tikv_util::memory::MemoryLimiter::new(65536, None);
                    let mut memory =
                        crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
                    memory
                        .try_grow_to(receive_charge, "memory_receive")
                        .unwrap();
                    let response = upload_txn_chunk(
                        155,
                        dfs.clone(),
                        body.into(),
                        &KeyspaceInfo { encryption_key },
                        &new_handler(TARGET_BLOCK_SIZE_DEF),
                        api_version,
                        &mut memory,
                    )
                    .await
                    .unwrap();
                    assert_eq!(response.status(), http::StatusCode::OK);
                    let output = dfs
                        .read_file(155, dfs::Options::default().with_type(FileType::TxnChunk))
                        .await
                        .unwrap();
                    assert!(limiter.used() >= output.len() as u64);
                    assert!(limiter.used() < receive_charge as u64);
                    drop(memory);
                    assert_eq!(limiter.used(), 0);
                }
            }
        }
    });
}

#[test]
fn test_txn_upload_unknown_length_and_one_byte_fragments() {
    let dfs: Arc<dyn Dfs> = Arc::new(InMemFs::new());
    dfs.get_runtime().block_on(async {
        for (api_version, encrypted) in [(1, false), (2, false), (1, true), (2, true)] {
            let encryption_key = encrypted
                .then(|| cloud_encryption::MasterKey::new(&[42; 32]).generate_encryption_key());
            let data = request_data(api_version);
            let body = hyper::Body::wrap_stream(futures::stream::iter(
                data.into_iter()
                    .map(|byte| Ok::<_, std::io::Error>(bytes::Bytes::from(vec![byte]))),
            ));
            assert_eq!(hyper::body::HttpBody::size_hint(&body).exact(), None);
            let limiter = tikv_util::memory::MemoryLimiter::new(65536, None);
            let mut memory =
                crate::common::UploadMemoryReservation::new(&limiter, "txn_chunk").unwrap();
            let response = upload_txn_chunk(
                155,
                dfs.clone(),
                body,
                &KeyspaceInfo {
                    encryption_key: encryption_key.clone(),
                },
                &new_handler(TARGET_BLOCK_SIZE_DEF),
                api_version,
                &mut memory,
            )
            .await
            .unwrap();
            assert_eq!(response.status(), http::StatusCode::OK);
            assert!(limiter.used() > 0);
            drop(memory);
            assert_eq!(limiter.used(), 0);
            let data = dfs
                .read_file(155, dfs::Options::default().with_type(FileType::TxnChunk))
                .await
                .unwrap();
            let chunk = TxnChunk::new(
                Arc::new(InMemFile::new(155, data)),
                BlockCache::None,
                encryption_key.map_or(EncryptionState::Disabled, EncryptionState::Ready),
            )
            .unwrap();
            let mut iter = kvengine::table::txn_file::TxnChunkIterator::new(chunk, false);
            iter.rewind();
            assert!(iter.valid());
            assert_eq!(iter.key().deref(), b"key00001");
            assert_eq!(iter.get_value(), &[42; 100]);
            iter.next();
            assert!(!iter.valid());
        }
    });
}
