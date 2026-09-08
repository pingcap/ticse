// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    convert::Infallible,
    net::TcpListener,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use api_version::ApiV2;
use bytes::Bytes;
use hyper::{
    Body, Response, Server, StatusCode,
    service::{make_service_fn, service_fn},
};
use kvproto::kvrpcpb::Op;
use security::SecurityManager;
use tokio::{runtime::Runtime, task::JoinHandle};

use super::TxnFileHelper;
use crate::util::Mutation;

fn spawn_server(
    runtime: &Runtime,
    status: StatusCode,
    body: Bytes,
    request_count: Arc<AtomicUsize>,
) -> (String, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let addr = listener.local_addr().unwrap();
    let service = make_service_fn(move |_| {
        let body = body.clone();
        let request_count = request_count.clone();
        async move {
            Ok::<_, Infallible>(service_fn(move |_| {
                request_count.fetch_add(1, Ordering::SeqCst);
                let body = body.clone();
                async move {
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(status)
                            .body(Body::from(body))
                            .unwrap(),
                    )
                }
            }))
        }
    });
    let handle = runtime.spawn(async move {
        Server::from_tcp(listener)
            .unwrap()
            .serve(service)
            .await
            .unwrap();
    });
    (addr.to_string(), handle)
}

fn mutation(key_suffix: u8) -> Mutation {
    let mut key = ApiV2::get_txn_keyspace_prefix(1);
    key.push(key_suffix);
    Mutation {
        op: Op::Put,
        key: key.into(),
        value: Bytes::from_static(b"value"),
        ..Default::default()
    }
}

#[test]
fn test_txn_chunk_requests_remember_healthy_endpoint() {
    // Given two endpoints where only the second endpoint succeeds.
    let hyper_runtime = Runtime::new().unwrap();
    let failed_requests = Arc::new(AtomicUsize::new(0));
    let successful_requests = Arc::new(AtomicUsize::new(0));
    let (failed_endpoint, failed_server) = spawn_server(
        &hyper_runtime,
        StatusCode::SERVICE_UNAVAILABLE,
        Bytes::new(),
        failed_requests.clone(),
    );
    let (successful_endpoint, successful_server) = spawn_server(
        &hyper_runtime,
        StatusCode::OK,
        Bytes::from_static(br#"{"chunk_id":1}"#),
        successful_requests.clone(),
    );
    let helper = TxnFileHelper::new(
        1,
        vec![failed_endpoint, successful_endpoint],
        Arc::new(SecurityManager::default()),
        hyper_runtime.handle().clone(),
    )
    .unwrap();

    // When two chunks are flushed sequentially.
    let caller_runtime = Runtime::new().unwrap();
    let chunks = caller_runtime
        .block_on(helper.build_txn_chunks(vec![mutation(1), mutation(2)]))
        .unwrap();

    // Then the second chunk starts from the endpoint learned by the first one.
    assert_eq!(chunks.len(), 2);
    assert_eq!(failed_requests.load(Ordering::SeqCst), 1);
    assert_eq!(successful_requests.load(Ordering::SeqCst), 2);

    failed_server.abort();
    successful_server.abort();
}
