// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    convert::Infallible,
    future::{Future, pending, poll_fn},
    net::TcpListener,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::Poll,
    thread,
};

use api_version::ApiV2;
use bytes::Bytes;
use hyper::{
    Body, Response, Server, StatusCode,
    service::{make_service_fn, service_fn},
};
use kvproto::kvrpcpb::Op;
use security::SecurityManager;
use tokio::{
    runtime::{Builder, Runtime},
    task::JoinHandle,
};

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

fn spawn_pending_server(runtime: &Runtime) -> (String, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let addr = listener.local_addr().unwrap();
    let service = make_service_fn(|_| async {
        Ok::<_, Infallible>(service_fn(|_| {
            pending::<Result<Response<Body>, Infallible>>()
        }))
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

#[test]
fn test_txn_chunk_request_restores_caller_runtime_context() {
    const CALLER_RUNTIME_THREAD: &str = "txn-file-caller";

    // Given an HTTP request that remains pending on a foreign runtime.
    let hyper_runtime = Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name("txn-file-http")
        .enable_all()
        .build()
        .unwrap();
    let (endpoint, server) = spawn_pending_server(&hyper_runtime);
    let helper = TxnFileHelper::new(
        1,
        vec![endpoint],
        Arc::new(SecurityManager::default()),
        hyper_runtime.handle().clone(),
    )
    .unwrap();
    let caller_runtime = Builder::new_multi_thread()
        .worker_threads(1)
        .thread_name(CALLER_RUNTIME_THREAD)
        .enable_all()
        .build()
        .unwrap();

    // When the request yields and an ambient task is spawned before it resumes.
    let spawned_runtime_thread = caller_runtime.block_on(async {
        let mut request = Box::pin(helper.build_txn_chunks(vec![mutation(1)]));
        let spawned = poll_fn(|cx| {
            assert!(matches!(request.as_mut().poll(cx), Poll::Pending));
            Poll::Ready(tokio::spawn(async {
                thread::current().name().unwrap().to_owned()
            }))
        })
        .await;
        drop(request);
        spawned.await.unwrap()
    });

    // Then the pending request has restored the caller runtime context.
    assert_eq!(spawned_runtime_thread, CALLER_RUNTIME_THREAD);

    server.abort();
}
