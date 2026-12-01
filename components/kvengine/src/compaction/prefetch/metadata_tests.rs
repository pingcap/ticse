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

use std::{
    convert::Infallible,
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    time::Duration,
};

use bytes::Bytes;
use hyper::{
    Body, Client, Response, Server,
    service::{make_service_fn, service_fn},
};
use tokio::{runtime::Runtime, sync::Semaphore};

use super::{StreamingMetrics, download_metas, metrics_test_lock};
use crate::{
    FileMeta,
    dfs::{self, Dfs, FileType, InMemFs, Options},
};

/// Overrides only reads, retaining a real, independently driven DFS runtime.
struct ReadDfs<F> {
    inner: InMemFs,
    read: F,
}

#[async_trait::async_trait]
impl<F, Fut> Dfs for ReadDfs<F>
where
    F: Fn(u64, Options) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = dfs::Result<Bytes>> + Send,
{
    async fn exists(&self, id: u64, opts: Options) -> dfs::Result<bool> {
        self.inner.exists(id, opts).await
    }

    async fn size(&self, id: u64, opts: Options) -> dfs::Result<u64> {
        self.inner.size(id, opts).await
    }

    async fn read_file(&self, id: u64, opts: Options) -> dfs::Result<Bytes> {
        (self.read)(id, opts).await
    }

    async fn create(&self, id: u64, data: Bytes, opts: Options) -> dfs::Result<()> {
        self.inner.create(id, data, opts).await
    }

    async fn remove(&self, id: u64, len: Option<u64>, opts: Options) {
        self.inner.remove(id, len, opts).await;
    }

    async fn permanently_remove(&self, id: u64, opts: Options) -> dfs::Result<()> {
        self.inner.permanently_remove(id, opts).await
    }

    fn get_runtime(&self) -> &Runtime {
        self.inner.get_runtime()
    }

    fn get_prefix(&self) -> String {
        self.inner.get_prefix()
    }
}

fn input(id: u64) -> (u64, FileMeta) {
    (
        id,
        FileMeta {
            table_meta_off: id as u32 * 16,
            ..Default::default()
        },
    )
}

#[test]
fn test_metadata_batch_preserves_order_and_read_options() {
    let _serial = metrics_test_lock();
    let runtime = Runtime::new().unwrap();
    let gate = Arc::new(Semaphore::new(0));
    let dfs = Arc::new(ReadDfs {
        inner: InMemFs::new(),
        read: move |id: u64, opts: Options| {
            let gate = gate.clone();
            async move {
                assert_eq!(opts.file_type, FileType::Blob);
                assert_eq!((opts.shard_id, opts.shard_ver), (7, 8));
                assert_eq!(opts.start_off, id * 16);
                assert_eq!(opts.end_off, Some(128));
                if id == 1 {
                    gate.acquire().await.unwrap().forget();
                } else {
                    gate.add_permits(1);
                }
                Ok(Bytes::from(vec![id as u8]))
            }
        },
    });
    let metas = runtime.block_on(async {
        tokio::time::timeout(
            Duration::from_secs(5),
            download_metas(
                &[input(1), input(2)],
                FileType::Blob,
                Options::default().with_shard(7, 8).with_end_off(128),
                dfs.clone(),
                StreamingMetrics::Compaction,
            ),
        )
        .await
        .unwrap()
        .unwrap()
    });
    assert_eq!(
        metas,
        vec![Bytes::from_static(&[1]), Bytes::from_static(&[2])]
    );
}

#[test]
fn test_metadata_batch_failure_drops_pending_sibling_reads() {
    let _serial = metrics_test_lock();
    let runtime = Runtime::new().unwrap();
    let started = Arc::new(Semaphore::new(0));
    let dropped = Arc::new(AtomicBool::new(false));
    let observed_drop = dropped.clone();
    let dfs = Arc::new(ReadDfs {
        inner: InMemFs::new(),
        read: move |id: u64, _opts| {
            let started = started.clone();
            let dropped = dropped.clone();
            async move {
                if id == 1 {
                    tikv_util::defer! { dropped.store(true, Ordering::SeqCst) }
                    started.add_permits(1);
                    std::future::pending::<()>().await;
                }
                started.acquire().await.unwrap().forget();
                Err(dfs::Error::NotExists(id))
            }
        },
    });
    let err = runtime.block_on(async {
        tokio::time::timeout(
            Duration::from_secs(5),
            download_metas(
                &[input(1), input(2)],
                FileType::Sst,
                Options::default(),
                dfs.clone(),
                StreamingMetrics::Compaction,
            ),
        )
        .await
        .unwrap()
        .unwrap_err()
    });
    assert!(err.to_string().contains("File 2 not exists"), "{}", err);
    assert!(observed_drop.load(Ordering::SeqCst));
}

#[test]
fn test_metadata_connection_progresses_while_compaction_runtime_is_busy() {
    let _serial = metrics_test_lock();
    let controller = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let compute = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let connections = Arc::new(AtomicUsize::new(0));
    let accepted = connections.clone();
    let client = Client::new();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let uri = format!("http://{}/", listener.local_addr().unwrap())
        .parse::<hyper::Uri>()
        .unwrap();
    let dfs = Arc::new(ReadDfs {
        inner: InMemFs::new(),
        read: move |_id, _opts| {
            let client = client.clone();
            let uri = uri.clone();
            async move {
                let response = client.get(uri).await?;
                Ok(hyper::body::to_bytes(response.into_body()).await?)
            }
        },
    });
    let server = {
        let _entered = dfs.get_runtime().enter();
        let server = Server::from_tcp(listener)
            .unwrap()
            .http1_only(true)
            .serve(make_service_fn(move |_| {
                accepted.fetch_add(1, Ordering::SeqCst);
                async {
                    Ok::<_, Infallible>(service_fn(|_| async {
                        Ok::<_, Infallible>(Response::new(Body::from("meta")))
                    }))
                }
            }));
        dfs.get_runtime().spawn(server)
    };

    let (busy_tx, busy_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let warm_dfs = dfs.clone();
    let worker = compute.spawn(async move {
        // Open the pooled connection through the production metadata path.
        let metas = download_metas(
            &[input(1)],
            FileType::Sst,
            Options::default(),
            warm_dfs,
            StreamingMetrics::Compaction,
        )
        .await
        .unwrap();
        assert_eq!(metas, vec![Bytes::from_static(b"meta")]);
        busy_tx.send(()).unwrap();
        // A non-yielding compaction poll holds the sole compute worker. The
        // controller releases it even when the progress assertion fails.
        release_rx.recv_timeout(Duration::from_secs(10)).unwrap();
    });
    controller.block_on(async {
        tokio::time::timeout(Duration::from_secs(5), busy_rx)
            .await
            .unwrap()
            .unwrap();
        let read_dfs = dfs.clone();
        let mut read = dfs
            .get_runtime()
            .spawn(async move { read_dfs.read_file(2, Options::default()).await });
        let result = tokio::time::timeout(Duration::from_secs(2), &mut read).await;
        release_tx.send(()).unwrap();
        worker.await.unwrap();
        if result.is_err() {
            read.abort();
            let _ = read.await;
        }
        server.abort();
        let _ = server.await;
        assert_eq!(
            result
                .expect("DFS must progress before compute is released")
                .unwrap()
                .unwrap(),
            Bytes::from_static(b"meta")
        );
    });
    assert_eq!(
        connections.load(Ordering::SeqCst),
        1,
        "the DFS read must reuse the metadata connection"
    );
}
